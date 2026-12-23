//! Changes to a file that is too large to have all its rows in memory one by one. The rows that stay go
//! from the old file to the new ones in batches.
use super::{
    Change, ChangeSize, MutationResult, error, rewrite::EditValue, rewrite::edits, rewrite::limit,
};
use crate::{
    columns,
    partition_size::PartitionSize,
    protocol::{ErrorCode, Key, ProtocolError, Row, TableDescriptor},
    scheduling::task_memory_limit,
    snapshot::{self, ColumnFile, EncodedPartition, FileWriter},
    storage::PartitionFile,
};
use arrow_array::RecordBatch;
use bytes::Bytes;
use std::{cmp::Ordering, collections::VecDeque, sync::Arc};

/// What batches, pages and the rest take besides the files.
const WORKING_BYTES: u64 = 32 << 20;
/// Files are at least this large, however little memory there is.
const LEAST_BYTES: u64 = 4 << 20;

/// The memory that a change of this file asks for: the file, and twice what is written at once.
pub(super) fn memory(file: &PartitionFile, change: u64, target: PartitionSize) -> u64 {
    file.byte_size + change + 2 * target.bytes() as u64 + WORKING_BYTES
}

/// How large new files can be when this much of the task's memory is taken.
pub(crate) fn file_target(target: PartitionSize, task: Option<u64>, taken: u64) -> Option<usize> {
    let wanted = target.bytes() as u64;
    let Some(task) = task else {
        return Some(wanted as usize);
    };
    let left = task.checked_sub(taken + WORKING_BYTES)? / 2;
    (left >= LEAST_BYTES.min(wanted)).then_some(wanted.min(left) as usize)
}

pub(super) fn rewrite<P>(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    change: &Change,
    target: PartitionSize,
    begin: impl FnOnce(MutationResult, bool) -> Result<P, ProtocolError>,
    mut emit: impl FnMut(&mut P, EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<P, ProtocolError> {
    let target = file_target(target, task_memory_limit(), bytes.len() as u64).ok_or_else(limit)?;
    // Files of one size, and not a full one with the little that is left.
    let all = file.byte_size + ChangeSize::of(table, change)?.payload;
    let target = {
        let one = all.div_ceil(all.div_ceil(target as u64).max(1));
        (one + one / 16) as usize
    };
    let old = ColumnFile::open(table, bytes, file.row_count)?;
    let (result, new, equal, removed) = match change {
        Change::Columns(new) => {
            let count = MutationResult::Count(new.num_rows());
            (count, new.clone(), Equal::Refuse, None)
        }
        Change::Rows(operation) => {
            let (result, edits) = edits(table, operation, |key| old.row(table, key))?;
            let (mut rows, mut equal, mut removed) = (Vec::new(), Equal::Refuse, None);
            for edit in edits {
                match edit.value {
                    EditValue::Insert(row) => rows.push(row.clone()),
                    EditValue::Upsert(row) => {
                        equal = Equal::Replace;
                        rows.push(row.clone());
                    }
                    EditValue::Update(values) => {
                        equal = Equal::Replace;
                        let key = edit.key.owned();
                        let row = old.row(table, &key)?;
                        let mut row = row.ok_or_else(disappeared)?;
                        row.extend(values.clone());
                        rows.push(row);
                    }
                    EditValue::Delete => removed = Some(edit.key.owned()),
                }
            }
            (result, batch(table, &rows)?, equal, removed)
        }
    };
    let changed = new.num_rows() != 0 || removed.is_some();
    let mut output = begin(result, changed)?;
    if !changed {
        return Ok(output);
    }
    let mut writer = FileWriter::new(table, file.range.clone(), target, |part| {
        emit(&mut output, part)
    });
    let every: Vec<usize> = (0..table.schema.len()).collect();
    let rows = old.rows();
    let batches = old.batches(table, &every, std::slice::from_ref(&(0..rows)))?;
    let new = std::iter::once(Ok(new));
    for batch in Merged::new(table, batches, new, equal, removed) {
        writer.push(&batch?)?;
    }
    writer.finish()?;
    Ok(output)
}

fn disappeared() -> ProtocolError {
    error(
        ErrorCode::StorageUnavailable,
        "validated mutation key disappeared",
    )
}

fn batch(table: &TableDescriptor, rows: &[Row]) -> Result<RecordBatch, ProtocolError> {
    let schema = Arc::new(columns::table_schema(table));
    columns::rows_batch(table, schema, rows)
}

/// What happens to an old row when a new one has its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Equal {
    Refuse,
    Replace,
}

/// Two streams of batches in the order of the key as one. Each has a key once.
pub(crate) struct Merged<'a, A, B> {
    table: &'a TableDescriptor,
    old: A,
    new: B,
    equal: Equal,
    removed: Option<Key>,
    /// The batches that rows are left of, and the next row of each.
    left: [Option<(RecordBatch, usize)>; 2],
    ready: VecDeque<RecordBatch>,
}

impl<'a, A, B> Merged<'a, A, B>
where
    A: Iterator<Item = Result<RecordBatch, ProtocolError>>,
    B: Iterator<Item = Result<RecordBatch, ProtocolError>>,
{
    pub(crate) fn new(
        table: &'a TableDescriptor,
        old: A,
        new: B,
        equal: Equal,
        removed: Option<Key>,
    ) -> Self {
        Self {
            table,
            old,
            new,
            equal,
            removed,
            left: [None, None],
            ready: VecDeque::new(),
        }
    }

    fn fill(&mut self) -> Result<(), ProtocolError> {
        while self.left[0].is_none() {
            let Some(batch) = self.old.next().transpose()? else {
                break;
            };
            let batch = match &self.removed {
                Some(key) => self.without(batch, key)?,
                None => batch,
            };
            if batch.num_rows() != 0 {
                self.left[0] = Some((batch, 0));
            }
        }
        while self.left[1].is_none() {
            let Some(batch) = self.new.next().transpose()? else {
                break;
            };
            if batch.num_rows() != 0 {
                self.left[1] = Some((batch, 0));
            }
        }
        Ok(())
    }

    fn without(&self, batch: RecordBatch, key: &Key) -> Result<RecordBatch, ProtocolError> {
        let at = snapshot::first_from(self.table, &batch, 0, key);
        if at == batch.num_rows() || snapshot::batch_key(self.table, &batch, at) != *key {
            return Ok(batch);
        }
        let parts = [
            batch.slice(0, at),
            batch.slice(at + 1, batch.num_rows() - at - 1),
        ];
        arrow_select::concat::concat_batches(batch.schema_ref(), &parts)
            .map_err(|_| error(ErrorCode::InternalError, "rows can't be joined"))
    }

    /// Rows until one of the two batches ends.
    fn step(&mut self) -> Result<(), ProtocolError> {
        let [old, new] = &mut self.left;
        let (Some((a, i)), Some((b, j))) = (old.as_mut(), new.as_mut()) else {
            for left in &mut self.left {
                if let Some((batch, at)) = left.take() {
                    self.ready.push_back(batch.slice(at, batch.num_rows() - at));
                    break;
                }
            }
            return Ok(());
        };
        // Long runs of one side go through as they are, and rows in turn are put together.
        let mut picks: Vec<(usize, usize)> = Vec::new();
        const RUN: usize = 1024;
        while *i < a.num_rows() && *j < b.num_rows() {
            let run =
                snapshot::first_from(self.table, a, *i, &snapshot::batch_key(self.table, b, *j))
                    - *i;
            if run >= RUN && picks.is_empty() {
                self.ready.push_back(a.slice(*i, run));
                *i += run;
                break;
            }
            picks.extend((*i..*i + run).map(|row| (0, row)));
            *i += run;
            if *i == a.num_rows() {
                break;
            }
            let run =
                snapshot::first_from(self.table, b, *j, &snapshot::batch_key(self.table, a, *i))
                    - *j;
            picks.extend((*j..*j + run).map(|row| (1, row)));
            *j += run;
            if *j == b.num_rows() {
                break;
            }
            if snapshot::compare_keys(self.table, a, *i, b, *j) == Ordering::Equal {
                if self.equal == Equal::Refuse {
                    return Err(error(ErrorCode::Conflict, "primary key already exists"));
                }
                picks.push((1, *j));
                *i += 1;
                *j += 1;
            }
        }
        if !picks.is_empty() {
            self.ready.push_back(
                arrow_select::interleave::interleave_record_batch(&[a, b], &picks)
                    .map_err(|_| error(ErrorCode::InternalError, "rows can't be joined"))?,
            );
        }
        for left in &mut self.left {
            if left
                .as_ref()
                .is_some_and(|(batch, at)| *at == batch.num_rows())
            {
                *left = None;
            }
        }
        Ok(())
    }
}

impl<A, B> Iterator for Merged<'_, A, B>
where
    A: Iterator<Item = Result<RecordBatch, ProtocolError>>,
    B: Iterator<Item = Result<RecordBatch, ProtocolError>>,
{
    type Item = Result<RecordBatch, ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(batch) = self.ready.pop_front() {
                return Some(Ok(batch));
            }
            if let Err(error) = self.fill() {
                return Some(Err(error));
            }
            if self.left.iter().all(Option::is_none) {
                return None;
            }
            if let Err(error) = self.step() {
                return Some(Err(error));
            }
        }
    }
}
