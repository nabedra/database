//! Rows that came by column, merged into one shard as Arrow batches.
use super::{ChangeSize, MutationResult, error, rewrite::Memory};
use crate::{
    columns,
    partition_size::PartitionSize,
    protocol::{ErrorCode, Key, ProtocolError, TableDescriptor},
    scheduling::{check_task_memory, task_memory_limit, with_task_limit},
    snapshot::{self, EncodedPartition},
    storage::{KeyRange, PartitionFile},
};
use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use bytes::Bytes;
use std::cmp::Ordering;

/// The most rows held before their files are closed.
const SEGMENT_BYTES: u64 = 32 << 20;

/// Replace a shard by its rows and those of `new`, which are sorted by key.
pub(super) fn rewrite_columns<P>(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    new: &RecordBatch,
    target: PartitionSize,
    begin: impl FnOnce(MutationResult, bool) -> Result<P, ProtocolError>,
    mut emit: impl FnMut(&mut P, EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<P, ProtocolError> {
    let memory = Memory::estimate(table, file, ChangeSize::of_batch(table, new)?, target)?;
    let grants = memory.grants(task_memory_limit())?;
    let mut output = begin(MutationResult::Count(new.num_rows()), new.num_rows() != 0)?;
    if new.num_rows() == 0 {
        return Ok(output);
    }
    let mut merge = Merge::new(
        table,
        file.range.clone(),
        new.clone(),
        target,
        grants.metadata,
        grants.writer,
        |part| emit(&mut output, part),
    );
    with_task_limit(grants.reader, || {
        snapshot::scan_partition_batches(table, bytes, file, 0..table.schema.len(), |old| {
            merge.old(old)
        })
    })?;
    // The decoder is gone, so what it had is there for the last files.
    merge.budget = grants.both;
    merge.finish()?;
    Ok(output)
}

/// Takes the old rows in key order, and gives closed files whenever it holds enough of both.
pub(crate) struct Merge<'a, F> {
    table: &'a TableDescriptor,
    range: KeyRange,
    target: PartitionSize,
    /// The new rows, and then the old batches that `picks` points into.
    sources: Vec<RecordBatch>,
    /// The old batch whose rows are still coming. It stays the last source when a file is closed.
    current: Option<RecordBatch>,
    picks: Vec<(usize, usize)>,
    payload: usize,
    next: usize,
    key: usize,
    metadata: u64,
    metadata_limit: u64,
    budget: u64,
    emit: F,
}

impl<'a, F: FnMut(EncodedPartition) -> Result<(), ProtocolError>> Merge<'a, F> {
    pub(crate) fn new(
        table: &'a TableDescriptor,
        range: KeyRange,
        new: RecordBatch,
        target: PartitionSize,
        metadata_limit: u64,
        budget: u64,
        emit: F,
    ) -> Self {
        Self {
            table,
            range,
            target,
            sources: vec![new],
            current: None,
            picks: Vec::new(),
            payload: 0,
            next: 0,
            key: table
                .schema
                .position(&table.key)
                .expect("a checked table has its key"),
            metadata: 0,
            metadata_limit,
            budget,
            emit,
        }
    }

    pub(crate) fn old(&mut self, batch: &RecordBatch) -> Result<(), ProtocolError> {
        self.sources.push(batch.clone());
        self.current = Some(batch.clone());
        for index in 0..batch.num_rows() {
            while self.next < self.sources[0].num_rows() {
                match compare(&self.sources[0], self.next, batch, index, self.key) {
                    Ordering::Less => self.push_new()?,
                    Ordering::Equal => {
                        return Err(error(ErrorCode::Conflict, "primary key already exists"));
                    }
                    Ordering::Greater => break,
                }
            }
            self.push(batch, index, false)?;
        }
        self.current = None;
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<(), ProtocolError> {
        while self.next < self.sources[0].num_rows() {
            self.push_new()?;
        }
        let upper = self.range.upper.take();
        self.flush(upper)
    }

    fn push_new(&mut self) -> Result<(), ProtocolError> {
        let (new, index) = (self.sources[0].clone(), self.next);
        self.next += 1;
        self.push(&new, index, true)
    }

    fn push(&mut self, batch: &RecordBatch, index: usize, new: bool) -> Result<(), ProtocolError> {
        let payload = snapshot::batch_payload(self.table, batch, index, index + 1)?;
        let held = snapshot::batch_memory(self.table, self.picks.len() + 1, self.payload + payload);
        // Rows take far less here than what a file may need when it is decoded, so this is a few
        // files' worth and doesn't leave small ones behind.
        if !self.picks.is_empty() && held > (self.budget / 4).min(SEGMENT_BYTES) {
            self.flush(Some(snapshot::batch_key(self.table, batch, index)))?;
            self.sources.truncate(1);
            self.sources.extend(self.current.clone());
        }
        let source = if new { 0 } else { self.sources.len() - 1 };
        self.picks.push((source, index));
        self.payload += payload;
        Ok(())
    }

    fn flush(&mut self, upper: Option<Key>) -> Result<(), ProtocolError> {
        if self.picks.is_empty() {
            return Ok(());
        }
        let picks = std::mem::take(&mut self.picks);
        let payload = std::mem::take(&mut self.payload);
        let retained = snapshot::batch_memory(self.table, picks.len(), payload);
        let range = KeyRange {
            lower: std::mem::replace(&mut self.range.lower, upper.clone()),
            upper,
        };
        let sources: Vec<_> = self.sources.iter().collect();
        let batch = arrow_select::interleave::interleave_record_batch(&sources, &picks)
            .map_err(|_| error(ErrorCode::InternalError, "shards can't be merged"))?;
        let budget = self.budget;
        with_task_limit(budget, || {
            snapshot::encode_batch_range_each(self.table, batch, range, self.target, |part| {
                self.metadata += super::staged_part_memory(&part.range);
                if self.metadata > self.metadata_limit {
                    return Err(super::rewrite::limit());
                }
                let left = budget
                    .checked_sub(retained)
                    .ok_or_else(super::rewrite::limit)?;
                with_task_limit(left, || {
                    check_task_memory(4 * part.bytes.len() as u64)?;
                    (self.emit)(part)
                })
            })
        })
    }
}

fn compare(a: &RecordBatch, i: usize, b: &RecordBatch, j: usize, key: usize) -> Ordering {
    let (a, b) = (a.column(key).as_any(), b.column(key).as_any());
    match (
        a.downcast_ref::<Int64Array>(),
        b.downcast_ref::<Int64Array>(),
    ) {
        (Some(a), Some(b)) => a.value(i).cmp(&b.value(j)),
        _ => text(a).value(i).cmp(text(b).value(j)),
    }
}

fn text(array: &dyn std::any::Any) -> &StringArray {
    array.downcast_ref().expect("a text or int key")
}

/// Rows of a table that isn't partitioned yet, as the batch to merge into.
pub(crate) fn old_rows(
    table: &TableDescriptor,
    mut rows: Vec<crate::protocol::Row>,
) -> Result<RecordBatch, ProtocolError> {
    rows.sort_unstable_by(|a, b| super::row_key(table, a).cmp(&super::row_key(table, b)));
    let schema = std::sync::Arc::new(columns::table_schema(table));
    columns::rows_batch(table, schema, &rows)
}
