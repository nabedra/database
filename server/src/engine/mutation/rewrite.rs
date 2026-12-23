//! Bounded replacement of one captured partition.
use super::{
    Change, ChangeSize, MutationResult, RowKey, apply, cell, error, large, merge, row_key,
    same_scalar, validate_row_mutation,
};
use crate::{
    engine::{partition, point::BatchRow},
    partition_size::{MAX_DECODED_PARTITION_BYTES, PartitionSize},
    protocol::{ErrorCode, Key, KeyType, Operation, ProtocolError, Row, TableDescriptor},
    scheduling::{check_task_memory, task_memory_limit, with_task_limit},
    snapshot::{self, EncodedPartition},
    storage::{KeyRange, PartitionFile},
};
use arrow_array::{Int64Array, StringArray};
use bytes::Bytes;

const IO_BYTES: u64 = 64 * 1024;
const PART_BYTES: u64 = 1024;
const SEGMENT_BYTES: u64 = 16 << 20;

pub(super) fn limit() -> ProtocolError {
    error(
        ErrorCode::LimitExceeded,
        "shard rewrite exceeds task memory",
    )
}

pub(crate) fn staged_part_memory(range: &KeyRange) -> u64 {
    PART_BYTES + 4 * (key_bytes(range.lower.as_ref()) + key_bytes(range.upper.as_ref()))
}

fn key_bytes(key: Option<&Key>) -> u64 {
    match key {
        Some(Key::Utf8(key)) => key.len() as u64,
        _ => 0,
    }
}

/// How a task's memory is shared out.
pub(super) struct Grants {
    pub(super) reader: u64,
    pub(super) writer: u64,
    pub(super) metadata: u64,
    /// The reader's and the writer's, for whoever runs without the other.
    pub(super) both: u64,
}

pub(super) struct Memory {
    reader: u64,
    writer: u64,
    metadata: u64,
    inputs: u64,
}

impl Memory {
    pub(super) fn estimate(
        table: &TableDescriptor,
        file: &PartitionFile,
        change: ChangeSize,
        target: PartitionSize,
    ) -> Result<Self, ProtocolError> {
        let ChangeSize {
            rows: edits,
            payload: edit_payload,
            memory: inputs,
        } = change;
        let rows = file.row_count.checked_add(edits).ok_or_else(limit)?;
        let payload = file
            .payload_bytes
            .checked_add(edit_payload)
            .ok_or_else(limit)?;
        let working = snapshot::memory_shape(table, rows as usize, payload as usize, 0)?;
        // A single large row may exceed the soft encoded target.
        let encoded_target = target.bytes().max(MAX_DECODED_PARTITION_BYTES / 8) as u64;
        let encoded = (file.byte_size + edit_payload).min(encoded_target);
        Ok(Self {
            reader: partition::read_memory(table, file)?,
            // Budget the bounded segment and scratch, including an oversized
            // single row. The retained path can reuse the decoder's grant.
            writer: (32 << 20) + 2 * working.min(2 * SEGMENT_BYTES) + 4 * encoded,
            metadata: PART_BYTES * rows
                + if table.key_type() == KeyType::Utf8 {
                    8 * payload
                } else {
                    0
                }
                + staged_part_memory(&file.range),
            inputs: inputs + IO_BYTES,
        })
    }

    fn total(&self) -> u64 {
        self.reader + self.writer + self.metadata + self.inputs
    }

    /// Shares of the task, or of all of it that the estimate asks for.
    pub(super) fn grants(&self, task: Option<u64>) -> Result<Grants, ProtocolError> {
        let available = task
            .unwrap_or_else(|| self.total())
            .checked_sub(self.inputs)
            .ok_or_else(limit)?;
        let metadata = self.metadata.min(available / 4);
        let both = available - metadata;
        let (reader, writer) = partition::split_read_memory(self.reader, self.writer, both);
        Ok(Grants {
            reader,
            writer,
            metadata,
            both,
        })
    }
}

pub(in crate::engine) fn rewrite_memory(
    table: &TableDescriptor,
    file: &PartitionFile,
    change: ChangeSize,
    target: PartitionSize,
) -> Result<u64, ProtocolError> {
    if snapshot::is_large(table, file) {
        return Ok(large::memory(file, change.memory, target));
    }
    Ok(Memory::estimate(table, file, change, target)?.total())
}

pub(in crate::engine) fn rewrite<P>(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    change: &Change,
    target: PartitionSize,
    begin: impl FnOnce(MutationResult, bool) -> Result<P, ProtocolError>,
    mut emit: impl FnMut(&mut P, EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<P, ProtocolError> {
    if snapshot::is_large(table, file) {
        return large::rewrite(table, file, bytes, change, target, begin, emit);
    }
    let operation = match change {
        Change::Rows(operation) => operation,
        Change::Columns(new) => {
            return merge::rewrite_columns(table, file, bytes, new, target, begin, emit);
        }
    };
    let size = ChangeSize::of(table, change)?;
    let memory = Memory::estimate(table, file, size, target)?;
    let Grants {
        reader,
        writer,
        metadata,
        both: available,
    } = memory.grants(task_memory_limit())?;

    // Keep an ordinary shard rewrite on the existing path. Only a genuine
    // retained-decode limit switches to incremental replay of the same bytes.
    let retained = with_task_limit(reader, || {
        snapshot::decode_partition(table, bytes.clone(), file)
    });
    let (result, changed, rows) = match retained {
        Ok(rows) => {
            drop(bytes);
            // Ensure the retained fast path also fits the writer grant.
            let applied = with_task_limit(available, || apply(table, operation, rows))?;
            (applied.result, applied.changed, applied.rows)
        }
        Err(e) if e.code == ErrorCode::LimitExceeded => {
            return rewrite_bounded(
                table, file, bytes, operation, target, reader, writer, metadata, begin, emit,
            );
        }
        Err(e) => return Err(e),
    };
    let mut output = begin(result, changed)?;
    if changed {
        let mut buffer = Buffer::new(table, file, target, metadata, |part| {
            emit(&mut output, part)
        });
        buffer.payload = rows.iter().map(snapshot::row_payload).sum();
        buffer.rows = rows;
        buffer.flush(file.range.upper.clone(), available)?;
    }
    Ok(output)
}

pub(super) enum EditValue<'a> {
    Insert(&'a Row),
    Upsert(&'a Row),
    Update(&'a Row),
    Delete,
}

pub(super) struct Edit<'a> {
    pub(super) key: RowKey<'a>,
    pub(super) value: EditValue<'a>,
}

fn key_ref(key: &Key) -> RowKey<'_> {
    match key {
        Key::Int64(key) => RowKey::Int64(*key),
        Key::Utf8(key) => RowKey::Utf8(key),
    }
}

pub(super) fn edits<'a>(
    table: &TableDescriptor,
    operation: &'a Operation,
    point: impl FnOnce(&Key) -> Result<Option<Row>, ProtocolError>,
) -> Result<(MutationResult, Vec<Edit<'a>>), ProtocolError> {
    validate_row_mutation(table, operation)?;
    let insert = |row: &'a Row| Edit {
        key: row_key(table, row),
        value: EditValue::Insert(row),
    };
    let result = match operation {
        Operation::Insert(p) => (MutationResult::Null, vec![insert(&p.row)]),
        Operation::InsertMany(p) => {
            let mut edits: Vec<_> = p.rows.iter().map(insert).collect();
            edits.sort_unstable_by(|a, b| a.key.cmp(&b.key));
            (MutationResult::Count(edits.len()), edits)
        }
        Operation::Upsert(p) => {
            let key = partition::row_key(table, &p.row);
            let unchanged = point(&key)?.is_some_and(|row| {
                table
                    .schema
                    .keys()
                    .all(|name| same_scalar(cell(&row, name), cell(&p.row, name)))
            });
            let edits = if unchanged {
                Vec::new()
            } else {
                vec![Edit {
                    key: row_key(table, &p.row),
                    value: EditValue::Upsert(&p.row),
                }]
            };
            (MutationResult::Null, edits)
        }
        Operation::Update(p) => {
            let old = point(&p.key)?;
            let changed = old.as_ref().is_some_and(|row| {
                p.values
                    .iter()
                    .any(|(name, value)| !same_scalar(cell(row, name), value))
            });
            let edits = if changed {
                vec![Edit {
                    key: key_ref(&p.key),
                    value: EditValue::Update(&p.values),
                }]
            } else {
                Vec::new()
            };
            (MutationResult::Found(old.is_some()), edits)
        }
        Operation::Delete(p) => {
            let found = point(&p.key)?.is_some();
            let edits = if found {
                vec![Edit {
                    key: key_ref(&p.key),
                    value: EditValue::Delete,
                }]
            } else {
                Vec::new()
            };
            (MutationResult::Found(found), edits)
        }
        _ => unreachable!("row mutation"),
    };
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
fn rewrite_bounded<P>(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    operation: &Operation,
    target: PartitionSize,
    reader: u64,
    writer: u64,
    metadata: u64,
    begin: impl FnOnce(MutationResult, bool) -> Result<P, ProtocolError>,
    mut emit: impl FnMut(&mut P, EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<P, ProtocolError> {
    let (result, edits) = edits(table, operation, |key| {
        with_task_limit(reader, || {
            snapshot::read_partition_key(table, bytes.clone(), file, key)
        })
        .map(|(_, _, row)| row)
    })?;
    let mut output = begin(result, !edits.is_empty())?;
    if edits.is_empty() {
        return Ok(output);
    }
    let mut edits = edits.into_iter().peekable();
    let mut buffer = Buffer::new(table, file, target, metadata, |part| {
        emit(&mut output, part)
    });
    let columns = || table.schema.iter().enumerate();
    let key_index = table
        .schema
        .keys()
        .position(|name| name == &table.key)
        .expect("validated primary key");
    with_task_limit(reader, || {
        snapshot::scan_partition_batches(table, bytes, file, 0..table.schema.len(), |batch| {
            let keys = batch.column(key_index);
            for index in 0..batch.num_rows() {
                let key = match table.key_type() {
                    KeyType::Int64 => RowKey::Int64(
                        keys.as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("validated int64 key")
                            .value(index),
                    ),
                    KeyType::Utf8 => RowKey::Utf8(
                        keys.as_any()
                            .downcast_ref::<StringArray>()
                            .expect("validated utf8 key")
                            .value(index),
                    ),
                };
                while edits.peek().is_some_and(|edit| edit.key < key) {
                    let edit = edits.next().expect("pending edit");
                    let next = edit.inserted()?;
                    buffer.push(
                        row_key(table, next),
                        snapshot::row_payload(next),
                        writer,
                        || Ok(next.clone()),
                    )?;
                }
                let row = BatchRow { batch, index };
                let replacement = edits.next_if(|edit| edit.key == key).map(|edit| edit.value);
                match replacement {
                    Some(EditValue::Insert(_)) => return Err(duplicate()),
                    Some(EditValue::Delete) => {}
                    Some(EditValue::Upsert(next)) => {
                        buffer.push(key, snapshot::row_payload(next), writer, || {
                            Ok(next.clone())
                        })?;
                    }
                    Some(EditValue::Update(values)) => {
                        let payload = row.payload(columns()) + snapshot::row_payload(values);
                        buffer.push(key, payload, writer, || {
                            let mut row = row.materialize(columns())?;
                            row.extend(values.clone());
                            Ok(row)
                        })?;
                    }
                    None => {
                        buffer.push(key, row.payload(columns()), writer, || {
                            row.materialize(columns())
                        })?;
                    }
                }
            }
            Ok(())
        })
    })?;
    for edit in edits {
        let row = edit.inserted()?;
        buffer.push(
            row_key(table, row),
            snapshot::row_payload(row),
            writer + reader,
            || Ok(row.clone()),
        )?;
    }
    buffer.flush(file.range.upper.clone(), writer + reader)?;
    Ok(output)
}

impl<'a> Edit<'a> {
    fn inserted(self) -> Result<&'a Row, ProtocolError> {
        match self.value {
            EditValue::Insert(row) | EditValue::Upsert(row) => Ok(row),
            _ => Err(error(
                ErrorCode::StorageUnavailable,
                "validated mutation key disappeared",
            )),
        }
    }
}

fn duplicate() -> ProtocolError {
    error(ErrorCode::Conflict, "primary key already exists")
}

struct Buffer<'a, F> {
    table: &'a TableDescriptor,
    target: PartitionSize,
    lower: Option<Key>,
    rows: Vec<Row>,
    payload: usize,
    metadata: u64,
    metadata_limit: u64,
    emit: F,
}

impl<'a, F: FnMut(EncodedPartition) -> Result<(), ProtocolError>> Buffer<'a, F> {
    fn new(
        table: &'a TableDescriptor,
        file: &PartitionFile,
        target: PartitionSize,
        metadata_limit: u64,
        emit: F,
    ) -> Self {
        Self {
            table,
            target,
            metadata_limit,
            emit,
            lower: file.range.lower.clone(),
            rows: Vec::new(),
            payload: 0,
            metadata: 0,
        }
    }

    fn push(
        &mut self,
        key: RowKey<'_>,
        payload: usize,
        budget: u64,
        materialize: impl FnOnce() -> Result<Row, ProtocolError>,
    ) -> Result<(), ProtocolError> {
        let combined =
            snapshot::memory_shape(self.table, self.rows.len() + 1, self.payload + payload, 0)?;
        if !self.rows.is_empty() && combined > (budget / 8).min(SEGMENT_BYTES) {
            let upper = Some(match key {
                RowKey::Int64(key) => Key::Int64(key),
                RowKey::Utf8(key) => Key::Utf8(key.to_owned()),
            });
            self.flush(upper, budget)?;
        }
        with_task_limit(budget, || {
            snapshot::check_memory_shape(self.table, self.rows.len() + 1, self.payload + payload, 0)
        })?;
        let row = materialize()?;
        self.payload += snapshot::row_payload(&row);
        self.rows.push(row);
        Ok(())
    }

    fn flush(&mut self, upper: Option<Key>, budget: u64) -> Result<(), ProtocolError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.rows);
        let payload = std::mem::take(&mut self.payload);
        let retained = snapshot::memory_shape(self.table, rows.len(), payload, 0)?;
        let range = KeyRange {
            lower: std::mem::replace(&mut self.lower, upper.clone()),
            upper,
        };
        with_task_limit(budget, || {
            snapshot::encode_partition_range_each(self.table, rows, range, self.target, |part| {
                self.metadata += staged_part_memory(&part.range);
                if self.metadata > self.metadata_limit {
                    return Err(limit());
                }
                // During delivery the writer is gone, while the segment
                // remains live until the codec finishes emitting its splits.
                with_task_limit(budget.checked_sub(retained).ok_or_else(limit)?, || {
                    check_task_memory(4 * part.bytes.len() as u64)?;
                    (self.emit)(part)
                })
            })
        })
    }
}
