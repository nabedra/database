//! Bounded replacement of one captured partition.
use super::{MutationResult, RowKey, apply, cell, error, row_key, same_scalar, validate_row_mutation};
use crate::{
    engine::{partition, query::parquet::BatchRow},
    partition_size::{MAX_DECODED_PARTITION_BYTES, PartitionSize},
    protocol::{ErrorCode, Key, Operation, ProtocolError, Row, Scalar, TableDescriptor},
    scheduling::{check_task_memory, task_memory_limit, with_task_limit},
    snapshot::{self, EncodedPartition},
    storage::{KeyRange, PartitionFile},
};
use bytes::Bytes;

const IO_BYTES: u64 = 64 * 1024;
const PART_BYTES: u64 = 1024;

fn limit() -> ProtocolError {
    error(ErrorCode::LimitExceeded, "shard rewrite exceeds task memory")
}

pub(crate) fn staged_part_memory(range: &KeyRange) -> u64 {
    PART_BYTES
        + 4 * (key_bytes(range.lower.as_ref()) + key_bytes(range.upper.as_ref()))
}

fn key_bytes(key: Option<&Key>) -> u64 {
    match key {
        Some(Key::Utf8(key)) => key.len() as u64,
        _ => 0,
    }
}

fn input_memory(operation: &Operation) -> (u64, u64, u64) {
    let (rows, key) = match operation {
        Operation::Insert(p) | Operation::Upsert(p) => (std::slice::from_ref(&p.row), None),
        Operation::InsertMany(p) => (p.rows.as_slice(), None),
        Operation::Update(p) => (std::slice::from_ref(&p.values), Some(&p.key)),
        Operation::Delete(p) => (&[][..], Some(&p.key)),
        _ => unreachable!("row mutation"),
    };
    let payload = rows.iter().map(|row| snapshot::row_payload(row) as u64).sum::<u64>();
    let cells = rows.iter().map(|row| row.len() as u64).sum::<u64>();
    // The operation, job copies and sorted references may coexist.
    let bytes = 3 * (256 * rows.len() as u64 + 768 * cells + 4 * payload + key_bytes(key));
    (rows.len() as u64, payload, bytes)
}

struct Memory {
    reader: u64,
    writer: u64,
    metadata: u64,
    inputs: u64,
}

impl Memory {
    fn estimate(
        table: &TableDescriptor,
        file: &PartitionFile,
        operation: &Operation,
        target: PartitionSize,
    ) -> Result<Self, ProtocolError> {
        let (edits, edit_payload, inputs) = input_memory(operation);
        let rows = file.row_count.checked_add(edits).ok_or_else(limit)?;
        let payload = file.payload_bytes.checked_add(edit_payload).ok_or_else(limit)?;
        let working = snapshot::memory_shape(table, rows as usize, payload as usize, 0)?;
        let encoded = (file.byte_size + edit_payload).min(target.bytes() as u64);
        Ok(Self {
            reader: partition::read_memory(table, file)?,
            // Budget both the owned segment and writer scratch. The codec
            // checks actual encoded growth and can split the segment further.
            writer: (32 << 20) + 2 * working.min(MAX_DECODED_PARTITION_BYTES as u64) + 4 * encoded,
            metadata: PART_BYTES * rows + if matches!(table.schema[&table.key], crate::protocol::ColumnType::Utf8) {
                8 * payload
            } else {
                0
            } + staged_part_memory(&file.range),
            inputs: inputs + IO_BYTES,
        })
    }

    fn total(&self) -> u64 {
        self.reader + self.writer + self.metadata + self.inputs
    }
}

pub(in crate::engine) fn rewrite_memory(
    table: &TableDescriptor,
    file: &PartitionFile,
    operation: &Operation,
    target: PartitionSize,
) -> Result<u64, ProtocolError> {
    Ok(Memory::estimate(table, file, operation, target)?.total())
}

pub(in crate::engine) fn rewrite<P>(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    operation: &Operation,
    target: PartitionSize,
    begin: impl FnOnce(&MutationResult, bool) -> Result<P, ProtocolError>,
    mut emit: impl FnMut(&mut P, EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<P, ProtocolError> {
    let memory = Memory::estimate(table, file, operation, target)?;
    let task = task_memory_limit().unwrap_or_else(|| memory.total());
    let available = task.checked_sub(memory.inputs).ok_or_else(limit)?;
    let metadata = memory.metadata.min(available / 4);
    let available = available - metadata;
    let (reader, writer) = partition::split_read_memory(memory.reader, memory.writer, available);

    // Keep an ordinary shard rewrite on the existing path. Only a genuine
    // retained-decode limit switches to incremental replay of the same bytes.
    let retained = with_task_limit(reader, || snapshot::decode_partition(table, bytes.clone(), file));
    let (result, changed, rows) = match retained {
        Ok(rows) => {
            drop(bytes);
            // Ensure the retained fast path also fits the writer grant.
            let applied = with_task_limit(available, || apply(table, operation, rows))?;
            (applied.result, applied.changed, applied.rows)
        }
        Err(e) if e.code == ErrorCode::LimitExceeded => {
            return rewrite_bounded(table, file, bytes, operation, target, reader, writer,
                metadata, begin, emit);
        }
        Err(e) => return Err(e),
    };
    let mut output = begin(&result, changed)?;
    if changed {
        let mut buffer = Buffer::new(table, file, target, metadata, |part| emit(&mut output, part));
        buffer.payload = rows.iter().map(snapshot::row_payload).sum();
        buffer.rows = rows;
        buffer.flush(file.range.upper.clone(), available)?;
    }
    Ok(output)
}

enum EditValue<'a> {
    Insert(&'a Row),
    Upsert(&'a Row),
    Update(&'a Row),
    Delete,
}

struct Edit<'a> {
    key: RowKey<'a>,
    value: EditValue<'a>,
}

fn key_ref(key: &Key) -> RowKey<'_> {
    match key {
        Key::Int64(key) => RowKey::Int64(*key),
        Key::Utf8(key) => RowKey::Utf8(key),
    }
}

fn edits<'a>(
    table: &TableDescriptor,
    operation: &'a Operation,
    point: impl FnOnce(&Key) -> Result<Option<Row>, ProtocolError>,
) -> Result<(MutationResult, Vec<Edit<'a>>), ProtocolError> {
    validate_row_mutation(table, operation)?;
    let insert = |row: &'a Row| Edit { key: row_key(table, row), value: EditValue::Insert(row) };
    let result = match operation {
        Operation::Insert(p) => (MutationResult::Null, vec![insert(&p.row)]),
        Operation::InsertMany(p) => {
            let mut edits: Vec<_> = p.rows.iter().map(insert).collect();
            edits.sort_unstable_by(|a, b| a.key.cmp(&b.key));
            (MutationResult::Count(edits.len()), edits)
        }
        Operation::Upsert(p) => {
            let key = partition::row_key(table, &p.row);
            let unchanged = point(&key)?.is_some_and(|row| table.schema.keys()
                .all(|name| same_scalar(cell(&row, name), cell(&p.row, name))));
            let edits = if unchanged { Vec::new() } else {
                vec![Edit { key: row_key(table, &p.row), value: EditValue::Upsert(&p.row) }]
            };
            (MutationResult::Null, edits)
        }
        Operation::Update(p) => {
            let old = point(&p.key)?;
            let changed = old.as_ref().is_some_and(|row| p.values.iter()
                .any(|(name, value)| !same_scalar(cell(row, name), value)));
            let edits = if changed {
                vec![Edit { key: key_ref(&p.key), value: EditValue::Update(&p.values) }]
            } else {
                Vec::new()
            };
            (MutationResult::Found(old.is_some()), edits)
        }
        Operation::Delete(p) => {
            let found = point(&p.key)?.is_some();
            let edits = if found {
                vec![Edit { key: key_ref(&p.key), value: EditValue::Delete }]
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
    begin: impl FnOnce(&MutationResult, bool) -> Result<P, ProtocolError>,
    mut emit: impl FnMut(&mut P, EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<P, ProtocolError> {
    let (result, edits) = edits(table, operation, |key| {
        with_task_limit(reader, || snapshot::read_partition_key(table, bytes.clone(), file, key))
            .map(|(_, _, row)| row)
    })?;
    let mut output = begin(&result, !edits.is_empty())?;
    if edits.is_empty() {
        return Ok(output);
    }
    let mut edits = edits.into_iter().peekable();
    let mut buffer = Buffer::new(table, file, target, metadata, |part| emit(&mut output, part));
    let columns = || table.schema.iter().enumerate();
    with_task_limit(reader, || {
        snapshot::scan_partition_batches(table, bytes, file, 0..table.schema.len(), |batch| {
            for index in 0..batch.num_rows() {
                let current = BatchRow { batch, index };
                let payload = current.payload(columns());
                with_task_limit(writer, || snapshot::check_memory_shape(table, 1, payload, 0))?;
                let mut row = current.materialize(columns())?;
                while edits.peek().is_some_and(|edit| edit.key < row_key(table, &row)) {
                    let edit = edits.next().expect("pending edit");
                    let next = edit.inserted()?;
                    buffer.push(next.clone(), writer, snapshot::memory_shape(table, 1, payload, 0)?)?;
                }
                if edits.peek().is_some_and(|edit| edit.key == row_key(table, &row)) {
                    match edits.next().expect("matching edit").value {
                        EditValue::Insert(_) => return Err(duplicate()),
                        EditValue::Upsert(next) => row = next.clone(),
                        EditValue::Update(values) => row.extend(values.clone()),
                        EditValue::Delete => continue,
                    }
                }
                buffer.push(row, writer, 0)?;
            }
            Ok(())
        })
    })?;
    for edit in edits {
        buffer.push(edit.inserted()?.clone(), writer + reader, 0)?;
    }
    buffer.flush(file.range.upper.clone(), writer + reader)?;
    Ok(output)
}

impl<'a> Edit<'a> {
    fn inserted(self) -> Result<&'a Row, ProtocolError> {
        match self.value {
            EditValue::Insert(row) | EditValue::Upsert(row) => Ok(row),
            _ => Err(error(ErrorCode::StorageUnavailable, "validated mutation key disappeared")),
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
    fn new(table: &'a TableDescriptor, file: &PartitionFile, target: PartitionSize,
        metadata_limit: u64, emit: F) -> Self {
        Self {
            table, target, metadata_limit, emit, lower: file.range.lower.clone(),
            rows: Vec::new(), payload: 0, metadata: 0,
        }
    }

    fn push(&mut self, row: Row, budget: u64, other: u64) -> Result<(), ProtocolError> {
        let payload = snapshot::row_payload(&row);
        let next = snapshot::memory_shape(self.table, 1, payload, 0)?;
        let combined = snapshot::memory_shape(self.table, self.rows.len() + 1, self.payload + payload, 0)?;
        if !self.rows.is_empty() && combined > (budget / 8).min(16 << 20) {
            let upper = Some(partition::row_key(self.table, &row));
            self.flush(upper, budget.checked_sub(next + other).ok_or_else(limit)?)?;
        }
        with_task_limit(budget, || {
            snapshot::check_memory_shape(self.table, self.rows.len() + 1, self.payload + payload, 0)?;
            check_task_memory(other + snapshot::memory_shape(self.table, self.rows.len() + 1, self.payload + payload, 0)?)
        })?;
        self.payload += payload;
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
        let range = KeyRange { lower: std::mem::replace(&mut self.lower, upper.clone()), upper };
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
