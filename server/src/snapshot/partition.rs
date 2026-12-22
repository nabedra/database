//! Pure CPU partition encoding. The caller assigns storage identities later.
use super::{
    batch_payload, budget, check_envelope, duplicate_key, encode_into, error, footer, key_ref,
    limit, range_contains, row_base, row_values_bytes,
};
use crate::{
    columns,
    partition_size::{MAX_ENCODED_PARTITION_BYTES, PartitionSize},
    protocol::{self, ErrorCode, Key, ProtocolError, Row, RowMode, Scalar, TableDescriptor},
    storage::KeyRange,
};
use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use std::{
    io::{self, Write},
    sync::Arc,
};

/// A complete, closed Parquet file with logical metadata and no storage identity.
#[derive(Debug)]
pub struct EncodedPartition {
    pub range: KeyRange,
    pub row_count: u64,
    /// Uses the same scalar accounting as `snapshot::validate_rows`.
    pub payload_bytes: u64,
    pub bytes: Vec<u8>,
}

fn key(table: &TableDescriptor, row: &Row) -> Key {
    match &row[&table.key] {
        Scalar::Int64(n) => Key::Int64(*n),
        Scalar::Utf8(s) => Key::Utf8(s.clone()),
        _ => unreachable!("validated primary key"),
    }
}

/// Collect closed shards for a key range. The worker budget includes collected
/// outputs while new shards are encoded.
pub fn encode_partition_range(
    table: &TableDescriptor,
    rows: Vec<Row>,
    range: KeyRange,
    target: PartitionSize,
) -> Result<Vec<EncodedPartition>, ProtocolError> {
    let mut files = Vec::new();
    encode_range(table, rows, range, target, true, |part| {
        files.push(part);
        Ok(())
    })?;
    Ok(files)
}

/// Emit one closed file at a time. The consumer owns each emitted file and
/// accounts for any files it keeps resident.
pub(crate) fn encode_partition_range_each(
    table: &TableDescriptor,
    rows: Vec<Row>,
    range: KeyRange,
    target: PartitionSize,
    emit: impl FnMut(EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<(), ProtocolError> {
    encode_range(table, rows, range, target, false, emit)
}

/// The same for a batch in the table's order whose rows are sorted by a key they don't share.
pub(crate) fn encode_batch_range_each(
    table: &TableDescriptor,
    batch: RecordBatch,
    range: KeyRange,
    target: PartitionSize,
    emit: impl FnMut(EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<(), ProtocolError> {
    table.validate()?;
    range
        .validate(table.key_type())
        .map_err(|_| invalid_range())?;
    encode_batch(table, batch, range, target, false, emit)
}

fn invalid_range() -> ProtocolError {
    error(ErrorCode::ValidationError, "invalid partition key range")
}

fn encode_batch(
    table: &TableDescriptor,
    batch: RecordBatch,
    range: KeyRange,
    target: PartitionSize,
    retain: bool,
    emit: impl FnMut(EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<(), ProtocolError> {
    let rows = BatchRows { table, batch };
    let count = rows.len();
    if count == 0 {
        return Ok(());
    }
    // Reject unsplittable rows before emitting anything from this range.
    if rows.decoded(0, count).and_then(|all| all.bytes()).is_err() {
        for index in 0..count {
            rows.decoded(index, index + 1)?.bytes()?;
        }
    }
    let inside = |index| range.contains(&rows.key(index), table.key_type()) == Ok(true);
    if !inside(0) || !inside(count - 1) {
        return Err(invalid_range());
    }
    let payload = rows.payload(0, count)?;
    split(table, &rows, payload, range, target, retain, emit)
}

fn encode_range(
    table: &TableDescriptor,
    mut rows: Vec<Row>,
    range: KeyRange,
    target: PartitionSize,
    retain: bool,
    emit: impl FnMut(EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<(), ProtocolError> {
    table.validate()?;
    let base = row_base(table.schema.keys().map(String::as_str));
    let mut payload = base.checked_mul(rows.len()).ok_or_else(limit)?;
    range
        .validate(table.key_type())
        .map_err(|_| invalid_range())?;
    // The estimates for rows know the four types that rows were made for.
    let plain = table.schema.values().all(|ty| ty.legacy_name().is_some());
    for row in &rows {
        protocol::validate_row(row, table, RowMode::Complete)?;
        payload = row_values_bytes(table, payload, row)?;
        // Reject unsplittable rows before emitting anything from this range.
        if plain {
            budget::for_write(table, std::slice::from_ref(row))?.bytes()?;
        }
        if !range_contains(&range, key_ref(table, row)) {
            return Err(invalid_range());
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    rows.sort_unstable_by(|a, b| key_ref(table, a).cmp(&key_ref(table, b)));
    if rows
        .windows(2)
        .any(|pair| key_ref(table, &pair[0]) == key_ref(table, &pair[1]))
    {
        return Err(duplicate_key());
    }
    if plain {
        return split(
            table,
            &MapRows { table, base, rows },
            payload,
            range,
            target,
            retain,
            emit,
        );
    }
    crate::scheduling::check_task_memory(super::memory_shape(table, rows.len(), payload, 0)?)?;
    let batch = columns::rows_batch(table, Arc::new(columns::table_schema(table)), &rows)?;
    drop(rows);
    encode_batch(table, batch, range, target, retain, emit)
}

/// Sorted rows that go to as many files as their sizes ask for.
trait SortedRows {
    fn len(&self) -> usize;
    fn key(&self, index: usize) -> Key;
    fn payload(&self, start: usize, end: usize) -> Result<usize, ProtocolError>;
    /// What `count` of them take in memory as they are held here.
    fn memory(&self, count: usize, payload: usize) -> Result<u64, ProtocolError>;
    fn decoded(&self, start: usize, end: usize) -> Result<budget::Decoded, ProtocolError>;
    fn batch(&self, start: usize, end: usize) -> Result<RecordBatch, ProtocolError>;
}

struct MapRows<'a> {
    table: &'a TableDescriptor,
    base: usize,
    rows: Vec<Row>,
}
impl SortedRows for MapRows<'_> {
    fn len(&self) -> usize {
        self.rows.len()
    }
    fn key(&self, index: usize) -> Key {
        key(self.table, &self.rows[index])
    }
    fn payload(&self, start: usize, end: usize) -> Result<usize, ProtocolError> {
        let initial = self.base.checked_mul(end - start).ok_or_else(limit)?;
        self.rows[start..end]
            .iter()
            .try_fold(initial, |sum, row| row_values_bytes(self.table, sum, row))
    }
    fn memory(&self, count: usize, payload: usize) -> Result<u64, ProtocolError> {
        super::memory_shape(self.table, count, payload, 0)
    }
    fn decoded(&self, start: usize, end: usize) -> Result<budget::Decoded, ProtocolError> {
        budget::for_write(self.table, &self.rows[start..end])
    }
    fn batch(&self, start: usize, end: usize) -> Result<RecordBatch, ProtocolError> {
        let schema = Arc::new(columns::table_schema(self.table));
        columns::rows_batch(self.table, schema, &self.rows[start..end])
    }
}

struct BatchRows<'a> {
    table: &'a TableDescriptor,
    batch: RecordBatch,
}
impl SortedRows for BatchRows<'_> {
    fn len(&self) -> usize {
        self.batch.num_rows()
    }
    fn key(&self, index: usize) -> Key {
        batch_key(self.table, &self.batch, index)
    }
    fn payload(&self, start: usize, end: usize) -> Result<usize, ProtocolError> {
        batch_payload(self.table, &self.batch, start, end)
    }
    fn memory(&self, count: usize, payload: usize) -> Result<u64, ProtocolError> {
        Ok(super::batch_memory(self.table, count, payload))
    }
    fn decoded(&self, start: usize, end: usize) -> Result<budget::Decoded, ProtocolError> {
        budget::for_batch(self.table, &self.batch, start, end)
    }
    fn batch(&self, start: usize, end: usize) -> Result<RecordBatch, ProtocolError> {
        Ok(self.batch.slice(start, end - start))
    }
}

/// The key of a row of a batch in the table's order.
pub(crate) fn batch_key(table: &TableDescriptor, batch: &RecordBatch, index: usize) -> Key {
    let keys = batch.column(table.schema.position(&table.key).expect("a checked table"));
    match keys.as_any().downcast_ref::<Int64Array>() {
        Some(keys) => Key::Int64(keys.value(index)),
        None => Key::Utf8(
            keys.as_any()
                .downcast_ref::<StringArray>()
                .expect("a text or int key")
                .value(index)
                .to_owned(),
        ),
    }
}

fn split(
    table: &TableDescriptor,
    rows: &impl SortedRows,
    payload: usize,
    range: KeyRange,
    target: PartitionSize,
    retain: bool,
    mut emit: impl FnMut(EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<(), ProtocolError> {
    let working = rows.memory(rows.len(), payload)?;
    crate::scheduling::check_task_memory(working)?;
    let memory_target =
        crate::scheduling::task_memory_limit().map_or(u64::MAX, |budget| budget / 8 * 3);
    let mut retained_encoded = 0u64;
    let mut pending = vec![(0, rows.len(), range)];
    while let Some((start, end, range)) = pending.pop() {
        let count = end - start;
        let simultaneous = retained_encoded
            .checked_mul(4)
            .and_then(|bytes| bytes.checked_add(working))
            .ok_or_else(limit)?;
        let attempt = rows.decoded(start, end).and_then(|decoded| {
            let decoded = decoded.bytes()? as u64;
            let payload = rows.payload(start, end)?;
            let encoded_target = if count == 1 {
                MAX_ENCODED_PARTITION_BYTES
            } else {
                let row_shape = rows.memory(count, payload)?;
                let available = memory_target.saturating_sub(row_shape.max(decoded)) / 4;
                target
                    .bytes()
                    .min(usize::try_from(available).unwrap_or(usize::MAX))
            };
            let working_bytes = simultaneous.checked_add(decoded).ok_or_else(limit)?;
            if encoded_target == 0 {
                return Err(limit());
            }
            let batch = rows.batch(start, end)?;
            let bytes = encode_bounded(table, &batch, working_bytes, encoded_target)?;
            Ok((bytes, payload))
        });
        if count > 1 && matches!(&attempt, Err(e) if e.code == ErrorCode::LimitExceeded) {
            let middle = start + count / 2;
            let boundary = rows.key(middle);
            pending.push((
                middle,
                end,
                KeyRange {
                    lower: Some(boundary.clone()),
                    upper: range.upper,
                },
            ));
            pending.push((
                start,
                middle,
                KeyRange {
                    lower: range.lower,
                    upper: Some(boundary),
                },
            ));
        } else {
            let (bytes, payload) = attempt?;
            if retain {
                retained_encoded = retained_encoded
                    .checked_add(bytes.len() as u64)
                    .ok_or_else(limit)?;
            }
            emit(EncodedPartition {
                range,
                row_count: count as u64,
                payload_bytes: payload as u64,
                bytes,
            })?;
        }
    }
    Ok(())
}

pub(super) fn encode_bounded(
    table: &TableDescriptor,
    batch: &RecordBatch,
    working_bytes: u64,
    max_bytes: usize,
) -> Result<Vec<u8>, ProtocolError> {
    if max_bytes == 0 {
        return Err(limit());
    }
    crate::scheduling::check_task_memory(working_bytes)?;
    let mut sink = BoundedSink {
        bytes: Vec::new(),
        exceeded: false,
        working_bytes,
        max_bytes,
    };
    let result = encode_into(table, batch, &mut sink);
    if sink.exceeded {
        return Err(limit());
    }
    result?;
    // Use the reader's raw footer guard before allowing publication.
    let footer_bytes = check_envelope(&sink.bytes)?;
    let shape = footer::validate(footer_bytes, super::leaves(table))?;
    if budget::metadata(footer_bytes.len(), shape.columns, shape.groups)?
        > budget::writer_metadata(table, batch.num_rows() != 0)?
    {
        return Err(limit());
    }
    Ok(sink.bytes)
}

struct BoundedSink {
    bytes: Vec<u8>,
    exceeded: bool,
    working_bytes: u64,
    max_bytes: usize,
}
impl Write for BoundedSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let remaining = self.max_bytes - self.bytes.len();
        if bytes.len() > remaining {
            self.exceeded = true;
            return Err(io::Error::other("partition byte limit exceeded"));
        }
        let charged = (self.bytes.len() as u64)
            .checked_add(bytes.len() as u64)
            .and_then(|encoded| encoded.checked_mul(4))
            .and_then(|encoded| encoded.checked_add(self.working_bytes));
        if charged.is_none_or(|charged| crate::scheduling::check_task_memory(charged).is_err()) {
            self.exceeded = true;
            return Err(io::Error::other("partition working memory limit exceeded"));
        }
        // Exact growth prevents Vec's geometric reservation from exceeding the
        // file cap. This bounds the output sink, not Arrow's working memory.
        self.bytes
            .try_reserve_exact(bytes.len())
            .map_err(io::Error::other)?;
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
