//! Synchronous Parquet shard codec. Run on a blocking worker.
use std::{collections::BTreeSet, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Field, Schema};
use bytes::Bytes;
use parquet::{
    arrow::{ArrowWriter, arrow_writer::ArrowWriterOptions},
    basic::{Compression, Encoding},
    file::properties::{EnabledStatistics, WriterProperties, WriterVersion},
};

use crate::{
    columns,
    partition_size::{MAX_DECODED_PARTITION_BYTES, MAX_ENCODED_PARTITION_BYTES},
    protocol::{
        self, ColumnType, ErrorCode, Key, Outcome, ProtocolError, Row, RowMode, Scalar,
        TableDescriptor,
    },
    storage::{KeyRange, PartitionFile},
};

mod budget;
mod footer;
mod large;
mod partition;
mod read;
pub(crate) mod stream;
mod sums;

pub(crate) use large::{
    FileWriter, check_large, compare_keys, equal_neighbors, first_from, is_large,
};
pub use partition::{EncodedPartition, encode_partition_range};
pub(crate) use partition::{batch_key, encode_batch_range_each, encode_partition_range_each};
pub(crate) use read::{ColumnFile, Ending, partition_batches};
pub(crate) use stream::{read_partition_key, scan_partition_batches};
pub(crate) use sums::BLOCK_BYTES;

/// Storage and transport callers cap the closed object before collecting it.
pub const MAX_ENCODED_SNAPSHOT_BYTES: usize = MAX_ENCODED_PARTITION_BYTES;
const MAX_FOOTER_BYTES: usize = 1024 * 1024;

fn error(code: ErrorCode, message: &str) -> ProtocolError {
    ProtocolError::new(code, message, Outcome::NotApplied)
}

fn stored() -> ProtocolError {
    error(ErrorCode::StorageUnavailable, "invalid stored snapshot")
}

fn limit() -> ProtocolError {
    error(ErrorCode::LimitExceeded, "snapshot limit exceeded")
}

fn stored_validation(e: ProtocolError) -> ProtocolError {
    if e.code == ErrorCode::LimitExceeded {
        e
    } else {
        stored()
    }
}

fn value_bytes(value: &Scalar) -> usize {
    match value {
        Scalar::Null => 0,
        Scalar::Utf8(s) | Scalar::Nested(s) => s.len(),
        Scalar::Int64(_) | Scalar::Float64(_) => 8,
        Scalar::Bool(_) => 1,
    }
}

/// Logical payload estimate for in-flight rows, whose values are the text of the wire. A file counts
/// the bytes of its values instead, and its whole schema, so an omitted field costs the same as NULL.
pub(crate) fn row_payload(row: &Row) -> usize {
    8 + row
        .iter()
        .map(|(name, value)| 8 + name.len() + value_bytes(value))
        .sum::<usize>()
}

fn row_base<'a>(names: impl Iterator<Item = &'a str>) -> usize {
    8 + names.map(|name| 8 + name.len()).sum::<usize>()
}

fn row_values_bytes(
    table: &TableDescriptor,
    mut sum: usize,
    row: &Row,
) -> Result<usize, ProtocolError> {
    for (name, value) in row {
        let bytes = columns::scalar_bytes(&table.schema[name], value);
        sum = sum.checked_add(bytes).ok_or_else(limit)?;
    }
    Ok(sum)
}

/// The same for rows `start..end` of a batch in the table's order.
pub(crate) fn batch_payload(
    table: &TableDescriptor,
    batch: &RecordBatch,
    start: usize,
    end: usize,
) -> Result<usize, ProtocolError> {
    let base = row_base(table.schema.keys().map(String::as_str));
    batch
        .columns()
        .iter()
        .map(|array| columns::value_bytes(array, start, end))
        .try_fold(
            base.checked_mul(end - start).ok_or_else(limit)?,
            |sum, bytes| sum.checked_add(bytes).ok_or_else(limit),
        )
}

pub(crate) fn leaves(table: &TableDescriptor) -> usize {
    table.schema.values().map(ColumnType::leaves).sum()
}

fn key_ref<'a>(table: &TableDescriptor, row: &'a Row) -> (Option<&'a str>, i64) {
    match &row[&table.key] {
        Scalar::Utf8(s) => (Some(s), 0),
        Scalar::Int64(i) => (None, *i),
        _ => unreachable!("validated primary key"),
    }
}

fn range_contains(range: &KeyRange, key: (Option<&str>, i64)) -> bool {
    fn bound(key: &Key) -> (Option<&str>, i64) {
        match key {
            Key::Int64(n) => (None, *n),
            Key::Utf8(s) => (Some(s), 0),
        }
    }

    range.lower.as_ref().is_none_or(|lower| key >= bound(lower))
        && range.upper.as_ref().is_none_or(|upper| key < bound(upper))
}

fn duplicate_key() -> ProtocolError {
    error(ErrorCode::Conflict, "duplicate primary key")
}

/// Validate row shape and key uniqueness for an operation's input, and return
/// canonical logical payload bytes. Request and transport limits belong to callers.
pub fn validate_rows(table: &TableDescriptor, rows: &[Row]) -> Result<usize, ProtocolError> {
    table.validate()?;
    check_rows_memory(table, rows, 0)?;
    let base = row_base(table.schema.keys().map(String::as_str));
    let mut keys = BTreeSet::new();
    let mut payload = base.checked_mul(rows.len()).ok_or_else(limit)?;
    for row in rows {
        protocol::validate_row(row, table, RowMode::Complete)?;
        if !keys.insert(key_ref(table, row)) {
            return Err(duplicate_key());
        }
        payload = row_values_bytes(table, payload, row)?;
    }
    Ok(payload)
}

/// Worker estimate for retained rows and transport buffers in the caller's job.
pub(crate) fn memory_shape(
    table: &TableDescriptor,
    count: usize,
    payload: usize,
    encoded: usize,
) -> Result<u64, ProtocolError> {
    let columns = leaves(table);
    let cells = count.checked_mul(columns).ok_or_else(limit)?;
    let (metadata, copies) = if encoded == 0 {
        (0, 4)
    } else {
        (budget::writer_metadata(table, count != 0)?, 8)
    };
    let bytes = cells
        .checked_mul(768)
        .and_then(|n| n.checked_add(metadata))
        .and_then(|n| count.checked_mul(256).and_then(|v| n.checked_add(v)))
        .and_then(|n| payload.checked_mul(copies).and_then(|v| n.checked_add(v)))
        .and_then(|n| encoded.checked_mul(4).and_then(|v| n.checked_add(v)))
        .ok_or_else(limit)?;
    Ok(bytes as u64)
}

/// The same for rows of a batch: their values with offsets and validity, as they came and in the order
/// they are written.
pub(crate) fn batch_memory(table: &TableDescriptor, count: usize, payload: usize) -> u64 {
    2 * (payload as u64 + 16 * count as u64 * leaves(table) as u64)
}

pub(crate) fn check_memory_shape(
    table: &TableDescriptor,
    count: usize,
    payload: usize,
    encoded: usize,
) -> Result<(), ProtocolError> {
    crate::scheduling::check_task_memory(memory_shape(table, count, payload, encoded)?)
}

pub(crate) fn check_rows_memory(
    table: &TableDescriptor,
    rows: &[Row],
    encoded: usize,
) -> Result<(), ProtocolError> {
    let payload = rows.iter().try_fold(0usize, |sum, row| {
        sum.checked_add(row_payload(row)).ok_or_else(limit)
    })?;
    check_memory_shape(table, rows.len(), payload, encoded)
}

fn logical_field(table: &TableDescriptor, name: &str, ty: &ColumnType) -> Field {
    Field::new(name, columns::data_type(ty), table.is_nullable(name))
}

/// The prefix is outside the logical identifier grammar. Keep the write-time
/// name for diagnostics and physical payload accounting. Bind solely by ID.
fn physical_name(table: &TableDescriptor, name: &str) -> String {
    table
        .column_ids
        .get(name)
        .map_or_else(|| name.to_owned(), |id| physical_name_for_id(*id, name))
}

fn physical_name_for_id(id: protocol::ColumnId, name: &str) -> String {
    format!("#{id}:{name}")
}

/// Encode one shard. Range input that might require splitting goes through
/// `encode_partition_range_each`.
pub fn encode(table: &TableDescriptor, rows: &[Row]) -> Result<Vec<u8>, ProtocolError> {
    table.validate()?;
    let decoded = budget::for_write(table, rows)?.bytes()?;
    validate_rows(table, rows)?;
    let batch = columns::rows_batch(table, Arc::new(columns::table_schema(table)), rows)?;
    partition::encode_bounded(table, &batch, decoded as u64, MAX_ENCODED_SNAPSHOT_BYTES)
}

fn encode_into<W: std::io::Write + Send>(
    table: &TableDescriptor,
    batch: &RecordBatch,
    sink: W,
) -> Result<(), ProtocolError> {
    let schema = Arc::new(Schema::new(
        table
            .schema
            .iter()
            .map(|(name, ty)| logical_field(table, name, ty).with_name(physical_name(table, name)))
            .collect::<Vec<_>>(),
    ));
    let batch =
        RecordBatch::try_new(schema.clone(), batch.columns().to_vec()).map_err(|_| stored())?;
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(false)
        .set_encoding(Encoding::PLAIN)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(true)
        .set_max_row_group_row_count(None)
        .set_max_row_group_bytes(None)
        .build();
    let options = ArrowWriterOptions::new()
        .with_properties(props)
        .with_skip_arrow_metadata(true);
    let mut writer =
        ArrowWriter::try_new_with_options(sink, schema, options).map_err(|_| stored())?;
    writer.write(&batch).map_err(|_| stored())?;
    writer.close().map_err(|_| stored())?;
    Ok(())
}

pub fn decode(
    table: &TableDescriptor,
    bytes: Bytes,
    expected_rows: Option<u64>,
) -> Result<Vec<Row>, ProtocolError> {
    read::decode(table, bytes, expected_rows, None)
}

/// Verify the stored physical payload and key range under the captured schema.
/// The returned rows expose live logical names and explicit NULLs.
pub fn decode_partition(
    table: &TableDescriptor,
    bytes: Bytes,
    part: &PartitionFile,
) -> Result<Vec<Row>, ProtocolError> {
    read::decode(table, bytes, Some(part.row_count), Some(part))
}

fn check_envelope(bytes: &[u8]) -> Result<&[u8], ProtocolError> {
    if bytes.len() > MAX_ENCODED_SNAPSHOT_BYTES {
        return Err(limit());
    }
    if bytes.len() < 12 || &bytes[..4] != b"PAR1" || &bytes[bytes.len() - 4..] != b"PAR1" {
        return Err(stored());
    }
    let footer =
        u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap()) as usize;
    if footer > MAX_FOOTER_BYTES {
        return Err(limit());
    }
    if footer > bytes.len() - 12 {
        return Err(stored());
    }
    Ok(&bytes[bytes.len() - 8 - footer..bytes.len() - 8])
}

pub(crate) fn scalar(arr: &ArrayRef, ty: &ColumnType, i: usize) -> Result<Scalar, ProtocolError> {
    columns::scalar(arr, ty, i).ok_or_else(stored)
}

#[cfg(test)]
mod tests;
