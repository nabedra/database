//! Pure CPU partition encoding. The caller assigns storage identities later.
use super::{
    budget, check_envelope, duplicate_key, encode_into, error, footer, key_ref, limit,
    range_contains, row_base, row_values_bytes,
};
use crate::{
    partition_size::{MAX_ENCODED_PARTITION_BYTES, PartitionSize},
    protocol::{self, ErrorCode, Key, ProtocolError, Row, RowMode, Scalar, TableDescriptor},
    storage::KeyRange,
};
use std::io::{self, Write};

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

fn encode_range(
    table: &TableDescriptor,
    mut rows: Vec<Row>,
    range: KeyRange,
    target: PartitionSize,
    retain: bool,
    mut emit: impl FnMut(EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<(), ProtocolError> {
    table.validate()?;
    let base = row_base(table.schema.keys().map(String::as_str));
    let mut payload = base.checked_mul(rows.len()).ok_or_else(limit)?;
    let ty = table.schema[&table.key];
    let invalid_range = || error(ErrorCode::ValidationError, "invalid partition key range");
    range.validate(ty).map_err(|_| invalid_range())?;
    for row in &rows {
        protocol::validate_row(row, table, RowMode::Complete)?;
        payload = row_values_bytes(payload, row)?;
        // Reject unsplittable rows before emitting anything from this range.
        budget::for_write(table, std::slice::from_ref(row))?.bytes()?;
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

    let working = super::memory_shape(table, rows.len(), payload, 0)?;
    crate::scheduling::check_task_memory(working)?;
    let memory_target =
        crate::scheduling::task_memory_limit().map_or(u64::MAX, |budget| budget / 8 * 3);
    let mut retained_encoded = 0u64;
    let mut pending = vec![(0, rows.len(), range)];
    while let Some((start, end, range)) = pending.pop() {
        let slice = &rows[start..end];
        let simultaneous = retained_encoded
            .checked_mul(4)
            .and_then(|bytes| bytes.checked_add(working))
            .ok_or_else(limit)?;
        let attempt = budget::for_write(table, slice).and_then(|decoded| {
            let initial = base.checked_mul(slice.len()).ok_or_else(limit)?;
            let payload = slice.iter().try_fold(initial, row_values_bytes)?;
            let encoded_target = if slice.len() == 1 {
                MAX_ENCODED_PARTITION_BYTES
            } else {
                let row_shape = super::memory_shape(table, slice.len(), payload, 0)?;
                let available =
                    memory_target.saturating_sub(row_shape.max(decoded.bytes()? as u64)) / 4;
                target
                    .bytes()
                    .min(usize::try_from(available).unwrap_or(usize::MAX))
            };
            let working_bytes = simultaneous
                .checked_add(decoded.bytes()? as u64)
                .ok_or_else(limit)?;
            let bytes = encode_bounded(table, slice, working_bytes, encoded_target)?;
            Ok((bytes, payload))
        });
        if slice.len() > 1 && matches!(&attempt, Err(e) if e.code == ErrorCode::LimitExceeded) {
            let middle = start + slice.len() / 2;
            let boundary = key(table, &rows[middle]);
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
                row_count: slice.len() as u64,
                payload_bytes: payload as u64,
                bytes,
            })?;
        }
    }
    Ok(())
}

pub(super) fn encode_bounded(
    table: &TableDescriptor,
    rows: &[Row],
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
    let result = encode_into(table, rows, &mut sink);
    if sink.exceeded {
        return Err(limit());
    }
    result?;
    // Use the reader's raw footer guard before allowing publication.
    let footer_bytes = check_envelope(&sink.bytes)?;
    let shape = footer::validate(footer_bytes, table.schema.len())?;
    if budget::metadata(footer_bytes.len(), shape.columns, shape.groups)?
        > budget::writer_metadata(table.schema.len(), !rows.is_empty())?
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
