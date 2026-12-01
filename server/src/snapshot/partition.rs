//! Pure CPU partition encoding. The caller assigns storage identities later.
use super::{check_envelope, encode_into, error, footer, limit, row_payload, validate_rows};
use crate::{
    partition_size::{MAX_PARTITION_BYTES, PartitionSize},
    protocol::{ErrorCode, Key, ProtocolError, Row, Scalar, TableDescriptor},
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

/// Validate once, sort by typed key, then split oversized closed files at the
/// middle key. Bounds are inclusive below and exclusive above. A singleton may
/// exceed the soft target, but every file must fit the hard cap and footer guard.
/// This synchronous function does no I/O and can run wholly on a worker thread.
pub fn encode_partition_range(
    table: &TableDescriptor,
    rows: Vec<Row>,
    range: KeyRange,
    target: PartitionSize,
) -> Result<Vec<EncodedPartition>, ProtocolError> {
    let mut files = Vec::new();
    encode_partition_range_each(table, rows, range, target, |part| {
        files.push(part);
        Ok(())
    })?;
    Ok(files)
}

/// Emit one closed file at a time. A rejected emission stops all further encoding.
pub(crate) fn encode_partition_range_each(
    table: &TableDescriptor,
    mut rows: Vec<Row>,
    range: KeyRange,
    target: PartitionSize,
    mut emit: impl FnMut(EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<(), ProtocolError> {
    validate_rows(table, &rows)?;
    let ty = table.schema[&table.key];
    let invalid_range = || error(ErrorCode::ValidationError, "invalid partition key range");
    range.validate(ty).map_err(|_| invalid_range())?;
    for row in &rows {
        if !range
            .contains(&key(table, row), ty)
            .map_err(|_| invalid_range())?
        {
            return Err(invalid_range());
        }
    }
    rows.sort_unstable_by(|a, b| match (&a[&table.key], &b[&table.key]) {
        (Scalar::Int64(a), Scalar::Int64(b)) => a.cmp(b),
        (Scalar::Utf8(a), Scalar::Utf8(b)) => a.cmp(b),
        _ => unreachable!("validated primary key"),
    });
    if rows.is_empty() {
        return Ok(());
    }
    let mut pending = vec![(0, rows.len(), range)];
    let working = super::memory_shape(table, rows.len(), rows.iter().map(row_payload).sum(), 0)?;
    // Keep room for the next mutation's input and output buffers. Encoded
    // bytes alone do not reflect the cost of decoding a wide partition.
    let memory_target =
        crate::scheduling::task_memory_limit().map_or(u64::MAX, |budget| budget / 8 * 3);
    let mut retained_encoded = 0u64;
    while let Some((start, end, range)) = pending.pop() {
        let slice = &rows[start..end];
        let payload = slice.iter().map(row_payload).sum::<usize>();
        let encoded_target = if slice.len() == 1 {
            MAX_PARTITION_BYTES
        } else {
            let decoded = super::memory_shape(table, slice.len(), payload, 0)?;
            // The shape charges four times the encoded file length.
            let available = memory_target.saturating_sub(decoded) / 4;
            target
                .bytes()
                .min(usize::try_from(available).unwrap_or(usize::MAX))
        };
        let simultaneous = retained_encoded
            .checked_mul(4)
            .and_then(|bytes| bytes.checked_add(working))
            .ok_or_else(limit)?;
        let attempt = encode_bounded(table, slice, simultaneous, encoded_target);
        let split =
            slice.len() > 1 && matches!(&attempt, Err(e) if e.code == ErrorCode::LimitExceeded);
        if split {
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
            let bytes = attempt?;
            retained_encoded = retained_encoded
                .checked_add(bytes.len() as u64)
                .ok_or_else(limit)?;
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

fn encode_bounded(
    table: &TableDescriptor,
    rows: &[Row],
    working_bytes: u64,
    max_bytes: usize,
) -> Result<Vec<u8>, ProtocolError> {
    if max_bytes == 0 {
        return Err(limit());
    }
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
    // Use exactly the decoder's envelope and raw metadata preflight. Never
    // publish a file that its footer guard would reject.
    footer::validate(check_envelope(&sink.bytes)?, table.schema.len())?;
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
