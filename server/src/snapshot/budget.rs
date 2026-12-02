//! Conservative capacity charges for simultaneous decoded allocations.
use super::{MAX_DECODED_PARTITION_BYTES, ProtocolError, Row, Scalar, TableDescriptor, limit};

const ROW_BYTES: usize = 256;
const CELL_BYTES: usize = 768;
const STRING_COPIES: usize = 8;
const BATCH_READER_CELL_BYTES: usize = 512;
const BATCH_STRING_COPIES: usize = 6;
const FIXED_BYTES: usize = 16 * 1024;

/// Row and cell charges cover the output Vec, sparsely populated BTree nodes,
/// copied names, uniqueness keys, Arrow validity, offsets and fixed-width
/// buffers, and simultaneous decoder and writer staging. UTF-8 bytes get a
/// separate charge for materialized strings, Arrow growth (including the old
/// allocation during reallocation), and Parquet writer/page scratch.
#[derive(Clone, Copy)]
pub(super) struct Decoded {
    bytes: usize,
    string_bytes: usize,
}

impl Decoded {
    pub(super) fn new(resident: usize, rows: usize, columns: usize) -> Result<Self, ProtocolError> {
        let per_row = columns
            .checked_mul(CELL_BYTES)
            .and_then(|cells| cells.checked_add(ROW_BYTES))
            .ok_or_else(limit)?;
        let bytes = rows
            .checked_mul(per_row)
            .and_then(|data| data.checked_add(resident))
            .ok_or_else(limit)?;
        Ok(Self {
            bytes,
            string_bytes: 0,
        })
    }

    pub(super) fn add_strings(&mut self, bytes: usize) -> Result<(), ProtocolError> {
        self.add_repeated(bytes, STRING_COPIES)?;
        self.string_bytes += bytes;
        Ok(())
    }

    /// Keep a shard-wide allowance for Parquet reader state and Arrow buffers.
    /// Bounded reads release the allowance for retained physical output and
    /// writer staging. Six copies still cover string buffer growth and the
    /// transient owned strings used for key validation and single-row reads.
    pub(super) fn for_batches(mut self, physical_rows: usize, physical_columns: usize) -> Self {
        self.bytes -= physical_rows * physical_columns * (CELL_BYTES - BATCH_READER_CELL_BYTES)
            + self.string_bytes * (STRING_COPIES - BATCH_STRING_COPIES);
        self
    }

    pub(super) fn add_batch(&mut self, rows: usize, columns: usize) -> Result<(), ProtocolError> {
        // Also allow for the projected schema when no rows are requested.
        self.add_cells(rows.max(1), columns)?;
        self.add_repeated(rows, ROW_BYTES)
    }

    fn add_repeated(&mut self, bytes: usize, copies: usize) -> Result<(), ProtocolError> {
        self.bytes = bytes
            .checked_mul(copies)
            .and_then(|n| self.bytes.checked_add(n))
            .ok_or_else(limit)?;
        self.bytes()?;
        Ok(())
    }

    pub(super) fn add_cells(&mut self, rows: usize, columns: usize) -> Result<(), ProtocolError> {
        self.add_repeated(rows.checked_mul(columns).ok_or_else(limit)?, CELL_BYTES)
    }

    pub(super) fn bytes(self) -> Result<usize, ProtocolError> {
        if self.bytes > MAX_DECODED_PARTITION_BYTES {
            return Err(limit());
        }
        Ok(self.bytes)
    }
}

/// Bound decoded metadata before asking Parquet to interpret compact Thrift.
/// Cover repeated column descriptors, the group vectors and their metadata,
/// copied footer strings, and the Arrow schema conversion.
pub(super) fn metadata(
    footer: usize,
    columns: usize,
    groups: usize,
) -> Result<usize, ProtocolError> {
    footer
        .checked_mul(32)
        .and_then(|n| n.checked_add(FIXED_BYTES))
        .and_then(|n| n.checked_add(columns.checked_mul(4096)?))
        .and_then(|n| n.checked_add(groups.checked_mul(256 + columns.checked_mul(1024)?)?))
        .ok_or_else(limit)
}

pub(super) fn writer_metadata(columns: usize, has_rows: bool) -> Result<usize, ProtocolError> {
    // The writer omits statistics, dictionaries and Arrow schema metadata.
    // Allow for both copies of a maximum-length physical field name.
    metadata(512 + 384 * columns, columns, usize::from(has_rows))
}

pub(super) fn for_write(table: &TableDescriptor, rows: &[Row]) -> Result<Decoded, ProtocolError> {
    let columns = table.schema.len();
    let resident = writer_metadata(columns, !rows.is_empty())?;
    let mut decoded = Decoded::new(resident, rows.len(), columns)?;
    decoded.bytes()?;
    for row in rows {
        for (name, value) in row {
            decoded.add_repeated(name.capacity() - name.len(), 1)?;
            if let Scalar::Utf8(value) = value {
                decoded.add_repeated(value.capacity() - value.len(), 1)?;
                decoded.add_strings(value.len())?;
            }
        }
    }
    Ok(decoded)
}
