//! Conservative capacity charges for simultaneous decoded allocations.
use super::{
    MAX_DECODED_PARTITION_BYTES, ProtocolError, Row, Scalar, TableDescriptor, leaves, limit,
    physical_name,
};
use crate::protocol::{ColumnType, Typed};
use arrow_array::{Array, ListArray, RecordBatch, StructArray};

const ROW_BYTES: usize = 256;
const CELL_BYTES: usize = 768;
const STRING_COPIES: usize = 8;
const BATCH_READER_CELL_BYTES: usize = 512;
const BATCH_STRING_COPIES: usize = 6;
const FIXED_BYTES: usize = 16 * 1024;
/// An item of a list in the decoder, the batch and the writer: levels, offsets and a wide value.
const ITEM_BYTES: usize = 96;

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

    /// Values of lists, on top of the one that every row is charged for in every column.
    pub(super) fn add_items(&mut self, items: usize) -> Result<(), ProtocolError> {
        self.add_repeated(items, ITEM_BYTES)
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

pub(super) fn writer_metadata(
    table: &TableDescriptor,
    has_rows: bool,
) -> Result<usize, ProtocolError> {
    // A leaf has a chunk with its path, sizes, level counts and four statistics, which are of up to 64
    // bytes in text and up to 16 in the rest. The groups above it repeat their names in the schema.
    fn names(ty: &ColumnType, path: usize) -> usize {
        match ty {
            ColumnType::List(item) => 128 + names(&item.ty, path + 16),
            ColumnType::Record(fields) => fields
                .iter()
                .map(|(name, Typed { ty, .. })| 64 + name.len() + names(ty, path + name.len() + 4))
                .sum(),
            ColumnType::Utf8 | ColumnType::Bytes => 528 + path,
            _ => 336 + path,
        }
    }
    let bytes = table
        .schema
        .iter()
        .map(|(name, ty)| 2 * physical_name(table, name).len() + names(ty, 0))
        .sum::<usize>();
    metadata(512 + bytes, leaves(table), usize::from(has_rows))
}

pub(super) fn for_write(table: &TableDescriptor, rows: &[Row]) -> Result<Decoded, ProtocolError> {
    let columns = leaves(table);
    let resident = writer_metadata(table, !rows.is_empty())?;
    let mut decoded = Decoded::new(resident, rows.len(), columns)?;
    decoded.bytes()?;
    for row in rows {
        for (name, value) in row {
            decoded.add_repeated(name.capacity() - name.len(), 1)?;
            if let Scalar::Utf8(value) | Scalar::Nested(value) = value {
                decoded.add_repeated(value.capacity() - value.len(), 1)?;
                decoded.add_strings(value.len())?;
            }
        }
    }
    Ok(decoded)
}

/// The same for rows `start..end` of a batch. It is never less than what reading them back will need.
pub(super) fn for_batch(
    table: &TableDescriptor,
    batch: &RecordBatch,
    start: usize,
    end: usize,
) -> Result<Decoded, ProtocolError> {
    let resident = writer_metadata(table, start != end)?;
    let mut decoded = Decoded::new(resident, end - start, leaves(table))?;
    decoded.bytes()?;
    for (array, ty) in batch.columns().iter().zip(table.schema.values()) {
        match ty {
            ColumnType::Utf8 | ColumnType::Bytes => {
                decoded.add_strings(crate::columns::value_bytes(array, start, end))?;
            }
            ColumnType::List(_) | ColumnType::Record(_) => {
                decoded.add_strings(crate::columns::value_bytes(array, start, end))?;
                decoded.add_items(items(array, ty, start, end))?;
            }
            _ => {}
        }
    }
    Ok(decoded)
}

fn items(array: &dyn Array, ty: &ColumnType, start: usize, end: usize) -> usize {
    let any = array.as_any();
    match ty {
        ColumnType::List(item) => {
            let list: &ListArray = any.downcast_ref().expect("a list column");
            let offsets = list.value_offsets();
            let (start, end) = (offsets[start] as usize, offsets[end] as usize);
            (end - start) * item.ty.leaves() + items(list.values(), &item.ty, start, end)
        }
        ColumnType::Record(fields) => {
            let record: &StructArray = any.downcast_ref().expect("a record column");
            record
                .columns()
                .iter()
                .zip(fields)
                .map(|(array, (_, typed))| items(array, &typed.ty, start, end))
                .sum()
        }
        _ => 0,
    }
}
