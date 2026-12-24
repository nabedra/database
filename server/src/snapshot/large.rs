//! Writes the sorted rows of a table as files of a good size, whatever number of rows comes.
//!
//! A file has all its rows in one group, so a column of it is one range in the bucket, and pages of the
//! same rows in every column, so some rows can be read without the others.
use super::{
    ColumnFile, batch_key, batch_payload, limit, logical_field, physical_name, stored, sums,
};
use crate::{
    partition_size::MAX_PARTITION_ROWS,
    protocol::{Key, ProtocolError, Row, TableDescriptor},
    snapshot::EncodedPartition,
    storage::{KeyRange, PartitionFile},
};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::Schema;
use bytes::Bytes;
use parquet::{
    arrow::{ArrowWriter, arrow_writer::ArrowWriterOptions},
    basic::{Compression, Encoding},
    file::properties::{EnabledStatistics, WriterProperties, WriterVersion},
};
use std::{cmp::Ordering, ops::Range, sync::Arc};

/// A file with more bytes, or more values, than this is read and changed in batches. Smaller ones can
/// have all their rows in memory one by one.
const LARGE_BYTES: u64 = 8 << 20;
const LARGE_VALUES: u64 = 40 << 10;
/// The last rows of a table are a file of their own, so that rows after them don't need a large file to
/// be written again.
const LAST_ROWS: usize = 1024;
/// Rows of a page. Batches that are read have half as many.
const PAGE_ROWS: usize = 16 << 10;
/// Rows that are written before the size of the file is looked at.
const STEP_ROWS: usize = 8 << 10;

pub(crate) struct FileWriter<'a, F> {
    table: &'a TableDescriptor,
    schema: Arc<Schema>,
    target: usize,
    range: KeyRange,
    /// The number of the next row, which is the key of a table without one.
    next: i64,
    open: Option<Open>,
    /// The last rows that came.
    held: Option<RecordBatch>,
    /// The files are for other systems.
    plain: bool,
    emit: F,
}

struct Open {
    writer: ArrowWriter<Vec<u8>>,
    rows: u64,
    payload: u64,
}

impl<'a, F: FnMut(EncodedPartition) -> Result<(), ProtocolError>> FileWriter<'a, F> {
    /// `range` is what all the files cover together. While a file is made it takes up to `2 * target`
    /// bytes of memory.
    pub fn new(table: &'a TableDescriptor, range: KeyRange, target: usize, emit: F) -> Self {
        let schema = Schema::new(
            table
                .schema
                .iter()
                .map(|(name, ty)| {
                    logical_field(table, name, ty).with_name(physical_name(table, name))
                })
                .collect::<Vec<_>>(),
        );
        Self {
            table,
            schema: Arc::new(schema),
            target: target.max(1),
            next: match &range.lower {
                Some(Key::Int64(first)) => *first,
                _ => 0,
            },
            range,
            open: None,
            held: None,
            plain: false,
            emit,
        }
    }

    /// Files that need nothing of this server to be read, with the columns under their own names.
    pub fn plain(table: &'a TableDescriptor, range: KeyRange, target: usize, emit: F) -> Self {
        Self {
            schema: Arc::new(crate::columns::table_schema(table)),
            plain: true,
            ..Self::new(table, range, target, emit)
        }
    }

    /// Rows in the table's order of columns, sorted by the key and after all the ones before.
    pub fn push(&mut self, batch: &RecordBatch) -> Result<(), ProtocolError> {
        let as_one = self.range.upper.is_some() || !self.table.is_keyed() || self.plain;
        if as_one || batch.num_rows() == 0 {
            return self.write(batch);
        }
        if let Some(held) = self.held.take() {
            self.write(&held)?;
        }
        let first = batch.num_rows().saturating_sub(LAST_ROWS);
        self.write(&batch.slice(0, first))?;
        self.held = Some(batch.slice(first, batch.num_rows() - first));
        Ok(())
    }

    fn write(&mut self, batch: &RecordBatch) -> Result<(), ProtocolError> {
        let rows = batch.num_rows();
        let mut at = 0;
        while at < rows {
            if let Some(open) = &self.open
                && (open.writer.in_progress_size() >= self.target
                    || open.rows + STEP_ROWS as u64 > MAX_PARTITION_ROWS as u64)
            {
                self.close(Some(self.key(batch, at)))?;
            }
            let mut count = STEP_ROWS.min(rows - at);
            let mut payload = batch_payload(self.table, batch, at, at + count)?;
            // Rows can be very long.
            while count > 1 && payload > self.target / 4 {
                count = count.div_ceil(2);
                payload = batch_payload(self.table, batch, at, at + count)?;
            }
            let part = RecordBatch::try_new(
                Arc::clone(&self.schema),
                batch.slice(at, count).columns().to_vec(),
            )
            .map_err(|_| stored())?;
            let open = match &mut self.open {
                Some(open) => open,
                None => self.open.insert(Open {
                    writer: writer(Arc::clone(&self.schema), self.plain)?,
                    rows: 0,
                    payload: 0,
                }),
            };
            open.writer.write(&part).map_err(|_| stored())?;
            open.rows += count as u64;
            open.payload += payload as u64;
            self.next += count as i64;
            at += count;
        }
        Ok(())
    }

    /// The key of the row that is written next.
    fn key(&self, batch: &RecordBatch, at: usize) -> Key {
        if self.table.is_keyed() {
            batch_key(self.table, batch, at)
        } else {
            Key::Int64(self.next)
        }
    }

    /// As [`Self::finish`], when only now it is known where the range ends.
    pub fn finish_at(mut self, upper: Option<Key>) -> Result<(), ProtocolError> {
        self.range.upper = upper;
        self.finish()
    }

    /// Closes the last file. A range without rows gives none.
    pub fn finish(mut self) -> Result<(), ProtocolError> {
        if let Some(held) = self.held.take() {
            let large = |open: &Open| open.writer.in_progress_size() as u64 > LARGE_BYTES;
            if self.range.upper.is_none() && self.open.as_ref().is_some_and(large) {
                self.close(Some(batch_key(self.table, &held, 0)))?;
            }
            self.write(&held)?;
        }
        let upper = self.range.upper.clone();
        self.close(upper)
    }

    fn close(&mut self, upper: Option<Key>) -> Result<(), ProtocolError> {
        let Some(open) = self.open.take() else {
            return Ok(());
        };
        let mut bytes = match self.plain {
            true => open.writer.into_inner().map_err(|_| stored())?,
            false => seal(open.writer).ok_or_else(stored)?,
        };
        // It grew by doubling, and stays until the bucket has it.
        bytes.shrink_to_fit();
        if bytes.len() > super::MAX_ENCODED_PARTITION_BYTES {
            return Err(limit());
        }
        let range = KeyRange {
            lower: std::mem::replace(&mut self.range.lower, upper.clone()),
            upper,
        };
        (self.emit)(EncodedPartition {
            range,
            row_count: open.rows,
            payload_bytes: open.payload,
            bytes,
        })
    }
}

pub(crate) fn is_large(table: &TableDescriptor, file: &PartitionFile) -> bool {
    let values = file.row_count.saturating_mul(super::leaves(table) as u64);
    file.byte_size > LARGE_BYTES || values > LARGE_VALUES
}

/// Whether a large file that another worker made has the rows it says, each with a key of its range and
/// in their order. Its bytes match their digest.
pub(crate) fn check_large(
    table: &TableDescriptor,
    bytes: Bytes,
    file: &PartitionFile,
) -> Result<(), ProtocolError> {
    let key = table.schema.position(&table.key).ok_or_else(stored)?;
    let opened = ColumnFile::open(table, bytes, file.row_count)?;
    let every = 0..opened.rows();
    let mut last: Option<RecordBatch> = None;
    let mut count = 0;
    for batch in opened.batches(table, &[key], std::slice::from_ref(&every))? {
        let batch = batch?;
        let rows = batch.num_rows();
        if rows == 0 {
            continue;
        }
        let keys = batch.column(0);
        let sorted = match (keys.as_any().downcast_ref::<Int64Array>(), &last) {
            (Some(keys), _) => keys.values().windows(2).all(|pair| pair[0] < pair[1]),
            (None, _) => {
                let keys = text(keys);
                (1..rows).all(|at| keys.value(at - 1) < keys.value(at))
            }
        };
        let after = last.as_ref().is_none_or(|last| {
            compare(last.column(0), last.num_rows() - 1, keys, 0) == Ordering::Less
        });
        let inside = |at| file.range.contains(&value(keys, at), table.key_type()) == Ok(true);
        if !sorted || !after || !inside(0) || !inside(rows - 1) {
            return Err(stored());
        }
        count += rows as u64;
        last = Some(batch);
    }
    if count != file.row_count {
        return Err(stored());
    }
    Ok(())
}

/// The first row whose key isn't larger than that of the one before it.
pub(crate) fn equal_neighbors(table: &TableDescriptor, batch: &RecordBatch) -> Option<usize> {
    let keys = keys(table, batch);
    match keys.as_any().downcast_ref::<Int64Array>() {
        Some(keys) => keys.values().windows(2).position(|pair| pair[0] >= pair[1]),
        None => {
            let keys = text(keys);
            (1..keys.len()).position(|at| keys.value(at - 1) >= keys.value(at))
        }
    }
    .map(|at| at + 1)
}

fn text(keys: &ArrayRef) -> &StringArray {
    keys.as_any().downcast_ref().expect("a text or int key")
}

fn value(keys: &ArrayRef, at: usize) -> Key {
    match keys.as_any().downcast_ref::<Int64Array>() {
        Some(keys) => Key::Int64(keys.value(at)),
        None => Key::Utf8(text(keys).value(at).to_owned()),
    }
}

fn compare(a: &ArrayRef, i: usize, b: &ArrayRef, j: usize) -> Ordering {
    match (
        a.as_any().downcast_ref::<Int64Array>(),
        b.as_any().downcast_ref::<Int64Array>(),
    ) {
        (Some(a), Some(b)) => a.value(i).cmp(&b.value(j)),
        _ => text(a).value(i).cmp(text(b).value(j)),
    }
}

fn keys<'a>(table: &TableDescriptor, batch: &'a RecordBatch) -> &'a ArrayRef {
    batch.column(table.schema.position(&table.key).expect("a checked table"))
}

/// The keys of two rows of batches in the table's order.
pub(crate) fn compare_keys(
    table: &TableDescriptor,
    a: &RecordBatch,
    i: usize,
    b: &RecordBatch,
    j: usize,
) -> Ordering {
    compare(keys(table, a), i, keys(table, b), j)
}

/// The first row from `start` on whose key isn't smaller, in a batch that is sorted by it.
pub(crate) fn first_from(
    table: &TableDescriptor,
    batch: &RecordBatch,
    start: usize,
    key: &Key,
) -> usize {
    let keys = keys(table, batch);
    first(keys, start, key)
}

fn first(keys: &ArrayRef, start: usize, key: &Key) -> usize {
    let less = |at: usize| match (key, keys.as_any().downcast_ref::<Int64Array>()) {
        (Key::Int64(key), Some(keys)) => keys.value(at) < *key,
        (Key::Utf8(key), None) => text(keys).value(at) < key.as_str(),
        _ => unreachable!("a key of the table's type"),
    };
    // Rows in turn are more frequent than long runs, so the next ones are looked at first.
    let mut step = 1;
    let mut low = start;
    while low + step <= keys.len() && less(low + step - 1) {
        low += step;
        step *= 2;
    }
    let mut high = (low + step).min(keys.len());
    while low < high {
        let middle = low + (high - low) / 2;
        if less(middle) {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low
}

impl ColumnFile {
    /// The pages that can have a key, by their rows.
    pub(crate) fn rows_near(&self, table: &TableDescriptor, key: &Key) -> Vec<Range<usize>> {
        let every = std::iter::once(0..self.rows()).collect();
        let Some(column) = table.schema.position(&table.key) else {
            return every;
        };
        let Some((pages, bounds)) = self.page_bounds(&[column]) else {
            return every;
        };
        let (low, high) = &bounds[0];
        let wrong = |bound: &ArrayRef| bound.null_count() != 0 || bound.len() != pages.len();
        if wrong(low) || wrong(high) {
            return every;
        }
        let near = |at: &usize| value(low, *at) <= *key && *key <= value(high, *at);
        (0..pages.len())
            .filter(near)
            .map(|at| pages[at].clone())
            .collect()
    }

    /// The row with a key, whose pages have come.
    pub(crate) fn row(
        &self,
        table: &TableDescriptor,
        key: &Key,
    ) -> Result<Option<Row>, ProtocolError> {
        let column = table.schema.position(&table.key).ok_or_else(stored)?;
        for near in self.rows_near(table, key) {
            let mut at = near.start;
            let batches = self
                .clone()
                .batches(table, &[column], std::slice::from_ref(&near))?;
            for batch in batches {
                let batch = batch?;
                let keys = batch.column(0);
                let place = first(keys, 0, key);
                if place == keys.len() {
                    at += keys.len();
                    continue;
                }
                if value(keys, place) != *key {
                    return Ok(None);
                }
                let own = at + place..at + place + 1;
                let every: Vec<_> = (0..table.schema.len()).collect();
                let mut found = self
                    .clone()
                    .batches(table, &every, std::slice::from_ref(&own))?;
                let batch = found.next().ok_or_else(stored)??;
                let row = table.schema.iter().zip(batch.columns());
                return row
                    .map(|((name, ty), array)| Ok((name.clone(), super::scalar(array, ty, 0)?)))
                    .collect::<Result<Row, _>>()
                    .map(Some);
            }
        }
        Ok(None)
    }
}

fn writer(schema: Arc<Schema>, plain: bool) -> Result<ArrowWriter<Vec<u8>>, ProtocolError> {
    let properties = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::UNCOMPRESSED)
        .set_dictionary_enabled(plain)
        .set_encoding(Encoding::PLAIN)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(PAGE_ROWS)
        .set_data_page_size_limit(super::MAX_DECODED_PARTITION_BYTES / 8)
        .set_max_row_group_row_count(None)
        .set_max_row_group_bytes(None)
        .build();
    let options = ArrowWriterOptions::new()
        .with_properties(properties)
        .with_skip_arrow_metadata(true);
    ArrowWriter::try_new_with_options(Vec::new(), schema, options).map_err(|_| stored())
}

/// The bytes of the file, with the checksums that readers of a part of it need.
fn seal(mut writer: ArrowWriter<Vec<u8>>) -> Option<Vec<u8>> {
    let size = writer.in_progress_size();
    writer
        .inner_mut()
        .try_reserve_exact(size + size / 256 + (256 << 10))
        .ok()?;
    writer.flush().ok()?;
    writer.sync().ok()?;
    let end = writer.inner().len();
    for entry in sums::entries(writer.inner()) {
        writer.append_key_value_metadata(entry);
    }
    let mut bytes = writer.into_inner().ok()?;
    sums::seal(&mut bytes[end..])?;
    Some(bytes)
}
