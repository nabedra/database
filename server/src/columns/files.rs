//! Parquet files that Spark, pandas, DuckDB and others wrote, as columns of contract types.
//!
//! A file's own types decide: the machine's time zone is never asked, and a time without a zone is taken
//! as UTC. What the contract has no type for is refused with the column's name before a value is read.
use super::{
    ITEM, data_type, field,
    pages::{self, Pages, Source},
    pieces::Pieces,
    writer::{Calendar, Writer},
};
use crate::protocol::{ColumnType, ErrorCode, Outcome, ProtocolError, Typed};
use arrow_array::{
    Array, ArrayRef, Date32Array, Decimal128Array, Int16Array, Int32Array, Int64Array, ListArray,
    RecordBatch, RecordBatchOptions, StructArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use bytes::Bytes;
use nabedra_protocol::{
    check::Column,
    values::{MAX_DATE, MAX_TIMESTAMP, MIN_DATE, MIN_TIMESTAMP},
};
use parquet::{
    arrow::{
        ProjectionMask,
        arrow_reader::{
            ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader, RowGroups,
            statistics::StatisticsConverter,
        },
        parquet_to_arrow_field_levels,
    },
    basic::{Compression, LogicalType, Type as Physical},
    column::page::{PageIterator, PageReader},
    errors::ParquetError,
    file::metadata::{
        ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData,
    },
    schema::types::Type,
};
use std::{
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

/// What the end of a file says about it.
pub struct Foreign {
    metadata: Arc<ParquetMetaData>,
    fields: Fields,
    columns: Vec<Result<Column, ProtocolError>>,
    calendar: Calendar,
}

/// What is needed at the end of a file to know its columns and where they are.
pub enum Footer {
    /// More bytes, from this place on.
    From(u64),
    File(Box<Foreign>),
}

impl Foreign {
    /// Reads the last bytes of a file with `length` bytes.
    pub fn from_end(end: &Bytes, length: u64) -> Result<Footer, ProtocolError> {
        guarded(|| Self::parse(end, length))
    }

    fn parse(end: &Bytes, length: u64) -> Result<Footer, ProtocolError> {
        let mut reader = ParquetMetaDataReader::new();
        match reader.try_parse_sized(end, length) {
            Ok(()) => {}
            Err(ParquetError::NeedMoreData(bytes))
                if (end.len() as u64) < length && bytes > end.len() =>
            {
                return Ok(Footer::From(length.saturating_sub(bytes as u64)));
            }
            Err(error) => return Err(unreadable(error)),
        }
        let metadata = Arc::new(reader.finish().map_err(unreadable)?);
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let found = ArrowReaderMetadata::try_new(metadata.clone(), options).map_err(unreadable)?;
        let root = metadata.file_metadata().schema();
        // 96 bits of a day and its nanoseconds: ask for microseconds, or years past 2262 wrap around.
        let fields: Vec<Field> = found
            .schema()
            .fields()
            .iter()
            .zip(root.get_fields())
            .map(|(field, column)| microseconds(field, column))
            .collect();
        let writer = Writer(metadata.file_metadata().key_value_metadata());
        let (odd, calendar) = (writer.odd_columns(), writer.calendar());
        let columns = fields
            .iter()
            .zip(root.get_fields())
            .map(|(field, column)| {
                refuse_logical_types(column, column.name())?;
                if let Some(what) = odd.get(column.name()) {
                    return Err(no_type(column.name(), what));
                }
                let typed = contract_type(field, field.name())?;
                Ok(Column {
                    name: field.name().clone(),
                    ty: typed.ty,
                    nullable: typed.nullable,
                })
            })
            .collect();
        Ok(Footer::File(Box::new(Self {
            metadata,
            fields: fields.into(),
            columns,
            calendar,
        })))
    }

    /// Its columns, or why there is no type for one.
    pub fn columns(&self) -> &[Result<Column, ProtocolError>] {
        &self.columns
    }

    /// The place of a column, by its name.
    pub fn place(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|field| field.name() == name)
    }

    pub fn groups(&self) -> usize {
        self.metadata.num_row_groups()
    }

    pub fn rows(&self, group: usize) -> usize {
        self.metadata.row_group(group).num_rows().max(0) as usize
    }

    fn leaves(&self, columns: &[usize]) -> impl Iterator<Item = usize> {
        let schema = self.metadata.file_metadata().schema_descr();
        let mask = ProjectionMask::roots(schema, columns.iter().copied());
        (0..schema.num_columns()).filter(move |leaf| mask.leaf_included(*leaf))
    }

    /// Where the bytes of a row group start.
    pub fn start(&self, group: usize) -> u64 {
        let chunks = self.metadata.row_group(group).columns().iter();
        let starts = chunks.map(|chunk| first_page(chunk).max(0) as u64);
        starts.min().unwrap_or_default()
    }

    /// Where the bytes of some columns of a row group are, and how many they are without compression.
    pub fn ranges(
        &self,
        group: usize,
        columns: &[usize],
        length: u64,
    ) -> Result<(Vec<Range<u64>>, u64), ProtocolError> {
        let mut size = 0u64;
        let group = self.metadata.row_group(group);
        let ranges = self.leaves(columns).map(|leaf| {
            let chunk = group.column(leaf);
            if !pages::is_known(chunk.compression()) {
                return Err(refused(&format!(
                    "column \"{}\" is compressed with {}, and Parquet files are read with snappy, gzip \
                     or zstd, or without compression",
                    chunk.column_path().string(),
                    codec(chunk.compression())
                )));
            }
            size = size.saturating_add(chunk.uncompressed_size().max(0) as u64);
            chunk_range(chunk, length).ok_or_else(damaged)
        });
        Ok((ranges.collect::<Result<_, _>>()?, size))
    }

    /// The smallest and the largest value of a column in a row group, when the file says them and they
    /// mean the same everywhere.
    pub fn bounds(&self, group: usize, column: usize) -> Option<(ArrayRef, ArrayRef)> {
        guarded(|| Ok(self.read_bounds(group, column))).ok()?
    }

    fn read_bounds(&self, group: usize, column: usize) -> Option<(ArrayRef, ArrayRef)> {
        let Column { name, ty, .. } = self.columns[column].as_ref().ok()?;
        // Nobody says whether there is a NaN, and old files compare text by signed bytes.
        if matches!(
            ty,
            ColumnType::Float32 | ColumnType::Float64 | ColumnType::List(_) | ColumnType::Record(_)
        ) {
            return None;
        }
        let leaf = self.leaves(&[column]).next()?;
        let group = self.metadata.row_group(group);
        let statistics = group.column(leaf).statistics()?;
        if statistics.is_min_max_deprecated() && matches!(ty, ColumnType::Utf8 | ColumnType::Bytes)
        {
            return None;
        }
        let schema = Schema::new(self.fields.clone());
        let root = self.metadata.file_metadata().schema_descr();
        let converter = StatisticsConverter::try_new(name, &schema, root).ok()?;
        let low = converter.row_group_mins([group]).ok()?;
        let high = converter.row_group_maxes([group]).ok()?;
        Some((
            convert(&low, ty, name, &self.calendar).ok()?,
            convert(&high, ty, name, &self.calendar).ok()?,
        ))
    }

    /// Reads some columns of a row group, in this order. They need a type.
    pub(crate) fn read(
        &self,
        group: usize,
        columns: &[usize],
        source: &Source,
        batch_rows: usize,
    ) -> Result<GroupRows, ProtocolError> {
        let found: Vec<Column> = columns
            .iter()
            .map(|at| self.columns[*at].clone())
            .collect::<Result<_, _>>()?;
        let schema = found
            .iter()
            .map(|column| field(&column.name, &column.typed()))
            .collect::<Vec<_>>();
        let mask = ProjectionMask::roots(
            self.metadata.file_metadata().schema_descr(),
            columns.iter().copied(),
        );
        let root = self.metadata.file_metadata().schema_descr();
        let levels =
            parquet_to_arrow_field_levels(root, mask, Some(&self.fields)).map_err(unreadable)?;
        let rows = Group {
            metadata: Arc::clone(&self.metadata),
            group,
            source: source.clone(),
        };
        let reader = guarded(|| {
            ParquetRecordBatchReader::try_new_with_row_groups(&levels, &rows, batch_rows, None)
                .map_err(unreadable)
        })?;
        // The crate gives them in the order of the file.
        let mut order: Vec<usize> = columns.to_vec();
        order.sort_unstable();
        let order = columns
            .iter()
            .map(|at| order.partition_point(|one| one < at))
            .collect();
        Ok(GroupRows {
            columns: found,
            order,
            schema: Arc::new(Schema::new(schema)),
            reader: Some(reader),
            left: self.rows(group),
            calendar: self.calendar.clone(),
        })
    }
}

fn first_page(chunk: &ColumnChunkMetaData) -> i64 {
    chunk
        .dictionary_page_offset()
        .filter(|offset| *offset > 0 && *offset < chunk.data_page_offset())
        .unwrap_or(chunk.data_page_offset())
}

fn chunk_range(chunk: &ColumnChunkMetaData, length: u64) -> Option<Range<u64>> {
    let start = u64::try_from(first_page(chunk)).ok()?;
    let end = start.checked_add(u64::try_from(chunk.compressed_size()).ok()?)?;
    (end <= length).then_some(start..end)
}

/// One row group, for the Parquet crate.
struct Group {
    metadata: Arc<ParquetMetaData>,
    group: usize,
    source: Source,
}

impl RowGroups for Group {
    fn num_rows(&self) -> usize {
        self.metadata.row_group(self.group).num_rows().max(0) as usize
    }

    fn column_chunks(&self, leaf: usize) -> parquet::errors::Result<Box<dyn PageIterator>> {
        let wrong = || ParquetError::General("it is damaged".into());
        let chunk = self.metadata.row_group(self.group).column(leaf);
        let range = chunk_range(chunk, self.source.pieces.length()).ok_or_else(wrong)?;
        let pages = Pages::new(self.source.clone(), range, chunk);
        Ok(Box::new(One(Some(pages.ok_or_else(wrong)?))))
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(std::iter::once(self.metadata.row_group(self.group)))
    }

    fn metadata(&self) -> &ParquetMetaData {
        &self.metadata
    }
}

struct One(Option<Pages>);

impl Iterator for One {
    type Item = parquet::errors::Result<Box<dyn PageReader>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.take().map(|pages| Ok(Box::new(pages) as _))
    }
}

impl PageIterator for One {}

/// The rows of a row group, in batches whose arrays are the ones a table's columns have.
pub struct GroupRows {
    columns: Vec<Column>,
    /// Where each column is in what the crate gives.
    order: Vec<usize>,
    schema: Arc<Schema>,
    /// Gone after an error.
    reader: Option<ParquetRecordBatchReader>,
    /// Rows that have to come yet.
    left: usize,
    calendar: Calendar,
}

impl GroupRows {
    fn give(&mut self) -> Result<Option<RecordBatch>, ProtocolError> {
        let Some(mut reader) = self.reader.take() else {
            return Ok(None);
        };
        let next = guarded(|| Ok(reader.next().map(|batch| (batch, reader))))?;
        let Some((batch, reader)) = next else {
            return match self.left {
                0 => Ok(None),
                _ => Err(damaged()),
            };
        };
        let batch = batch.map_err(unreadable)?;
        self.left = self
            .left
            .checked_sub(batch.num_rows())
            .ok_or_else(damaged)?;
        let columns = self
            .order
            .iter()
            .zip(&self.columns)
            .map(|(at, column)| {
                let array = batch.column(*at);
                convert(array, &column.ty, &column.name, &self.calendar)
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.reader = Some(reader);
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(self.schema.clone(), columns, &options)
            .map(Some)
            .map_err(unreadable)
    }
}

impl Iterator for GroupRows {
    type Item = Result<RecordBatch, ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.give().transpose()
    }
}

/// All the rows of a file that is in memory.
pub struct FileReader {
    file: Foreign,
    columns: Vec<Column>,
    source: Source,
    batch_rows: usize,
    group: usize,
    rows: Option<GroupRows>,
}

impl FileReader {
    pub fn open(bytes: Bytes, batch_rows: usize) -> Result<Self, ProtocolError> {
        let Footer::File(file) = Foreign::from_end(&bytes, bytes.len() as u64)? else {
            return Err(damaged());
        };
        let columns = file.columns().iter().cloned().collect::<Result<_, _>>()?;
        Ok(Self {
            file: *file,
            columns,
            source: Source {
                pieces: Pieces::whole(bytes),
                fetch: None,
            },
            batch_rows,
            group: 0,
            rows: None,
        })
    }

    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    fn open_group(&mut self) -> Result<Option<GroupRows>, ProtocolError> {
        if self.group == self.file.groups() {
            return Ok(None);
        }
        let every: Vec<_> = (0..self.columns.len()).collect();
        // Says which codec it is when it can't be read.
        let length = self.source.pieces.length();
        self.file.ranges(self.group, &every, length)?;
        // A query looks at these first.
        for column in &every {
            self.file.bounds(self.group, *column);
        }
        self.group += 1;
        let rows = self
            .file
            .read(self.group - 1, &every, &self.source, self.batch_rows);
        rows.map(Some)
    }
}

impl Iterator for FileReader {
    type Item = Result<RecordBatch, ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(rows) = &mut self.rows
                && let Some(batch) = rows.next()
            {
                return Some(batch);
            }
            self.rows = match self.open_group() {
                Ok(Some(rows)) => Some(rows),
                Ok(None) => return None,
                Err(error) => return Some(Err(error)),
            };
        }
    }
}

/// The Parquet crate stops with a panic at some damaged files. For a query that is an error like others.
fn guarded<T>(work: impl FnOnce() -> Result<T, ProtocolError>) -> Result<T, ProtocolError> {
    catch_unwind(AssertUnwindSafe(work)).unwrap_or_else(|_| Err(damaged()))
}

fn unreadable(error: impl std::fmt::Display) -> ProtocolError {
    refused(&format!("this Parquet file can't be read: {error}"))
}

fn damaged() -> ProtocolError {
    unreadable("it is damaged")
}

fn refused(message: &str) -> ProtocolError {
    ProtocolError::new(ErrorCode::ValidationError, message, Outcome::NotApplied)
}

fn no_type(column: &str, what: &str) -> ProtocolError {
    refused(&format!(
        "column \"{column}\" is {what}, and there is no type for that; write it as one of {}",
        nabedra_protocol::types::SUPPORTED_TYPES
    ))
}

/// Some types have no Arrow type of their own, and would come out as something they aren't.
fn refuse_logical_types(column: &Type, path: &str) -> Result<(), ProtocolError> {
    let what = match column.get_basic_info().logical_type_ref() {
        Some(LogicalType::Map) => Some("a map"),
        Some(LogicalType::Uuid) => Some("a UUID"),
        Some(LogicalType::Float16) => Some("a 16-bit float"),
        Some(LogicalType::Time { .. }) => Some("a time of day"),
        Some(LogicalType::Variant { .. }) => Some("a variant"),
        Some(LogicalType::Geometry { .. } | LogicalType::Geography { .. }) => Some("a shape"),
        _ => None,
    };
    if let Some(what) = what {
        return Err(no_type(path, what));
    }
    if column.is_group() {
        for child in column.get_fields() {
            refuse_logical_types(child, path)?;
        }
    }
    Ok(())
}

/// In the place of a time zone, on the times that a file has in 96 bits.
const BITS_96: &str = "96 bits";

fn microseconds(field: &Field, column: &Type) -> Field {
    fn physical<'a>(column: &'a Type, wanted: &mut impl FnMut(&'a Type)) {
        if column.is_primitive() {
            wanted(column);
        } else {
            column
                .get_fields()
                .iter()
                .for_each(|child| physical(child, wanted));
        }
    }
    let mut leaves = Vec::new();
    physical(column, &mut |leaf| {
        leaves.push(leaf.get_physical_type() == Physical::INT96);
    });
    fn change(ty: &DataType, leaves: &mut impl Iterator<Item = bool>) -> DataType {
        let mut inside = |field: &Field| {
            Arc::new(
                field
                    .clone()
                    .with_data_type(change(field.data_type(), leaves)),
            )
        };
        match ty {
            DataType::List(item) => DataType::List(inside(item)),
            DataType::Struct(fields) => {
                DataType::Struct(fields.iter().map(|field| inside(field)).collect())
            }
            _ if leaves.next() == Some(true) => {
                DataType::Timestamp(TimeUnit::Microsecond, Some(BITS_96.into()))
            }
            other => other.clone(),
        }
    }
    field
        .clone()
        .with_data_type(change(field.data_type(), &mut leaves.into_iter()))
}

fn contract_type(field: &Field, path: &str) -> Result<Typed, ProtocolError> {
    let ty = match field.data_type() {
        DataType::Utf8 => ColumnType::Utf8,
        DataType::Binary => ColumnType::Bytes,
        DataType::FixedSizeBinary(_) => return Err(no_type(path, "bytes of one fixed length")),
        DataType::Boolean => ColumnType::Bool,
        DataType::Int8 => ColumnType::Int8,
        DataType::Int16 | DataType::UInt8 => ColumnType::Int16,
        DataType::Int32 | DataType::UInt16 => ColumnType::Int32,
        DataType::Int64 | DataType::UInt32 => ColumnType::Int64,
        // As Spark reads it.
        DataType::UInt64 => ColumnType::Decimal {
            digits: 20,
            scale: 0,
        },
        DataType::Float32 => ColumnType::Float32,
        DataType::Float64 => ColumnType::Float64,
        DataType::Decimal128(digits, scale) if *scale >= 0 => ColumnType::Decimal {
            digits: *digits,
            scale: *scale as u8,
        },
        DataType::Decimal256(..) => return Err(no_type(path, "a decimal of more than 38 digits")),
        DataType::Date32 => ColumnType::Date,
        DataType::Timestamp(..) => ColumnType::Timestamp,
        DataType::List(item) => ColumnType::List(Box::new(contract_type(item, path)?)),
        DataType::Struct(fields) => ColumnType::Record(
            fields
                .iter()
                .map(|field| {
                    let inside = format!("{path}.{}", field.name());
                    Ok((field.name().clone(), contract_type(field, &inside)?))
                })
                .collect::<Result<_, ProtocolError>>()?,
        ),
        DataType::Null => return Err(no_type(path, "a column without a type")),
        other => return Err(no_type(path, &format!("{other}"))),
    };
    Ok(ty.with(field.is_nullable()))
}

fn convert(
    array: &ArrayRef,
    ty: &ColumnType,
    column: &str,
    calendar: &Calendar,
) -> Result<ArrayRef, ProtocolError> {
    let any = array.as_any();
    let nulls = array.nulls().cloned();
    macro_rules! widen {
        ($from:ty, $to:ty) => {
            any.downcast_ref::<$from>().map(|array| {
                Arc::new(
                    array
                        .iter()
                        .map(|value| value.map(Into::into))
                        .collect::<$to>(),
                ) as ArrayRef
            })
        };
    }
    let converted = match (array.data_type(), ty) {
        (DataType::UInt8, _) => widen!(UInt8Array, Int16Array),
        (DataType::UInt16, _) => widen!(UInt16Array, Int32Array),
        (DataType::UInt32, _) => widen!(UInt32Array, Int64Array),
        (DataType::UInt64, _) => any.downcast_ref::<UInt64Array>().map(|array| {
            let values: Decimal128Array = array.iter().map(|value| value.map(i128::from)).collect();
            Arc::new(values.with_data_type(data_type(ty))) as ArrayRef
        }),
        (DataType::Timestamp(unit, zone), _) => {
            // Spark never changed a time that has no zone.
            let is_old = match zone.as_deref() {
                Some(BITS_96) => calendar.old_96,
                Some(_) => calendar.old,
                None => false,
            };
            Some(timestamps(
                array,
                *unit,
                column,
                is_old.then_some(calendar),
            )?)
        }
        (DataType::Date32, _) => {
            let days = any.downcast_ref::<Date32Array>().ok_or_else(damaged)?;
            let days = match calendar.old {
                true => &days.unary(Calendar::day),
                false => days,
            };
            if days
                .iter()
                .flatten()
                .any(|day| !(MIN_DATE..=MAX_DATE).contains(&day))
            {
                return Err(outside(column));
            }
            Some(Arc::new(days.clone()) as ArrayRef)
        }
        (DataType::List(_), ColumnType::List(item)) => {
            let list = any.downcast_ref::<ListArray>().ok_or_else(damaged)?;
            let items = convert(list.values(), &item.ty, column, calendar)?;
            ListArray::try_new(
                Arc::new(field(ITEM, item)),
                list.offsets().clone(),
                items,
                nulls,
            )
            .ok()
            .map(|list| Arc::new(list) as ArrayRef)
        }
        (DataType::Struct(_), ColumnType::Record(fields)) => {
            let record = any.downcast_ref::<StructArray>().ok_or_else(damaged)?;
            let columns = record
                .columns()
                .iter()
                .zip(fields)
                .map(|(array, (_, typed))| convert(array, &typed.ty, column, calendar))
                .collect::<Result<Vec<_>, _>>()?;
            StructArray::try_new_with_length(
                fields
                    .iter()
                    .map(|(name, typed)| field(name, typed))
                    .collect(),
                columns,
                nulls,
                record.len(),
            )
            .ok()
            .map(|record| Arc::new(record) as ArrayRef)
        }
        _ => Some(array.clone()),
    };
    converted.ok_or_else(damaged)
}

fn outside(column: &str) -> ProtocolError {
    refused(&format!(
        "column \"{column}\" has a day outside the years 1 to 9999"
    ))
}

/// Microseconds in UTC, or a refusal when that would lose digits. With `old`, from that calendar.
fn timestamps(
    array: &ArrayRef,
    unit: TimeUnit,
    column: &str,
    old: Option<&Calendar>,
) -> Result<ArrayRef, ProtocolError> {
    let any = array.as_any();
    let changed: Result<TimestampMicrosecondArray, ProtocolError> = match unit {
        TimeUnit::Microsecond => any
            .downcast_ref::<TimestampMicrosecondArray>()
            .cloned()
            .ok_or_else(damaged),
        TimeUnit::Millisecond => any
            .downcast_ref::<TimestampMillisecondArray>()
            .ok_or_else(damaged)?
            .try_unary(|value| value.checked_mul(1000).ok_or_else(|| outside(column))),
        TimeUnit::Nanosecond => any
            .downcast_ref::<TimestampNanosecondArray>()
            .ok_or_else(damaged)?
            .try_unary(|value| {
                if value % 1000 == 0 {
                    Ok(value / 1000)
                } else {
                    Err(refused(&format!(
                        "column \"{column}\" has nanoseconds, and a timestamp has microseconds; round \
                         it before you write the file"
                    )))
                }
            }),
        TimeUnit::Second => return Err(damaged()),
    };
    let mut changed = changed?;
    if let Some(calendar) = old {
        changed = changed.try_unary(|value| {
            let same = calendar.time(value);
            same.map_err(|why| refused(&format!("column \"{column}\" {why}")))
        })?;
    }
    if changed
        .iter()
        .flatten()
        .any(|value| !(MIN_TIMESTAMP..=MAX_TIMESTAMP).contains(&value))
    {
        return Err(outside(column));
    }
    Ok(Arc::new(
        changed.with_data_type(data_type(&ColumnType::Timestamp)),
    ))
}

fn codec(codec: Compression) -> String {
    let name = format!("{codec}").to_lowercase();
    name.split('(').next().unwrap_or_default().to_owned()
}
