//! Parquet files that Spark, pandas, DuckDB and others wrote, as columns of contract types.
//!
//! A file's own types decide: the machine's time zone is never asked, and a time without a zone is taken
//! as UTC. What the contract has no type for is refused with the column's name before a value is read.
use super::{ITEM, data_type, field, pages, too_large};
use crate::protocol::{ColumnType, ErrorCode, Outcome, ProtocolError, Typed};
use arrow_array::{
    Array, ArrayRef, Date32Array, Decimal128Array, Int16Array, Int32Array, Int64Array, ListArray,
    RecordBatch, RecordBatchOptions, StructArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use nabedra_protocol::{
    check::Column,
    values::{MAX_DATE, MAX_TIMESTAMP, MIN_DATE, MIN_TIMESTAMP},
};
use parquet::{
    arrow::arrow_reader::{
        ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
        ParquetRecordBatchReaderBuilder,
    },
    basic::{Compression, LogicalType, Type as Physical},
    file::metadata::{
        ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataBuilder, ParquetMetaDataReader,
        RowGroupMetaData,
    },
    schema::types::Type,
};
use std::sync::Arc;

/// The rows of one file, in batches whose arrays are the ones a table's columns have.
pub struct FileReader {
    columns: Vec<Column>,
    schema: Arc<Schema>,
    reader: ParquetRecordBatchReader,
}

impl FileReader {
    /// `limit` is the most bytes the file can take without its compression.
    pub fn open(bytes: Bytes, batch_rows: usize, limit: usize) -> Result<Self, ProtocolError> {
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes)
            .map_err(unreadable)?;
        for column in metadata.file_metadata().schema().get_fields() {
            refuse_logical_types(column, column.name())?;
        }
        let (bytes, metadata) = uncompressed(bytes, metadata, limit)?;
        let metadata = Arc::new(metadata);
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let found =
            ArrowReaderMetadata::try_new(metadata.clone(), options.clone()).map_err(unreadable)?;
        // 96 bits of a day and its nanoseconds: ask for microseconds, or years past 2262 wrap around.
        let wanted: Vec<Field> = found
            .schema()
            .fields()
            .iter()
            .zip(metadata.file_metadata().schema().get_fields())
            .map(|(field, column)| microseconds(field, column))
            .collect();
        let found = ArrowReaderMetadata::try_new(
            metadata,
            options.with_schema(Arc::new(Schema::new(wanted))),
        )
        .map_err(unreadable)?;
        let columns = found
            .schema()
            .fields()
            .iter()
            .map(|field| {
                let typed = contract_type(field, field.name())?;
                Ok(Column {
                    name: field.name().clone(),
                    ty: typed.ty,
                    nullable: typed.nullable,
                })
            })
            .collect::<Result<Vec<_>, ProtocolError>>()?;
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|column| field(&column.name, &column.typed()))
                .collect::<Vec<_>>(),
        ));
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(bytes, found)
            .with_batch_size(batch_rows)
            .build()
            .map_err(unreadable)?;
        Ok(Self {
            columns,
            schema,
            reader,
        })
    }

    pub fn columns(&self) -> &[Column] {
        &self.columns
    }
}

impl Iterator for FileReader {
    type Item = Result<RecordBatch, ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = match self.reader.next()? {
            Ok(batch) => batch,
            Err(error) => return Some(Err(unreadable(error))),
        };
        let columns = batch
            .columns()
            .iter()
            .zip(&self.columns)
            .map(|(array, column)| convert(array, &column.ty, &column.name))
            .collect::<Result<Vec<_>, _>>();
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Some(columns.and_then(|columns| {
            RecordBatch::try_new_with_options(self.schema.clone(), columns, &options)
                .map_err(unreadable)
        }))
    }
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
            _ if leaves.next() == Some(true) => DataType::Timestamp(TimeUnit::Microsecond, None),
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

fn convert(array: &ArrayRef, ty: &ColumnType, column: &str) -> Result<ArrayRef, ProtocolError> {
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
        (DataType::Timestamp(unit, _), _) => Some(timestamps(array, *unit, column)?),
        (DataType::Date32, _) => {
            let days = any.downcast_ref::<Date32Array>().ok_or_else(damaged)?;
            if days
                .iter()
                .flatten()
                .any(|day| !(MIN_DATE..=MAX_DATE).contains(&day))
            {
                return Err(outside(column));
            }
            Some(array.clone())
        }
        (DataType::List(_), ColumnType::List(item)) => {
            let list = any.downcast_ref::<ListArray>().ok_or_else(damaged)?;
            let items = convert(list.values(), &item.ty, column)?;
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
                .map(|(array, (_, typed))| convert(array, &typed.ty, column))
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

/// Microseconds in UTC, or a refusal when that would lose digits.
fn timestamps(array: &ArrayRef, unit: TimeUnit, column: &str) -> Result<ArrayRef, ProtocolError> {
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
    let changed = changed?;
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

/// The file without compression, and metadata that says where its chunks are now.
fn uncompressed(
    bytes: Bytes,
    metadata: ParquetMetaData,
    limit: usize,
) -> Result<(Bytes, ParquetMetaData), ProtocolError> {
    let plain = |chunk: &ColumnChunkMetaData| chunk.compression() == Compression::UNCOMPRESSED;
    let mut groups = metadata.row_groups().iter();
    if groups.all(|group| group.columns().iter().all(plain)) {
        if bytes.len() > limit {
            return Err(over(limit));
        }
        return Ok((bytes, metadata));
    }
    let mut out = Vec::new();
    let mut groups = Vec::with_capacity(metadata.num_row_groups());
    for group in metadata.row_groups() {
        let mut columns = Vec::with_capacity(group.num_columns());
        for chunk in group.columns() {
            let first = chunk
                .dictionary_page_offset()
                .filter(|offset| *offset > 0 && *offset < chunk.data_page_offset())
                .unwrap_or(chunk.data_page_offset());
            let start = usize::try_from(first).map_err(|_| damaged())?;
            let length = usize::try_from(chunk.compressed_size()).map_err(|_| damaged())?;
            let pages = start
                .checked_add(length)
                .and_then(|end| bytes.get(start..end))
                .ok_or_else(damaged)?;
            let name = chunk.column_path().string();
            let pages = pages::uncompress(pages, chunk.compression(), limit.saturating_sub(out.len()))
                .map_err(|refusal| match refusal {
                    pages::Refusal::Damaged => damaged(),
                    pages::Refusal::TooLarge => over(limit),
                    pages::Refusal::Codec => refused(&format!(
                        "column \"{name}\" is compressed with {}, and Parquet files are read with snappy, \
                         gzip or zstd, or without compression",
                        codec(chunk.compression())
                    )),
                })?;
            let at = out.len() as i64;
            // The first page of the chunk is its dictionary, when it has one.
            let data = if first == chunk.data_page_offset() {
                at
            } else {
                at + dictionary_length(&pages).ok_or_else(damaged)? as i64
            };
            columns.push(
                chunk
                    .clone()
                    .into_builder()
                    .set_compression(Compression::UNCOMPRESSED)
                    .set_total_compressed_size(pages.len() as i64)
                    .set_total_uncompressed_size(pages.len() as i64)
                    .set_dictionary_page_offset((data != at).then_some(at))
                    .set_data_page_offset(data)
                    .set_offset_index_offset(None)
                    .set_offset_index_length(None)
                    .set_column_index_offset(None)
                    .set_column_index_length(None)
                    .set_bloom_filter_offset(None)
                    .set_bloom_filter_length(None)
                    .build()
                    .map_err(|_| damaged())?,
            );
            out.extend(pages);
        }
        groups.push(
            RowGroupMetaData::builder(metadata.file_metadata().schema_descr_ptr())
                .set_num_rows(group.num_rows())
                .set_total_byte_size(group.total_byte_size())
                .set_column_metadata(columns)
                .build()
                .map_err(|_| damaged())?,
        );
    }
    let metadata = ParquetMetaDataBuilder::new(metadata.file_metadata().clone())
        .set_row_groups(groups)
        .build();
    Ok((out.into(), metadata))
}

fn dictionary_length(pages: &[u8]) -> Option<usize> {
    pages::first_page(pages)
}

fn over(limit: usize) -> ProtocolError {
    too_large(&format!("the file takes more than {limit} bytes"))
}

fn codec(codec: Compression) -> String {
    let name = format!("{codec}").to_lowercase();
    name.split('(').next().unwrap_or_default().to_owned()
}
