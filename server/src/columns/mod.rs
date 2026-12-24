//! Columns of every contract type as Arrow arrays: from the JSON of a request, to the JSON or Arrow of a
//! result, and from Parquet files that other systems wrote.
//!
//! `field` is the one place that says which Arrow type a contract type is. Everything that stores, sends
//! or reads values goes through it.
use crate::protocol::{
    ColumnType, ErrorCode, Outcome, ProtocolError, Row, Scalar, TableDescriptor, Typed,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, ListArray, RecordBatch,
    StringArray, StructArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use std::sync::Arc;

mod build;
pub mod files;
mod gzip;
pub(crate) mod pages;
pub(crate) mod pieces;
pub mod result;
mod snappy;
pub mod unpack;
mod write;
mod writer;
mod zstd;

pub(crate) use build::{Builder, read_rows_by_column};
pub(crate) use write::Cells;

/// The name Parquet gives the items of a list, so readers that look at names find them.
const ITEM: &str = "element";
const UTC: &str = "UTC";

pub(crate) fn data_type(ty: &ColumnType) -> DataType {
    match ty {
        ColumnType::Utf8 => DataType::Utf8,
        ColumnType::Int64 => DataType::Int64,
        ColumnType::Int32 => DataType::Int32,
        ColumnType::Int16 => DataType::Int16,
        ColumnType::Int8 => DataType::Int8,
        ColumnType::Float64 => DataType::Float64,
        ColumnType::Float32 => DataType::Float32,
        ColumnType::Bool => DataType::Boolean,
        ColumnType::Date => DataType::Date32,
        ColumnType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())),
        ColumnType::Bytes => DataType::Binary,
        ColumnType::Decimal { digits, scale } => DataType::Decimal128(*digits, *scale as i8),
        ColumnType::List(item) => DataType::List(Arc::new(field(ITEM, item))),
        ColumnType::Record(fields) => DataType::Struct(
            fields
                .iter()
                .map(|(name, typed)| field(name, typed))
                .collect(),
        ),
    }
}

pub(crate) fn field(name: &str, typed: &Typed) -> Field {
    Field::new(name, data_type(&typed.ty), typed.nullable)
}

/// The live columns of a table, in its order.
pub(crate) fn table_schema(table: &TableDescriptor) -> Schema {
    Schema::new(
        table
            .schema
            .iter()
            .map(|(name, ty)| Field::new(name, data_type(ty), table.is_nullable(name)))
            .collect::<Vec<_>>(),
    )
}

pub(crate) fn invalid(message: impl Into<String>) -> ProtocolError {
    ProtocolError::new(ErrorCode::ValidationError, message, Outcome::NotApplied)
}

fn internal(message: &str) -> ProtocolError {
    ProtocolError::new(ErrorCode::InternalError, message, Outcome::NotApplied)
}

fn too_large(message: &str) -> ProtocolError {
    ProtocolError::new(ErrorCode::LimitExceeded, message, Outcome::NotApplied)
}

/// Bytes of the values in a range of rows, as a Parquet file of the table holds them without levels and
/// lengths. It is what `PartitionFile::payload_bytes` counts.
pub(crate) fn value_bytes(array: &dyn Array, start: usize, end: usize) -> usize {
    let fixed = |width: usize| match array.nulls() {
        None => width * (end - start),
        Some(nulls) => width * (start..end).filter(|index| nulls.is_valid(*index)).count(),
    };
    let any = array.as_any();
    let varying = |offsets: &[i32]| (offsets[end] - offsets[start]) as usize;
    match array.data_type() {
        DataType::Utf8 => varying(downcast::<StringArray>(any).value_offsets()),
        DataType::Binary => varying(downcast::<BinaryArray>(any).value_offsets()),
        DataType::Boolean => fixed(1),
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Date32 => fixed(4),
        DataType::Float32 => fixed(4),
        DataType::Int64 | DataType::Float64 | DataType::Timestamp(..) => fixed(8),
        DataType::Decimal128(digits, _) => fixed(decimal_width(*digits)),
        DataType::List(_) => {
            let list = downcast::<ListArray>(any);
            let offsets = list.value_offsets();
            value_bytes(
                list.values(),
                offsets[start] as usize,
                offsets[end] as usize,
            )
        }
        DataType::Struct(_) => {
            let record = downcast::<StructArray>(any);
            let bytes = |start, end| -> usize {
                let fields = record.columns().iter();
                fields.map(|field| value_bytes(field, start, end)).sum()
            };
            // Under an empty record a field that can't be empty has a value that nobody wrote.
            match record.nulls() {
                None => bytes(start, end),
                Some(nulls) => {
                    let nulls = nulls.slice(start, end - start);
                    let full = nulls.valid_slices();
                    full.map(|(from, to)| bytes(start + from, start + to)).sum()
                }
            }
        }
        other => unreachable!("{other} is no contract type"),
    }
}

/// How many bytes Parquet takes for a decimal: the narrowest of its two integers, or just enough bytes.
pub(crate) fn decimal_width(digits: u8) -> usize {
    match digits {
        ..=9 => 4,
        10..=18 => 8,
        // The bits of 10^digits and a sign.
        _ => ((f64::from(digits) * std::f64::consts::LOG2_10 + 1.0) / 8.0).ceil() as usize,
    }
}

/// The same count for one value of a row that isn't an array yet.
pub(crate) fn scalar_bytes(ty: &ColumnType, value: &Scalar) -> usize {
    use nabedra_protocol::values::{JsonCursor, json_value_bytes, parse_bytes};
    match (ty, value) {
        (_, Scalar::Null) => 0,
        (ColumnType::Utf8, Scalar::Utf8(text)) => text.len(),
        (ColumnType::Bytes, Scalar::Utf8(text)) => parse_bytes(text).map_or(0, |bytes| bytes.len()),
        (ColumnType::List(_) | ColumnType::Record(_), Scalar::Nested(json)) => {
            serde_json::from_str(json).map_or(0, |raw| {
                json_value_bytes(&mut JsonCursor::new(raw), ty, &leaf_width)
            })
        }
        _ => leaf_width(ty),
    }
}

fn leaf_width(ty: &ColumnType) -> usize {
    match ty {
        ColumnType::Bool => 1,
        ColumnType::Int64 | ColumnType::Float64 | ColumnType::Timestamp => 8,
        ColumnType::Decimal { digits, .. } => decimal_width(*digits),
        _ => 4,
    }
}

fn downcast<T: 'static>(array: &dyn std::any::Any) -> &T {
    array
        .downcast_ref()
        .expect("an array of the type it says it has")
}

/// One value in the form it has in a row.
pub(crate) fn scalar(array: &ArrayRef, ty: &ColumnType, index: usize) -> Option<Scalar> {
    if array.is_null(index) {
        return Some(Scalar::Null);
    }
    let any = array.as_any();
    Some(match ty {
        ColumnType::Utf8 => {
            let value = any.downcast_ref::<StringArray>()?.value(index);
            let mut owned = String::new();
            owned.try_reserve_exact(value.len()).ok()?;
            owned.push_str(value);
            Scalar::Utf8(owned)
        }
        ColumnType::Int64 => Scalar::Int64(any.downcast_ref::<Int64Array>()?.value(index)),
        ColumnType::Int32 => Scalar::Int64(any.downcast_ref::<Int32Array>()?.value(index).into()),
        ColumnType::Int16 => Scalar::Int64(any.downcast_ref::<Int16Array>()?.value(index).into()),
        ColumnType::Int8 => Scalar::Int64(any.downcast_ref::<Int8Array>()?.value(index).into()),
        ColumnType::Float64 => Scalar::Float64(any.downcast_ref::<Float64Array>()?.value(index)),
        ColumnType::Bool => Scalar::Bool(any.downcast_ref::<BooleanArray>()?.value(index)),
        _ => {
            let mut json = Vec::new();
            Cells::new(array, ty)?.write(index, &mut json);
            let json = String::from_utf8(json).ok()?;
            match ty {
                ColumnType::List(_) | ColumnType::Record(_) => Scalar::Nested(json),
                // A number, or a word for one that JSON has no number for.
                ColumnType::Float32 => match serde_json::from_str(&json).ok()? {
                    Scalar::Utf8(word) => Scalar::Float64(protocol_float(&word)?),
                    value => value,
                },
                _ => Scalar::Utf8(json[1..json.len() - 1].to_owned()),
            }
        }
    })
}

fn protocol_float(word: &str) -> Option<f64> {
    nabedra_protocol::values::parse_float_word(word)
}

/// Rows as arrays, in the order of the table. The rows have been checked against it.
pub(crate) fn rows_batch(
    table: &TableDescriptor,
    schema: Arc<Schema>,
    rows: &[Row],
) -> Result<RecordBatch, ProtocolError> {
    let columns = table
        .schema
        .iter()
        .map(|(name, ty)| rows_column(name, ty, rows))
        .collect::<Result<_, _>>()?;
    RecordBatch::try_new(schema, columns).map_err(|_| internal("rows don't fit their table"))
}

fn rows_column(name: &str, ty: &ColumnType, rows: &[Row]) -> Result<ArrayRef, ProtocolError> {
    let values = rows.iter().map(|row| row.get(name));
    let bytes = match ty {
        ColumnType::Utf8 => values
            .clone()
            .map(|value| match value {
                Some(Scalar::Utf8(text)) => text.len(),
                _ => 0,
            })
            .sum(),
        _ => 0,
    };
    let mut builder = Builder::with_capacity(ty, rows.len(), bytes);
    for value in values {
        builder
            .push_scalar(value.unwrap_or(&Scalar::Null))
            .map_err(|error| invalid(format!("column \"{name}\": {error}")))?;
    }
    Ok(builder.finish())
}
