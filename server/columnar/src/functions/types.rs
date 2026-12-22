//! The types of `orm/contract/olap/PLAN.md` and the Arrow type each one has.
//!
//! | Contract | Arrow |
//! | --- | --- |
//! | `text` | `Utf8` |
//! | `int`, `int32`, `int16`, `int8` | `Int64`, `Int32`, `Int16`, `Int8` |
//! | `float`, `float32` | `Float64`, `Float32` |
//! | `decimal(digits, scale)` | `Decimal128(digits, scale)`, 1 to 38 digits and a scale from 0 to digits |
//! | `bool` | `Boolean` |
//! | `date` | `Date32`, days since 1970-01-01 |
//! | `timestamp` | `Timestamp(Microsecond, "UTC")` |
//! | `bytes` | `Binary` |
//! | `list(type)` | `List` |
//! | `record{name: type}` | `Struct` |
//!
//! `Null` is the type of an option that was left out. No column has it.

use arrow_schema::{DataType, TimeUnit};

/// The one timestamp type.
pub fn timestamp() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// A type as the contract writes it, for messages. An Arrow type outside the table keeps its
/// Arrow name.
pub fn type_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Utf8 => "text".into(),
        DataType::Int64 => "int".into(),
        DataType::Int32 => "int32".into(),
        DataType::Int16 => "int16".into(),
        DataType::Int8 => "int8".into(),
        DataType::Float64 => "float".into(),
        DataType::Float32 => "float32".into(),
        DataType::Decimal128(digits, scale) => format!("decimal({digits},{scale})"),
        DataType::Boolean => "bool".into(),
        DataType::Date32 => "date".into(),
        DataType::Binary => "bytes".into(),
        DataType::Null => "empty".into(),
        DataType::List(item) => format!("list({})", type_name(item.data_type())),
        DataType::Struct(fields) => {
            let fields: Vec<_> = fields
                .iter()
                .map(|field| format!("{}: {}", field.name(), type_name(field.data_type())))
                .collect();
            format!("record{{{}}}", fields.join(", "))
        }
        other if *other == timestamp() => "timestamp".into(),
        other => other.to_string(),
    }
}

/// Whether the engine holds this type, inside lists and records too.
pub fn is_supported(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8
        | DataType::Int64
        | DataType::Int32
        | DataType::Int16
        | DataType::Int8
        | DataType::Float64
        | DataType::Float32
        | DataType::Boolean
        | DataType::Date32
        | DataType::Binary => true,
        DataType::Decimal128(digits, scale) => {
            (1..=38).contains(digits) && *scale >= 0 && *scale as u8 <= *digits
        }
        DataType::List(item) => is_supported(item.data_type()),
        DataType::Struct(fields) => fields.iter().all(|field| is_supported(field.data_type())),
        other => *other == timestamp(),
    }
}

pub(super) fn is_int(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
    )
}

pub(super) fn is_float(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float32 | DataType::Float64)
}

pub(super) fn is_decimal(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Decimal128(..))
}

pub(super) fn is_number(data_type: &DataType) -> bool {
    is_int(data_type) || is_float(data_type) || is_decimal(data_type)
}

pub(super) fn is_time(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Date32 | DataType::Timestamp(..))
}

/// The digits and scale of a decimal, or of the decimal that holds every value of an int type.
pub(super) fn decimal_size(data_type: &DataType) -> Option<(i32, i32)> {
    match data_type {
        DataType::Decimal128(digits, scale) => Some((*digits as i32, *scale as i32)),
        DataType::Int8 => Some((3, 0)),
        DataType::Int16 => Some((5, 0)),
        DataType::Int32 => Some((10, 0)),
        DataType::Int64 => Some((20, 0)),
        _ => None,
    }
}

/// A decimal type cut to 38 digits as PySpark cuts the result of a calculation: digits after
/// the point go first, down to 6 of them.
pub(super) fn reduced(digits: i32, scale: i32) -> DataType {
    if digits <= 38 {
        return DataType::Decimal128(digits as u8, scale as i8);
    }
    let kept = (38 - (digits - scale)).max(scale.min(6));
    DataType::Decimal128(38, kept as i8)
}

/// The decimal type that holds both, cut to 38 digits by dropping digits after the point.
fn wider_decimal((p1, s1): (i32, i32), (p2, s2): (i32, i32)) -> DataType {
    let scale = s1.max(s2);
    let digits = (p1 - s1).max(p2 - s2) + scale;
    if digits <= 38 {
        DataType::Decimal128(digits as u8, scale as i8)
    } else {
        DataType::Decimal128(38, (scale - (digits - 38)).max(0) as i8)
    }
}

/// Whether two types are one, whatever their inner fields say about empty values.
pub(super) fn same(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::List(a), DataType::List(b)) => same(a.data_type(), b.data_type()),
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|(a, b)| a.name() == b.name() && same(a.data_type(), b.data_type()))
        }
        _ => a == b,
    }
}

/// The type in which values of both can meet.
pub(super) fn common(a: &DataType, b: &DataType) -> Option<DataType> {
    if same(a, b) || *b == DataType::Null {
        return Some(a.clone());
    }
    if *a == DataType::Null {
        return Some(b.clone());
    }
    if is_time(a) && is_time(b) {
        return Some(timestamp());
    }
    if !is_number(a) || !is_number(b) {
        return None;
    }
    if is_float(a) || is_float(b) {
        return Some(DataType::Float64);
    }
    if is_decimal(a) || is_decimal(b) {
        return Some(wider_decimal(decimal_size(a)?, decimal_size(b)?));
    }
    let widest = decimal_size(a)?.0 >= decimal_size(b)?.0;
    Some(if widest { a.clone() } else { b.clone() })
}
