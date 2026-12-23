//! Values as JSON, in the forms of `orm/contract/olap/PLAN.md`.
use super::*;
use nabedra_protocol::values;
use std::io::Write as _;

/// A column whose array type is known, so a value doesn't have to find it out again.
pub(crate) enum Cells<'a> {
    Text(&'a StringArray),
    Int64(&'a Int64Array),
    Int32(&'a Int32Array),
    Int16(&'a Int16Array),
    Int8(&'a Int8Array),
    Float64(&'a Float64Array),
    Float32(&'a Float32Array),
    Bool(&'a BooleanArray),
    Date(&'a Date32Array),
    Timestamp(&'a TimestampMicrosecondArray),
    Bytes(&'a BinaryArray),
    Decimal(&'a Decimal128Array, u8),
    List(&'a ListArray, Box<Cells<'a>>),
    /// Each name is its JSON with the colon.
    Record(&'a StructArray, Vec<(Vec<u8>, Cells<'a>)>),
}

impl<'a> Cells<'a> {
    /// None when the array isn't one of this type.
    pub(crate) fn new(array: &'a dyn Array, ty: &ColumnType) -> Option<Self> {
        let any = array.as_any();
        Some(match ty {
            ColumnType::Utf8 => Self::Text(any.downcast_ref()?),
            ColumnType::Int64 => Self::Int64(any.downcast_ref()?),
            ColumnType::Int32 => Self::Int32(any.downcast_ref()?),
            ColumnType::Int16 => Self::Int16(any.downcast_ref()?),
            ColumnType::Int8 => Self::Int8(any.downcast_ref()?),
            ColumnType::Float64 => Self::Float64(any.downcast_ref()?),
            ColumnType::Float32 => Self::Float32(any.downcast_ref()?),
            ColumnType::Bool => Self::Bool(any.downcast_ref()?),
            ColumnType::Date => Self::Date(any.downcast_ref()?),
            ColumnType::Timestamp => Self::Timestamp(any.downcast_ref()?),
            ColumnType::Bytes => Self::Bytes(any.downcast_ref()?),
            ColumnType::Decimal { scale, .. } => {
                let array: &Decimal128Array = any.downcast_ref()?;
                if array.scale() != *scale as i8 {
                    return None;
                }
                Self::Decimal(array, *scale)
            }
            ColumnType::List(item) => {
                let list: &ListArray = any.downcast_ref()?;
                Self::List(list, Box::new(Self::new(list.values(), &item.ty)?))
            }
            ColumnType::Record(fields) => {
                let record: &StructArray = any.downcast_ref()?;
                if record.num_columns() != fields.len() {
                    return None;
                }
                Self::Record(
                    record,
                    fields
                        .iter()
                        .zip(record.columns())
                        .map(|((name, typed), column)| {
                            let mut name = serde_json::to_vec(name).ok()?;
                            name.push(b':');
                            Some((name, Self::new(column, &typed.ty)?))
                        })
                        .collect::<Option<_>>()?,
                )
            }
        })
    }

    fn array(&self) -> &'a dyn Array {
        match self {
            Self::Text(array) => *array,
            Self::Int64(array) => *array,
            Self::Int32(array) => *array,
            Self::Int16(array) => *array,
            Self::Int8(array) => *array,
            Self::Float64(array) => *array,
            Self::Float32(array) => *array,
            Self::Bool(array) => *array,
            Self::Date(array) => *array,
            Self::Timestamp(array) => *array,
            Self::Bytes(array) => *array,
            Self::Decimal(array, _) => *array,
            Self::List(array, _) => *array,
            Self::Record(array, _) => *array,
        }
    }

    pub(crate) fn write(&self, index: usize, out: &mut Vec<u8>) {
        if self.array().is_null(index) {
            out.extend_from_slice(b"null");
            return;
        }
        match self {
            Self::Text(array) => json(out, array.value(index)),
            Self::Int64(array) => json(out, &array.value(index)),
            Self::Int32(array) => json(out, &array.value(index)),
            Self::Int16(array) => json(out, &array.value(index)),
            Self::Int8(array) => json(out, &array.value(index)),
            Self::Bool(array) => json(out, &array.value(index)),
            Self::Float64(array) => {
                let value = array.value(index);
                match values::float_word(value) {
                    Some(word) => json(out, word),
                    None => json(out, &value),
                }
            }
            Self::Float32(array) => {
                // As a number of 64 bits, which is what an ORM reads from Arrow too.
                let value = f64::from(array.value(index));
                match values::float_word(value) {
                    Some(word) => json(out, word),
                    None => json(out, &value),
                }
            }
            Self::Date(array) => quoted(out, |text| {
                let _ = values::write_date(array.value(index), text);
            }),
            Self::Timestamp(array) => quoted(out, |text| {
                let _ = values::write_timestamp(array.value(index), text);
            }),
            Self::Decimal(array, scale) => quoted(out, |text| {
                values::write_decimal(array.value(index), *scale, text);
            }),
            Self::Bytes(array) => {
                let mut text = String::new();
                values::write_bytes(array.value(index), &mut text);
                quoted(out, |out| out.push_str(&text));
            }
            Self::List(array, items) => {
                let offsets = array.value_offsets();
                items.write_all(offsets[index] as usize..offsets[index + 1] as usize, out);
            }
            Self::Record(_, fields) => {
                out.push(b'{');
                for (position, (name, cells)) in fields.iter().enumerate() {
                    if position != 0 {
                        out.push(b',');
                    }
                    out.extend_from_slice(name);
                    cells.write(index, out);
                }
                out.push(b'}');
            }
        }
    }

    /// A JSON list of the values.
    pub(crate) fn write_all(&self, rows: std::ops::Range<usize>, out: &mut Vec<u8>) {
        out.push(b'[');
        self.write_items(rows, true, out);
        out.push(b']');
    }

    pub(super) fn write_items(&self, rows: std::ops::Range<usize>, first: bool, out: &mut Vec<u8>) {
        for index in rows.clone() {
            if !first || index != rows.start {
                out.push(b',');
            }
            self.write(index, out);
        }
    }
}

fn json<T: serde::Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) {
    serde_json::to_writer(out, value).expect("a plain value and a Vec");
}

/// Text that needs no escapes, such as a date.
fn quoted(out: &mut Vec<u8>, write: impl FnOnce(&mut String)) {
    let mut text = String::new();
    write(&mut text);
    write!(out, "\"{text}\"").expect("a Vec");
}
