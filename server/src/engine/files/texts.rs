//! The values of a CSV or JSON file as their text, and then in the types they should have.
use crate::{
    columns::{data_type, invalid},
    protocol::{ColumnType, ProtocolError},
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float32Array, Int64Array, ListArray, RecordBatch,
    StringArray, StructArray,
    cast::AsArray,
    types::{Date32Type, Int8Type, Int16Type, Int32Type, Int64Type},
};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema};
use nabedra_columnar::functions::{Expr, Literal};
use std::sync::Arc;

/// Values as they are in the file. A value inside a list or a record knows the row it belongs to.
pub(super) struct Texts {
    pub ty: ColumnType,
    valid: Vec<bool>,
    kind: Kind,
}

enum Kind {
    Value {
        ends: Vec<i32>,
        bytes: Vec<u8>,
        rows: Option<Vec<u32>>,
    },
    List {
        ends: Vec<i32>,
        items: Box<Texts>,
    },
    Record(Vec<(String, Texts)>),
}

/// A value that isn't of the type of its column.
pub(super) struct Wrong {
    pub row: usize,
    pub value: String,
    pub ty: String,
}

impl Texts {
    pub fn new(ty: &ColumnType) -> Self {
        Self::of(ty, false)
    }

    fn of(ty: &ColumnType, inside: bool) -> Self {
        let kind = match ty {
            ColumnType::List(item) => Kind::List {
                ends: vec![0],
                items: Box::new(Self::of(&item.ty, true)),
            },
            ColumnType::Record(fields) => Kind::Record(
                fields
                    .iter()
                    .map(|(name, one)| (name.clone(), Self::of(&one.ty, true)))
                    .collect(),
            ),
            _ => Kind::Value {
                ends: vec![0],
                bytes: Vec::new(),
                rows: inside.then(Vec::new),
            },
        };
        Self {
            ty: ty.clone(),
            valid: Vec::new(),
            kind,
        }
    }

    pub fn len(&self) -> usize {
        self.valid.len()
    }

    pub fn empty(&mut self, row: usize) {
        self.valid.push(false);
        match &mut self.kind {
            Kind::Value { ends, bytes, rows } => {
                ends.push(bytes.len() as i32);
                rows.iter_mut().for_each(|rows| rows.push(row as u32));
            }
            Kind::List { ends, items } => ends.push(items.len() as i32),
            Kind::Record(fields) => fields.iter_mut().for_each(|(_, one)| one.empty(row)),
        }
    }

    /// A value whose text `write` adds. Lists and records have none.
    pub fn value(&mut self, row: usize, write: impl FnOnce(&mut Vec<u8>)) {
        let Kind::Value { ends, bytes, rows } = &mut self.kind else {
            return self.empty(row);
        };
        write(bytes);
        ends.push(bytes.len() as i32);
        rows.iter_mut().for_each(|rows| rows.push(row as u32));
        self.valid.push(true);
    }

    pub fn items(&mut self) -> Option<&mut Texts> {
        match &mut self.kind {
            Kind::List { items, .. } => Some(items),
            _ => None,
        }
    }

    pub fn fields(&mut self) -> Option<&mut Vec<(String, Texts)>> {
        match &mut self.kind {
            Kind::Record(fields) => Some(fields),
            _ => None,
        }
    }

    /// The end of a list or a record whose parts were added.
    pub fn close(&mut self, valid: bool) {
        if let Kind::List { ends, items } = &mut self.kind {
            ends.push(items.len() as i32);
        }
        self.valid.push(valid);
    }

    /// The values in their type, and those that couldn't be converted, which are empty.
    pub fn finish(self, wrong: &mut Vec<Wrong>) -> Result<ArrayRef, ProtocolError> {
        let nulls = NullBuffer::from(self.valid);
        let nulls = (nulls.null_count() != 0).then_some(nulls);
        let failed = |error: arrow_schema::ArrowError| invalid(format!("a file: {error}"));
        Ok(match self.kind {
            Kind::Value { ends, bytes, rows } => {
                let ends = OffsetBuffer::new(ScalarBuffer::from(ends));
                let texts =
                    StringArray::try_new(ends, Buffer::from_vec(bytes), nulls).map_err(failed)?;
                let values = convert(&texts, &self.ty)?;
                if values.null_count() > texts.null_count() {
                    let bad = (0..texts.len())
                        .filter(|at| values.is_null(*at) && !texts.is_null(*at))
                        .map(|at| Wrong {
                            row: rows.as_ref().map_or(at, |rows| rows[at] as usize),
                            value: nabedra_protocol::types::shorten(texts.value(at)),
                            ty: self.ty.to_string(),
                        });
                    wrong.extend(bad);
                }
                values
            }
            Kind::List { ends, items } => {
                let DataType::List(field) = data_type(&self.ty) else {
                    unreachable!("a list")
                };
                let ends = OffsetBuffer::new(ScalarBuffer::from(ends));
                let items = items.finish(wrong)?;
                Arc::new(ListArray::try_new(field, ends, items, nulls).map_err(failed)?)
            }
            Kind::Record(fields) => {
                let DataType::Struct(types) = data_type(&self.ty) else {
                    unreachable!("a record")
                };
                let count = nulls.as_ref().map(NullBuffer::len);
                let columns = fields
                    .into_iter()
                    .map(|(_, one)| one.finish(wrong))
                    .collect::<Result<Vec<_>, _>>()?;
                let _ = count;
                Arc::new(StructArray::try_new(types, columns, nulls).map_err(failed)?)
            }
        })
    }
}

/// Texts in a type, empty where one isn't a value of it.
pub(super) fn convert(texts: &StringArray, ty: &ColumnType) -> Result<ArrayRef, ProtocolError> {
    let by = |function: &str, options: Vec<Literal>| -> Result<ArrayRef, ProtocolError> {
        let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
        let mut args = vec![Expr::Column(0)];
        args.extend(options.into_iter().map(Expr::Literal));
        args.push(Expr::Literal(Literal::Text("null".into())));
        let call = Expr::Call {
            function: function.into(),
            args,
        };
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(texts.clone())])
            .map_err(|error| invalid(error.to_string()))?;
        call.bind(&schema)
            .and_then(|call| call.evaluate(&batch))
            .map_err(|error| invalid(error.to_string()))
    };
    Ok(match ty {
        ColumnType::Utf8 => Arc::new(texts.clone()),
        ColumnType::Bool => by("to_bool", Vec::new())?,
        ColumnType::Float64 => {
            let found = by("to_float", Vec::new())?;
            // 1e999 is no number that a float has.
            let finite = found.as_primitive::<arrow_array::types::Float64Type>();
            if finite.values().iter().any(|value| value.is_infinite()) {
                let kept = finite.iter().enumerate().map(|(at, value)| {
                    value.filter(|value| !value.is_infinite() || is_word(texts.value(at)))
                });
                return Ok(Arc::new(arrow_array::Float64Array::from_iter(kept)));
            }
            found
        }
        ColumnType::Float32 => Arc::new(Float32Array::from_iter(texts.iter().map(|text| {
            let text = text?.trim();
            let value: f32 = text.parse().ok()?;
            (!value.is_infinite() || is_word(text)).then_some(value)
        }))),
        ColumnType::Date => {
            let found = by("to_date", vec![Literal::Null(DataType::Null)])?;
            let days = found.as_primitive::<Date32Type>();
            Arc::new(days.unary_opt::<_, Date32Type>(|day| {
                let range = nabedra_protocol::values::MIN_DATE..=nabedra_protocol::values::MAX_DATE;
                range.contains(&day).then_some(day)
            }))
        }
        ColumnType::Timestamp => by("to_timestamp", vec![Literal::Null(DataType::Null)])?,
        ColumnType::Decimal { digits, scale } => by(
            "to_decimal",
            vec![
                Literal::Int(i64::from(*digits)),
                Literal::Int(i64::from(*scale)),
            ],
        )?,
        ColumnType::Bytes => {
            let mut values = Vec::with_capacity(texts.len());
            for text in texts {
                values.push(text.and_then(bytes));
            }
            Arc::new(BinaryArray::from_iter(values))
        }
        ColumnType::Int8 | ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64 => {
            let found = by("to_int", Vec::new())?;
            let mut found = found.as_primitive::<Int64Type>().clone();
            if found.null_count() > texts.null_count() {
                let every = found.iter().zip(texts);
                found = Int64Array::from_iter(every.map(|(value, text)| value.or(whole(text?))));
            }
            match ty {
                ColumnType::Int8 => {
                    Arc::new(found.unary_opt::<_, Int8Type>(|value| value.try_into().ok()))
                }
                ColumnType::Int16 => {
                    Arc::new(found.unary_opt::<_, Int16Type>(|value| value.try_into().ok()))
                }
                ColumnType::Int32 => {
                    Arc::new(found.unary_opt::<_, Int32Type>(|value| value.try_into().ok()))
                }
                _ => Arc::new(found),
            }
        }
        ColumnType::List(_) | ColumnType::Record(_) => {
            Arc::new(BooleanArray::new_null(texts.len()))
        }
    })
}

fn is_word(text: &str) -> bool {
    text.bytes().any(|byte| matches!(byte, b'n' | b'N'))
}

/// A whole number that is written as `12.0` or `1.2e1`.
fn whole(text: &str) -> Option<i64> {
    let text = text.trim();
    let (number, power) = match text.split_once(['e', 'E']) {
        Some((number, power)) => (number, power.parse::<i32>().ok()?),
        None => (text, 0),
    };
    let (sign, number) = match number.strip_prefix('-') {
        Some(number) => (-1, number),
        None => (1, number.strip_prefix('+').unwrap_or(number)),
    };
    let (before, after) = number.split_once('.').unwrap_or((number, ""));
    if before.len() + after.len() == 0 {
        return None;
    }
    let mut value: i128 = 0;
    let places = before.len() as i64 + i64::from(power);
    for (at, digit) in before.bytes().chain(after.bytes()).enumerate() {
        if !digit.is_ascii_digit() {
            return None;
        }
        if (at as i64) < places {
            value = value.checked_mul(10)? + i128::from(digit - b'0');
        } else if digit != b'0' {
            return None;
        }
    }
    let missing = places - (before.len() + after.len()) as i64;
    if value != 0 && missing > 0 {
        value = value.checked_mul(10i128.checked_pow(u32::try_from(missing).ok()?)?)?;
    }
    i64::try_from(sign * value).ok()
}

/// Bytes as DuckDB writes them: ASCII as it is, and any other as `\xAB`.
fn bytes(text: &str) -> Option<Vec<u8>> {
    let mut found = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let [first, after @ ..] = rest {
        rest = after;
        match first {
            b'\\' => {
                let [b'x' | b'X', high, low, after @ ..] = rest else {
                    return None;
                };
                let digit = |byte: u8| (byte as char).to_digit(16);
                found.push((digit(*high)? * 16 + digit(*low)?) as u8);
                rest = after;
            }
            0x80.. => return None,
            byte => found.push(*byte),
        }
    }
    Some(found)
}
