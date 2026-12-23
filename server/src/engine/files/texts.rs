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
    /// For what is inside a list or a record.
    rows: Option<Vec<u32>>,
    kind: Kind,
}

enum Kind {
    Value { ends: Vec<i32>, bytes: Vec<u8> },
    List { ends: Vec<i32>, items: Box<Texts> },
    Record(Vec<(String, Texts)>),
}

/// A value that isn't of the type of its column.
pub(super) struct Wrong {
    pub row: usize,
    pub problem: String,
}

/// The same type with every part of it nullable, as values are before the bad rows are gone.
pub(crate) fn relaxed(ty: &ColumnType) -> ColumnType {
    match ty {
        ColumnType::List(item) => ColumnType::List(Box::new(relaxed(&item.ty).with(true))),
        ColumnType::Record(fields) => {
            let every = fields.iter();
            let every = every.map(|(name, one)| (name.clone(), relaxed(&one.ty).with(true)));
            ColumnType::Record(every.collect())
        }
        plain => plain.clone(),
    }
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
            },
        };
        Self {
            ty: ty.clone(),
            valid: Vec::new(),
            rows: inside.then(Vec::new),
            kind,
        }
    }

    /// Only what says where values were.
    fn shell(ty: &ColumnType, rows: Option<Vec<u32>>) -> Self {
        Self {
            rows,
            ..Self::of(ty, true)
        }
    }

    pub fn len(&self) -> usize {
        self.valid.len()
    }

    pub fn empty(&mut self, row: usize) {
        self.valid.push(false);
        self.rows.iter_mut().for_each(|rows| rows.push(row as u32));
        match &mut self.kind {
            Kind::Value { ends, bytes } => ends.push(bytes.len() as i32),
            Kind::List { ends, items } => ends.push(items.len() as i32),
            Kind::Record(fields) => fields.iter_mut().for_each(|(_, one)| one.empty(row)),
        }
    }

    /// A value whose text `write` adds. Lists and records have none.
    pub fn value(&mut self, row: usize, write: impl FnOnce(&mut Vec<u8>)) {
        let Kind::Value { ends, bytes } = &mut self.kind else {
            return self.empty(row);
        };
        write(bytes);
        ends.push(bytes.len() as i32);
        self.rows.iter_mut().for_each(|rows| rows.push(row as u32));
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
    pub fn close(&mut self, row: usize, valid: bool) {
        self.rows.iter_mut().for_each(|rows| rows.push(row as u32));
        if let Kind::List { ends, items } = &mut self.kind {
            ends.push(items.len() as i32);
        }
        self.valid.push(valid);
    }

    /// What is empty inside a list or a record that can't have it.
    fn check(&self, nullable: bool, values: &ArrayRef, name: &str, wrong: &mut Vec<Wrong>) {
        let (false, Some(rows)) = (nullable, &self.rows) else {
            return;
        };
        let empty = (0..values.len()).filter(|at| values.is_null(*at));
        wrong.extend(empty.map(|at| Wrong {
            row: rows[at] as usize,
            problem: format!("{name} is empty, and its type is {}", self.ty),
        }));
    }

    /// The values in their type with every part nullable, and those that couldn't be converted, which are
    /// empty.
    pub fn finish(mut self, wrong: &mut Vec<Wrong>) -> Result<ArrayRef, ProtocolError> {
        let ty = relaxed(&self.ty);
        let is_there = std::mem::take(&mut self.valid);
        let nulls = NullBuffer::from(is_there.as_slice());
        let nulls = (nulls.null_count() != 0).then_some(nulls);
        let failed = |error: arrow_schema::ArrowError| invalid(format!("a file: {error}"));
        Ok(match self.kind {
            Kind::Value { ends, bytes } => {
                let ends = OffsetBuffer::new(ScalarBuffer::from(ends));
                let texts =
                    StringArray::try_new(ends, Buffer::from_vec(bytes), nulls).map_err(failed)?;
                let values = convert(&texts, &self.ty)?;
                if values.null_count() > texts.null_count() {
                    let bad = (0..texts.len())
                        .filter(|at| values.is_null(*at) && !texts.is_null(*at))
                        .map(|at| Wrong {
                            row: self.rows.as_ref().map_or(at, |rows| rows[at] as usize),
                            problem: format!(
                                "\"{}\" is no {}",
                                nabedra_protocol::types::shorten(texts.value(at)),
                                self.ty
                            ),
                        });
                    wrong.extend(bad);
                }
                values
            }
            Kind::List { ends, items } => {
                let DataType::List(field) = data_type(&ty) else {
                    unreachable!("a list")
                };
                let ends = OffsetBuffer::new(ScalarBuffer::from(ends));
                let ColumnType::List(item) = &self.ty else {
                    unreachable!("a list")
                };
                let rows = items.rows.clone();
                let own = Self::shell(&item.ty, rows);
                let items = items.finish(wrong)?;
                own.check(item.nullable, &items, "a value of the list", wrong);
                Arc::new(ListArray::try_new(field, ends, items, nulls).map_err(failed)?)
            }
            Kind::Record(fields) => {
                let DataType::Struct(types) = data_type(&ty) else {
                    unreachable!("a record")
                };
                let ColumnType::Record(all) = &self.ty else {
                    unreachable!("a record")
                };
                let mut columns = Vec::with_capacity(fields.len());
                for ((name, one), (_, typed)) in fields.into_iter().zip(all) {
                    let own = Self::shell(&typed.ty, one.rows.clone());
                    let values = one.finish(wrong)?;
                    if !typed.nullable {
                        // A field is empty when its record is.
                        let there = values.nulls().map(|own| {
                            let there = is_there.iter().enumerate();
                            NullBuffer::from_iter(
                                there.map(|(at, there)| !there || own.is_valid(at)),
                            )
                        });
                        let seen = there.map(|there| {
                            Arc::new(BooleanArray::new(
                                there.inner().clone(),
                                Some(there.clone()),
                            )) as ArrayRef
                        });
                        if let Some(seen) = seen {
                            own.check(false, &seen, &format!("\"{name}\""), wrong);
                        }
                    }
                    columns.push(values);
                }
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
