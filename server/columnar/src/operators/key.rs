//! Keys that compare as numbers or bytes in the order of the rows they stand for.
//!
//! Columns whose values fit together in 128 bits become one number for each row. Others become
//! bytes. Two rows have the same key when all their values are the same, with every empty value,
//! every NaN and both zeros being one value.

use std::cmp::Ordering;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt32Type,
};
use arrow_array::{Array, ArrayRef, ListArray, StructArray, UInt32Array};
use arrow_schema::{DataType, TimeUnit};

use crate::{Error, Result};

/// One column of an order. Empty values are last unless `nulls_first`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct By {
    pub column: usize,
    pub descending: bool,
    pub nulls_first: bool,
}

impl By {
    pub const fn asc(column: usize) -> Self {
        Self {
            column,
            descending: false,
            nulls_first: false,
        }
    }

    pub const fn desc(column: usize) -> Self {
        Self {
            column,
            descending: true,
            nulls_first: false,
        }
    }
}

const SIGN: u64 = 1 << 63;

/// Bits of a value's code, or `None` when its size varies. Refuses types no operator can compare.
pub(super) fn bits(kind: &DataType) -> Result<Option<u32>> {
    Ok(Some(match kind {
        DataType::Boolean => 1,
        DataType::Int8 => 8,
        DataType::Int16 => 16,
        DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => 32,
        DataType::Int64 | DataType::Float64 | DataType::Timestamp(..) => 64,
        DataType::Decimal128(digits, _) => {
            128 - (2 * 10u128.pow(u32::from(*digits)) - 1).leading_zeros()
        }
        DataType::Utf8 | DataType::Binary => return Ok(None),
        DataType::List(item) => {
            bits(item.data_type())?;
            return Ok(None);
        }
        DataType::Struct(fields) => {
            for field in fields {
                bits(field.data_type())?;
            }
            return Ok(None);
        }
        other => {
            return Err(Error::Type(format!(
                "a column of type {other} is not supported"
            )));
        }
    }))
}

fn code64(value: f64, exact: bool) -> u64 {
    let value = if value.is_nan() {
        f64::NAN
    } else if !exact && value == 0.0 {
        0.0
    } else {
        value
    };
    let bits = value.to_bits();
    if bits & SIGN == 0 { bits | SIGN } else { !bits }
}

fn code32(value: f32, exact: bool) -> u32 {
    let value = if value.is_nan() {
        f32::NAN
    } else if !exact && value == 0.0 {
        0.0
    } else {
        value
    };
    let bits = value.to_bits();
    if bits >> 31 == 0 {
        bits | 1 << 31
    } else {
        !bits
    }
}

/// Gives each row's value as a number with the same order. Rows without a value get any number.
/// `exact` keeps the two zeros apart.
pub(super) fn codes(
    array: &dyn Array,
    rows: Range<usize>,
    exact: bool,
    mut put: impl FnMut(usize, u128),
) -> Result<()> {
    macro_rules! each {
        ($kind:ty, $code:expr) => {{
            let first = rows.start;
            let values = &array.as_primitive::<$kind>().values()[rows];
            for (at, value) in values.iter().enumerate() {
                put(first + at, u128::from($code(*value)));
            }
        }};
    }
    let signed = |value: i64| value as u64 ^ SIGN;
    match array.data_type() {
        DataType::Boolean => {
            let values = array.as_boolean().values();
            for row in rows {
                put(row, u128::from(values.value(row)));
            }
        }
        DataType::Int8 => each!(Int8Type, |v: i8| v as u8 ^ 0x80),
        DataType::Int16 => each!(Int16Type, |v: i16| v as u16 ^ 0x8000),
        DataType::Int32 => each!(Int32Type, |v: i32| v as u32 ^ 1 << 31),
        DataType::UInt32 => each!(UInt32Type, |v: u32| v),
        DataType::Date32 => each!(Date32Type, |v: i32| v as u32 ^ 1 << 31),
        DataType::Int64 => each!(Int64Type, signed),
        DataType::Float32 => each!(Float32Type, |v| code32(v, exact)),
        DataType::Float64 => each!(Float64Type, |v| code64(v, exact)),
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => each!(TimestampSecondType, signed),
            TimeUnit::Millisecond => each!(TimestampMillisecondType, signed),
            TimeUnit::Microsecond => each!(TimestampMicrosecondType, signed),
            TimeUnit::Nanosecond => each!(TimestampNanosecondType, signed),
        },
        DataType::Decimal128(digits, _) => {
            let edge = 10i128.pow(u32::from(*digits));
            let first = rows.start;
            let values = &array.as_primitive::<Decimal128Type>().values()[rows];
            let mut wide = false;
            for (at, value) in values.iter().enumerate() {
                let fits = value.unsigned_abs() < edge as u128;
                wide |= !fits && array.is_valid(first + at);
                put(first + at, value.wrapping_add(edge) as u128);
            }
            if wide {
                return Err(Error::Type(format!(
                    "a decimal has more than {digits} digits"
                )));
            }
        }
        other => return Err(Error::Type(format!("{other} has no fixed size"))),
    }
    Ok(())
}

/// Offsets and bytes of a column of text or bytes.
pub(super) fn text(array: &dyn Array) -> Option<(&[i32], &[u8])> {
    match array.data_type() {
        DataType::Utf8 => {
            let array = array.as_string::<i32>();
            Some((array.value_offsets(), array.value_data()))
        }
        DataType::Binary => {
            let array = array.as_binary::<i32>();
            Some((array.value_offsets(), array.value_data()))
        }
        _ => None,
    }
}

const VALUE: u8 = 1;

/// Turns the columns of an order into keys.
#[derive(Debug)]
pub(super) struct Encoder {
    by: Vec<(By, Option<u32>)>,
    fixed: bool,
    exact: bool,
}

impl Encoder {
    pub fn new<'a>(
        kinds: impl Fn(usize) -> &'a DataType,
        by: impl IntoIterator<Item = By>,
    ) -> Result<Self> {
        let by = by
            .into_iter()
            .map(|by| Ok((by, bits(kinds(by.column))?)))
            .collect::<Result<Vec<_>>>()?;
        let total = by
            .iter()
            .try_fold(0, |sum, (_, bits)| Some(sum + (*bits)? + 1));
        Ok(Self {
            fixed: total.is_some_and(|bits| bits <= 128),
            by,
            exact: false,
        })
    }

    /// Keeps apart what is equal in an order but not the same, such as the two zeros.
    pub fn exact(mut self) -> Self {
        self.exact = true;
        self
    }

    pub fn fixed(&self) -> bool {
        self.fixed
    }

    pub fn encode(&self, columns: &[ArrayRef], rows: usize) -> Result<Keys> {
        if self.fixed {
            self.numbers(columns, rows)
        } else {
            self.bytes(columns, rows)
        }
    }

    fn numbers(&self, columns: &[ArrayRef], rows: usize) -> Result<Keys> {
        let mut out = vec![0u128; rows];
        for (by, bits) in &self.by {
            let array = columns[by.column].as_ref();
            let bits = bits.expect("a fixed key has only fixed columns");
            let flip = if by.descending { (1 << bits) - 1 } else { 0 };
            let (value, null) = if by.nulls_first {
                (1 << bits, 0)
            } else {
                (0, 1 << bits)
            };
            match array.nulls().filter(|nulls| nulls.null_count() > 0) {
                None => codes(array, 0..rows, self.exact, |row, code| {
                    out[row] = out[row] << bits << 1 | code ^ flip | value;
                })?,
                Some(nulls) => codes(array, 0..rows, self.exact, |row, code| {
                    let code = if nulls.is_valid(row) {
                        code ^ flip | value
                    } else {
                        null
                    };
                    out[row] = out[row] << bits << 1 | code;
                })?,
            }
        }
        Ok(Keys::Numbers(out))
    }

    fn bytes(&self, columns: &[ArrayRef], rows: usize) -> Result<Keys> {
        enum Source<'a> {
            Fixed(usize),
            /// `open` text is the last of the key and needs no end.
            Text {
                offsets: &'a [i32],
                bytes: &'a [u8],
                zeros: bool,
                open: bool,
            },
            Nested(Packed),
        }
        let mut offsets = vec![0usize; rows + 1];
        let mut sources = Vec::with_capacity(self.by.len());
        for (at, (by, bits)) in self.by.iter().enumerate() {
            let array = columns[by.column].as_ref();
            let sizes = &mut offsets[1..];
            sources.push(if let Some(bits) = bits {
                let width = bits.div_ceil(8) as usize;
                sizes.iter_mut().for_each(|size| *size += 1 + width);
                Source::Fixed(width)
            } else if let Some((starts, bytes)) = text(array) {
                let used = &bytes[starts[0] as usize..starts[rows] as usize];
                let zeros = used
                    .chunks(64)
                    .any(|part| part.iter().fold(false, |a, b| a | (*b == 0)));
                let open = at + 1 == self.by.len() && !by.descending;
                for (row, size) in sizes.iter_mut().enumerate() {
                    *size += 1;
                    if array.is_valid(row) {
                        let value = &bytes[starts[row] as usize..starts[row + 1] as usize];
                        *size += value.len();
                        if !open {
                            *size += 2;
                            if zeros {
                                *size += value.iter().filter(|byte| **byte == 0).count();
                            }
                        }
                    }
                }
                Source::Text {
                    offsets: starts,
                    bytes,
                    zeros,
                    open,
                }
            } else {
                let mut packed = Packed {
                    data: Vec::new(),
                    offsets: vec![0],
                };
                for (row, size) in sizes.iter_mut().enumerate() {
                    let start = packed.data.len();
                    nested(array, row, self.exact, &mut packed.data)?;
                    packed.offsets.push(packed.data.len());
                    *size += packed.data.len() - start;
                }
                Source::Nested(packed)
            });
        }
        for row in 0..rows {
            offsets[row + 1] += offsets[row];
        }
        // Views read 16 bytes from any start.
        let mut data = vec![0u8; offsets[rows] + 16];
        let mut at = offsets[..rows].to_vec();
        for ((by, _), source) in self.by.iter().zip(&sources) {
            let array = columns[by.column].as_ref();
            let nulls = array.nulls().filter(|nulls| nulls.null_count() > 0);
            let valid = |row: usize| nulls.is_none_or(|nulls| nulls.is_valid(row));
            let null = if by.nulls_first { VALUE - 1 } else { VALUE + 1 };
            match source {
                Source::Fixed(width) => codes(array, 0..rows, self.exact, |row, code| {
                    let start = at[row];
                    at[row] += 1 + width;
                    if valid(row) {
                        let code = if by.descending { !code } else { code };
                        data[start] = VALUE;
                        data[start + 1..start + 1 + width]
                            .copy_from_slice(&code.to_be_bytes()[16 - width..]);
                    } else {
                        data[start] = null;
                    }
                })?,
                Source::Text {
                    offsets,
                    bytes,
                    zeros,
                    open,
                } => {
                    for row in 0..rows {
                        let start = at[row];
                        if !valid(row) {
                            data[start] = null;
                            at[row] += 1;
                            continue;
                        }
                        data[start] = VALUE;
                        let value = &bytes[offsets[row] as usize..offsets[row + 1] as usize];
                        let mut end = start + 1;
                        if *zeros && !open {
                            for byte in value {
                                data[end] = *byte;
                                end += 1;
                                if *byte == 0 {
                                    data[end] = 0xff;
                                    end += 1;
                                }
                            }
                        } else {
                            data[end..end + value.len()].copy_from_slice(value);
                            end += value.len();
                        }
                        if !open {
                            end += 2;
                        }
                        if by.descending {
                            data[start + 1..end]
                                .iter_mut()
                                .for_each(|byte| *byte = !*byte);
                        }
                        at[row] = end;
                    }
                }
                Source::Nested(packed) => {
                    for (row, at) in at.iter_mut().enumerate() {
                        let value = packed.row(row);
                        let out = &mut data[*at..*at + value.len()];
                        out.copy_from_slice(value);
                        if !valid(row) {
                            out[0] = null;
                        } else if by.descending {
                            out[1..].iter_mut().for_each(|byte| *byte = !*byte);
                        }
                        *at += value.len();
                    }
                }
            }
        }
        Ok(Keys::Bytes(Packed { data, offsets }))
    }
}

fn nested(array: &dyn Array, row: usize, exact: bool, out: &mut Vec<u8>) -> Result<()> {
    if array.is_null(row) {
        out.push(VALUE + 1);
        return Ok(());
    }
    out.push(VALUE);
    if let Some((offsets, bytes)) = text(array) {
        for byte in &bytes[offsets[row] as usize..offsets[row + 1] as usize] {
            out.push(*byte);
            if *byte == 0 {
                out.push(0xff);
            }
        }
        out.extend([0, 0]);
        return Ok(());
    }
    match array.data_type() {
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            for item in offsets[row]..offsets[row + 1] {
                nested(list.values(), item as usize, exact, out)?;
            }
            out.push(VALUE - 1);
        }
        DataType::Struct(_) => {
            for column in array.as_struct().columns() {
                nested(column, row, exact, out)?;
            }
        }
        kind => {
            let width = bits(kind)?.unwrap_or(0).div_ceil(8) as usize;
            codes(array, row..row + 1, exact, |_, code| {
                out.extend_from_slice(&code.to_be_bytes()[16 - width..]);
            })?;
        }
    }
    Ok(())
}

/// Byte keys one after the other, with 16 zeros at the end.
#[derive(Debug)]
pub(super) struct Packed {
    pub data: Vec<u8>,
    pub offsets: Vec<usize>,
}

impl Packed {
    pub fn row(&self, row: usize) -> &[u8] {
        &self.data[self.offsets[row]..self.offsets[row + 1]]
    }

    /// The first 16 bytes of a row, with zeros after a shorter one.
    pub fn head(&self, row: usize) -> u128 {
        let (start, end) = (self.offsets[row], self.offsets[row + 1]);
        let bytes: [u8; 16] = self.data[start..start + 16].try_into().expect("16 bytes");
        let head = u128::from_be_bytes(bytes);
        let len = end - start;
        if len >= 16 {
            head
        } else {
            head & !(u128::MAX >> (8 * len))
        }
    }
}

/// The keys of a batch.
#[derive(Debug)]
pub(super) enum Keys {
    Numbers(Vec<u128>),
    Bytes(Packed),
}

impl Keys {
    pub fn compare(&self, row: usize, other: &Self, at: usize) -> Ordering {
        match (self, other) {
            (Self::Numbers(a), Self::Numbers(b)) => a[row].cmp(&b[at]),
            (Self::Bytes(a), Self::Bytes(b)) => a.row(row).cmp(b.row(at)),
            _ => unreachable!("keys of one encoder"),
        }
    }

    pub fn same(&self, row: usize, other: &Self, at: usize) -> bool {
        match (self, other) {
            (Self::Numbers(a), Self::Numbers(b)) => a[row] == b[at],
            (Self::Bytes(a), Self::Bytes(b)) => a.row(row) == b.row(at),
            _ => unreachable!("keys of one encoder"),
        }
    }

    /// One row as keys of their own.
    pub fn only(&self, row: usize) -> Self {
        match self {
            Self::Numbers(keys) => Self::Numbers(vec![keys[row]]),
            Self::Bytes(keys) => {
                let mut data = keys.row(row).to_vec();
                let end = data.len();
                data.resize(end + 16, 0);
                Self::Bytes(Packed {
                    data,
                    offsets: vec![0, end],
                })
            }
        }
    }

    pub fn size(&self) -> usize {
        match self {
            Self::Numbers(keys) => keys.len() * 16,
            Self::Bytes(keys) => keys.data.len() + keys.offsets.len() * 8,
        }
    }

    /// A hash of each row that is the same on every machine. `seed` gives independent ones.
    pub fn hashes(&self, seed: u64) -> Vec<u64> {
        match self {
            Self::Numbers(keys) => keys.iter().map(|key| hash(*key, seed)).collect(),
            Self::Bytes(keys) => (0..keys.offsets.len() - 1)
                .map(|row| hash_bytes(keys.row(row), seed))
                .collect(),
        }
    }
}

const K: [u64; 3] = [
    0x9e37_79b9_7f4a_7c15,
    0xe703_7ed1_a0b4_28db,
    0x8ebc_6af0_9c88_c6e3,
];

fn mix(a: u64, b: u64) -> u64 {
    let product = u128::from(a) * u128::from(b);
    product as u64 ^ (product >> 64) as u64
}

pub(super) fn hash(key: u128, seed: u64) -> u64 {
    let seed = seed.wrapping_mul(K[2]);
    mix(
        mix(key as u64 ^ K[0] ^ seed, (key >> 64) as u64 ^ K[1]) ^ seed,
        K[2],
    )
}

pub(super) fn hash_bytes(bytes: &[u8], seed: u64) -> u64 {
    let mut state = seed.wrapping_mul(K[2]) ^ K[0] ^ bytes.len() as u64;
    let mut parts = bytes.chunks_exact(16);
    for part in &mut parts {
        let part = u128::from_le_bytes(part.try_into().expect("16 bytes"));
        state = mix(part as u64 ^ state, (part >> 64) as u64 ^ K[1]);
    }
    let mut last = [0u8; 16];
    last[..parts.remainder().len()].copy_from_slice(parts.remainder());
    let last = u128::from_le_bytes(last);
    mix(
        mix(last as u64 ^ state, (last >> 64) as u64 ^ K[1]) ^ state,
        K[2],
    )
}

/// Makes every NaN the same one and, with `zeros`, both zeros the positive one. Clears what is
/// behind empty values. So what stands for a group does not depend on which row came first.
pub(super) fn canonical(array: &ArrayRef, zeros: bool) -> Result<ArrayRef> {
    let array = &match array.nulls().filter(|nulls| nulls.null_count() > 0) {
        Some(nulls) => {
            // `take` gives zeros only where the empty index is outside the array.
            let rows = nulls.iter().enumerate();
            let rows = rows.map(|(row, valid)| if valid { row as u32 } else { u32::MAX });
            let rows = UInt32Array::new(rows.collect(), Some(nulls.clone()));
            arrow_select::take::take(array, &rows, None)?
        }
        None => Arc::clone(array),
    };
    Ok(match array.data_type() {
        DataType::Float64 => Arc::new(array.as_primitive::<Float64Type>().unary::<_, Float64Type>(
            |v| {
                if v.is_nan() {
                    f64::NAN
                } else if zeros {
                    v + 0.0
                } else {
                    v
                }
            },
        )),
        DataType::Float32 => Arc::new(array.as_primitive::<Float32Type>().unary::<_, Float32Type>(
            |v| {
                if v.is_nan() {
                    f32::NAN
                } else if zeros {
                    v + 0.0
                } else {
                    v
                }
            },
        )),
        DataType::List(item) => {
            let list = array.as_list::<i32>();
            let items = canonical(list.values(), zeros)?;
            let offsets = list.offsets().clone();
            Arc::new(ListArray::try_new(
                Arc::clone(item),
                offsets,
                items,
                list.nulls().cloned(),
            )?)
        }
        DataType::Struct(fields) => {
            let record = array.as_struct();
            let columns = record
                .columns()
                .iter()
                .map(|column| canonical(column, zeros))
                .collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(
                fields.clone(),
                columns,
                record.nulls().cloned(),
            )?)
        }
        _ => Arc::clone(array),
    })
}
