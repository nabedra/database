//! Values of a batch and the loops over them.
//!
//! A loop goes over every slot, empty ones too, and the null bits are joined apart from it.
//! That way the compiler can use vector instructions.

use std::sync::Arc;

use arrow_array::types::ArrowPrimitiveType;
use arrow_array::{Array, ArrayRef, BooleanArray, PrimitiveArray, StringArray, cast::AsArray};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::DataType;

use crate::{Error, Result};

/// The values of an argument: one for each row, or one for all of them.
#[derive(Clone, Debug)]
pub(super) enum Value {
    Many(ArrayRef),
    /// An array of one value, never repeated for each row.
    One(ArrayRef),
}

impl Value {
    pub fn array(&self) -> &ArrayRef {
        match self {
            Self::Many(array) | Self::One(array) => array,
        }
    }

    /// The place of row `row` in [`Value::array`].
    #[inline(always)]
    pub fn at(&self, row: usize) -> usize {
        match self {
            Self::Many(_) => row,
            Self::One(_) => 0,
        }
    }

    /// The null bits, when they differ from row to row.
    pub fn nulls(&self) -> Option<&NullBuffer> {
        match self {
            Self::Many(array) => array.nulls().filter(|nulls| nulls.null_count() > 0),
            Self::One(_) => None,
        }
    }

    pub fn is_null(&self, row: usize) -> bool {
        absent(self.array(), self.at(row))
    }

    pub fn is_one_null(&self) -> bool {
        matches!(self, Self::One(array) if absent(array, 0))
    }

    pub fn into_array(self, rows: usize) -> Result<ArrayRef> {
        match self {
            Self::Many(array) => Ok(array),
            Self::One(array) => {
                let places = arrow_array::UInt32Array::from(vec![0; rows]);
                Ok(arrow_select::take::take(&array, &places, None)?)
            }
        }
    }

    pub fn side<P: ArrowPrimitiveType>(&self) -> Side<'_, P::Native> {
        match self {
            Self::Many(array) => Side::Many(array.as_primitive::<P>().values()),
            Self::One(array) => Side::One(array.as_primitive::<P>().value(0)),
        }
    }

    pub fn texts(&self) -> Texts<'_> {
        Texts {
            array: self.array().as_string(),
            one: matches!(self, Self::One(_)),
        }
    }
}

/// Whether a value is empty, also in an array without a type.
pub(super) fn absent(array: &ArrayRef, place: usize) -> bool {
    *array.data_type() == DataType::Null || array.is_null(place)
}

/// The rows that are empty in any of the arguments.
pub(super) fn union(args: &[Value]) -> Option<NullBuffer> {
    args.iter().fold(None, |nulls, arg| {
        NullBuffer::union(nulls.as_ref(), arg.nulls())
    })
}

#[inline(always)]
pub(super) fn is_valid(nulls: Option<&NullBuffer>, row: usize) -> bool {
    nulls.is_none_or(|nulls| nulls.is_valid(row))
}

#[derive(Clone, Copy)]
pub(super) enum Side<'a, T> {
    Many(&'a [T]),
    One(T),
}

impl<T: Copy> Side<'_, T> {
    #[inline(always)]
    pub fn at(&self, row: usize) -> T {
        match self {
            Self::Many(values) => values[row],
            Self::One(value) => *value,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Texts<'a> {
    array: &'a StringArray,
    one: bool,
}

impl<'a> Texts<'a> {
    #[inline(always)]
    pub fn at(&self, row: usize) -> &'a str {
        self.array.value(if self.one { 0 } else { row })
    }
}

/// `f` of each value.
#[inline(always)]
pub(super) fn map<A: Copy, R>(a: Side<'_, A>, rows: usize, f: impl Fn(A) -> R) -> Vec<R> {
    match a {
        Side::Many(a) => a.iter().map(|a| f(*a)).collect(),
        Side::One(a) => (0..rows).map(|_| f(a)).collect(),
    }
}

/// `f` of each pair of values.
#[inline(always)]
pub(super) fn zip<A: Copy, B: Copy, R>(
    a: Side<'_, A>,
    b: Side<'_, B>,
    rows: usize,
    f: impl Fn(A, B) -> R,
) -> Vec<R> {
    match (a, b) {
        (Side::Many(a), Side::Many(b)) => a.iter().zip(b).map(|(a, b)| f(*a, *b)).collect(),
        (Side::Many(a), Side::One(b)) => a.iter().map(|a| f(*a, b)).collect(),
        (Side::One(a), Side::Many(b)) => b.iter().map(|b| f(a, *b)).collect(),
        (Side::One(a), Side::One(b)) => (0..rows).map(|_| f(a, b)).collect(),
    }
}

/// `f` of each pair of values, which also says whether the result was wrong. Returns whether any
/// was: the caller looks again for one in a row that isn't empty.
#[inline(always)]
pub(super) fn zip_flagged<A: Copy, B: Copy, R: Copy + Default>(
    a: Side<'_, A>,
    b: Side<'_, B>,
    rows: usize,
    f: impl Fn(A, B) -> (R, bool),
) -> (Vec<R>, bool) {
    let mut out = vec![R::default(); rows];
    let mut wrong = false;
    match (a, b) {
        (Side::Many(a), Side::Many(b)) => {
            for ((out, a), b) in out.iter_mut().zip(a).zip(b) {
                let (value, bad) = f(*a, *b);
                *out = value;
                wrong |= bad;
            }
        }
        (Side::Many(a), Side::One(b)) => {
            for (out, a) in out.iter_mut().zip(a) {
                let (value, bad) = f(*a, b);
                *out = value;
                wrong |= bad;
            }
        }
        (Side::One(a), Side::Many(b)) => {
            for (out, b) in out.iter_mut().zip(b) {
                let (value, bad) = f(a, *b);
                *out = value;
                wrong |= bad;
            }
        }
        (Side::One(a), Side::One(b)) => {
            let (value, bad) = f(a, b);
            out.fill(value);
            wrong = bad;
        }
    }
    (out, wrong)
}

/// Bits of `f` for each pair of values: 64 answers as bytes first, then packed.
#[inline(always)]
pub(super) fn zip_bits<A: Copy, B: Copy>(
    a: Side<'_, A>,
    b: Side<'_, B>,
    rows: usize,
    f: impl Fn(A, B) -> bool,
) -> BooleanBuffer {
    match (a, b) {
        (Side::Many(a), Side::Many(b)) => {
            let (a, b) = (&a[..rows], &b[..rows]);
            pack(rows, |start, answers| {
                let (a, b) = (&a[start..], &b[start..]);
                for ((answer, a), b) in answers.iter_mut().zip(a).zip(b) {
                    *answer = f(*a, *b) as u8;
                }
            })
        }
        (Side::Many(a), Side::One(b)) => {
            let a = &a[..rows];
            pack(rows, |start, answers| {
                for (answer, a) in answers.iter_mut().zip(&a[start..]) {
                    *answer = f(*a, b) as u8;
                }
            })
        }
        (Side::One(a), Side::Many(b)) => {
            let b = &b[..rows];
            pack(rows, |start, answers| {
                for (answer, b) in answers.iter_mut().zip(&b[start..]) {
                    *answer = f(a, *b) as u8;
                }
            })
        }
        (Side::One(a), Side::One(b)) => {
            if f(a, b) {
                BooleanBuffer::new_set(rows)
            } else {
                BooleanBuffer::new_unset(rows)
            }
        }
    }
}

/// Builds bits from a closure that fills up to 64 bytes with 0 or 1, from a row onwards.
#[inline(always)]
fn pack(rows: usize, fill: impl Fn(usize, &mut [u8; 64])) -> BooleanBuffer {
    let mut words: Vec<u64> = Vec::with_capacity(rows.div_ceil(64));
    let mut start = 0;
    while start < rows {
        let mut answers = [0; 64];
        fill(start, &mut answers);
        let mut word = 0;
        for (place, eight) in answers.as_chunks::<8>().0.iter().enumerate() {
            // Moves the lowest bit of each of the 8 bytes into the highest byte, in order.
            let bits = u64::from_le_bytes(*eight).wrapping_mul(0x0102_0408_1020_4080) >> 56;
            word |= bits << (place * 8);
        }
        words.push(word);
        start += 64;
    }
    BooleanBuffer::new(Buffer::from_vec(words), 0, rows)
}

/// An array of numbers, dates or timestamps of the type `data_type`.
pub(super) fn primitive<P: ArrowPrimitiveType>(
    values: Vec<P::Native>,
    nulls: Option<NullBuffer>,
    data_type: &DataType,
) -> ArrayRef {
    let array = PrimitiveArray::<P>::new(ScalarBuffer::from(values), nulls);
    Arc::new(array.with_data_type(data_type.clone()))
}

pub(super) fn bools(values: BooleanBuffer, nulls: Option<NullBuffer>) -> ArrayRef {
    Arc::new(BooleanArray::new(values, nulls))
}

/// Calls `f` for each row that isn't empty, and gives the others the default value.
pub(super) fn each_valid<R: Clone + Default>(
    rows: usize,
    nulls: Option<&NullBuffer>,
    mut f: impl FnMut(usize) -> Result<R>,
) -> Result<Vec<R>> {
    let mut out = Vec::with_capacity(rows);
    for row in 0..rows {
        out.push(if is_valid(nulls, row) {
            f(row)?
        } else {
            R::default()
        });
    }
    Ok(out)
}

/// As [`each_valid`], for an `f` that can also give no value.
pub(super) fn each_optional<R: Clone + Default>(
    rows: usize,
    nulls: Option<NullBuffer>,
    mut f: impl FnMut(usize) -> Result<Option<R>>,
) -> Result<(Vec<R>, Option<NullBuffer>)> {
    let mut absent = false;
    let mut present = vec![true; rows];
    let out = each_valid(rows, nulls.as_ref(), |row| {
        let value = f(row)?;
        if value.is_none() {
            absent = true;
            present[row] = false;
        }
        Ok(value.unwrap_or_default())
    })?;
    if !absent {
        return Ok((out, nulls));
    }
    let present = NullBuffer::from(present);
    Ok((out, NullBuffer::union(nulls.as_ref(), Some(&present))))
}

/// The bytes of a text or bytes column while it is written.
pub(super) struct Writer {
    offsets: Vec<i32>,
    pub bytes: Vec<u8>,
}

impl Writer {
    pub fn new(rows: usize, bytes: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Self {
            offsets,
            bytes: Vec::with_capacity(bytes),
        }
    }

    /// Asks for room before a function writes a value of `more` bytes: a column of one batch
    /// holds at most 2 GiB.
    pub fn check(&self, more: usize, function: &'static str) -> Result<()> {
        if self.bytes.len().saturating_add(more) > i32::MAX as usize {
            return Err(Error::Overflow(function));
        }
        Ok(())
    }

    pub fn push(&mut self, text: &str) {
        self.bytes.extend_from_slice(text.as_bytes());
    }

    pub fn push_char(&mut self, char: char) {
        self.bytes
            .extend_from_slice(char.encode_utf8(&mut [0; 4]).as_bytes());
    }

    /// Ends the value of this row.
    pub fn end(&mut self, function: &'static str) -> Result<()> {
        self.check(0, function)?;
        self.offsets.push(self.bytes.len() as i32);
        Ok(())
    }

    pub fn texts(self, nulls: Option<NullBuffer>) -> Result<ArrayRef> {
        let offsets = OffsetBuffer::new(self.offsets.into());
        let bytes = Buffer::from_vec(self.bytes);
        Ok(Arc::new(StringArray::try_new(offsets, bytes, nulls)?))
    }
}

/// A text for each row that isn't empty. `f` writes it.
pub(super) fn write_texts(
    function: &'static str,
    rows: usize,
    nulls: Option<NullBuffer>,
    bytes: usize,
    mut f: impl FnMut(usize, &mut Writer) -> Result<()>,
) -> Result<ArrayRef> {
    let mut writer = Writer::new(rows, bytes);
    for row in 0..rows {
        if is_valid(nulls.as_ref(), row) {
            f(row, &mut writer)?;
        }
        writer.end(function)?;
    }
    writer.texts(nulls)
}
