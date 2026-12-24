//! Totals that keep one small cell for each group. A window uses the same cells for its frame.

use std::marker::PhantomData;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, BooleanBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type,
};
use arrow_array::{
    Array, ArrayRef, ArrowNativeTypeOp, Decimal128Array, Float64Array, Int64Array, PrimitiveArray,
};
use arrow_buffer::i256;
use arrow_schema::DataType;
use num_bigint::{BigInt, BigUint};

use super::exact::{Exact, Saved, decode, divide, ratio, root};
use super::key::canonical;
use crate::{Error, Result};

/// The cell each row adds to.
pub(super) trait Target<C> {
    fn at(&mut self, row: usize) -> &mut C;
}

/// Cells of groups, and the group of each row.
struct Grouped<'a, C>(&'a mut [C], &'a [u32]);

impl<C> Target<C> for Grouped<'_, C> {
    #[inline]
    fn at(&mut self, row: usize) -> &mut C {
        &mut self.0[self.1[row] as usize]
    }
}

/// One cell for all the rows.
pub(super) struct Single<'a, C>(pub &'a mut C);

impl<C> Target<C> for Single<'_, C> {
    fn at(&mut self, _: usize) -> &mut C {
        self.0
    }
}

pub(super) trait Measure: Send + 'static {
    type Cell: Send;
    /// Finished values that are not yet an array.
    type Out: Default + Send;

    fn empty(&self) -> Self::Cell;
    /// Adds rows of a batch to their cells, or takes them out. Returns the bytes it allocated.
    fn feed<T: Target<Self::Cell>>(
        &self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        remove: bool,
        to: &mut T,
    ) -> Result<usize>;
    fn save(&self, cell: &Self::Cell, out: &mut Vec<u8>);
    /// Adds what `save` wrote. Returns the bytes it allocated.
    fn load(&self, cell: &mut Self::Cell, from: Saved<'_>) -> Result<usize>;
    fn finish(&self, cell: &Self::Cell, times: usize, out: &mut Self::Out) -> Result<()>;
    fn done(&self, out: Self::Out) -> Result<ArrayRef>;
    /// Any part of a cell. Reading those of many groups first, the processor waits for all at once.
    fn touch(_: &Self::Cell) -> i64 {
        0
    }
    /// Bytes of a cell outside of it, where they can be many.
    fn weight(&self, _: &Self::Cell) -> usize {
        0
    }
}

/// The state of one function for every group.
pub(super) trait State: Send {
    /// Makes room for groups up to this number.
    fn grow(&mut self, groups: usize);
    fn update(&mut self, ids: &[u32], columns: &[ArrayRef]) -> Result<()>;
    /// Types of the columns `save` gives.
    fn kinds(&self) -> Vec<DataType>;
    fn save(&self, groups: &[u32]) -> Result<Vec<ArrayRef>>;
    /// Adds states that `save` gave. An empty value adds nothing.
    fn load(&mut self, ids: &[u32], states: &[ArrayRef]) -> Result<()>;
    fn finish(&self, groups: &[u32]) -> Result<ArrayRef>;
    fn clear(&mut self);
    fn size(&self) -> usize;
    /// The most bytes it could hold with `groups` groups, besides what the values bring.
    fn size_with(&self, groups: usize) -> usize;
    /// Bytes of one group that leave with `save` or `finish`.
    fn weight(&self, group: u32) -> usize;
}

pub(super) struct Cells<M: Measure> {
    measure: M,
    cells: Vec<M::Cell>,
    heap: usize,
}

impl<M: Measure> Cells<M> {
    pub fn boxed(measure: M) -> Box<dyn State> {
        Box::new(Self {
            measure,
            cells: Vec::new(),
            heap: 0,
        })
    }

    /// How many groups to read together: all, or few when the cells are far from the processor.
    fn step(&self, groups: usize) -> usize {
        if self.cells.len() * size_of::<M::Cell>() > FAR {
            NEAR
        } else {
            groups.max(1)
        }
    }

    fn touch(&self, groups: &[u32]) {
        let cells = groups.iter().map(|id| M::touch(&self.cells[*id as usize]));
        std::hint::black_box(cells.fold(0, |all, one| all ^ one));
    }
}

/// Bytes of cells that are no longer near the processor.
const FAR: usize = 1 << 20;
/// Groups whose cells are read together.
const NEAR: usize = 64;

impl<M: Measure> State for Cells<M> {
    fn grow(&mut self, groups: usize) {
        if groups > self.cells.len() {
            self.cells.resize_with(groups, || self.measure.empty());
        }
    }

    fn update(&mut self, ids: &[u32], columns: &[ArrayRef]) -> Result<()> {
        let step = self.step(ids.len());
        for start in (0..ids.len()).step_by(step) {
            let rows = start..ids.len().min(start + step);
            if step == NEAR {
                self.touch(&ids[rows.clone()]);
            }
            let mut to = Grouped(&mut self.cells, ids);
            self.heap += self.measure.feed(columns, rows, false, &mut to)?;
        }
        Ok(())
    }

    fn kinds(&self) -> Vec<DataType> {
        vec![DataType::Binary]
    }

    fn save(&self, groups: &[u32]) -> Result<Vec<ArrayRef>> {
        let mut out = BinaryBuilder::with_capacity(groups.len(), groups.len() * 32);
        let mut bytes = Vec::new();
        for group in groups {
            bytes.clear();
            self.measure.save(&self.cells[*group as usize], &mut bytes);
            out.append_value(&bytes);
        }
        Ok(vec![Arc::new(out.finish())])
    }

    fn load(&mut self, ids: &[u32], states: &[ArrayRef]) -> Result<()> {
        let states = states[0].as_binary::<i32>();
        for (row, id) in ids.iter().enumerate() {
            if states.is_valid(row) {
                let cell = &mut self.cells[*id as usize];
                self.heap += self.measure.load(cell, Saved(states.value(row)))?;
            }
        }
        Ok(())
    }

    fn finish(&self, groups: &[u32]) -> Result<ArrayRef> {
        let mut out = M::Out::default();
        let step = self.step(groups.len());
        for groups in groups.chunks(step) {
            if step == NEAR {
                self.touch(groups);
            }
            for group in groups {
                self.measure
                    .finish(&self.cells[*group as usize], 1, &mut out)?;
            }
        }
        self.measure.done(out)
    }

    fn clear(&mut self) {
        self.cells = Vec::new();
        self.heap = 0;
    }

    fn size(&self) -> usize {
        self.cells.capacity() * size_of::<M::Cell>() + self.heap
    }

    fn size_with(&self, groups: usize) -> usize {
        let cells = if groups > self.cells.capacity() {
            self.cells.capacity() + groups.max(2 * self.cells.capacity())
        } else {
            self.cells.capacity()
        };
        cells * size_of::<M::Cell>() + self.heap
    }

    fn weight(&self, group: u32) -> usize {
        self.measure.weight(&self.cells[group as usize])
    }
}

/// Calls `each` for the rows where all the columns have a value.
#[inline]
pub(super) fn valid(columns: &[&ArrayRef], rows: Range<usize>, mut each: impl FnMut(usize)) {
    let mut nulls = columns
        .iter()
        .filter_map(|c| c.nulls())
        .filter(|n| n.null_count() > 0);
    match (nulls.next(), nulls.next()) {
        (None, _) => rows.for_each(each),
        (Some(one), None) => rows.filter(|row| one.is_valid(*row)).for_each(each),
        _ => {
            for row in rows {
                if columns.iter().all(|column| column.is_valid(row)) {
                    each(row);
                }
            }
        }
    }
}

const fn sign(remove: bool) -> i64 {
    if remove { -1 } else { 1 }
}

/// `count_rows` without a column, `count` with one.
pub(super) struct Count(pub Option<usize>);

impl Measure for Count {
    type Cell = i64;
    type Out = Vec<i64>;

    fn empty(&self) -> i64 {
        0
    }

    fn feed<T: Target<i64>>(
        &self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        remove: bool,
        to: &mut T,
    ) -> Result<usize> {
        let column: Vec<&ArrayRef> = self.0.iter().map(|column| &columns[*column]).collect();
        valid(&column, rows, |row| *to.at(row) += sign(remove));
        Ok(0)
    }

    fn save(&self, cell: &i64, out: &mut Vec<u8>) {
        out.extend(cell.to_le_bytes());
    }

    fn load(&self, cell: &mut i64, mut from: Saved<'_>) -> Result<usize> {
        *cell += from.long()?;
        Ok(0)
    }

    fn finish(&self, cell: &i64, times: usize, out: &mut Vec<i64>) -> Result<()> {
        out.resize(out.len() + times, *cell);
        Ok(())
    }

    fn done(&self, out: Vec<i64>) -> Result<ArrayRef> {
        Ok(Arc::new(Int64Array::from(out)))
    }
}

/// `sum` and `avg` of integers and decimals.
pub(super) struct WholeSum {
    pub column: usize,
    pub gives: Gives,
}

pub(super) enum Gives {
    Int,
    Decimal {
        scale: i8,
    },
    /// The average of integers.
    Float,
    /// The average of decimals, with `more` decimals than they have.
    Average {
        digits: u8,
        scale: i8,
        more: u32,
    },
}

/// The sum is `low + carry * 2^128`.
#[derive(Clone, Copy, Default)]
pub(super) struct WholeCell {
    low: i128,
    count: i64,
    carry: i64,
}

impl WholeCell {
    #[inline]
    fn add(&mut self, value: i128) {
        let (low, over) = self.low.overflowing_add(value);
        self.low = low;
        if over {
            self.carry += if value < 0 { -1 } else { 1 };
        }
    }
}

macro_rules! whole_values {
    ($array:expr, $values:ident => $body:expr) => {
        match $array.data_type() {
            DataType::Int8 => {
                let $values = $array.as_primitive::<Int8Type>().values();
                $body
            }
            DataType::Int16 => {
                let $values = $array.as_primitive::<Int16Type>().values();
                $body
            }
            DataType::Int32 => {
                let $values = $array.as_primitive::<Int32Type>().values();
                $body
            }
            DataType::Int64 => {
                let $values = $array.as_primitive::<Int64Type>().values();
                $body
            }
            _ => {
                let $values = $array.as_primitive::<Decimal128Type>().values();
                $body
            }
        }
    };
}

impl Measure for WholeSum {
    type Cell = WholeCell;
    /// Whole numbers, or the bits of floats.
    type Out = Vec<Option<i128>>;

    fn touch(cell: &WholeCell) -> i64 {
        cell.count
    }

    fn empty(&self) -> WholeCell {
        WholeCell::default()
    }

    fn feed<T: Target<WholeCell>>(
        &self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        remove: bool,
        to: &mut T,
    ) -> Result<usize> {
        let array = &columns[self.column];
        whole_values!(array, values => valid(&[array], rows, |row| {
            let cell = to.at(row);
            #[allow(clippy::useless_conversion)] // Decimals are 128 bits already.
            let value = i128::from(values[row]);
            cell.add(if remove { -value } else { value });
            cell.count += sign(remove);
        }));
        Ok(0)
    }

    fn save(&self, cell: &WholeCell, out: &mut Vec<u8>) {
        out.extend(cell.low.to_le_bytes());
        out.extend(cell.count.to_le_bytes());
        out.extend(cell.carry.to_le_bytes());
    }

    fn load(&self, cell: &mut WholeCell, mut from: Saved<'_>) -> Result<usize> {
        cell.add(i128::from_le_bytes(from.number()?));
        cell.count += from.long()?;
        cell.carry += from.long()?;
        Ok(0)
    }

    fn finish(&self, cell: &WholeCell, times: usize, out: &mut Self::Out) -> Result<()> {
        let value = if cell.count == 0 {
            None
        } else {
            Some(match self.gives {
                Gives::Int => i64::try_from(cell.low)
                    .ok()
                    .filter(|_| cell.carry == 0)
                    .map(i128::from)
                    .ok_or(Error::Overflow("sum"))?,
                Gives::Decimal { .. } => Some(cell.low)
                    .filter(|low| cell.carry == 0 && low.unsigned_abs() < 10u128.pow(38))
                    .ok_or(Error::Overflow("sum"))?,
                Gives::Float => {
                    let value = divide(cell.low, cell.count as u64, 0);
                    i128::from(value.ok_or(Error::Overflow("avg"))?.to_bits())
                }
                Gives::Average { digits, more, .. } => average(cell, more)
                    .filter(|value| value.unsigned_abs() < 10u128.pow(u32::from(digits)))
                    .ok_or(Error::Overflow("avg"))?,
            })
        };
        out.resize(out.len() + times, value);
        Ok(())
    }

    fn done(&self, out: Self::Out) -> Result<ArrayRef> {
        let decimals = |out: Self::Out, digits, scale| -> Result<ArrayRef> {
            Ok(Arc::new(
                Decimal128Array::from(out).with_precision_and_scale(digits, scale)?,
            ))
        };
        Ok(match self.gives {
            Gives::Int => Arc::new(
                out.into_iter()
                    .map(|v| v.map(|v| v as i64))
                    .collect::<Int64Array>(),
            ),
            Gives::Float => Arc::new(
                out.into_iter()
                    .map(|v| v.map(|v| f64::from_bits(v as u64)))
                    .collect::<Float64Array>(),
            ),
            Gives::Decimal { scale } => decimals(out, 38, scale)?,
            Gives::Average { digits, scale, .. } => decimals(out, digits, scale)?,
        })
    }
}

/// `sum * 10^more / count`, with halves away from zero.
fn average(cell: &WholeCell, more: u32) -> Option<i128> {
    let count = i128::from(cell.count);
    let up = 10i128.pow(more);
    if cell.carry == 0
        && let Some(sum) = cell.low.checked_mul(up)
    {
        let (whole, rest) = (sum / count, sum % count);
        let half = rest.unsigned_abs() >= count.unsigned_abs() - rest.unsigned_abs();
        return Some(whole + if half { sum.signum() } else { 0 });
    }
    let sum = i256::from_parts(cell.low as u128, i128::from(cell.carry) + (cell.low >> 127));
    let sum = sum.checked_mul(i256::from_i128(up))?;
    let count = i256::from_i128(count);
    let (whole, rest) = (sum.checked_div(count)?, sum.checked_rem(count)?);
    let rest = rest.wrapping_abs();
    let whole = whole.to_i128()?;
    let half = rest >= count.wrapping_sub(rest);
    Some(
        whole
            + if half {
                if sum.is_negative() { -1 } else { 1 }
            } else {
                0
            },
    )
}

/// `sum` and `avg` of floats.
pub(super) struct FloatSum {
    pub column: usize,
    pub average: bool,
}

#[derive(Default)]
pub(super) struct FloatCell {
    sum: Exact<i128>,
    count: i64,
}

impl Measure for FloatSum {
    type Cell = FloatCell;
    type Out = Vec<Option<f64>>;

    fn touch(cell: &FloatCell) -> i64 {
        cell.count
    }

    fn empty(&self) -> FloatCell {
        FloatCell::default()
    }

    fn feed<T: Target<FloatCell>>(
        &self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        remove: bool,
        to: &mut T,
    ) -> Result<usize> {
        let array = &columns[self.column];
        let mut allocated = 0;
        let mut add = |row: usize, value: f64| {
            let cell = to.at(row);
            cell.count += sign(remove);
            allocated += if value.is_finite() {
                let (whole, exponent) = decode(value);
                cell.sum.add(if remove { -whole } else { whole }, exponent)
            } else {
                cell.sum.special(value, remove)
            };
        };
        if array.data_type() == &DataType::Float32 {
            let values = array.as_primitive::<Float32Type>().values();
            valid(&[array], rows, |row| add(row, f64::from(values[row])));
        } else {
            let values = array.as_primitive::<Float64Type>().values();
            valid(&[array], rows, |row| add(row, values[row]));
        }
        Ok(allocated)
    }

    fn save(&self, cell: &FloatCell, out: &mut Vec<u8>) {
        out.extend(cell.count.to_le_bytes());
        cell.sum.save(out);
    }

    fn load(&self, cell: &mut FloatCell, mut from: Saved<'_>) -> Result<usize> {
        cell.count += from.long()?;
        Ok(cell.sum.merge(&from.exact()?))
    }

    fn finish(&self, cell: &FloatCell, times: usize, out: &mut Self::Out) -> Result<()> {
        let (by, name) = if self.average {
            (cell.count as u64, "avg")
        } else {
            (1, "sum")
        };
        let value = if cell.count == 0 {
            None
        } else {
            Some(cell.sum.divided(by).ok_or(Error::Overflow(name))?)
        };
        out.resize(out.len() + times, value);
        Ok(())
    }

    fn done(&self, out: Self::Out) -> Result<ArrayRef> {
        Ok(Arc::new(Float64Array::from(out)))
    }
}

/// Values of a column of numbers without rounding. Decimals are read as whole numbers.
enum Numbers<'a> {
    Int8(&'a [i8]),
    Int16(&'a [i16]),
    Int32(&'a [i32]),
    Int64(&'a [i64]),
    Decimal(&'a [i128]),
    Float32(&'a [f32]),
    Float64(&'a [f64]),
}

enum Number {
    Finite(i128, i32),
    Special(f64),
}

impl<'a> Numbers<'a> {
    fn new(array: &'a dyn Array) -> Self {
        match array.data_type() {
            DataType::Int8 => Self::Int8(array.as_primitive::<Int8Type>().values()),
            DataType::Int16 => Self::Int16(array.as_primitive::<Int16Type>().values()),
            DataType::Int32 => Self::Int32(array.as_primitive::<Int32Type>().values()),
            DataType::Int64 => Self::Int64(array.as_primitive::<Int64Type>().values()),
            DataType::Float32 => Self::Float32(array.as_primitive::<Float32Type>().values()),
            DataType::Float64 => Self::Float64(array.as_primitive::<Float64Type>().values()),
            _ => Self::Decimal(array.as_primitive::<Decimal128Type>().values()),
        }
    }

    #[inline]
    fn at(&self, row: usize) -> Number {
        let float = |value: f64| {
            if !value.is_finite() {
                return Number::Special(value);
            }
            let (whole, exponent) = decode(value);
            Number::Finite(whole, exponent)
        };
        match self {
            Self::Int8(values) => Number::Finite(values[row].into(), 0),
            Self::Int16(values) => Number::Finite(values[row].into(), 0),
            Self::Int32(values) => Number::Finite(values[row].into(), 0),
            Self::Int64(values) => Number::Finite(values[row].into(), 0),
            Self::Decimal(values) => Number::Finite(values[row], 0),
            Self::Float32(values) => float(values[row].into()),
            Self::Float64(values) => float(values[row]),
        }
    }
}

fn product(a: i128, b: i128) -> i256 {
    match a.checked_mul(b) {
        Some(product) => i256::from_i128(product),
        None => i256::from_i128(a).wrapping_mul(i256::from_i128(b)),
    }
}

/// `count * products - a * b` as a whole number and an exponent.
fn spread(count: i64, products: &Exact<i256>, a: &Exact<i128>, b: &Exact<i128>) -> (BigInt, i32) {
    let (products, at) = products.big();
    let ((a, p), (b, q)) = (a.big(), b.big());
    let low = at.min(p + q);
    (
        ((products * count) << (at - low)) - ((a * b) << (p + q - low)),
        low,
    )
}

/// `variance` and `stddev` of a sample.
pub(super) struct Variance {
    pub column: usize,
    pub scale: i8,
    pub root: bool,
}

#[derive(Default)]
pub(super) struct VarianceCell {
    count: i64,
    sum: Exact<i128>,
    squares: Exact<i256>,
}

impl Measure for Variance {
    type Cell = VarianceCell;
    type Out = Vec<Option<f64>>;

    fn touch(cell: &VarianceCell) -> i64 {
        cell.count
    }

    fn empty(&self) -> VarianceCell {
        VarianceCell::default()
    }

    fn feed<T: Target<VarianceCell>>(
        &self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        remove: bool,
        to: &mut T,
    ) -> Result<usize> {
        let array = &columns[self.column];
        let values = Numbers::new(array);
        let mut allocated = 0;
        valid(&[array], rows, |row| {
            let cell = to.at(row);
            cell.count += sign(remove);
            allocated += match values.at(row) {
                Number::Special(value) => cell.sum.special(value, remove),
                Number::Finite(value, exponent) => {
                    let square = product(value, value);
                    let square = if remove {
                        square.wrapping_neg()
                    } else {
                        square
                    };
                    cell.sum.add(if remove { -value } else { value }, exponent)
                        + cell.squares.add(square, 2 * exponent)
                }
            };
        });
        Ok(allocated)
    }

    fn save(&self, cell: &VarianceCell, out: &mut Vec<u8>) {
        out.extend(cell.count.to_le_bytes());
        cell.sum.save(out);
        cell.squares.save(out);
    }

    fn load(&self, cell: &mut VarianceCell, mut from: Saved<'_>) -> Result<usize> {
        cell.count += from.long()?;
        Ok(cell.sum.merge(&from.exact()?) + cell.squares.merge(&from.exact()?))
    }

    fn finish(&self, cell: &VarianceCell, times: usize, out: &mut Self::Out) -> Result<()> {
        let value = if cell.count < 2 {
            None
        } else if cell.sum.not_finite().is_some() {
            Some(f64::NAN)
        } else {
            let (above, exponent) = spread(cell.count, &cell.squares, &cell.sum, &cell.sum);
            let below = BigUint::from(cell.count as u64)
                * BigUint::from(cell.count as u64 - 1)
                * BigUint::from(10u8).pow(2 * self.scale.unsigned_abs() as u32);
            Some(if self.root {
                root(above.magnitude(), &below, exponent).ok_or(Error::Overflow("stddev"))?
            } else {
                ratio(&above, &below, exponent).ok_or(Error::Overflow("variance"))?
            })
        };
        out.resize(out.len() + times, value);
        Ok(())
    }

    fn done(&self, out: Self::Out) -> Result<ArrayRef> {
        Ok(Arc::new(Float64Array::from(out)))
    }
}

/// `correlation`. The scale of decimals cancels out.
pub(super) struct Correlation(pub usize, pub usize);

#[derive(Default)]
pub(super) struct CorrelationCell {
    count: i64,
    a: Exact<i128>,
    b: Exact<i128>,
    aa: Exact<i256>,
    bb: Exact<i256>,
    ab: Exact<i256>,
}

impl Measure for Correlation {
    type Cell = CorrelationCell;
    type Out = Vec<Option<f64>>;

    fn touch(cell: &CorrelationCell) -> i64 {
        cell.count
    }

    fn empty(&self) -> CorrelationCell {
        CorrelationCell::default()
    }

    fn feed<T: Target<CorrelationCell>>(
        &self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        remove: bool,
        to: &mut T,
    ) -> Result<usize> {
        let (x, y) = (&columns[self.0], &columns[self.1]);
        let (xs, ys) = (Numbers::new(x), Numbers::new(y));
        let mut allocated = 0;
        valid(&[x, y], rows, |row| {
            let cell = to.at(row);
            cell.count += sign(remove);
            let signed = |value: i256| if remove { value.wrapping_neg() } else { value };
            // Each side by itself, because one that never changes decides alone.
            let (x, y) = (xs.at(row), ys.at(row));
            for (side, sum, squares) in [
                (&x, &mut cell.a, &mut cell.aa),
                (&y, &mut cell.b, &mut cell.bb),
            ] {
                allocated += match *side {
                    Number::Finite(value, scale) => {
                        sum.add(if remove { -value } else { value }, scale)
                            + squares.add(signed(product(value, value)), 2 * scale)
                    }
                    _ => sum.special(f64::NAN, remove),
                };
            }
            if let (Number::Finite(a, p), Number::Finite(b, q)) = (x, y) {
                allocated += cell.ab.add(signed(product(a, b)), p + q);
            }
        });
        Ok(allocated)
    }

    fn save(&self, cell: &CorrelationCell, out: &mut Vec<u8>) {
        out.extend(cell.count.to_le_bytes());
        cell.a.save(out);
        cell.b.save(out);
        cell.aa.save(out);
        cell.bb.save(out);
        cell.ab.save(out);
    }

    fn load(&self, cell: &mut CorrelationCell, mut from: Saved<'_>) -> Result<usize> {
        cell.count += from.long()?;
        Ok(cell.a.merge(&from.exact()?)
            + cell.b.merge(&from.exact()?)
            + cell.aa.merge(&from.exact()?)
            + cell.bb.merge(&from.exact()?)
            + cell.ab.merge(&from.exact()?))
    }

    fn finish(&self, cell: &CorrelationCell, times: usize, out: &mut Self::Out) -> Result<()> {
        // None for a side with a value that isn't finite: that one does change, or isn't a number.
        let side = |sum: &Exact<i128>, squares: &Exact<i256>| {
            let finite = sum.not_finite().is_none();
            finite.then(|| spread(cell.count, squares, sum, sum))
        };
        let (a, b) = (side(&cell.a, &cell.aa), side(&cell.b, &cell.bb));
        let still = |side: &Option<(BigInt, _)>| matches!(side, Some((spread, _)) if *spread == BigInt::ZERO);
        let value = if cell.count < 2 || still(&a) || still(&b) {
            // One of the two never changes, so there is nothing to compare.
            None
        } else if let (Some((aa, p)), Some((bb, q))) = (a, b) {
            let (ab, r) = spread(cell.count, &cell.ab, &cell.a, &cell.b);
            let below = aa.magnitude() * bb.magnitude();
            let above = ab.magnitude() * ab.magnitude();
            let size = root(&above, &below, 2 * r - p - q);
            let size = size.ok_or(Error::Overflow("correlation"))?;
            Some(if ab < BigInt::ZERO { -size } else { size })
        } else {
            Some(f64::NAN)
        };
        out.resize(out.len() + times, value);
        Ok(())
    }

    fn done(&self, out: Self::Out) -> Result<ArrayRef> {
        Ok(Arc::new(Float64Array::from(out)))
    }
}

/// `any`, or `all`.
pub(super) struct Flags {
    pub column: usize,
    pub all: bool,
}

impl Measure for Flags {
    /// How many were false and how many true.
    type Cell = [i64; 2];
    type Out = BooleanBuilder;

    fn empty(&self) -> [i64; 2] {
        [0; 2]
    }

    fn feed<T: Target<[i64; 2]>>(
        &self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        remove: bool,
        to: &mut T,
    ) -> Result<usize> {
        let array = &columns[self.column];
        let values = array.as_boolean().values();
        valid(&[array], rows, |row| {
            to.at(row)[usize::from(values.value(row))] += sign(remove);
        });
        Ok(0)
    }

    fn save(&self, cell: &[i64; 2], out: &mut Vec<u8>) {
        cell.iter()
            .for_each(|count| out.extend(count.to_le_bytes()));
    }

    fn load(&self, cell: &mut [i64; 2], mut from: Saved<'_>) -> Result<usize> {
        for count in cell {
            *count += from.long()?;
        }
        Ok(0)
    }

    fn finish(&self, cell: &[i64; 2], times: usize, out: &mut BooleanBuilder) -> Result<()> {
        match cell {
            [0, 0] => out.append_nulls(times),
            [no, yes] => out.append_n(times, if self.all { *no == 0 } else { *yes > 0 }),
        }
        Ok(())
    }

    fn done(&self, mut out: BooleanBuilder) -> Result<ArrayRef> {
        Ok(Arc::new(out.finish()))
    }
}

/// A number with a fixed size, as bytes.
pub(super) trait Plain: Copy + Send {
    fn write(self, out: &mut Vec<u8>);
    fn read(from: &mut Saved<'_>) -> Result<Self>;
}

macro_rules! plain {
    ($($kind:ty)*) => {$(
        impl Plain for $kind {
            fn write(self, out: &mut Vec<u8>) {
                out.extend(self.to_le_bytes());
            }

            fn read(from: &mut Saved<'_>) -> Result<Self> {
                Ok(Self::from_le_bytes(from.number()?))
            }
        }
    )*};
}
plain!(i8 i16 i32 i64 i128 f32 f64);

/// `min` or `max` of values with a fixed size. NaN is the largest.
pub(super) struct Extreme<T> {
    pub column: usize,
    pub max: bool,
    pub kind: DataType,
    pub values: PhantomData<fn() -> T>,
}

impl<T> Extreme<T>
where
    T: ArrowPrimitiveType<Native: Plain + ArrowNativeTypeOp>,
{
    #[inline]
    fn offer(&self, cell: &mut Option<T::Native>, value: T::Native) {
        let better = match cell {
            None => true,
            Some(best) if self.max => value.is_gt(*best),
            Some(best) => value.is_lt(*best),
        };
        if better {
            *cell = Some(value);
        }
    }
}

impl<T> Measure for Extreme<T>
where
    T: ArrowPrimitiveType<Native: Plain + ArrowNativeTypeOp>,
{
    type Cell = Option<T::Native>;
    type Out = Vec<Option<T::Native>>;

    fn empty(&self) -> Self::Cell {
        None
    }

    fn feed<G: Target<Self::Cell>>(
        &self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        _: bool,
        to: &mut G,
    ) -> Result<usize> {
        let mut array = &columns[self.column];
        let same;
        if matches!(self.kind, DataType::Float32 | DataType::Float64) {
            same = canonical(array, false)?;
            array = &same;
        }
        let values = array.as_primitive::<T>().values();
        valid(&[array], rows, |row| self.offer(to.at(row), values[row]));
        Ok(0)
    }

    fn save(&self, cell: &Self::Cell, out: &mut Vec<u8>) {
        if let Some(value) = cell {
            value.write(out);
        }
    }

    fn load(&self, cell: &mut Self::Cell, mut from: Saved<'_>) -> Result<usize> {
        if !from.0.is_empty() {
            self.offer(cell, T::Native::read(&mut from)?);
        }
        Ok(0)
    }

    fn finish(&self, cell: &Self::Cell, times: usize, out: &mut Self::Out) -> Result<()> {
        out.resize(out.len() + times, *cell);
        Ok(())
    }

    fn done(&self, out: Self::Out) -> Result<ArrayRef> {
        let made: PrimitiveArray<T> = out.into_iter().collect();
        Ok(Arc::new(made.with_data_type(self.kind.clone())))
    }
}
