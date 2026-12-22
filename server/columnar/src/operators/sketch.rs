//! Approximate distinct counts and percentiles. What a sketch holds depends only on the values
//! that were added, not on their order or on how they were divided, so parts merge exactly.

use std::collections::HashMap;
use std::ops::Range;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;

use super::exact::Saved;
use super::key::Encoder;
use super::measure::{Count, Measure, Target, valid};
use super::values::{interpolate, position};
use crate::{Error, Result};

/// The smallest error that fits in 10 MB for each group.
const FINEST: f64 = 0.001;

pub(super) fn check_error(error: f64) -> Result<()> {
    if (FINEST..=0.5).contains(&error) {
        return Ok(());
    }
    Err(Error::Type(format!(
        "an error of {error} is not between {FINEST} and 0.5"
    )))
}

/// Counts different values with HyperLogLog. The count is within the error 99 times in 100.
pub(super) struct ApproxDistinct {
    columns: Vec<usize>,
    encoder: Encoder,
    /// Bits of the hash that choose a register.
    bits: u32,
}

pub(super) enum Registers {
    /// The hashes themselves while they are few: then the count is exact.
    Few(Vec<u64>),
    Many(Vec<u8>),
}

impl ApproxDistinct {
    pub fn new(columns: Vec<usize>, encoder: Encoder, error: f64) -> Self {
        // One standard deviation is 1.04 / sqrt(registers), and 99% are within 2.6 of them.
        let registers = (2.7 * 1.04 / error).powi(2);
        let bits = (4..23)
            .find(|bits| f64::from(1u32 << bits) >= registers)
            .unwrap_or(23);
        Self {
            columns,
            encoder,
            bits,
        }
    }

    /// Hashes kept before the registers are made.
    fn few(&self) -> usize {
        (1 << self.bits) / 256
    }

    fn add(&self, cell: &mut Registers, hash: u64) -> usize {
        match cell {
            Registers::Many(registers) => {
                self.note(registers, hash);
                0
            }
            Registers::Few(hashes) => {
                let before = hashes.capacity();
                if hashes.len() == before && before >= 16 {
                    hashes.sort_unstable();
                    hashes.dedup();
                    if 2 * hashes.len() > before {
                        hashes.reserve(before);
                    }
                }
                if hashes.len() > self.few() {
                    let mut registers = vec![0; 1 << self.bits];
                    hashes
                        .iter()
                        .for_each(|hash| self.note(&mut registers, *hash));
                    self.note(&mut registers, hash);
                    *cell = Registers::Many(registers);
                    return (1usize << self.bits).saturating_sub(8 * before);
                }
                hashes.push(hash);
                8 * (hashes.capacity() - before)
            }
        }
    }

    fn note(&self, registers: &mut [u8], hash: u64) {
        let register = &mut registers[(hash >> (64 - self.bits)) as usize];
        let rest = hash << self.bits | 1 << (self.bits - 1);
        *register = (*register).max(rest.leading_zeros() as u8 + 1);
    }

    /// Ertl's estimate, which needs no correction for small or large counts.
    fn estimate(&self, registers: &[u8]) -> i64 {
        let size = registers.len() as f64;
        let last = 64 - self.bits as usize;
        let mut counts = [0u32; 66];
        registers
            .iter()
            .for_each(|register| counts[*register as usize] += 1);
        let mut sum = size * tau(1.0 - f64::from(counts[last + 1]) / size);
        for count in counts[1..=last].iter().rev() {
            sum = 0.5 * (sum + f64::from(*count));
        }
        sum += size * sigma(f64::from(counts[0]) / size);
        (size * size / (2.0 * std::f64::consts::LN_2 * sum)).round() as i64
    }
}

fn sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }
    let (mut y, mut z) = (1.0, x);
    loop {
        x *= x;
        let before = z;
        z += x * y;
        y += y;
        if z == before {
            return z;
        }
    }
}

fn tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }
    let (mut y, mut z) = (1.0, 1.0 - x);
    loop {
        x = x.sqrt();
        let before = z;
        y *= 0.5;
        z -= (1.0 - x) * (1.0 - x) * y;
        if z == before {
            return z / 3.0;
        }
    }
}

impl Measure for ApproxDistinct {
    type Cell = Registers;
    type Out = Vec<i64>;

    fn empty(&self) -> Registers {
        Registers::Few(Vec::new())
    }

    fn feed<T: Target<Registers>>(
        &self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        _: bool,
        to: &mut T,
    ) -> Result<usize> {
        let hashes = self.encoder.encode(columns, rows.end)?.hashes(0);
        let used: Vec<&ArrayRef> = self
            .columns
            .iter()
            .map(|column| &columns[*column])
            .collect();
        let mut allocated = 0;
        valid(&used, rows, |row| {
            allocated += self.add(to.at(row), hashes[row])
        });
        Ok(allocated)
    }

    fn save(&self, cell: &Registers, out: &mut Vec<u8>) {
        match cell {
            Registers::Few(hashes) => {
                out.push(0);
                hashes
                    .iter()
                    .for_each(|hash| out.extend(hash.to_le_bytes()));
            }
            Registers::Many(registers) => {
                out.push(1);
                out.extend(registers);
            }
        }
    }

    fn load(&self, cell: &mut Registers, mut from: Saved<'_>) -> Result<usize> {
        let mut allocated = 0;
        if from.number::<1>()?[0] == 0 {
            while !from.0.is_empty() {
                allocated += self.add(cell, u64::from_le_bytes(from.number()?));
            }
            return Ok(allocated);
        }
        let other = from.bytes(1 << self.bits)?;
        if let Registers::Few(hashes) = cell {
            let mut registers = vec![0; 1 << self.bits];
            hashes
                .iter()
                .for_each(|hash| self.note(&mut registers, *hash));
            *cell = Registers::Many(registers);
            allocated = 1 << self.bits;
        }
        if let Registers::Many(registers) = cell {
            registers
                .iter_mut()
                .zip(other)
                .for_each(|(mine, other)| *mine = (*mine).max(*other));
        }
        Ok(allocated)
    }

    fn finish(&self, cell: &Registers, times: usize, out: &mut Vec<i64>) -> Result<()> {
        let count = match cell {
            Registers::Many(registers) => self.estimate(registers),
            Registers::Few(hashes) => {
                let mut hashes = hashes.clone();
                hashes.sort_unstable();
                hashes.dedup();
                if hashes.len() <= self.few() {
                    hashes.len() as i64
                } else {
                    let mut registers = vec![0; 1 << self.bits];
                    hashes
                        .iter()
                        .for_each(|hash| self.note(&mut registers, *hash));
                    self.estimate(&registers)
                }
            }
        };
        out.resize(out.len() + times, count);
        Ok(())
    }

    fn done(&self, out: Vec<i64>) -> Result<ArrayRef> {
        Count(None).done(out)
    }

    fn weight(&self, cell: &Registers) -> usize {
        match cell {
            Registers::Few(hashes) => 8 * hashes.len(),
            Registers::Many(registers) => registers.len(),
        }
    }
}

/// A percentile from a histogram whose bars are narrower than the error allows. The answer is
/// within the error of the exact one, as a part of its size.
pub(super) struct ApproxPercentile {
    pub column: usize,
    pub at: f64,
    pub kind: DataType,
    /// Bits of the fraction of a float that choose its bar, after its sign and exponent.
    bits: u32,
}

pub(super) struct Histogram {
    count: u64,
    low: f64,
    high: f64,
    bars: Bars,
}

enum Bars {
    /// The bar of each value while they are few.
    Few(Vec<u32>),
    Many(Box<Pages>),
}

/// Bars of the same sign and exponent are together, and only those that are used exist.
struct Pages {
    /// The page of each sign and exponent, plus one.
    index: [u16; 4096],
    counts: Vec<u32>,
    /// How many times a count passed 32 bits.
    over: HashMap<u32, u64>,
}

const FEW: usize = 4096;

impl ApproxPercentile {
    pub fn new(column: usize, at: f64, kind: DataType, error: f64) -> Self {
        // The middle of a bar is at most half a bar away from its values.
        let bits = (1..9)
            .find(|bits| 0.5 / f64::from(1u32 << bits) <= error)
            .unwrap_or(9);
        Self {
            column,
            at,
            kind,
            bits,
        }
    }

    /// Bars are numbered in the order of their values.
    fn bar(&self, value: f64) -> u32 {
        let value = if value.is_nan() {
            f64::NAN
        } else {
            value + 0.0
        };
        let top = (value.to_bits() >> (52 - self.bits)) as u32;
        let sign = 1 << (11 + self.bits);
        if top & sign == 0 {
            top | sign
        } else {
            !top & (sign - 1)
        }
    }

    fn middle(&self, bar: u32) -> f64 {
        let sign = 1 << (11 + self.bits);
        let top = if bar & sign == 0 {
            !bar & (2 * sign - 1)
        } else {
            bar & !sign
        };
        let low = f64::from_bits(u64::from(top) << (52 - self.bits));
        if low == 0.0 || !low.is_finite() {
            return low;
        }
        f64::from_bits(low.to_bits() | 1 << (51 - self.bits))
    }

    fn add(&self, cell: &mut Histogram, bar: u32, times: u64) -> usize {
        cell.count += times;
        match &mut cell.bars {
            Bars::Many(pages) => pages.add(bar, times, self.bits),
            Bars::Few(bars) if bars.len() + times as usize <= FEW => {
                let before = bars.capacity();
                bars.resize(bars.len() + times as usize, bar);
                4 * (bars.capacity() - before)
            }
            Bars::Few(bars) => {
                let bars = std::mem::take(bars);
                let mut pages = Box::new(Pages {
                    index: [0; 4096],
                    counts: Vec::new(),
                    over: HashMap::new(),
                });
                let mut allocated = size_of::<Pages>() + pages.add(bar, times, self.bits);
                for bar in bars {
                    allocated += pages.add(bar, 1, self.bits);
                }
                cell.bars = Bars::Many(pages);
                allocated
            }
        }
    }

    /// Every bar with values, in order, and how many it has.
    fn bars(&self, cell: &Histogram) -> Vec<(u32, u64)> {
        let mut out: Vec<(u32, u64)> = Vec::new();
        match &cell.bars {
            Bars::Few(bars) => {
                let mut bars = bars.clone();
                bars.sort_unstable();
                for bar in bars {
                    match out.last_mut() {
                        Some((last, count)) if *last == bar => *count += 1,
                        _ => out.push((bar, 1)),
                    }
                }
            }
            Bars::Many(pages) => {
                for (page, place) in pages.index.iter().enumerate().filter(|(_, at)| **at > 0) {
                    let start = (*place as usize - 1) << self.bits;
                    let counts = &pages.counts[start..start + (1 << self.bits)];
                    for (at, count) in counts.iter().enumerate() {
                        let bar = (page << self.bits | at) as u32;
                        let over = pages.over.get(&bar).copied().unwrap_or(0) << 32;
                        if u64::from(*count) + over > 0 {
                            out.push((bar, u64::from(*count) + over));
                        }
                    }
                }
            }
        }
        out
    }

    fn feed_values<T: Target<Histogram>>(
        &self,
        array: &ArrayRef,
        rows: Range<usize>,
        value: impl Fn(usize) -> f64,
        to: &mut T,
    ) -> usize {
        let mut allocated = 0;
        valid(&[array], rows, |row| {
            let (cell, value) = (to.at(row), value(row));
            cell.low = least(cell.low, value);
            cell.high = most(cell.high, value);
            allocated += self.add(cell, self.bar(value), 1);
        });
        allocated
    }
}

/// The smaller one, where NaN is the largest.
fn least(a: f64, b: f64) -> f64 {
    if a.is_nan() || b < a { b } else { a }
}

fn most(a: f64, b: f64) -> f64 {
    if b.is_nan() || b > a { b } else { a }
}

impl Pages {
    fn add(&mut self, bar: u32, times: u64, bits: u32) -> usize {
        let place = &mut self.index[(bar >> bits) as usize];
        let mut allocated = 0;
        if *place == 0 {
            let before = self.counts.capacity();
            // Room for one page more, not for twice as many, to stay within 10 MB.
            self.counts.reserve_exact(1 << bits);
            self.counts.resize(self.counts.len() + (1 << bits), 0);
            allocated = 4 * (self.counts.capacity() - before);
            *place = (self.counts.len() >> bits) as u16;
        }
        let at = (*place as usize - 1) << bits | (bar as usize & ((1 << bits) - 1));
        let count = u64::from(self.counts[at]) + times;
        self.counts[at] = count as u32;
        if count >> 32 > 0 {
            *self.over.entry(bar).or_default() += count >> 32;
        }
        allocated
    }
}

fn save_number(mut value: u64, out: &mut Vec<u8>) {
    while value > 0x7f {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn load_number(from: &mut Saved<'_>) -> Result<u64> {
    let (mut value, mut shift) = (0, 0);
    loop {
        let [byte] = from.number()?;
        value |= u64::from(byte & 0x7f) << shift;
        shift += 7;
        if byte < 0x80 || shift > 63 {
            return Ok(value);
        }
    }
}

impl Measure for ApproxPercentile {
    type Cell = Histogram;
    /// The two values around the place of the percentile, and how far it is between them.
    type Out = Vec<Option<(f64, f64, f64)>>;

    fn empty(&self) -> Histogram {
        Histogram {
            count: 0,
            low: f64::NAN,
            high: f64::NEG_INFINITY,
            bars: Bars::Few(Vec::new()),
        }
    }

    fn feed<T: Target<Histogram>>(
        &self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        _: bool,
        to: &mut T,
    ) -> Result<usize> {
        let array = &columns[self.column];
        macro_rules! values {
            ($kind:ty) => {{
                let values = array.as_primitive::<$kind>().values();
                self.feed_values(array, rows, |row| values[row] as f64, to)
            }};
        }
        Ok(match array.data_type() {
            DataType::Int8 => values!(Int8Type),
            DataType::Int16 => values!(Int16Type),
            DataType::Int32 => values!(Int32Type),
            DataType::Int64 => values!(Int64Type),
            DataType::Float32 => values!(Float32Type),
            DataType::Float64 => values!(Float64Type),
            _ => values!(Decimal128Type),
        })
    }

    fn save(&self, cell: &Histogram, out: &mut Vec<u8>) {
        out.extend(cell.low.to_le_bytes());
        out.extend(cell.high.to_le_bytes());
        let mut last = 0;
        for (bar, count) in self.bars(cell) {
            save_number(u64::from(bar - last), out);
            save_number(count, out);
            last = bar;
        }
    }

    fn load(&self, cell: &mut Histogram, mut from: Saved<'_>) -> Result<usize> {
        cell.low = least(cell.low, f64::from_le_bytes(from.number()?));
        cell.high = most(cell.high, f64::from_le_bytes(from.number()?));
        let (mut bar, mut allocated) = (0u32, 0);
        while !from.0.is_empty() {
            bar = bar.wrapping_add(load_number(&mut from)? as u32) & ((1 << (12 + self.bits)) - 1);
            let times = load_number(&mut from)?;
            allocated += self.add(cell, bar, times);
        }
        Ok(allocated)
    }

    fn finish(&self, cell: &Histogram, times: usize, out: &mut Self::Out) -> Result<()> {
        let value = (cell.count > 0).then(|| {
            let (first, second, part) = position(cell.count, self.at);
            let bars = self.bars(cell);
            let find = |place: u64| {
                let mut before = 0;
                let bar = bars.iter().find(|(_, count)| {
                    before += count;
                    before > place
                });
                let middle = bar.map_or(f64::NAN, |(bar, _)| self.middle(*bar));
                // The first and last bars may start or end with their only value.
                if middle.is_nan() {
                    middle
                } else {
                    most(cell.low, least(middle, cell.high))
                }
            };
            (find(first), find(second), part)
        });
        out.resize(out.len() + times, value);
        Ok(())
    }

    fn done(&self, out: Self::Out) -> Result<ArrayRef> {
        let (mut low, mut high, mut parts) = (Vec::new(), Vec::new(), Vec::new());
        for value in out {
            low.push(value.map(|(low, _, _)| low));
            high.push(value.map(|(_, high, _)| high));
            parts.push(value.map_or(0.0, |(_, _, part)| part));
        }
        if let DataType::Decimal128(digits, scale) = self.kind {
            let edge = 10i128.pow(u32::from(digits)) - 1;
            let whole = |values: Vec<Option<f64>>| -> Result<ArrayRef> {
                let values = values
                    .into_iter()
                    .map(|value| value.map(|value| (value.round() as i128).clamp(-edge, edge)));
                let made: arrow_array::Decimal128Array = values.collect();
                Ok(std::sync::Arc::new(
                    made.with_precision_and_scale(digits, scale)?,
                ))
            };
            return interpolate(&whole(low)?, &whole(high)?, &parts);
        }
        let floats = |values: Vec<Option<f64>>| -> ArrayRef {
            std::sync::Arc::new(arrow_array::Float64Array::from(values))
        };
        interpolate(&floats(low), &floats(high), &parts)
    }

    fn weight(&self, cell: &Histogram) -> usize {
        match &cell.bars {
            Bars::Few(bars) => 4 * bars.len(),
            Bars::Many(pages) => 4 * pages.counts.len(),
        }
    }
}
