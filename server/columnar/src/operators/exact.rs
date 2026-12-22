//! Sums without rounding. A sum of floats is kept as a whole number times a power of two, so the
//! order of the work and the number of machines never change it. It is rounded once, at the end.

use std::mem::size_of;

use arrow_buffer::i256;
use num_bigint::{BigInt, BigUint, Sign};

use crate::{Error, Result};

/// The whole number of a sum: 128 bits, or 256 for products.
pub(super) trait Whole: Copy {
    const BITS: u32;
    const ZERO: Self;
    fn is_zero(self) -> bool;
    /// Bits it needs with its sign.
    fn width(self) -> u32;
    fn trailing_zeros(self) -> u32;
    fn left(self, bits: u32) -> Self;
    fn right(self, bits: u32) -> Self;
    fn plus(self, other: Self) -> Option<Self>;
    fn big(self) -> BigInt;
    fn save(self, out: &mut Vec<u8>);
    /// Reads what `save` wrote.
    fn load(bytes: &[u8]) -> Option<Self>;
}

impl Whole for i128 {
    const BITS: u32 = 128;
    const ZERO: Self = 0;

    fn is_zero(self) -> bool {
        self == 0
    }

    fn width(self) -> u32 {
        129 - (self ^ (self >> 127)).leading_zeros()
    }

    fn trailing_zeros(self) -> u32 {
        Self::trailing_zeros(self)
    }

    fn left(self, bits: u32) -> Self {
        self << bits
    }

    fn right(self, bits: u32) -> Self {
        self >> bits
    }

    fn plus(self, other: Self) -> Option<Self> {
        self.checked_add(other)
    }

    fn big(self) -> BigInt {
        self.into()
    }

    fn save(self, out: &mut Vec<u8>) {
        out.extend(self.to_le_bytes());
    }

    fn load(bytes: &[u8]) -> Option<Self> {
        bytes.try_into().ok().map(Self::from_le_bytes)
    }
}

impl Whole for i256 {
    const BITS: u32 = 256;
    const ZERO: Self = i256::ZERO;

    fn is_zero(self) -> bool {
        self == Self::ZERO
    }

    fn width(self) -> u32 {
        let (low, high) = self.to_parts();
        let sign = high >> 127;
        let high = high ^ sign;
        if high == 0 {
            129 - (low ^ sign as u128).leading_zeros()
        } else {
            257 - high.leading_zeros()
        }
    }

    fn trailing_zeros(self) -> u32 {
        Self::trailing_zeros(&self)
    }

    fn left(self, bits: u32) -> Self {
        self << bits as u8
    }

    fn right(self, bits: u32) -> Self {
        self >> bits as u8
    }

    fn plus(self, other: Self) -> Option<Self> {
        self.checked_add(other)
    }

    fn big(self) -> BigInt {
        BigInt::from_signed_bytes_le(&self.to_le_bytes())
    }

    fn save(self, out: &mut Vec<u8>) {
        out.extend(self.to_le_bytes());
    }

    fn load(bytes: &[u8]) -> Option<Self> {
        bytes.try_into().ok().map(Self::from_le_bytes)
    }
}

/// What a sum becomes when its bits are too far apart, or when it had a NaN or an infinity.
#[derive(Clone, Debug, Default)]
struct Large {
    sum: BigInt,
    exponent: i32,
    /// NaN, infinity and minus infinity.
    special: [i64; 3],
}

/// An exact sum: a whole number times two to the exponent.
#[derive(Clone, Debug)]
pub(super) struct Exact<W> {
    sum: W,
    large: Option<Box<Large>>,
    exponent: i32,
}

impl<W: Whole> Default for Exact<W> {
    fn default() -> Self {
        Self {
            sum: W::ZERO,
            large: None,
            exponent: 0,
        }
    }
}

/// The whole number and the exponent of a finite float.
pub(super) fn decode(value: f64) -> (i128, i32) {
    let bits = value.to_bits();
    let exponent = (bits >> 52 & 0x7ff) as i32;
    let fraction = bits & ((1 << 52) - 1);
    let whole = i128::from(if exponent == 0 {
        fraction
    } else {
        fraction | 1 << 52
    });
    (
        if value.is_sign_negative() {
            -whole
        } else {
            whole
        },
        exponent.max(1) - 1075,
    )
}

impl<W: Whole> Exact<W> {
    /// Adds `value * 2^exponent`. Returns the bytes it had to allocate, about.
    #[inline]
    pub fn add(&mut self, value: W, exponent: i32) -> usize {
        if self.large.is_none() {
            let up = exponent - self.exponent;
            if up >= 0 && (up as u32) < W::BITS && value.width() + (up as u32) < W::BITS {
                if let Some(sum) = self.sum.plus(value.left(up as u32)) {
                    self.sum = sum;
                    return 0;
                }
            } else if self.sum.is_zero() {
                self.sum = value;
                self.exponent = if value.is_zero() { 0 } else { exponent };
                return 0;
            } else if up < 0 && self.sum.width() + up.unsigned_abs() < W::BITS {
                self.sum = self.sum.left(up.unsigned_abs());
                self.exponent = exponent;
                if let Some(sum) = self.sum.plus(value) {
                    self.sum = sum;
                    return 0;
                }
            }
        }
        self.add_far(value, exponent)
    }

    #[cold]
    fn add_far(&mut self, value: W, exponent: i32) -> usize {
        if value.is_zero() {
            return 0;
        }
        let mut allocated = 0;
        if self.large.is_none() {
            // Zeros at the end can make room.
            let (a, b) = (self.sum.trailing_zeros(), value.trailing_zeros());
            if !self.sum.is_zero() && (a > 0 || b > 0) {
                let (sum, value) = (self.sum.right(a), value.right(b));
                let (at, exponent) = (self.exponent + a as i32, exponent + b as i32);
                let low = at.min(exponent);
                let (x, y) = ((at - low) as u32, (exponent - low) as u32);
                if x < W::BITS
                    && y < W::BITS
                    && sum.width() + x < W::BITS
                    && value.width() + y < W::BITS
                    && let Some(sum) = sum.left(x).plus(value.left(y))
                {
                    (self.sum, self.exponent) = (sum, low);
                    return 0;
                }
            }
            allocated = size_of::<Large>() + 64;
        }
        self.large().add(value.big(), exponent);
        allocated
    }

    fn large(&mut self) -> &mut Large {
        let (sum, exponent) = (std::mem::replace(&mut self.sum, W::ZERO), self.exponent);
        self.large.get_or_insert_with(|| {
            Box::new(Large {
                sum: sum.big(),
                exponent,
                special: [0; 3],
            })
        })
    }

    /// Counts a NaN or an infinity in or out.
    #[cold]
    pub fn special(&mut self, value: f64, remove: bool) -> usize {
        let kind = if value.is_nan() {
            0
        } else if value > 0.0 {
            1
        } else {
            2
        };
        let allocated = if self.large.is_none() {
            size_of::<Large>() + 64
        } else {
            0
        };
        self.large().special[kind] += if remove { -1 } else { 1 };
        allocated
    }

    pub fn merge(&mut self, other: &Self) -> usize {
        let Some(large) = &other.large else {
            return self.add(other.sum, other.exponent);
        };
        let allocated = if self.large.is_none() {
            size_of::<Large>() + 64
        } else {
            0
        };
        let mine = self.large();
        mine.add(large.sum.clone(), large.exponent);
        for (mine, other) in mine.special.iter_mut().zip(large.special) {
            *mine += other;
        }
        allocated
    }

    /// NaN or an infinity, when the values that were added make one.
    pub fn not_finite(&self) -> Option<f64> {
        match self.large.as_ref()?.special {
            [0, 0, 0] => None,
            [0, _, 0] => Some(f64::INFINITY),
            [0, 0, _] => Some(f64::NEG_INFINITY),
            _ => Some(f64::NAN),
        }
    }

    pub fn big(&self) -> (BigInt, i32) {
        match &self.large {
            Some(large) => (large.sum.clone(), large.exponent),
            None => (self.sum.big(), self.exponent),
        }
    }

    pub fn save(&self, out: &mut Vec<u8>) {
        let Some(large) = &self.large else {
            out.push(0);
            out.extend(self.exponent.to_le_bytes());
            return self.sum.save(out);
        };
        let bytes = large.sum.to_signed_bytes_le();
        out.push(1);
        out.extend(large.exponent.to_le_bytes());
        large
            .special
            .iter()
            .for_each(|count| out.extend(count.to_le_bytes()));
        out.extend((bytes.len() as u32).to_le_bytes());
        out.extend(bytes);
    }
}

impl Exact<i128> {
    /// The sum divided by `by`, rounded once. `None` when it doesn't fit a float.
    pub fn divided(&self, by: u64) -> Option<f64> {
        if let Some(value) = self.not_finite() {
            return Some(value);
        }
        if self.large.is_some() {
            let (sum, exponent) = self.big();
            return ratio(&sum, &by.into(), exponent);
        }
        divide(self.sum, by, self.exponent)
    }
}

/// `value * 2^exponent / by`, rounded once.
pub(super) fn divide(value: i128, by: u64, exponent: i32) -> Option<f64> {
    if value == 0 {
        return Some(0.0);
    }
    let size = value.unsigned_abs();
    if by == 1 {
        return round(value < 0, size, false, exponent);
    }
    let up = size.leading_zeros();
    let (size, by) = (size << up, u128::from(by));
    round(value < 0, size / by, size % by != 0, exponent - up as i32)
}

impl Large {
    fn add(&mut self, value: BigInt, exponent: i32) {
        if exponent < self.exponent {
            self.sum <<= self.exponent - exponent;
            self.exponent = exponent;
        }
        self.sum += value << (exponent - self.exponent);
    }
}

/// The closest float to `size * 2^exponent`, where `more` says that a little more was cut off.
/// `size` has at least 55 bits when `more` is true.
fn round(negative: bool, size: u128, more: bool, exponent: i32) -> Option<f64> {
    if size == 0 {
        return Some(0.0);
    }
    let top = exponent + 127 - size.leading_zeros() as i32;
    if top > 1023 {
        return None;
    }
    // The last bit a float of this size has.
    let last = (top - 52).max(-1074);
    let cut = last - exponent;
    let kept = if cut <= 0 {
        size << -cut
    } else if cut > 128 {
        0
    } else {
        let whole = if cut == 128 { 0 } else { size >> cut };
        let half = 1u128 << (cut - 1);
        let rest = size & ((half - 1) | half);
        let up = rest > half || rest == half && (more || whole & 1 == 1);
        whole + u128::from(up)
    };
    let kept = kept as u64;
    // A carry out of the fraction adds one to the exponent, as it should.
    let bits = if kept < 1 << 52 {
        kept
    } else {
        (((last + 1075) as u64 - 1) << 52) + kept
    };
    let value = f64::from_bits(bits);
    value
        .is_finite()
        .then_some(if negative { -value } else { value })
}

fn round_big(negative: bool, mut size: BigUint, mut more: bool, mut exponent: i32) -> Option<f64> {
    let over = size.bits().saturating_sub(128);
    if over > 0 {
        more |= size.trailing_zeros().is_some_and(|zeros| zeros < over);
        size >>= over;
        exponent += over as i32;
    }
    round(
        negative,
        u128::try_from(size).unwrap_or(u128::MAX),
        more,
        exponent,
    )
}

/// `value / by * 2^exponent`, rounded once.
pub(super) fn ratio(value: &BigInt, by: &BigUint, exponent: i32) -> Option<f64> {
    let up = (by.bits() + 66).saturating_sub(value.bits());
    let size = value.magnitude() << up;
    let whole = &size / by;
    let more = &whole * by != size;
    round_big(
        value.sign() == Sign::Minus,
        whole,
        more,
        exponent - up as i32,
    )
}

/// The square root of `value / by * 2^exponent`, rounded once.
pub(super) fn root(value: &BigUint, by: &BigUint, exponent: i32) -> Option<f64> {
    let mut up = (by.bits() + 132).saturating_sub(value.bits());
    if (i64::from(exponent) - up as i64) % 2 != 0 {
        up += 1;
    }
    let size = value << up;
    let whole = &size / by;
    let root = whole.sqrt();
    let more = &root * &root != whole || &whole * by != size;
    round_big(false, root, more, (exponent - up as i32) / 2)
}

/// Reads what `save` wrote.
pub(super) struct Saved<'a>(pub &'a [u8]);

impl<'a> Saved<'a> {
    pub fn bytes(&mut self, len: usize) -> Result<&'a [u8]> {
        let (now, rest) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| Error::Type("the state of a total is damaged".into()))?;
        self.0 = rest;
        Ok(now)
    }

    pub fn number<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self
            .bytes(N)?
            .try_into()
            .expect("as many bytes as were asked for"))
    }

    pub fn long(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.number()?))
    }

    pub fn exact<W: Whole>(&mut self) -> Result<Exact<W>> {
        let is_large = self.number::<1>()?[0] == 1;
        let exponent = i32::from_le_bytes(self.number()?);
        if !is_large {
            let sum = W::load(self.bytes(W::BITS as usize / 8)?).unwrap_or(W::ZERO);
            return Ok(Exact {
                sum,
                large: None,
                exponent,
            });
        }
        let special = [self.long()?, self.long()?, self.long()?];
        let len = u32::from_le_bytes(self.number()?) as usize;
        let sum = BigInt::from_signed_bytes_le(self.bytes(len)?);
        let large = Some(Box::new(Large {
            sum,
            exponent,
            special,
        }));
        Ok(Exact {
            sum: W::ZERO,
            large,
            exponent: 0,
        })
    }
}
