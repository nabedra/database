//! Decimal arithmetic with the digits and the rounding of PySpark 4.
//!
//! A result type has at most 38 digits. When a calculation needs more, digits after the point
//! go first, down to 6 of them, and the value is rounded half away from zero. A value that then
//! still doesn't fit is an error.

use arrow_array::ArrayRef;
use arrow_array::types::Decimal128Type;
use arrow_buffer::i256;
use arrow_schema::DataType;

use super::bound::{Args, Bound};
use super::kernel::{each_valid, map, primitive, zip};
use super::types::reduced;
use crate::{Error, Result};

/// Digits and scale of both arguments.
#[derive(Clone, Copy)]
pub(super) struct Decimals {
    pub left: (i32, i32),
    pub right: (i32, i32),
}

/// The powers of ten that a float holds exactly, as far as rounding needs them.
pub(super) const POWERS_F64: [f64; 16] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
];

/// 10 to a power from 0 to 38.
pub(super) fn power(exponent: i32) -> i128 {
    10i128.pow(exponent as u32)
}

/// 10 to a power from 0 to 76.
fn wide_power(exponent: i32) -> i256 {
    let half = exponent.min(38);
    i256::from_i128(power(half)).wrapping_mul(i256::from_i128(power(exponent - half)))
}

/// Whether a value has at most this many digits.
pub(super) fn fits(value: i128, digits: i32) -> bool {
    value.unsigned_abs() < power(digits) as u128
}

/// `value / one` rounded half away from zero.
pub(super) fn half_up(value: i128, one: i128) -> i128 {
    let (whole, rest) = (value / one, (value % one).abs());
    if rest >= one - rest {
        whole + value.signum()
    } else {
        whole
    }
}

fn wide_half_up(value: i256, one: i256) -> i256 {
    let (whole, rest) = value.wrapping_div_rem(one);
    let rest = rest.wrapping_abs();
    if rest >= one.wrapping_sub(rest) {
        whole.wrapping_add(value.signum())
    } else {
        whole
    }
}

/// Changes the digits after the point of a value to fewer, and refuses one with over 38 digits.
fn settle(value: i256, drop: i32) -> Option<i128> {
    let value = match drop {
        0 => value,
        drop => wide_half_up(value, wide_power(drop)),
    };
    value.to_i128().filter(|value| fits(*value, 38))
}

/// Changes the scale of a value, rounding half away from zero, and refuses one that has more
/// than `digits` digits.
pub(super) fn rescale(value: i128, from: i32, to: i32, digits: i32) -> Option<i128> {
    let value = if to >= from {
        value.checked_mul(power(to - from))?
    } else {
        half_up(value, power(from - to))
    };
    fits(value, digits).then_some(value)
}

fn size(data_type: &DataType) -> i32 {
    match data_type {
        DataType::Decimal128(_, scale) => *scale as i32,
        _ => 0,
    }
}

fn output(values: Vec<i128>, nulls: Option<arrow_buffer::NullBuffer>, to: &DataType) -> ArrayRef {
    primitive::<Decimal128Type>(values, nulls, to)
}

pub(super) fn add(args: Args, sizes: Decimals, subtract: bool) -> Result<Bound> {
    let Decimals {
        left: (p1, s1),
        right: (p2, s2),
    } = sizes;
    let scale = s1.max(s2);
    let digits = (p1 - s1).max(p2 - s2) + scale + 1;
    let data_type = reduced(digits, scale);
    let drop = scale - size(&data_type);
    let name = args.name();
    let (raise_a, raise_b) = (power(scale - s1), power(scale - s2));
    let raise_b = if subtract { -raise_b } else { raise_b };
    let to = data_type.clone();
    args.strict(data_type, false, move |values, rows, nulls| {
        let a = values[0].side::<Decimal128Type>();
        let b = values[1].side::<Decimal128Type>();
        if digits <= 38 {
            // The type has room for every result.
            let out = match (raise_a, raise_b) {
                (1, 1) => zip(a, b, rows, i128::wrapping_add),
                (1, -1) => zip(a, b, rows, i128::wrapping_sub),
                _ => zip(a, b, rows, |a, b| {
                    a.wrapping_mul(raise_a)
                        .wrapping_add(b.wrapping_mul(raise_b))
                }),
            };
            return Ok(output(out, nulls, &to));
        }
        let (wide_a, wide_b) = (i256::from_i128(raise_a), i256::from_i128(raise_b));
        let out = each_valid(rows, nulls.as_ref(), |row| {
            let a = i256::from_i128(a.at(row)).wrapping_mul(wide_a);
            let b = i256::from_i128(b.at(row)).wrapping_mul(wide_b);
            settle(a.wrapping_add(b), drop).ok_or(Error::Overflow(name))
        })?;
        Ok(output(out, nulls, &to))
    })
}

pub(super) fn mul(args: Args, sizes: Decimals) -> Result<Bound> {
    let Decimals {
        left: (p1, s1),
        right: (p2, s2),
    } = sizes;
    let data_type = reduced(p1 + p2 + 1, s1 + s2);
    let drop = s1 + s2 - size(&data_type);
    let to = data_type.clone();
    args.strict(data_type, false, move |values, rows, nulls| {
        let a = values[0].side::<Decimal128Type>();
        let b = values[1].side::<Decimal128Type>();
        if p1 <= 18 && p2 <= 18 {
            // Both fit 64 bits, so one multiplication of the processor is enough.
            let out = zip(a, b, rows, |a, b| (a as i64 as i128) * (b as i64 as i128));
            return Ok(output(out, nulls, &to));
        }
        if p1 + p2 < 38 {
            return Ok(output(zip(a, b, rows, i128::wrapping_mul), nulls, &to));
        }
        let out = each_valid(rows, nulls.as_ref(), |row| {
            product(a.at(row), b.at(row), drop).ok_or(Error::Overflow("mul"))
        })?;
        Ok(output(out, nulls, &to))
    })
}

fn product(a: i128, b: i128, drop: i32) -> Option<i128> {
    if let Some(value) = a.checked_mul(b) {
        let value = match drop {
            0 => value,
            1..=38 => half_up(value, power(drop)),
            _ => 0,
        };
        return fits(value, 38).then_some(value);
    }
    let value = i256::from_i128(a).wrapping_mul(i256::from_i128(b));
    // PySpark keeps 39 digits of a product before it rounds to the scale of the result.
    let extra = value.wrapping_abs().checked_ilog10()? as i32 + 1 - 39;
    if extra <= 0 {
        return settle(value, drop);
    }
    if extra >= drop {
        return None;
    }
    settle(wide_half_up(value, wide_power(extra)), drop - extra)
}

pub(super) fn divide(args: Args, sizes: Decimals) -> Result<Bound> {
    let Decimals {
        left: (p1, s1),
        right: (p2, s2),
    } = sizes;
    let scale = (s1 + p2 + 1).max(6);
    let data_type = reduced(p1 - s1 + s2 + scale, scale);
    let scale = size(&data_type);
    let raise = scale + s2 - s1;
    // From this divisor on, PySpark's first rounding, to 38 digits after the point, can turn a
    // little less than a half into a half.
    let twice = power(38 - scale);
    let plain = if scale == 38 {
        u128::MAX
    } else {
        twice as u128
    };
    let to = data_type.clone();
    args.strict(data_type, false, move |values, rows, nulls| {
        let a = values[0].side::<Decimal128Type>();
        let b = values[1].side::<Decimal128Type>();
        let raise_a = (0..=38).contains(&raise).then(|| power(raise));
        let out = each_valid(rows, nulls.as_ref(), |row| {
            let (a, b) = (a.at(row), b.at(row));
            if b == 0 {
                return Err(Error::DivisionByZero);
            }
            if let Some(a) = raise_a.and_then(|raise| a.checked_mul(raise))
                && b.unsigned_abs() < plain
            {
                let (whole, rest) = (a / b, (a % b).abs());
                let up = rest >= b.abs() - rest;
                let sign = if (a < 0) == (b < 0) { 1 } else { -1 };
                let value = if up { whole + sign } else { whole };
                return match fits(value, 38) {
                    true => Ok(value),
                    false => Err(Error::Overflow("div")),
                };
            }
            wide_quotient(a, b, raise, twice).ok_or(Error::Overflow("div"))
        })?;
        Ok(output(out, nulls, &to))
    })
}

fn wide_quotient(a: i128, b: i128, raise: i32, twice: i128) -> Option<i128> {
    let (a, b) = (i256::from_i128(a), i256::from_i128(b));
    let (over, under) = match raise {
        // Over 76 digits divided by at most 38 can't give a result that fits.
        0.. => (a.checked_mul(wide_power(raise))?, b),
        _ => (a, b.checked_mul(wide_power(-raise))?),
    };
    let negative = over.is_negative() != under.is_negative();
    let under = under.wrapping_abs();
    let (whole, rest) = over.wrapping_abs().wrapping_div_rem(under);
    let short = under.wrapping_sub(rest).wrapping_sub(rest);
    let up = !short.is_positive()
        || (twice > 1
            && short
                .checked_mul(i256::from_i128(twice))
                .is_some_and(|short| short <= under));
    let whole = if up {
        whole.wrapping_add(i256::ONE)
    } else {
        whole
    };
    let value = whole.to_i128().filter(|value| fits(*value, 38))?;
    Some(if negative { -value } else { value })
}

pub(super) fn remainder(args: Args, sizes: Decimals) -> Result<Bound> {
    let Decimals {
        left: (p1, s1),
        right: (p2, s2),
    } = sizes;
    let scale = s1.max(s2);
    let data_type = reduced((p1 - s1).min(p2 - s2) + scale, scale);
    let (raise_a, raise_b) = (power(scale - s1), power(scale - s2));
    let to = data_type.clone();
    args.strict(data_type, false, move |values, rows, nulls| {
        let a = values[0].side::<Decimal128Type>();
        let b = values[1].side::<Decimal128Type>();
        let out = each_valid(rows, nulls.as_ref(), |row| {
            let (a, b) = (a.at(row), b.at(row));
            if b == 0 {
                return Err(Error::DivisionByZero);
            }
            if let (Some(a), Some(b)) = (a.checked_mul(raise_a), b.checked_mul(raise_b)) {
                return Ok(a % b);
            }
            let a = i256::from_i128(a).wrapping_mul(i256::from_i128(raise_a));
            let b = i256::from_i128(b).wrapping_mul(i256::from_i128(raise_b));
            a.wrapping_rem(b).to_i128().ok_or(Error::Overflow("mod"))
        })?;
        Ok(output(out, nulls, &to))
    })
}

/// Rounds to `keep` digits after the point, or to tens, hundreds and so on when it's negative.
pub(super) fn round(args: Args, (digits, scale): (i32, i32), keep: i32) -> Result<Bound> {
    let whole = digits - scale + 1;
    let (digits, to_scale) = if keep < 0 {
        (whole.max(1 - keep).min(38), 0)
    } else {
        let kept = keep.min(scale);
        ((whole + kept).min(38), kept)
    };
    let data_type = DataType::Decimal128(digits as u8, to_scale as i8);
    let to = data_type.clone();
    args.strict(data_type, false, move |values, rows, nulls| {
        let a = values[0].side::<Decimal128Type>();
        let drop = scale - keep;
        let out = if drop <= 0 {
            map(a, rows, |a| a)
        } else if drop > 38 {
            vec![0; rows]
        } else {
            let one = power(drop);
            let back = power((-keep).max(0));
            each_valid(rows, nulls.as_ref(), |row| {
                half_up(a.at(row), one)
                    .checked_mul(back)
                    .filter(|value| fits(*value, digits))
                    .ok_or(Error::Overflow("round"))
            })?
        };
        Ok(output(out, nulls, &to))
    })
}

/// Rounds a number written without an exponent to `keep` digits after the point.
pub(super) fn round_text(text: &str, keep: i32) -> f64 {
    let (sign, text) = match text.strip_prefix('-') {
        Some(text) => ("-", text),
        None => ("", text),
    };
    let (whole, rest) = text.split_once('.').unwrap_or((text, ""));
    let mut digits: Vec<u8> = whole.bytes().chain(rest.bytes()).collect();
    let cut = whole.len() as i64 + keep as i64;
    if cut < 0 {
        return 0.0;
    }
    let cut = cut as usize;
    if cut < digits.len() {
        let up = digits[cut] >= b'5';
        digits.truncate(cut);
        digits.insert(0, b'0');
        if up {
            for digit in digits.iter_mut().rev() {
                if *digit < b'9' {
                    *digit += 1;
                    break;
                }
                *digit = b'0';
            }
        }
    } else {
        digits.resize(cut, b'0');
    }
    let digits = String::from_utf8_lossy(&digits);
    // Digits and an exponent always parse. Zero loses its sign, as in PySpark.
    let value: f64 = format!("{sign}{digits}e{}", -keep).parse().unwrap_or(0.0);
    if value == 0.0 { 0.0 } else { value }
}
