//! Conversions: the ones a user asks for, and the ones that give two arguments one type.

use std::borrow::Cow;
use std::fmt::Write;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, BooleanArray, ListArray, make_array, new_null_array};
use arrow_buffer::NullBuffer;
use arrow_schema::DataType;

use super::bound::{Args, Bound, Function};
use super::dates::{self, MICROS_OF_DAY, MICROS_OF_SECOND};
use super::decimal::{fits, half_up, power, rescale};
use super::kernel::{Value, Writer, each_optional, each_valid, primitive, write_texts};
use super::pattern::Pattern;
use super::types::{same, timestamp};
use crate::{Error, Result};

pub(super) const FUNCTIONS: &[Function] = &[
    Function {
        name: "to_text",
        takes: "one value",
        bind: |args| {
            args.count(1, 1)?;
            args.strict(DataType::Utf8, false, |values, rows, nulls| {
                let array = values[0].array();
                if *array.data_type() == DataType::Utf8 {
                    return Ok(array.clone());
                }
                write_texts("to_text", rows, nulls, rows * 8, |row, out| {
                    write_value(out, array, row)
                })
            })
        },
    },
    Function {
        name: "to_int",
        takes: "a number, a text, a bool or a timestamp",
        bind: to_int,
    },
    Function {
        name: "to_float",
        takes: "a number, a text, a bool or a timestamp",
        bind: to_float,
    },
    Function {
        name: "to_decimal",
        takes: "a number, a text, a bool or a timestamp, then up to 38 digits and how many of them come after the point",
        bind: to_decimal,
    },
    Function {
        name: "to_bool",
        takes: "a number, a text or a bool",
        bind: to_bool,
    },
    Function {
        name: "to_date",
        takes: "a text, a timestamp or a date, and a pattern for a text",
        bind: to_date,
    },
    Function {
        name: "to_timestamp",
        takes: "a text, a date, a timestamp or an int of seconds, and a pattern for a text",
        bind: to_timestamp,
    },
];

fn invalid(value: impl Into<String>, to: &'static str) -> Error {
    Error::Invalid {
        value: value.into(),
        to,
    }
}

/// `f` of each row that isn't empty. A value that can't be converted is an error, or empty when
/// the user asked for that.
fn convert_each<R: Clone + Default>(
    rows: usize,
    nulls: Option<NullBuffer>,
    or_empty: bool,
    f: impl Fn(usize) -> Result<R>,
) -> Result<(Vec<R>, Option<NullBuffer>)> {
    if or_empty {
        return each_optional(rows, nulls, |row| Ok(f(row).ok()));
    }
    Ok((each_valid(rows, nulls.as_ref(), f)?, nulls))
}

fn to_int(mut args: Args) -> Result<Bound> {
    args.count(1, 2)?;
    let or_empty = args.errors_option(1)?;
    args.keep(1);
    args.check(0, is_convertible)?;
    args.strict(DataType::Int64, or_empty, move |values, rows, nulls| {
        let value = &values[0];
        let array = value.array();
        let (out, nulls) = match array.data_type() {
            DataType::Int64 => return Ok(array.clone()),
            DataType::Int8 | DataType::Int16 | DataType::Int32 => {
                return converted(array, &DataType::Int64);
            }
            DataType::Boolean => {
                let array = array.as_boolean();
                (
                    (0..rows).map(|row| array.value(row) as i64).collect(),
                    nulls,
                )
            }
            DataType::Decimal128(_, scale) => {
                let one = power(*scale as i32);
                let array = array.as_primitive::<Decimal128Type>();
                convert_each(rows, nulls, or_empty, |row| {
                    let whole = array.value(row) / one;
                    whole.try_into().map_err(|_| Error::Overflow("to_int"))
                })?
            }
            DataType::Timestamp(..) => {
                let array = array.as_primitive::<TimestampMicrosecondType>();
                let seconds = |row| array.value(row).div_euclid(MICROS_OF_SECOND);
                ((0..rows).map(seconds).collect(), nulls)
            }
            DataType::Utf8 => {
                let array = array.as_string::<i32>();
                convert_each(rows, nulls, or_empty, |row| {
                    let text = array.value(row);
                    parse_int(text).ok_or_else(|| invalid(text, "whole number of 64 bits"))
                })?
            }
            _ => {
                let array = floats(value);
                let array = array.side::<Float64Type>();
                convert_each(rows, nulls, or_empty, |row| {
                    float_to_int(array.at(row)).ok_or(Error::Overflow("to_int"))
                })?
            }
        };
        Ok(primitive::<Int64Type>(out, nulls, &DataType::Int64))
    })
}

/// The whole part of a float, if an `int` holds it.
pub(super) fn float_to_int(value: f64) -> Option<i64> {
    // 2^63 is exact as a float. The largest int isn't.
    let limit = 9_223_372_036_854_775_808.0;
    (value >= -limit && value < limit).then_some(value as i64)
}

fn is_convertible(data_type: &DataType) -> bool {
    super::types::is_number(data_type)
        || matches!(
            data_type,
            DataType::Utf8 | DataType::Boolean | DataType::Timestamp(..)
        )
}

/// Without the spaces and control characters around it.
pub(super) fn trimmed(text: &str) -> &str {
    text.trim_matches(|char: char| char <= ' ' || char == '\x7f')
}

fn parse_int(text: &str) -> Option<i64> {
    trimmed(text).parse().ok()
}

/// Reads a float, `inf`, `infinity` and `nan` in any case. A sign goes only before `NaN`.
fn parse_float(text: &str) -> Option<f64> {
    let value: f64 = text.parse().ok()?;
    let is_plain = !value.is_nan() || !text.starts_with(['+', '-']) || text.ends_with("NaN");
    is_plain.then_some(value)
}

fn to_float(mut args: Args) -> Result<Bound> {
    args.count(1, 2)?;
    let or_empty = args.errors_option(1)?;
    args.keep(1);
    args.check(0, is_convertible)?;
    args.strict(DataType::Float64, or_empty, move |values, rows, nulls| {
        let array = values[0].array();
        let (out, nulls) = match array.data_type() {
            DataType::Float64 => return Ok(array.clone()),
            DataType::Boolean => {
                let array = array.as_boolean();
                let number = |row| if array.value(row) { 1.0 } else { 0.0 };
                ((0..rows).map(number).collect(), nulls)
            }
            DataType::Timestamp(..) => {
                let array = array.as_primitive::<TimestampMicrosecondType>();
                let seconds = |row| array.value(row) as f64 / 1e6;
                ((0..rows).map(seconds).collect(), nulls)
            }
            DataType::Utf8 => {
                let array = array.as_string::<i32>();
                convert_each(rows, nulls, or_empty, |row| {
                    let text = array.value(row);
                    parse_float(trimmed(text)).ok_or_else(|| invalid(text, "number"))
                })?
            }
            _ => return converted(array, &DataType::Float64),
        };
        Ok(primitive::<Float64Type>(out, nulls, &DataType::Float64))
    })
}

fn to_decimal(mut args: Args) -> Result<Bound> {
    args.count(3, 4)?;
    let or_empty = args.errors_option(3)?;
    args.check(0, is_convertible)?;
    let (digits, scale) = match (args.int_option(1)?, args.int_option(2)?) {
        (Some(digits @ 1..=38), Some(scale @ 0..)) if scale <= digits => {
            (digits as i32, scale as i32)
        }
        (digits, scale) => {
            return Err(args.error(format_args!(
                "it was given {} digits, {} of them after the point",
                digits.unwrap_or(0),
                scale.unwrap_or(0)
            )));
        }
    };
    args.keep(1);
    let to = DataType::Decimal128(digits as u8, scale as i8);
    args.strict(to.clone(), or_empty, move |values, rows, nulls| {
        let array = values[0].array();
        let fit = |value: i128, from: i32| {
            rescale(value, from, scale, digits).ok_or(Error::Overflow("to_decimal"))
        };
        macro_rules! float {
            ($type:ty) => {{
                let array = array.as_primitive::<$type>();
                convert_each(rows, nulls, or_empty, |row| {
                    let value = array.value(row) as f64;
                    if !value.is_finite() {
                        return Err(invalid(java_float(value), "number with digits"));
                    }
                    parse_decimal(&format!("{value:e}"), digits, scale)
                })?
            }};
        }
        let (out, nulls) = match array.data_type() {
            DataType::Boolean => {
                let array = array.as_boolean();
                convert_each(rows, nulls, or_empty, |row| {
                    fit(array.value(row) as i128, 0)
                })?
            }
            DataType::Decimal128(_, from) => {
                let from = *from as i32;
                let array = array.as_primitive::<Decimal128Type>();
                convert_each(rows, nulls, or_empty, |row| fit(array.value(row), from))?
            }
            DataType::Timestamp(..) => {
                let array = array.as_primitive::<TimestampMicrosecondType>();
                convert_each(rows, nulls, or_empty, |row| {
                    fit(array.value(row) as i128, 6)
                })?
            }
            DataType::Utf8 => {
                let array = array.as_string::<i32>();
                convert_each(rows, nulls, or_empty, |row| {
                    parse_decimal(array.value(row), digits, scale)
                })?
            }
            DataType::Float32 => float!(Float32Type),
            DataType::Float64 => float!(Float64Type),
            _ => {
                let array = converted(array, &DataType::Int64)?;
                let array = array.as_primitive::<Int64Type>();
                convert_each(rows, nulls, or_empty, |row| {
                    fit(array.value(row) as i128, 0)
                })?
            }
        };
        Ok(primitive::<Decimal128Type>(out, nulls, &to))
    })
}

/// Where the digits 0 to 9 of other scripts start: those that Java's `BigDecimal`, and so PySpark,
/// reads in a decimal. PySpark reads only 0 to 9 in ints and floats.
const ZEROS: [u16; 36] = [
    0x0660, 0x06f0, 0x07c0, 0x0966, 0x09e6, 0x0a66, 0x0ae6, 0x0b66, 0x0be6, 0x0c66, 0x0ce6, 0x0d66,
    0x0de6, 0x0e50, 0x0ed0, 0x0f20, 0x1040, 0x1090, 0x17e0, 0x1810, 0x1946, 0x19d0, 0x1a80, 0x1a90,
    0x1b50, 0x1bb0, 0x1c40, 0x1c50, 0xa620, 0xa8d0, 0xa900, 0xa9d0, 0xa9f0, 0xaa50, 0xabf0, 0xff10,
];

/// The same text with the digits of other scripts as 0 to 9.
fn plain_digits(text: &str) -> Cow<'_, str> {
    if text.is_ascii() {
        return Cow::Borrowed(text);
    }
    let plain = |char: char| {
        let code = u32::from(char);
        let last = ZEROS.partition_point(|zero| u32::from(*zero) <= code);
        let digit = code - u32::from(*ZEROS.get(last.checked_sub(1)?)?);
        char::from_digit(digit, 10)
    };
    Cow::Owned(text.chars().map(|c| plain(c).unwrap_or(c)).collect())
}

/// Reads a number such as `-12.5` or `1.25e3`, rounding half away from zero.
fn parse_decimal(text: &str, digits: i32, scale: i32) -> Result<i128> {
    let wrong = || invalid(text, "number");
    let plain = plain_digits(text);
    let (negative, number) = match trimmed(&plain) {
        number if number.starts_with('-') => (true, &number[1..]),
        number => (false, number.strip_prefix('+').unwrap_or(number)),
    };
    let (number, exponent) = match number.split_once(['e', 'E']) {
        Some((number, exponent)) => (number, exponent.parse::<i32>().map_err(|_| wrong())?),
        None => (number, 0),
    };
    let (whole, rest) = number.split_once('.').unwrap_or((number, ""));
    let mut all = whole.bytes().chain(rest.bytes());
    if whole.len() + rest.len() == 0 || !all.clone().all(|digit| digit.is_ascii_digit()) {
        return Err(wrong());
    }
    // How many of the digits come before the last one that is kept.
    let kept = whole.len() as i64 + exponent as i64 + scale as i64;
    let mut value: i128 = 0;
    for _ in 0..kept.max(0) {
        let Some(digit) = all.next() else {
            if value == 0 {
                break;
            }
            value = value.saturating_mul(10);
            if !fits(value, 38) {
                break;
            }
            continue;
        };
        value = value
            .saturating_mul(10)
            .saturating_add((digit - b'0') as i128);
    }
    if kept >= 0 && all.next().is_some_and(|digit| digit >= b'5') {
        value = value.saturating_add(1);
    }
    if !fits(value, digits) {
        return Err(Error::Overflow("to_decimal"));
    }
    Ok(if negative { -value } else { value })
}

fn to_bool(mut args: Args) -> Result<Bound> {
    args.count(1, 2)?;
    let or_empty = args.errors_option(1)?;
    args.keep(1);
    args.check(0, |data_type| {
        is_convertible(data_type) && !matches!(data_type, DataType::Timestamp(..))
    })?;
    args.strict(DataType::Boolean, or_empty, move |values, rows, nulls| {
        let array = values[0].array();
        macro_rules! nonzero {
            ($type:ty, $zero:expr) => {{
                let values = array.as_primitive::<$type>().values();
                (values.iter().map(|value| *value != $zero).collect(), nulls)
            }};
        }
        let (out, nulls): (Vec<bool>, _) = match array.data_type() {
            DataType::Boolean => return Ok(array.clone()),
            DataType::Int8 => nonzero!(Int8Type, 0),
            DataType::Int16 => nonzero!(Int16Type, 0),
            DataType::Int32 => nonzero!(Int32Type, 0),
            DataType::Int64 => nonzero!(Int64Type, 0),
            DataType::Float32 => nonzero!(Float32Type, 0.0),
            DataType::Float64 => nonzero!(Float64Type, 0.0),
            DataType::Decimal128(..) => nonzero!(Decimal128Type, 0),
            _ => {
                let array = array.as_string::<i32>();
                convert_each(rows, nulls, or_empty, |row| {
                    let text = array.value(row);
                    let is = |choices: &[&str]| {
                        let text = trimmed(text);
                        choices
                            .iter()
                            .any(|choice| text.eq_ignore_ascii_case(choice))
                    };
                    if is(&["t", "true", "y", "yes", "1"]) {
                        Ok(true)
                    } else if is(&["f", "false", "n", "no", "0"]) {
                        Ok(false)
                    } else {
                        Err(invalid(text, "bool"))
                    }
                })?
            }
        };
        Ok(Arc::new(BooleanArray::new(out.into(), nulls)))
    })
}

/// The pattern of a text, checked once.
fn pattern(args: &Args) -> Result<Option<Pattern>> {
    let Some(pattern) = args.text_option(1)? else {
        return Ok(None);
    };
    args.text(0)?;
    Pattern::to_read(&pattern)
        .map(Some)
        .map_err(|what| args.error(what))
}

fn to_date(mut args: Args) -> Result<Bound> {
    args.count(1, 3)?;
    let pattern = pattern(&args)?;
    let or_empty = args.errors_option(2)?;
    args.keep(1);
    args.check(0, |data_type| {
        matches!(
            data_type,
            DataType::Utf8 | DataType::Timestamp(..) | DataType::Date32
        )
    })?;
    args.strict(DataType::Date32, or_empty, move |values, rows, nulls| {
        let array = values[0].array();
        let (out, nulls) = match array.data_type() {
            DataType::Date32 => return Ok(array.clone()),
            DataType::Timestamp(..) => {
                let array = array.as_primitive::<TimestampMicrosecondType>();
                let day = |row| array.value(row).div_euclid(MICROS_OF_DAY) as i32;
                ((0..rows).map(day).collect(), nulls)
            }
            _ => {
                let array = array.as_string::<i32>();
                convert_each(rows, nulls, or_empty, |row| {
                    let text = array.value(row);
                    let day = match &pattern {
                        Some(pattern) => pattern
                            .read(text)
                            .map(|micros| micros.div_euclid(MICROS_OF_DAY) as i32),
                        None => dates::parse_date(text),
                    };
                    day.ok_or_else(|| invalid(text, "date"))
                })?
            }
        };
        Ok(primitive::<Date32Type>(out, nulls, &DataType::Date32))
    })
}

fn to_timestamp(mut args: Args) -> Result<Bound> {
    args.count(1, 3)?;
    let pattern = pattern(&args)?;
    let or_empty = args.errors_option(2)?;
    args.keep(1);
    args.check(0, |data_type| {
        super::types::is_int(data_type)
            || matches!(
                data_type,
                DataType::Utf8 | DataType::Timestamp(..) | DataType::Date32
            )
    })?;
    args.strict(timestamp(), or_empty, move |values, rows, nulls| {
        let array = values[0].array();
        let (out, nulls) = match array.data_type() {
            DataType::Timestamp(..) => return Ok(array.clone()),
            DataType::Date32 => {
                let array = array.as_primitive::<Date32Type>();
                convert_each(rows, nulls, or_empty, |row| midnight(array.value(row)))?
            }
            DataType::Utf8 => {
                let array = array.as_string::<i32>();
                convert_each(rows, nulls, or_empty, |row| {
                    let text = array.value(row);
                    let micros = match &pattern {
                        Some(pattern) => pattern.read(text),
                        None => dates::parse_timestamp(text),
                    };
                    micros.ok_or_else(|| invalid(text, "timestamp"))
                })?
            }
            _ => {
                let array = converted(array, &DataType::Int64)?;
                let array = array.as_primitive::<Int64Type>();
                let seconds = |row| array.value(row).checked_mul(MICROS_OF_SECOND);
                match or_empty {
                    true => each_optional(rows, nulls, |row| Ok(seconds(row)))?,
                    false => {
                        let out = each_valid(rows, nulls.as_ref(), |row| {
                            seconds(row).ok_or(Error::Overflow("to_timestamp"))
                        })?;
                        (out, nulls)
                    }
                }
            }
        };
        Ok(primitive::<TimestampMicrosecondType>(
            out,
            nulls,
            &timestamp(),
        ))
    })
}

fn midnight(day: i32) -> Result<i64> {
    (day as i64)
        .checked_mul(MICROS_OF_DAY)
        .ok_or(Error::Overflow("to_timestamp"))
}

/// Gives a value a type that holds it. Only the caller knows that it does.
pub(super) fn widen(item: Bound, to: &DataType) -> Result<Bound> {
    if let Some(constant) = item.as_constant()
        && let Some(value) = fit(constant, to)
    {
        return item.through(to.clone(), move |_| Ok(value.clone()));
    }
    let target = to.clone();
    item.through(to.clone(), move |array| converted(array, &target))
}

/// A constant in another type, if that type holds exactly the same value.
pub(super) fn fit(constant: &ArrayRef, to: &DataType) -> Option<ArrayRef> {
    let from = constant.data_type();
    if super::kernel::absent(constant, 0) {
        let related = *from == DataType::Null || super::types::common(from, to).is_some();
        return related.then(|| new_null_array(to, 1));
    }
    if same(from, to) {
        return converted(constant, to).ok();
    }
    let exact_f32 = |value: f64| value.is_nan() || value as f32 as f64 == value;
    if super::types::is_int(from) {
        let wide = converted(constant, &DataType::Int64).ok()?;
        let value = wide.as_primitive::<Int64Type>().value(0);
        return match to {
            DataType::Int8 => one::<Int8Type>(value.try_into().ok()?, to),
            DataType::Int16 => one::<Int16Type>(value.try_into().ok()?, to),
            DataType::Int32 => one::<Int32Type>(value.try_into().ok()?, to),
            DataType::Int64 => Some(wide),
            DataType::Float32 if value.unsigned_abs() <= 1 << 24 => {
                one::<Float32Type>(value as f32, to)
            }
            DataType::Float64 if value.unsigned_abs() <= 1 << 53 => {
                one::<Float64Type>(value as f64, to)
            }
            DataType::Decimal128(digits, scale) => {
                let value = rescale(value as i128, 0, *scale as i32, *digits as i32)?;
                one::<Decimal128Type>(value, to)
            }
            _ => None,
        };
    }
    match (from, to) {
        (DataType::Float64, DataType::Float32) => {
            let value = constant.as_primitive::<Float64Type>().value(0);
            exact_f32(value)
                .then(|| one::<Float32Type>(value as f32, to))
                .flatten()
        }
        (DataType::Decimal128(_, from), DataType::Decimal128(digits, scale)) if scale >= from => {
            let value = constant.as_primitive::<Decimal128Type>().value(0);
            let value = rescale(value, *from as i32, *scale as i32, *digits as i32)?;
            one::<Decimal128Type>(value, to)
        }
        _ => None,
    }
}

fn one<P: ArrowPrimitiveType>(value: P::Native, data_type: &DataType) -> Option<ArrayRef> {
    Some(primitive::<P>(vec![value], None, data_type))
}

/// The floats of 64 bits of an argument that has floats.
pub(super) fn floats(value: &Value) -> Value {
    let wide = |array: &ArrayRef| match array.as_primitive_opt::<Float32Type>() {
        Some(array) => Arc::new(array.unary::<_, Float64Type>(|value| value as f64)),
        None => array.clone(),
    };
    match value {
        Value::Many(array) => Value::Many(wide(array)),
        Value::One(array) => Value::One(wide(array)),
    }
}

/// Every value of an array in a wider type.
fn converted(array: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let from = array.data_type();
    if from == to {
        return Ok(array.clone());
    }
    if *from == DataType::Null {
        return Ok(new_null_array(to, array.len()));
    }
    if let (DataType::List(_), DataType::List(item)) = (from, to)
        && !same(from, to)
    {
        let list = array.as_list::<i32>();
        return Ok(Arc::new(ListArray::try_new(
            item.clone(),
            list.offsets().clone(),
            converted(list.values(), item.data_type())?,
            list.nulls().cloned(),
        )?));
    }
    if same(from, to) {
        // Only what the inner fields say about empty values differs.
        let children = array.to_data().child_data().to_vec();
        let mut inner = Vec::with_capacity(children.len());
        let fields: Vec<&DataType> = match to {
            DataType::List(item) => vec![item.data_type()],
            DataType::Struct(fields) => fields.iter().map(|field| field.data_type()).collect(),
            _ => vec![],
        };
        for (child, to) in children.into_iter().zip(fields) {
            inner.push(converted(&make_array(child), to)?.to_data());
        }
        let data = array.to_data().into_builder();
        return Ok(make_array(
            data.data_type(to.clone()).child_data(inner).build()?,
        ));
    }
    macro_rules! from_int {
        ($type:ty) => {{
            let array = array.as_primitive::<$type>();
            match to {
                DataType::Int16 => wider::<$type, Int16Type>(array, to, |value| value as i16),
                DataType::Int32 => wider::<$type, Int32Type>(array, to, |value| value as i32),
                DataType::Int64 => wider::<$type, Int64Type>(array, to, |value| value as i64),
                DataType::Float32 => wider::<$type, Float32Type>(array, to, |value| value as f32),
                DataType::Float64 => wider::<$type, Float64Type>(array, to, |value| value as f64),
                DataType::Decimal128(_, 0) => {
                    wider::<$type, Decimal128Type>(array, to, |value| value as i128)
                }
                DataType::Decimal128(_, scale) => {
                    let raise = power(*scale as i32);
                    wider::<$type, Decimal128Type>(array, to, |value| {
                        (value as i128).wrapping_mul(raise)
                    })
                }
                _ => return Err(no_way(from, to)),
            }
        }};
    }
    Ok(match (from, to) {
        (DataType::Int8, _) => from_int!(Int8Type),
        (DataType::Int16, _) => from_int!(Int16Type),
        (DataType::Int32, _) => from_int!(Int32Type),
        (DataType::Int64, _) => from_int!(Int64Type),
        (DataType::Float32, DataType::Float64) => {
            let array = array.as_primitive::<Float32Type>();
            wider::<_, Float64Type>(array, to, |value| value as f64)
        }
        // A number that was written for a column of 32 bits: the nearest one it has.
        (DataType::Float64, DataType::Float32) => {
            let array = array.as_primitive::<Float64Type>();
            wider::<_, Float32Type>(array, to, |value| value as f32)
        }
        (DataType::Decimal128(_, scale), DataType::Float64) => {
            let scale = *scale as i32;
            let array = array.as_primitive::<Decimal128Type>();
            wider::<_, Float64Type>(array, to, |value| decimal_to_float(value, scale))
        }
        (DataType::Decimal128(from_digits, from), DataType::Decimal128(digits, to_scale)) => {
            let change = *to_scale as i32 - *from as i32;
            let array = array.as_primitive::<Decimal128Type>();
            let one = power(change.abs());
            match change {
                // As in a percentile, whose type has more digits after the point up to 38 in all.
                1.. if *from_digits as i32 + change > *digits as i32 => {
                    let digits = *digits as i32;
                    let out = each_valid(array.len(), array.nulls(), |row| {
                        let value = array.value(row).checked_mul(one);
                        let value = value.filter(|value| fits(*value, digits));
                        value.ok_or(Error::Overflow("more digits after the point"))
                    })?;
                    primitive::<Decimal128Type>(out, array.nulls().cloned(), to)
                }
                0.. => wider::<_, Decimal128Type>(array, to, |value| value.wrapping_mul(one)),
                _ => wider::<_, Decimal128Type>(array, to, |value| half_up(value, one)),
            }
        }
        (DataType::Date32, DataType::Timestamp(..)) => {
            let array = array.as_primitive::<Date32Type>();
            let out = each_valid(array.len(), array.nulls(), |row| midnight(array.value(row)))?;
            primitive::<TimestampMicrosecondType>(out, array.nulls().cloned(), to)
        }
        _ => return Err(no_way(from, to)),
    })
}

fn no_way(from: &DataType, to: &DataType) -> Error {
    use super::types::type_name;
    Error::Type(format!(
        "{} can't become {}",
        type_name(from),
        type_name(to)
    ))
}

fn wider<A: ArrowPrimitiveType, B: ArrowPrimitiveType>(
    array: &arrow_array::PrimitiveArray<A>,
    to: &DataType,
    f: impl Fn(A::Native) -> B::Native,
) -> ArrayRef {
    let values = array.values().iter().map(|value| f(*value)).collect();
    primitive::<B>(values, array.nulls().cloned(), to)
}

/// The float nearest to a decimal.
fn decimal_to_float(value: i128, scale: i32) -> f64 {
    if value.unsigned_abs() < 1 << 53 && scale <= 15 {
        // Both are exact, so the division rounds once.
        return value as f64 / super::decimal::POWERS_F64[scale as usize];
    }
    // Digits with an exponent always parse.
    format!("{value}e-{scale}").parse().unwrap_or(f64::NAN)
}

impl Write for Writer {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.push(text);
        Ok(())
    }
}

/// A value as a text, for messages.
pub(super) fn display(array: &ArrayRef, row: usize) -> Option<String> {
    let mut out = Writer::new(1, 16);
    write_value(&mut out, array, row).ok()?;
    String::from_utf8(out.bytes).ok()
}

/// Writes a value the way PySpark casts it to a text.
fn write_value(out: &mut Writer, array: &dyn Array, row: usize) -> Result<()> {
    macro_rules! plain {
        ($type:ty) => {{
            let value = array.as_primitive::<$type>().value(row);
            // Writing to memory can't fail.
            let _ = write!(out, "{value}");
        }};
    }
    match array.data_type() {
        DataType::Int8 => plain!(Int8Type),
        DataType::Int16 => plain!(Int16Type),
        DataType::Int32 => plain!(Int32Type),
        DataType::Int64 => plain!(Int64Type),
        DataType::Float32 => {
            out.push(&java_float(array.as_primitive::<Float32Type>().value(row)));
        }
        DataType::Float64 => {
            out.push(&java_float(array.as_primitive::<Float64Type>().value(row)));
        }
        DataType::Decimal128(_, scale) => {
            let value = array.as_primitive::<Decimal128Type>().value(row);
            write_decimal(out, value, *scale as usize);
        }
        DataType::Boolean => out.push(match array.as_boolean().value(row) {
            true => "true",
            false => "false",
        }),
        DataType::Date32 => dates::write_date(out, array.as_primitive::<Date32Type>().value(row)),
        DataType::Timestamp(..) => {
            let value = array.as_primitive::<TimestampMicrosecondType>().value(row);
            dates::write_timestamp(out, value);
        }
        DataType::Utf8 => out.push(array.as_string::<i32>().value(row)),
        DataType::Binary => write_bytes(out, array.as_binary::<i32>().value(row)),
        DataType::List(_) => {
            let items = array.as_list::<i32>().value(row);
            out.push("[");
            for item in 0..items.len() {
                write_inner(out, &items, item, item == 0)?;
            }
            out.push("]");
        }
        DataType::Struct(_) => {
            out.push("{");
            for (place, column) in array.as_struct().columns().iter().enumerate() {
                write_inner(out, column, row, place == 0)?;
            }
            out.push("}");
        }
        _ => {}
    }
    out.check(0, "to_text")
}

/// Bytes as the text they hold in UTF-8, with `�` where Java puts it for those that hold none.
fn write_bytes(out: &mut Writer, mut bytes: &[u8]) {
    loop {
        let error = match std::str::from_utf8(bytes) {
            Ok(text) => return out.push(text),
            Err(error) => error,
        };
        let (text, rest) = bytes.split_at(error.valid_up_to());
        out.push(&String::from_utf8_lossy(text));
        out.push("\u{fffd}");
        let wrong = match rest {
            // Half of a pair of UTF-16 is one wrong character, and not three wrong bytes.
            [0xed, 0xa0..=0xbf, 0x80..=0xbf, ..] => 3,
            [0xed, 0xa0..=0xbf, ..] => 2,
            _ => error.error_len().unwrap_or(rest.len()),
        };
        bytes = &rest[wrong..];
    }
}

fn write_inner(out: &mut Writer, array: &dyn Array, row: usize, first: bool) -> Result<()> {
    if !first {
        out.push(", ");
    }
    if array.is_null(row) {
        out.push("null");
        return Ok(());
    }
    write_value(out, array, row)
}

fn write_decimal(out: &mut Writer, value: i128, scale: usize) {
    if value < 0 {
        out.push("-");
    }
    let digits = format!("{:0width$}", value.unsigned_abs(), width = scale + 1);
    let (whole, rest) = digits.split_at(digits.len() - scale);
    out.push(whole);
    if scale > 0 {
        out.push(".");
        out.push(rest);
    }
}

/// The shortest digits that read back as the same float, in Java's form: `1.0`, `1.0E10`.
fn java_float(value: impl std::fmt::LowerExp + Into<f64> + Copy) -> String {
    let wide: f64 = value.into();
    if wide.is_nan() {
        return "NaN".into();
    }
    if wide.is_infinite() {
        return if wide > 0.0 { "Infinity" } else { "-Infinity" }.into();
    }
    let text = format!("{value:e}");
    let (number, exponent) = text.split_once('e').unwrap_or((&text, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let (sign, number) = match number.strip_prefix('-') {
        Some(number) => ("-", number),
        None => ("", number),
    };
    let mut digits: String = number.chars().filter(|char| *char != '.').collect();
    if digits.len() == 1 && exponent < -40 {
        // Java writes at least two digits, which matters for the few bits of the tiniest floats.
        let two = format!("{:.1e}", value);
        digits = two.chars().filter(char::is_ascii_digit).take(2).collect();
        if digits.ends_with('0') {
            digits.pop();
        }
    }
    match exponent {
        0..7 => {
            let whole = exponent as usize + 1;
            let (whole, rest) = match digits.len() > whole {
                true => (digits[..whole].to_string(), &digits[whole..]),
                false => (format!("{digits:0<whole$}"), "0"),
            };
            format!("{sign}{whole}.{rest}")
        }
        -3..0 => format!("{sign}0.{}{digits}", "0".repeat(-exponent as usize - 1)),
        _ => {
            let rest = if digits.len() > 1 { &digits[1..] } else { "0" };
            format!("{sign}{}.{rest}E{exponent}", &digits[..1])
        }
    }
}
