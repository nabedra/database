//! Arithmetic, rounding and the functions of `float`.

use arrow_array::ArrayRef;
use arrow_array::types::{
    Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
};
use arrow_buffer::{ArrowNativeType, NullBuffer};
use arrow_schema::DataType;

use super::bound::{Args, Bound, Function};
use super::convert;
use super::decimal::{self, Decimals};
use super::kernel::{Value, each_optional, each_valid, map, primitive, zip, zip_flagged};
use super::types::{common, decimal_size, is_decimal, is_float, is_int, is_number};
use crate::{Error, Result};

macro_rules! float_function {
    ($name:literal, $f:expr) => {
        Function {
            name: $name,
            takes: "a number",
            bind: |args| float_function(args, $f),
        }
    };
}

/// Runs `$body` with `$native` as the Arrow type of an int type.
macro_rules! for_int {
    ($data_type:expr, $native:ident => $body:expr) => {
        match $data_type {
            DataType::Int8 => {
                type $native = Int8Type;
                $body
            }
            DataType::Int16 => {
                type $native = Int16Type;
                $body
            }
            DataType::Int32 => {
                type $native = Int32Type;
                $body
            }
            _ => {
                type $native = Int64Type;
                $body
            }
        }
    };
}

/// A logarithm, empty for 0 and below as in PySpark.
macro_rules! logarithm {
    ($name:literal, $f:expr) => {
        Function {
            name: $name,
            takes: "a number",
            bind: |args| logarithm(args, $f),
        }
    };
}

pub(super) const FUNCTIONS: &[Function] = &[
    Function {
        name: "add",
        takes: "two numbers",
        bind: |args| arithmetic(args, Operation::Add),
    },
    Function {
        name: "sub",
        takes: "two numbers",
        bind: |args| arithmetic(args, Operation::Sub),
    },
    Function {
        name: "mul",
        takes: "two numbers",
        bind: |args| arithmetic(args, Operation::Mul),
    },
    Function {
        name: "div",
        takes: "two numbers",
        bind: divide,
    },
    Function {
        name: "floordiv",
        takes: "two ints",
        bind: |mut args| {
            args.count(2, 2)?;
            args.check(0, is_int)?;
            args.check(1, is_int)?;
            let size = common(args.data_type(0), args.data_type(1)).ok_or_else(|| args.wrong(1))?;
            args.widen(0, &size)?;
            args.widen(1, &size)?;
            args.strict(size.clone(), false, move |values, rows, nulls| {
                for_int!(size, P => {
                    let (a, b) = (values[0].side::<P>(), values[1].side::<P>());
                    let out = each_valid(rows, nulls.as_ref(), |row| {
                        let b = b.at(row);
                        if b == 0 {
                            return Err(Error::DivisionByZero);
                        }
                        a.at(row).checked_div(b).ok_or(Error::Overflow("floordiv"))
                    })?;
                    Ok(primitive::<P>(out, nulls, &size))
                })
            })
        },
    },
    Function {
        name: "mod",
        takes: "two numbers",
        bind: |args| arithmetic(args, Operation::Mod),
    },
    Function {
        name: "neg",
        takes: "a number",
        bind: |args| signed(args, false),
    },
    Function {
        name: "abs",
        takes: "a number",
        bind: |args| signed(args, true),
    },
    Function {
        name: "round",
        takes: "a number and how many digits to keep after the point, the same for every row",
        bind: round,
    },
    Function {
        name: "floor",
        takes: "a number",
        bind: |args| whole(args, f64::floor, |value, one| value.div_euclid(one)),
    },
    Function {
        name: "ceil",
        takes: "a number",
        bind: |args| whole(args, f64::ceil, |value, one| -(-value).div_euclid(one)),
    },
    float_function!("sqrt", f64::sqrt),
    Function {
        name: "pow",
        takes: "two numbers",
        bind: |args| two_floats(args, power),
    },
    float_function!("exp", f64::exp),
    logarithm!("ln", f64::ln),
    logarithm!("log10", f64::log10),
    logarithm!("log2", f64::log2),
    Function {
        name: "sign",
        takes: "a number",
        bind: sign,
    },
    float_function!("sin", f64::sin),
    float_function!("cos", f64::cos),
    float_function!("tan", f64::tan),
    Function {
        name: "atan2",
        takes: "two numbers",
        // Adding 0.0 turns -0.0 into 0.0, so both zeros give the same angle.
        bind: |args| two_floats(args, |y, x| (y + 0.0).atan2(x + 0.0)),
    },
];

#[derive(Clone, Copy, PartialEq)]
enum Operation {
    Add,
    Sub,
    Mul,
    Mod,
}

/// The integers of one width, with what the loops need of them.
trait Int: ArrowNativeType {
    /// The result, and whether it doesn't fit.
    fn calculate(operation: Operation, a: Self, b: Self) -> (Self, bool);
    fn checked_negative(self) -> Option<Self>;
    fn is_negative(self) -> bool;
    fn to_i128(self) -> i128;
    fn from_i128(value: i128) -> Option<Self>;
}

macro_rules! int {
    ($type:ty, $mul:expr) => {
        impl Int for $type {
            #[inline(always)]
            fn calculate(operation: Operation, a: Self, b: Self) -> (Self, bool) {
                match operation {
                    // The sign is wrong exactly when the result didn't fit.
                    Operation::Add => {
                        let sum = a.wrapping_add(b);
                        (sum, ((a ^ sum) & (b ^ sum)) < 0)
                    }
                    Operation::Sub => {
                        let difference = a.wrapping_sub(b);
                        (difference, ((a ^ b) & (a ^ difference)) < 0)
                    }
                    Operation::Mul => {
                        let mul: fn($type, $type) -> ($type, bool) = $mul;
                        mul(a, b)
                    }
                    Operation::Mod => (a.checked_rem(b).unwrap_or(0), b == 0),
                }
            }
            fn checked_negative(self) -> Option<Self> {
                self.checked_neg()
            }
            fn is_negative(self) -> bool {
                self < 0
            }
            fn to_i128(self) -> i128 {
                self as i128
            }
            fn from_i128(value: i128) -> Option<Self> {
                value.try_into().ok()
            }
        }
    };
}

/// Multiplies in the next wider type, which the compiler can turn into vector instructions.
macro_rules! small_int {
    ($type:ty, $wide:ty) => {
        int!($type, |a, b| {
            let wide = a as $wide * b as $wide;
            (wide as $type, wide as $type as $wide != wide)
        });
    };
}

small_int!(i8, i16);
small_int!(i16, i32);
small_int!(i32, i64);
int!(i64, i64::overflowing_mul);

fn numbers(args: &Args) -> Result<()> {
    args.count(2, 2)?;
    args.check(0, is_number)?;
    args.check(1, is_number)
}

/// Whether two numbers are calculated as decimals: one is a decimal and none is a float.
fn as_decimals(args: &Args) -> bool {
    let (a, b) = (args.data_type(0), args.data_type(1));
    (is_decimal(a) || is_decimal(b)) && !is_float(a) && !is_float(b)
}

/// The decimals of both arguments. A constant int has only the digits it needs.
fn decimals(args: &mut Args) -> Result<Decimals> {
    let mut sizes = [(0, 0); 2];
    for (place, size) in sizes.iter_mut().enumerate() {
        let (digits, scale) = match args.int_constant(place) {
            Some(value) => (
                value.unsigned_abs().checked_ilog10().unwrap_or(0) as i32 + 1,
                0,
            ),
            None => decimal_size(args.data_type(place)).ok_or_else(|| args.wrong(place))?,
        };
        args.widen(place, &DataType::Decimal128(digits as u8, scale as i8))?;
        *size = (digits, scale);
    }
    Ok(Decimals {
        left: sizes[0],
        right: sizes[1],
    })
}

fn arithmetic(mut args: Args, operation: Operation) -> Result<Bound> {
    numbers(&args)?;
    if as_decimals(&args) {
        let sizes = decimals(&mut args)?;
        return match operation {
            Operation::Add => decimal::add(args, sizes, false),
            Operation::Sub => decimal::add(args, sizes, true),
            Operation::Mul => decimal::mul(args, sizes),
            Operation::Mod => decimal::remainder(args, sizes),
        };
    }
    let data_type = common(args.data_type(0), args.data_type(1)).ok_or_else(|| args.wrong(1))?;
    args.widen(0, &data_type)?;
    args.widen(1, &data_type)?;
    let name = args.name();
    if is_int(&data_type) {
        let out = data_type.clone();
        return args.strict(data_type, false, move |values, rows, nulls| {
            for_int!(out, P => int_loop::<P>(name, operation, values, rows, nulls, &out))
        });
    }
    let out = data_type.clone();
    args.strict(data_type, false, move |values, rows, nulls| {
        macro_rules! float_loop {
            ($type:ty) => {{
                let (a, b) = (values[0].side::<$type>(), values[1].side::<$type>());
                let out_values = match operation {
                    Operation::Add => zip(a, b, rows, |a, b| a + b),
                    Operation::Sub => zip(a, b, rows, |a, b| a - b),
                    Operation::Mul => zip(a, b, rows, |a, b| a * b),
                    Operation::Mod => {
                        refuse_zeros(rows, nulls.as_ref(), |row| b.at(row) == 0.0)?;
                        zip(a, b, rows, |a, b| a % b)
                    }
                };
                Ok(primitive::<$type>(out_values, nulls, &out))
            }};
        }
        match out {
            DataType::Float32 => float_loop!(Float32Type),
            _ => float_loop!(Float64Type),
        }
    })
}

fn refuse_zeros(
    rows: usize,
    nulls: Option<&NullBuffer>,
    is_zero: impl Fn(usize) -> bool,
) -> Result<()> {
    // A plain loop first: nearly every batch has no zero at all.
    let any = (0..rows).fold(false, |any, row| any | is_zero(row));
    if any && (0..rows).any(|row| super::kernel::is_valid(nulls, row) && is_zero(row)) {
        return Err(Error::DivisionByZero);
    }
    Ok(())
}

fn int_loop<P: arrow_array::types::ArrowPrimitiveType<Native: Int>>(
    name: &'static str,
    operation: Operation,
    values: &[Value],
    rows: usize,
    nulls: Option<NullBuffer>,
    data_type: &DataType,
) -> Result<ArrayRef> {
    let (a, b) = (values[0].side::<P>(), values[1].side::<P>());
    // One loop for each operation, so the choice isn't made for each row.
    let (out, wrong) = match operation {
        Operation::Add => zip_flagged(a, b, rows, |a, b| {
            P::Native::calculate(Operation::Add, a, b)
        }),
        Operation::Sub => zip_flagged(a, b, rows, |a, b| {
            P::Native::calculate(Operation::Sub, a, b)
        }),
        Operation::Mul => zip_flagged(a, b, rows, |a, b| {
            P::Native::calculate(Operation::Mul, a, b)
        }),
        Operation::Mod => zip_flagged(a, b, rows, |a, b| {
            P::Native::calculate(Operation::Mod, a, b)
        }),
    };
    if wrong {
        // The slot of an empty value may hold anything, so only the others count.
        each_valid(rows, nulls.as_ref(), |row| {
            match P::Native::calculate(operation, a.at(row), b.at(row)).1 {
                true if operation == Operation::Mod => Err(Error::DivisionByZero),
                true => Err(Error::Overflow(name)),
                false => Ok(()),
            }
        })?;
    }
    Ok(primitive::<P>(out, nulls, data_type))
}

fn divide(mut args: Args) -> Result<Bound> {
    numbers(&args)?;
    if as_decimals(&args) {
        let sizes = decimals(&mut args)?;
        return decimal::divide(args, sizes);
    }
    let small = (0..2).all(|place| *args.data_type(place) == DataType::Float32);
    let size = if small {
        DataType::Float32
    } else {
        args.float(0)?;
        args.float(1)?;
        DataType::Float64
    };
    args.strict(size, false, move |values, rows, nulls| {
        macro_rules! float {
            ($type:ty, $size:expr) => {{
                let (a, b) = (values[0].side::<$type>(), values[1].side::<$type>());
                refuse_zeros(rows, nulls.as_ref(), |row| b.at(row) == 0.0)?;
                let out = zip(a, b, rows, |a, b| a / b);
                Ok(primitive::<$type>(out, nulls, &$size))
            }};
        }
        match small {
            true => float!(Float32Type, DataType::Float32),
            false => float!(Float64Type, DataType::Float64),
        }
    })
}

/// `neg`, and `abs` when only negative values change.
fn signed(args: Args, only_negative: bool) -> Result<Bound> {
    args.count(1, 1)?;
    args.check(0, is_number)?;
    let name = args.name();
    let data_type = args.data_type(0).clone();
    let out = data_type.clone();
    args.strict(data_type, false, move |values, rows, nulls| {
        macro_rules! float {
            ($type:ty) => {{
                let a = values[0].side::<$type>();
                let values = match only_negative {
                    true => map(a, rows, |a| a.abs()),
                    false => map(a, rows, |a| -a),
                };
                Ok(primitive::<$type>(values, nulls, &out))
            }};
        }
        match &out {
            DataType::Float32 => float!(Float32Type),
            DataType::Float64 => float!(Float64Type),
            DataType::Decimal128(..) => {
                let a = values[0].side::<Decimal128Type>();
                let values = match only_negative {
                    true => map(a, rows, i128::wrapping_abs),
                    false => map(a, rows, i128::wrapping_neg),
                };
                Ok(primitive::<Decimal128Type>(values, nulls, &out))
            }
            _ => for_int!(out, P => {
                let a = values[0].side::<P>();
                let values = each_valid(rows, nulls.as_ref(), |row| {
                    let a = a.at(row);
                    if only_negative && !Int::is_negative(a) {
                        return Ok(a);
                    }
                    a.checked_negative().ok_or(Error::Overflow(name))
                })?;
                Ok(primitive::<P>(values, nulls, &out))
            }),
        }
    })
}

fn round(mut args: Args) -> Result<Bound> {
    args.count(1, 2)?;
    args.check(0, is_number)?;
    let digits = args.int_option(1)?.unwrap_or(0).clamp(-400, 400) as i32;
    args.keep(1);
    let data_type = args.data_type(0).clone();
    if let DataType::Decimal128(precision, scale) = data_type {
        return decimal::round(args, (precision as i32, scale as i32), digits);
    }
    let out = data_type.clone();
    args.strict(data_type, false, move |values, rows, nulls| match &out {
        DataType::Float32 => {
            let a = values[0].side::<Float32Type>();
            let values = map(a, rows, |a| {
                round_float(a as f64, digits, || (a as f64).to_string()) as f32
            });
            Ok(primitive::<Float32Type>(values, nulls, &out))
        }
        DataType::Float64 => {
            let a = values[0].side::<Float64Type>();
            let values = map(a, rows, |a| round_float(a, digits, || a.to_string()));
            Ok(primitive::<Float64Type>(values, nulls, &out))
        }
        _ if digits >= 0 => Ok(values[0].array().clone()),
        _ => for_int!(out, P => {
            let a = values[0].side::<P>();
            let values = each_valid(rows, nulls.as_ref(), |row| {
                // 10^19 is more than twice any int.
                let one = 10i128.pow((-digits).min(19) as u32);
                let rounded = decimal::half_up(a.at(row).to_i128(), one) * one;
                Int::from_i128(rounded).ok_or(Error::Overflow("round"))
            })?;
            Ok(primitive::<P>(values, nulls, &out))
        }),
    })
}

/// Rounds the decimal number that a float prints as, half away from zero. 2.675 is a little
/// less than it says, but its user reads 2.675 and expects 2.68.
fn round_float(value: f64, digits: i32, text: impl Fn() -> String) -> f64 {
    if !value.is_finite() || value == 0.0 || digits > 340 {
        return value;
    }
    if (0..=15).contains(&digits) {
        let power = decimal::POWERS_F64[digits as usize];
        let raised = value.abs() * power;
        let whole = raised.floor();
        let rest = raised - whole;
        // Far enough from a half, multiplying can't have changed the side. Below 2^52 the
        // result is then an exact whole number divided by an exact power, rounded once.
        if raised < 4_503_599_627_370_496.0 && (rest - 0.5).abs() > raised * 1e-15 + 1e-9 {
            let rounded = if rest > 0.5 { whole + 1.0 } else { whole };
            return match rounded {
                0.0 => 0.0,
                rounded => (rounded / power).copysign(value),
            };
        }
    }
    decimal::round_text(&text(), digits)
}

/// `floor` and `ceil`.
fn whole(
    args: Args,
    of_float: fn(f64) -> f64,
    of_decimal: fn(i128, i128) -> i128,
) -> Result<Bound> {
    args.count(1, 1)?;
    args.check(0, is_number)?;
    let name = args.name();
    let from = args.data_type(0).clone();
    args.strict(DataType::Int64, false, move |values, rows, nulls| {
        let out = match &from {
            DataType::Decimal128(_, scale) => {
                let one = 10i128.pow(*scale as u32);
                let a = values[0].side::<Decimal128Type>();
                each_valid(rows, nulls.as_ref(), |row| {
                    let whole = of_decimal(a.at(row), one);
                    whole.try_into().map_err(|_| Error::Overflow(name))
                })?
            }
            DataType::Float32 | DataType::Float64 => {
                let a = convert::floats(&values[0]);
                let a = a.side::<Float64Type>();
                each_valid(rows, nulls.as_ref(), |row| {
                    convert::float_to_int(of_float(a.at(row))).ok_or(Error::Overflow(name))
                })?
            }
            from => for_int!(from, P => {
                map(values[0].side::<P>(), rows, |a| a.to_i128() as i64)
            }),
        };
        Ok(primitive::<Int64Type>(out, nulls, &DataType::Int64))
    })
}

fn float_function(mut args: Args, f: fn(f64) -> f64) -> Result<Bound> {
    args.count(1, 1)?;
    args.float(0)?;
    args.strict(DataType::Float64, false, move |values, rows, nulls| {
        let out = map(values[0].side::<Float64Type>(), rows, f);
        Ok(primitive::<Float64Type>(out, nulls, &DataType::Float64))
    })
}

fn logarithm(mut args: Args, f: fn(f64) -> f64) -> Result<Bound> {
    args.count(1, 1)?;
    args.float(0)?;
    args.strict(DataType::Float64, true, move |values, rows, nulls| {
        let a = values[0].side::<Float64Type>();
        let (out, nulls) = each_optional(rows, nulls, |row| {
            let a = a.at(row);
            Ok(if a <= 0.0 { None } else { Some(f(a)) })
        })?;
        Ok(primitive::<Float64Type>(out, nulls, &DataType::Float64))
    })
}

fn two_floats(mut args: Args, f: fn(f64, f64) -> f64) -> Result<Bound> {
    args.count(2, 2)?;
    args.float(0)?;
    args.float(1)?;
    args.strict(DataType::Float64, false, move |values, rows, nulls| {
        let a = values[0].side::<Float64Type>();
        let b = values[1].side::<Float64Type>();
        let out = zip(a, b, rows, f);
        Ok(primitive::<Float64Type>(out, nulls, &DataType::Float64))
    })
}

/// As Java's: an exponent that isn't a number gives no number, and so do 1 and -1 to an
/// infinite power.
fn power(base: f64, exponent: f64) -> f64 {
    if exponent.is_nan() || (base.abs() == 1.0 && exponent.is_infinite()) {
        return f64::NAN;
    }
    base.powf(exponent)
}

fn sign(args: Args) -> Result<Bound> {
    args.count(1, 1)?;
    args.check(0, is_number)?;
    let from = args.data_type(0).clone();
    args.strict(DataType::Int64, false, move |values, rows, nulls| {
        let out = match &from {
            DataType::Decimal128(..) => map(values[0].side::<Decimal128Type>(), rows, |a| {
                a.signum() as i64
            }),
            DataType::Float32 | DataType::Float64 => {
                let a = convert::floats(&values[0]);
                let a = a.side::<Float64Type>();
                each_valid(rows, nulls.as_ref(), |row| {
                    let a = a.at(row);
                    match a.is_nan() {
                        true => Err(Error::Invalid {
                            value: "NaN".into(),
                            to: "number with a sign",
                        }),
                        false => Ok((a > 0.0) as i64 - (a < 0.0) as i64),
                    }
                })?
            }
            from => for_int!(from, P => {
                map(values[0].side::<P>(), rows, |a| a.to_i128().signum() as i64)
            }),
        };
        Ok(primitive::<Int64Type>(out, nulls, &DataType::Int64))
    })
}
