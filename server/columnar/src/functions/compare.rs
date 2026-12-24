//! Comparisons.
//!
//! Texts and bytes compare by their bytes. A float that is not a number equals itself and is
//! greater than every other, and -0.0 equals 0.0, as in PySpark.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, BooleanArray};
use arrow_buffer::{BooleanBuffer, NullBuffer, i256};
use arrow_schema::DataType;

use super::bound::{Args, Bound, Function};
use super::kernel::{Side, Value, bools, is_valid, union, zip_bits};
use super::logic;
use super::types::{decimal_size, is_decimal};
use crate::Result;

pub(super) const FUNCTIONS: &[Function] = &[
    Function {
        name: "eq",
        takes: "two values of one type",
        bind: |args| compare(args, Test::Eq),
    },
    Function {
        name: "ne",
        takes: "two values of one type",
        bind: |args| compare(args, Test::Ne),
    },
    Function {
        name: "lt",
        takes: "two values of one type",
        bind: |args| compare(args, Test::Lt),
    },
    Function {
        name: "le",
        takes: "two values of one type",
        bind: |args| compare(args, Test::Le),
    },
    Function {
        name: "gt",
        takes: "two values of one type",
        bind: |args| compare(args, Test::Gt),
    },
    Function {
        name: "ge",
        takes: "two values of one type",
        bind: |args| compare(args, Test::Ge),
    },
    Function {
        name: "between",
        takes: "a value, the lowest and the highest, all of one type",
        bind: between,
    },
    Function {
        name: "is_in",
        takes: "a value and constants of its type",
        bind: is_in,
    },
    Function {
        name: "is_null",
        takes: "one value",
        bind: |args| {
            args.count(1, 1)?;
            args.seeing(DataType::Boolean, false, |values, rows| {
                Ok(bools(
                    match values[0].array().logical_nulls() {
                        Some(nulls) => !nulls.inner(),
                        None => BooleanBuffer::new_unset(rows),
                    },
                    None,
                ))
            })
        },
    },
    Function {
        name: "same_as",
        takes: "two values of one type",
        bind: same_as,
    },
    Function {
        name: "greatest",
        takes: "values of one type",
        bind: |args| extreme(args, Test::Gt),
    },
    Function {
        name: "least",
        takes: "values of one type",
        bind: |args| extreme(args, Test::Lt),
    },
];

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Test {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Test {
    fn accepts(self, order: Ordering) -> bool {
        match self {
            Self::Eq => order.is_eq(),
            Self::Ne => order.is_ne(),
            Self::Lt => order.is_lt(),
            Self::Le => order.is_le(),
            Self::Gt => order.is_gt(),
            Self::Ge => order.is_ge(),
        }
    }
}

pub(super) type Comparison = Arc<dyn Fn(&[Value], usize) -> Result<ArrayRef> + Send + Sync>;

/// Compares the first two values, which have the type `data_type`. Empty where either is.
fn comparison(data_type: &DataType, test: Test) -> Comparison {
    let data_type = data_type.clone();
    Arc::new(move |values, rows| {
        let (a, b) = (&values[0], &values[1]);
        if a.is_one_null() || b.is_one_null() {
            return Ok(arrow_array::new_null_array(&DataType::Boolean, rows));
        }
        Ok(bools(bits(&data_type, test, a, b, rows), union(values)))
    })
}

fn bits(data_type: &DataType, test: Test, a: &Value, b: &Value, rows: usize) -> BooleanBuffer {
    macro_rules! ordered {
        ($type:ty) => {
            primitive_bits::<$type>(test, a, b, rows)
        };
    }
    macro_rules! float {
        ($type:ty) => {{
            let (a, b) = (a.side::<$type>(), b.side::<$type>());
            float_bits(test, a, b, rows, |a, b| a < b, |a| a != a)
        }};
    }
    match data_type {
        DataType::Int8 => ordered!(Int8Type),
        DataType::Int16 => ordered!(Int16Type),
        DataType::Int32 => ordered!(Int32Type),
        DataType::Int64 => ordered!(Int64Type),
        DataType::Date32 => ordered!(Date32Type),
        DataType::Timestamp(..) => ordered!(TimestampMicrosecondType),
        DataType::Decimal128(..) => ordered!(Decimal128Type),
        DataType::Float32 => float!(Float32Type),
        DataType::Float64 => float!(Float64Type),
        DataType::Utf8 => {
            let (a, b) = (a.texts(), b.texts());
            byte_bits(test, rows, |row| {
                (a.at(row).as_bytes(), b.at(row).as_bytes())
            })
        }
        DataType::Binary => {
            let (x, y) = (a.array().as_binary::<i32>(), b.array().as_binary::<i32>());
            byte_bits(test, rows, |row| (x.value(a.at(row)), y.value(b.at(row))))
        }
        _ => BooleanBuffer::collect_bool(rows, |row| {
            !a.is_null(row)
                && !b.is_null(row)
                && test.accepts(order(a.array(), a.at(row), b.array(), b.at(row)))
        }),
    }
}

fn primitive_bits<P: ArrowPrimitiveType>(
    test: Test,
    a: &Value,
    b: &Value,
    rows: usize,
) -> BooleanBuffer {
    let (a, b) = (a.side::<P>(), b.side::<P>());
    match test {
        Test::Eq => zip_bits(a, b, rows, |a, b| a == b),
        Test::Ne => zip_bits(a, b, rows, |a, b| a != b),
        Test::Lt => zip_bits(a, b, rows, |a, b| a < b),
        Test::Le => zip_bits(a, b, rows, |a, b| a <= b),
        Test::Gt => zip_bits(a, b, rows, |a, b| a > b),
        Test::Ge => zip_bits(a, b, rows, |a, b| a >= b),
    }
}

/// `less` is the comparison of the processor, which is false when either is not a number.
#[inline(always)]
fn float_bits<T: Copy + PartialEq>(
    test: Test,
    a: Side<'_, T>,
    b: Side<'_, T>,
    rows: usize,
    less: impl Fn(T, T) -> bool,
    is_nan: impl Fn(T) -> bool,
) -> BooleanBuffer {
    let eq = |a: T, b: T| (a == b) | (is_nan(a) & is_nan(b));
    let lt = |a: T, b: T| less(a, b) | (is_nan(b) & !is_nan(a));
    match test {
        Test::Eq => zip_bits(a, b, rows, eq),
        Test::Ne => zip_bits(a, b, rows, |a, b| !eq(a, b)),
        Test::Lt => zip_bits(a, b, rows, lt),
        Test::Le => zip_bits(a, b, rows, |a, b| !lt(b, a)),
        Test::Gt => zip_bits(a, b, rows, |a, b| lt(b, a)),
        Test::Ge => zip_bits(a, b, rows, |a, b| !lt(a, b)),
    }
}

fn byte_bits<'a>(
    test: Test,
    rows: usize,
    pair: impl Fn(usize) -> (&'a [u8], &'a [u8]),
) -> BooleanBuffer {
    match test {
        Test::Eq => BooleanBuffer::collect_bool(rows, |row| {
            let (a, b) = pair(row);
            a == b
        }),
        Test::Ne => BooleanBuffer::collect_bool(rows, |row| {
            let (a, b) = pair(row);
            a != b
        }),
        _ => BooleanBuffer::collect_bool(rows, |row| {
            let (a, b) = pair(row);
            test.accepts(a.cmp(b))
        }),
    }
}

/// The order of one value of each array. Both have one type and aren't empty. Inside a list or
/// a record, an empty value comes first.
pub(super) fn order(a: &dyn Array, i: usize, b: &dyn Array, j: usize) -> Ordering {
    macro_rules! ordered {
        ($type:ty) => {
            a.as_primitive::<$type>()
                .value(i)
                .cmp(&b.as_primitive::<$type>().value(j))
        };
    }
    macro_rules! float {
        ($type:ty) => {{
            let a = a.as_primitive::<$type>().value(i);
            let b = b.as_primitive::<$type>().value(j);
            a.partial_cmp(&b)
                .unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
        }};
    }
    match a.data_type() {
        DataType::Int8 => ordered!(Int8Type),
        DataType::Int16 => ordered!(Int16Type),
        DataType::Int32 => ordered!(Int32Type),
        DataType::Int64 => ordered!(Int64Type),
        DataType::Date32 => ordered!(Date32Type),
        DataType::Timestamp(..) => ordered!(TimestampMicrosecondType),
        DataType::Decimal128(..) => ordered!(Decimal128Type),
        DataType::Float32 => float!(Float32Type),
        DataType::Float64 => float!(Float64Type),
        DataType::Boolean => a.as_boolean().value(i).cmp(&b.as_boolean().value(j)),
        DataType::Utf8 => a
            .as_string::<i32>()
            .value(i)
            .cmp(b.as_string::<i32>().value(j)),
        DataType::Binary => a
            .as_binary::<i32>()
            .value(i)
            .cmp(b.as_binary::<i32>().value(j)),
        DataType::List(_) => {
            let (a, b) = (a.as_list::<i32>().value(i), b.as_list::<i32>().value(j));
            (0..a.len().min(b.len()))
                .map(|item| order_or_empty(&a, item, &b, item))
                .find(|order| order.is_ne())
                .unwrap_or_else(|| a.len().cmp(&b.len()))
        }
        DataType::Struct(_) => a
            .as_struct()
            .columns()
            .iter()
            .zip(b.as_struct().columns())
            .map(|(a, b)| order_or_empty(a, i, b, j))
            .find(|order| order.is_ne())
            .unwrap_or(Ordering::Equal),
        _ => Ordering::Equal,
    }
}

fn order_or_empty(a: &dyn Array, i: usize, b: &dyn Array, j: usize) -> Ordering {
    match (a.is_null(i), b.is_null(j)) {
        (false, false) => order(a, i, b, j),
        (a, b) => b.cmp(&a),
    }
}

fn compare(mut args: Args, test: Test) -> Result<Bound> {
    args.count(2, 2)?;
    let run = meet(&mut args, &[0, 1])?.comparison(0, 1, test);
    args.strict(DataType::Boolean, false, move |values, rows, _| {
        run(values, rows)
    })
}

/// How values that are compared meet.
pub(super) enum Meeting {
    /// In one type that holds them all.
    One(DataType),
    /// Decimals that no decimal of 38 digits holds together. Each keeps its own scale, because
    /// comparing them must not round any.
    Apart(Vec<i32>),
}

/// Gives the arguments in `places` types in which they can be compared.
pub(super) fn meet(args: &mut Args, places: &[usize]) -> Result<Meeting> {
    let types = places.iter().map(|place| args.data_type(*place));
    let Some(sizes) = apart(types) else {
        return Ok(Meeting::One(args.unify(places)?));
    };
    for (place, (digits, scale)) in places.iter().zip(&sizes) {
        args.widen(*place, &DataType::Decimal128(*digits as u8, *scale as i8))?;
    }
    Ok(Meeting::Apart(
        sizes.into_iter().map(|(_, scale)| scale).collect(),
    ))
}

/// The digits and scales of decimals and ints that no decimal of 38 digits holds together.
pub(super) fn apart<'a>(types: impl Iterator<Item = &'a DataType>) -> Option<Vec<(i32, i32)>> {
    let (mut whole, mut scale, mut decimals) = (0, 0, false);
    let mut sizes = Vec::new();
    for data_type in types {
        decimals |= is_decimal(data_type);
        let size = match data_type {
            DataType::Null => (1, 0),
            other => decimal_size(other)?,
        };
        (whole, scale) = (whole.max(size.0 - size.1), scale.max(size.1));
        sizes.push(size);
    }
    (decimals && whole + scale > 38).then_some(sizes)
}

impl Meeting {
    /// Compares the arguments at two of the places that met. Empty where either is.
    pub fn comparison(&self, a: usize, b: usize, test: Test) -> Comparison {
        let scales = match self {
            Self::One(data_type) => return comparison(data_type, test),
            Self::Apart(scales) => (scales[a], scales[b]),
        };
        Arc::new(move |values, rows| {
            let (a, b) = (&values[0], &values[1]);
            if a.is_one_null() || b.is_one_null() {
                return Ok(arrow_array::new_null_array(&DataType::Boolean, rows));
            }
            let order = decimal_order(a, scales.0, b, scales.1);
            let bits = BooleanBuffer::collect_bool(rows, |row| test.accepts(order(row)));
            Ok(bools(bits, union(values)))
        })
    }
}

fn decimal_order(a: &Value, left: i32, b: &Value, right: i32) -> impl Fn(usize) -> Ordering {
    let order = exact_order(left, right);
    let (a, b) = (a.side::<Decimal128Type>(), b.side::<Decimal128Type>());
    move |row| order(a.at(row), b.at(row))
}

/// Compares decimals of two scales without rounding either.
pub(super) fn exact_order(left: i32, right: i32) -> impl Fn(i128, i128) -> Ordering {
    let scale = left.max(right);
    let raise = |by: i32| i256::from_i128(10i128.pow(by as u32));
    let (raise_a, raise_b) = (raise(scale - left), raise(scale - right));
    move |a, b| {
        let a = i256::from_i128(a).wrapping_mul(raise_a);
        a.cmp(&i256::from_i128(b).wrapping_mul(raise_b))
    }
}

fn between(mut args: Args) -> Result<Bound> {
    args.count(3, 3)?;
    let meeting = meet(&mut args, &[0, 1, 2])?;
    let (low, high) = (
        meeting.comparison(0, 1, Test::Ge),
        meeting.comparison(0, 2, Test::Le),
    );
    let nullable = !(0..3).all(|place| args.is_never_null(place));
    args.seeing(DataType::Boolean, nullable, move |values, rows| {
        let low = Value::Many(low(&[values[0].clone(), values[1].clone()], rows)?);
        let high = Value::Many(high(&[values[0].clone(), values[2].clone()], rows)?);
        logic::and(&low, &high, rows).into_array(rows)
    })
}

/// The constants, in the form that finds one quickest.
enum Choices {
    Ints(HashSet<i64>),
    Texts(HashSet<Box<str>>),
    Other(ArrayRef),
    /// Each with its own way to compare the value with it.
    Apart(Vec<(Value, Comparison)>),
}

fn is_in(mut args: Args) -> Result<Bound> {
    args.count(1, usize::MAX)?;
    let places: Vec<_> = (0..args.len()).collect();
    let meeting = meet(&mut args, &places)?;
    let mut constants = Vec::with_capacity(places.len());
    for place in &places[1..] {
        constants.push(args.constant(*place)?.clone());
    }
    let has_empty = constants.iter().any(|constant| constant.is_null(0));
    let choices = if constants.iter().all(|constant| constant.is_null(0)) {
        Choices::Ints(HashSet::new())
    } else if let Meeting::Apart(_) = meeting {
        let present = constants.iter().zip(1..).filter(|one| one.0.is_valid(0));
        Choices::Apart(
            present
                .map(|(constant, place)| {
                    let equal = meeting.comparison(0, place, Test::Eq);
                    (Value::One(constant.clone()), equal)
                })
                .collect(),
        )
    } else {
        constants.retain(|constant| constant.is_valid(0));
        let parts: Vec<&dyn Array> = constants.iter().map(|constant| &**constant).collect();
        let all = arrow_select::concat::concat(&parts)?;
        match all.data_type() {
            DataType::Int64 => Choices::Ints(
                all.as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied()
                    .collect(),
            ),
            DataType::Utf8 => Choices::Texts(
                all.as_string::<i32>()
                    .iter()
                    .flatten()
                    .map(Into::into)
                    .collect(),
            ),
            _ => Choices::Other(all),
        }
    };
    args.keep(1);
    if places.len() == 1 {
        // Not in an empty list, whatever the value is.
        return args.seeing(DataType::Boolean, false, |_, rows| {
            Ok(bools(BooleanBuffer::new_unset(rows), None))
        });
    }
    args.strict(DataType::Boolean, has_empty, move |values, rows, nulls| {
        let value = &values[0];
        let found = match &choices {
            Choices::Ints(choices) if choices.is_empty() => BooleanBuffer::new_unset(rows),
            Choices::Ints(choices) => {
                let values = value.side::<Int64Type>();
                BooleanBuffer::collect_bool(rows, |row| choices.contains(&values.at(row)))
            }
            Choices::Texts(choices) => {
                let values = value.texts();
                BooleanBuffer::collect_bool(rows, |row| choices.contains(values.at(row)))
            }
            Choices::Other(choices) => {
                let mut found = BooleanBuffer::new_unset(rows);
                for choice in 0..choices.len() {
                    let choice = Value::One(choices.slice(choice, 1));
                    found = &found | &bits(choices.data_type(), Test::Eq, value, &choice, rows);
                }
                found
            }
            Choices::Apart(choices) => {
                let mut found = BooleanBuffer::new_unset(rows);
                for (choice, equal) in choices {
                    let equal = equal(&[value.clone(), choice.clone()], rows)?;
                    found = &found | &logic::is_true(&Value::Many(equal), rows);
                }
                found
            }
        };
        // Not found, but one of the choices is empty: nobody knows.
        let nulls = match has_empty {
            true => NullBuffer::union(nulls.as_ref(), Some(&NullBuffer::new(found.clone()))),
            false => nulls,
        };
        Ok(bools(found, nulls))
    })
}

fn same_as(mut args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    let equal = meet(&mut args, &[0, 1])?.comparison(0, 1, Test::Eq);
    args.seeing(DataType::Boolean, false, move |values, rows| {
        let (a, b) = (&values[0], &values[1]);
        let empty = |value: &Value| match value {
            Value::One(array) if array.is_null(0) => BooleanBuffer::new_set(rows),
            Value::One(_) => BooleanBuffer::new_unset(rows),
            Value::Many(array) => match array.logical_nulls() {
                Some(nulls) => !nulls.inner(),
                None => BooleanBuffer::new_unset(rows),
            },
        };
        let (no_a, no_b) = (empty(a), empty(b));
        let equal = logic::is_true(&Value::Many(equal(values, rows)?), rows);
        Ok(Arc::new(BooleanArray::new(&equal | &(&no_a & &no_b), None)))
    })
}

fn extreme(mut args: Args, test: Test) -> Result<Bound> {
    args.count(1, usize::MAX)?;
    let places: Vec<_> = (0..args.len()).collect();
    let data_type = args.unify(&places)?;
    let nullable = !places.iter().any(|place| args.is_never_null(*place));
    args.seeing(data_type.clone(), nullable, move |values, rows| {
        let mut best = values[0].clone();
        for value in &values[1..] {
            // The next value wins in the rows where it isn't empty and either beats the best
            // so far or that is empty.
            let wins = if best.is_one_null() || value.is_one_null() {
                BooleanBuffer::new_unset(rows)
            } else {
                let wins = bits(&data_type, test, value, &best, rows);
                match union(&[value.clone(), best.clone()]) {
                    Some(both) => &wins & both.inner(),
                    None => wins,
                }
            };
            let fills =
                BooleanBuffer::collect_bool(rows, |row| best.is_null(row) && !value.is_null(row));
            best = logic::choose(&(&wins | &fills), value.clone(), best)?;
        }
        best.into_array(rows)
    })
}

/// Whether two values that may be empty are equal, both empty included.
pub(super) fn is_member(items: &ArrayRef, item: usize, value: &Value, row: usize) -> bool {
    is_valid(items.nulls(), item) && order(items, item, value.array(), value.at(row)).is_eq()
}
