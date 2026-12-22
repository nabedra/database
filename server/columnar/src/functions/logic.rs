//! `and`, `or`, `not`, `when`, `fill_null` and `null_if`.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, BooleanArray, Scalar, make_array};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::DataType;

use super::bound::{Args, Bound, Function};
use super::compare::{Test, comparison};
use super::kernel::{Side, Value, bools, primitive};
use crate::Result;

pub(super) const FUNCTIONS: &[Function] = &[
    Function {
        name: "and",
        takes: "two bools",
        bind: |args| {
            let name = args.name();
            let [a, b] = two_bools(args)?;
            Ok(Bound::and(name, a, b))
        },
    },
    Function {
        name: "or",
        takes: "two bools",
        bind: |args| {
            let name = args.name();
            let [a, b] = two_bools(args)?;
            Ok(Bound::or(name, a, b))
        },
    },
    Function {
        name: "not",
        takes: "a bool",
        bind: |mut args| {
            args.count(1, 1)?;
            as_bool(&mut args, 0)?;
            args.strict(DataType::Boolean, false, |values, _, nulls| {
                Ok(bools(!values[0].array().as_boolean().values(), nulls))
            })
        },
    },
    Function {
        name: "when",
        takes: "conditions, each with its value, and a last value for the other rows",
        bind: when,
    },
    Function {
        name: "fill_null",
        takes: "two values of one type",
        bind: |mut args| {
            args.count(2, 2)?;
            args.unify(&[0, 1])?;
            let name = args.name();
            let [value, instead] = two(args);
            Ok(Bound::fill_null(name, value, instead))
        },
    },
    Function {
        name: "null_if",
        takes: "two values of one type",
        bind: null_if,
    },
];

fn two(args: Args) -> [Bound; 2] {
    match <[Bound; 2]>::try_from(args.items()) {
        Ok(two) => two,
        Err(_) => unreachable!("the number of arguments was checked"),
    }
}

/// An empty value without a type stands for an empty bool.
fn as_bool(args: &mut Args, place: usize) -> Result<()> {
    args.check(place, |data_type| {
        matches!(data_type, DataType::Boolean | DataType::Null)
    })?;
    args.widen(place, &DataType::Boolean)
}

fn two_bools(mut args: Args) -> Result<[Bound; 2]> {
    args.count(2, 2)?;
    as_bool(&mut args, 0)?;
    as_bool(&mut args, 1)?;
    Ok(two(args))
}

fn when(mut args: Args) -> Result<Bound> {
    args.count(2, usize::MAX)?;
    let cases = args.len() / 2;
    let mut values = Vec::with_capacity(cases + 1);
    for case in 0..cases {
        as_bool(&mut args, case * 2)?;
        values.push(case * 2 + 1);
    }
    if args.len() % 2 == 1 {
        values.push(args.len() - 1);
    }
    args.unify(&values)?;
    let name = args.name();
    let mut items = args.items().into_iter();
    let mut pairs = Vec::with_capacity(cases);
    let mut last = None;
    while let Some(first) = items.next() {
        match items.next() {
            Some(value) => pairs.push((first, value)),
            None => last = Some(first),
        }
    }
    Ok(Bound::when(name, pairs, last))
}

/// The result has the type of the first value, also when comparing it needs a wider one.
fn null_if(mut args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    let first = args.item(0).clone();
    let result = first.data_type().clone();
    let common = args.unify(&[0, 1])?;
    let mut place = 0;
    if common != result && result != DataType::Null {
        args.push(first);
        place = 2;
    }
    let result = args.data_type(place).clone();
    let equal = comparison(&common, Test::Eq);
    args.seeing(result, true, move |values, rows| {
        let equal = is_true(&Value::Many(equal(values, rows)?), rows);
        blank(&values[place].clone().into_array(rows)?, &equal)
    })
}

/// The same array with the rows in `gone` empty.
fn blank(array: &ArrayRef, gone: &BooleanBuffer) -> Result<ArrayRef> {
    let nulls = NullBuffer::union(array.nulls(), Some(&NullBuffer::new(!gone)));
    let data = array.to_data().into_builder().nulls(nulls).build()?;
    Ok(make_array(data))
}

pub(super) fn is_true(value: &Value, rows: usize) -> BooleanBuffer {
    answers(value, rows, true)
}

pub(super) fn is_false(value: &Value, rows: usize) -> BooleanBuffer {
    answers(value, rows, false)
}

/// The rows where a bool has this value and isn't empty.
fn answers(value: &Value, rows: usize, wanted: bool) -> BooleanBuffer {
    let array = value.array().as_boolean();
    if let Value::One(_) = value {
        return if array.is_valid(0) && array.value(0) == wanted {
            BooleanBuffer::new_set(rows)
        } else {
            BooleanBuffer::new_unset(rows)
        };
    }
    let values = match wanted {
        true => array.values().clone(),
        false => !array.values(),
    };
    match value.nulls() {
        Some(nulls) => &values & nulls.inner(),
        None => values,
    }
}

pub(super) fn and(a: &Value, b: &Value, rows: usize) -> Value {
    if a.nulls().is_none() && b.nulls().is_none() && !a.is_one_null() && !b.is_one_null() {
        return Value::Many(bools(&is_true(a, rows) & &is_true(b, rows), None));
    }
    let no = &is_false(a, rows) | &is_false(b, rows);
    let yes = &is_true(a, rows) & &is_true(b, rows);
    let known = NullBuffer::new(&no | &yes);
    Value::Many(bools(yes, Some(known)))
}

pub(super) fn or(a: &Value, b: &Value, rows: usize) -> Value {
    let yes = &is_true(a, rows) | &is_true(b, rows);
    if a.nulls().is_none() && b.nulls().is_none() && !a.is_one_null() && !b.is_one_null() {
        return Value::Many(bools(yes, None));
    }
    let no = &is_false(a, rows) & &is_false(b, rows);
    let known = NullBuffer::new(&no | &yes);
    Value::Many(bools(yes, Some(known)))
}

/// `yes` in the rows of `chosen` and `no` in the others.
pub(super) fn choose(chosen: &BooleanBuffer, yes: Value, no: Value) -> Result<Value> {
    if !chosen.has_false() {
        return Ok(yes);
    }
    if !chosen.has_true() {
        return Ok(no);
    }
    macro_rules! blend {
        ($type:ty) => {
            blend::<$type>(chosen, &yes, &no)
        };
    }
    Ok(Value::Many(match yes.array().data_type() {
        DataType::Int8 => blend!(Int8Type),
        DataType::Int16 => blend!(Int16Type),
        DataType::Int32 => blend!(Int32Type),
        DataType::Int64 => blend!(Int64Type),
        DataType::Float32 => blend!(Float32Type),
        DataType::Float64 => blend!(Float64Type),
        DataType::Date32 => blend!(Date32Type),
        DataType::Timestamp(..) => blend!(TimestampMicrosecondType),
        DataType::Decimal128(..) => blend!(Decimal128Type),
        _ => {
            let mask = BooleanArray::new(chosen.clone(), None);
            match (yes, no) {
                (Value::Many(yes), Value::Many(no)) => arrow_select::zip::zip(&mask, &yes, &no)?,
                (Value::Many(yes), Value::One(no)) => {
                    arrow_select::zip::zip(&mask, &yes, &Scalar::new(no))?
                }
                (Value::One(yes), Value::Many(no)) => {
                    arrow_select::zip::zip(&mask, &Scalar::new(yes), &no)?
                }
                (Value::One(yes), Value::One(no)) => {
                    arrow_select::zip::zip(&mask, &Scalar::new(yes), &Scalar::new(no))?
                }
            }
        }
    }))
}

fn blend<P: ArrowPrimitiveType>(chosen: &BooleanBuffer, yes: &Value, no: &Value) -> ArrayRef {
    let rows = chosen.len();
    let present = |value: &Value| match value {
        Value::One(array) if array.is_null(0) => BooleanBuffer::new_unset(rows),
        _ => match value.nulls() {
            Some(nulls) => nulls.inner().clone(),
            None => BooleanBuffer::new_set(rows),
        },
    };
    let nulls =
        if yes.nulls().is_some() || no.nulls().is_some() || yes.is_one_null() || no.is_one_null() {
            let yes = &present(yes) & chosen;
            let no = &present(no) & &!chosen;
            Some(NullBuffer::new(&yes | &no))
        } else {
            None
        };
    let data_type = yes.array().data_type();
    let (yes, no): (Side<P::Native>, Side<P::Native>) = (yes.side::<P>(), no.side::<P>());
    let values = chosen
        .iter()
        .enumerate()
        .map(|(row, chosen)| if chosen { yes.at(row) } else { no.at(row) })
        .collect();
    primitive::<P>(values, nulls, data_type)
}
