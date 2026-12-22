//! Lists and records.

use arrow_array::Array;
use arrow_array::UInt32Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_buffer::NullBuffer;
use arrow_schema::DataType;

use super::bound::{Args, Bound, Function};
use super::compare::is_member;
use super::kernel::{bools, each_optional, primitive};
use super::types::common;
use crate::Result;

pub(super) const FUNCTIONS: &[Function] = &[
    Function {
        name: "list_length",
        takes: "a list",
        bind: |args| {
            args.count(1, 1)?;
            items(&args)?;
            args.strict(DataType::Int64, false, |values, _, nulls| {
                let lengths = values[0].array().as_list::<i32>().offsets().lengths();
                Ok(primitive::<Int64Type>(
                    lengths.map(|length| length as i64).collect(),
                    nulls,
                    &DataType::Int64,
                ))
            })
        },
    },
    Function {
        name: "list_contains",
        takes: "a list and a value of the type of its items",
        bind: list_contains,
    },
    Function {
        name: "list_get",
        takes: "a list and an int",
        bind: list_get,
    },
    Function {
        name: "field",
        takes: "a record and the name of one of its fields",
        bind: field,
    },
];

/// The type of the items of the first argument.
fn items(args: &Args) -> Result<DataType> {
    match args.data_type(0) {
        DataType::List(item) => Ok(item.data_type().clone()),
        _ => Err(args.wrong(0)),
    }
}

fn list_contains(mut args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    let item = items(&args)?;
    let wanted = args.data_type(1).clone();
    // The value takes the type of the items. A wider value than the items can't be found by
    // making it smaller, so then both become the wider type.
    let to = match args.item(1).as_constant() {
        Some(constant) if super::convert::fit(constant, &item).is_some() => item.clone(),
        _ => common(&item, &wanted).ok_or_else(|| args.wrong(1))?,
    };
    if to != item {
        let mut list = args.data_type(0).clone();
        if let DataType::List(field) = &mut list {
            *field = std::sync::Arc::new(field.as_ref().clone().with_data_type(to.clone()));
        }
        args.widen(0, &list)?;
    }
    args.widen(1, &to)?;
    args.strict(DataType::Boolean, true, |values, rows, nulls| {
        let lists = values[0].array().as_list::<i32>();
        let (offsets, items) = (lists.offsets(), lists.values());
        let (found, nulls) = each_optional(rows, nulls, |row| {
            let list = values[0].at(row);
            let mut places = offsets[list] as usize..offsets[list + 1] as usize;
            let has_empty = items.nulls().is_some() && places.clone().any(|i| items.is_null(i));
            let found = places.any(|item| is_member(items, item, &values[1], row));
            // Not found, but one of the items is empty: nobody knows.
            Ok((found || !has_empty).then_some(found))
        })?;
        Ok(bools(found.into(), nulls))
    })
}

fn list_get(mut args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    let item = items(&args)?;
    args.int(1)?;
    args.strict(item, true, |values, rows, nulls| {
        let lists = values[0].array().as_list::<i32>();
        let offsets = lists.offsets();
        let wanted = values[1].side::<Int64Type>();
        let (places, nulls) = each_optional(rows, nulls, |row| {
            let list = values[0].at(row);
            let length = (offsets[list + 1] - offsets[list]) as i64;
            let place = wanted.at(row);
            Ok((0..length)
                .contains(&place)
                .then(|| offsets[list] as u32 + place as u32))
        })?;
        let places = UInt32Array::new(places.into(), nulls);
        Ok(arrow_select::take::take(lists.values(), &places, None)?)
    })
}

fn field(mut args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    let DataType::Struct(fields) = args.data_type(0).clone() else {
        return Err(args.wrong(0));
    };
    let name = args.text_option(1)?.unwrap_or_default();
    let Some((place, field)) = fields.find(&name) else {
        let names: Vec<_> = fields.iter().map(|field| field.name().as_str()).collect();
        return Err(args.error(format_args!(
            "{} has no field '{name}'. It has {}",
            args.item(0).label(),
            names.join(", ")
        )));
    };
    let label = format!("{}.{name}", args.item(0).label());
    let (data_type, nullable) = (field.data_type().clone(), field.is_nullable());
    args.keep(1);
    let bound = args.strict(data_type, nullable, move |values, rows, _| {
        let record = values[0].array().as_struct();
        let column = record.column(place);
        let nulls = NullBuffer::union(record.nulls(), column.nulls());
        let data = column.to_data().into_builder().nulls(nulls).build()?;
        debug_assert_eq!(data.len(), rows);
        Ok(arrow_array::make_array(data))
    })?;
    Ok(bound.labelled(label))
}
