//! Functions of a row: arrays in, one array out.
//!
//! An [`Expr`] is what a client asked for. [`Expr::bind`] checks it once against the columns of a
//! step and gives a [`Bound`], which knows the type of its result and turns each batch into an
//! array. `orm/contract/olap/functions.json` lists the functions and
//! `orm/contract/olap/PLAN.md` their rules. The types are in [`types`].

mod bound;
mod compare;
mod convert;
mod dates;
mod decimal;
mod kernel;
mod lists;
mod logic;
mod math;
mod pattern;
mod regex;
mod text;
pub mod types;
mod zone;

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    StringArray, TimestampMicrosecondArray, new_null_array,
};
use arrow_schema::{DataType, Schema};

use crate::{Error, Result};
pub use bound::Bound;
use bound::{Args, Function};
use types::{is_supported, type_name};

/// A calculation over the columns of a row.
#[derive(Clone, Debug, PartialEq)]
pub enum Expr {
    /// A column of this step by its position, from 0.
    Column(usize),
    Literal(Literal),
    /// A function by its wire name. Options such as a unit or a pattern are literals, and one
    /// that is left out before another is `Literal::Null(DataType::Null)`.
    Call {
        function: String,
        args: Vec<Expr>,
    },
    /// The same value in a type that holds it, as where an int meets a decimal.
    Cast {
        value: Box<Expr>,
        to: DataType,
    },
    /// A condition that is also true in the rows where calculating it is an error. It takes rows
    /// away early, and the condition itself comes later and tells the error of a row that is left.
    TrueIfFails(Box<Expr>),
}

/// A value in the plan itself.
#[derive(Clone, Debug, PartialEq)]
pub enum Literal {
    Null(DataType),
    Bool(bool),
    Int(i64),
    Float(f64),
    /// `value` without its point: 10.00 is 1000 with a scale of 2.
    Decimal {
        value: i128,
        digits: u8,
        scale: i8,
    },
    Text(String),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since 1970-01-01 in UTC.
    Timestamp(i64),
    Bytes(Vec<u8>),
}

impl Expr {
    /// Checks the types and prepares the calculation. An error says what was given and what the
    /// function takes.
    pub fn bind(&self, schema: &Schema) -> Result<Bound> {
        match self {
            Self::Column(position) => {
                let Some(field) = schema.fields().get(*position) else {
                    return Err(Error::Type(format!(
                        "there is no column {position}: this step has {}",
                        schema.fields().len()
                    )));
                };
                if !is_supported(field.data_type()) {
                    return Err(Error::Type(format!(
                        "column {} has the type {}, which a query can't use",
                        field.name(),
                        field.data_type()
                    )));
                }
                Ok(Bound::column(*position, field))
            }
            Self::Literal(literal) => literal.bind(),
            Self::Call { function, args } => {
                let Some(function) = functions().find(|known| known.name == function) else {
                    return Err(Error::Type(format!("there is no function {function}")));
                };
                let args = args
                    .iter()
                    .map(|arg| arg.bind(schema))
                    .collect::<Result<_>>()?;
                (function.bind)(Args::new(function, args))
            }
            Self::Cast { value, to } => {
                let value = value.bind(schema)?;
                if value.data_type() == to {
                    return Ok(value);
                }
                convert::widen(value, to)
            }
            Self::TrueIfFails(condition) => Bound::true_if_fails(condition.bind(schema)?),
        }
    }
}

impl Literal {
    fn bind(&self) -> Result<Bound> {
        let array: ArrayRef = match self {
            Self::Null(data_type) => {
                if *data_type != DataType::Null && !is_supported(data_type) {
                    return Err(Error::Type(format!(
                        "an empty value can't have the type {data_type}"
                    )));
                }
                new_null_array(data_type, 1)
            }
            Self::Bool(value) => Arc::new(BooleanArray::from(vec![*value])),
            Self::Int(value) => Arc::new(Int64Array::from(vec![*value])),
            Self::Float(value) => Arc::new(Float64Array::from(vec![*value])),
            Self::Decimal {
                value,
                digits,
                scale,
            } => {
                let data_type = DataType::Decimal128(*digits, *scale);
                if !is_supported(&data_type) || value.unsigned_abs() >= 10u128.pow(*digits as u32) {
                    return Err(Error::Type(format!(
                        "the decimal {value} with {scale} digits after the point doesn't fit {}",
                        type_name(&data_type)
                    )));
                }
                Arc::new(Decimal128Array::from(vec![*value]).with_data_type(data_type))
            }
            Self::Text(value) => Arc::new(StringArray::from(vec![value.as_str()])),
            Self::Date(value) => Arc::new(Date32Array::from(vec![*value])),
            Self::Timestamp(value) => Arc::new(
                TimestampMicrosecondArray::from(vec![*value]).with_data_type(types::timestamp()),
            ),
            Self::Bytes(value) => Arc::new(BinaryArray::from(vec![value.as_slice()])),
        };
        Ok(Bound::constant(array))
    }
}

/// The wire names of every function in this module.
pub fn names() -> impl Iterator<Item = &'static str> {
    functions().map(|function| function.name)
}

fn functions() -> impl Iterator<Item = &'static Function> {
    [
        math::FUNCTIONS,
        compare::FUNCTIONS,
        logic::FUNCTIONS,
        text::FUNCTIONS,
        dates::FUNCTIONS,
        convert::FUNCTIONS,
        lists::FUNCTIONS,
    ]
    .into_iter()
    .flatten()
}
