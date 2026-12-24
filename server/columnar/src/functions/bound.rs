//! A checked expression, and how it runs over a batch.
//!
//! `and`, `or`, `when` and `fill_null` first calculate every branch for every row, which is
//! quickest. Only when that fails do they calculate the branch again for the rows that need it,
//! so an error in a row whose branch isn't taken never reaches the user.

use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, new_null_array};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::{DataType, Field};

use super::convert;
use super::kernel::{Value, absent, union};
use super::logic;
use super::types::{common, is_int, is_number, type_name};
use crate::{Error, Result};

/// A function as the plan names it.
pub(super) struct Function {
    pub name: &'static str,
    /// What it takes, to follow "takes" in a message.
    pub takes: &'static str,
    pub bind: fn(Args) -> Result<Bound>,
}

type Kernel = Arc<dyn Fn(&[Value], usize) -> Result<ArrayRef> + Send + Sync>;

/// An expression that was checked against the columns of a step.
#[derive(Clone)]
pub struct Bound {
    node: Node,
    data_type: DataType,
    nullable: bool,
    /// How a message calls it.
    label: String,
}

#[derive(Clone)]
enum Node {
    Column(usize),
    /// An array of one value.
    Constant(ArrayRef),
    /// The result is empty where an argument is, and the kernel may add more empty values.
    Strict(Vec<Bound>, Kernel),
    /// The kernel looks at empty arguments itself.
    Seeing(Vec<Bound>, Kernel),
    And(Box<Bound>, Box<Bound>),
    Or(Box<Bound>, Box<Bound>),
    /// Conditions with their values, and the last value.
    When(Vec<(Bound, Bound)>, Option<Box<Bound>>),
    FillNull(Box<Bound>, Box<Bound>),
    /// A condition, and true where it fails.
    TrueIfFails(Box<Bound>),
}

/// The rows an expression is calculated for.
struct Rows<'a> {
    columns: Cow<'a, [ArrayRef]>,
    count: usize,
    /// Whether a branch is calculated only for the rows that take it. Set after a failure, so
    /// that branches inside branches don't try everything twice at each level.
    careful: bool,
}

impl Rows<'_> {
    fn slice(&self, start: usize, count: usize) -> Rows<'static> {
        let part = |column: &ArrayRef| column.slice(start, count);
        Rows {
            columns: Cow::Owned(self.columns.iter().map(part).collect()),
            count,
            careful: self.careful,
        }
    }
}

impl std::fmt::Debug for Bound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.label, type_name(&self.data_type))
    }
}

impl Bound {
    pub(super) fn column(position: usize, field: &Field) -> Self {
        Self {
            node: Node::Column(position),
            data_type: field.data_type().clone(),
            nullable: field.is_nullable(),
            label: field.name().clone(),
        }
    }

    pub(super) fn constant(array: ArrayRef) -> Self {
        let label = if absent(&array, 0) {
            "an empty value".into()
        } else {
            match convert::display(&array, 0) {
                Some(text) if *array.data_type() == DataType::Utf8 => format!("'{text}'"),
                Some(text) => text,
                None => "a value".into(),
            }
        };
        Self {
            data_type: array.data_type().clone(),
            nullable: absent(&array, 0),
            node: Node::Constant(array),
            label,
        }
    }

    fn new(function: &str, node: Node, data_type: DataType, nullable: bool) -> Self {
        let bound = Self {
            node,
            data_type,
            nullable,
            label: format!("the result of {function}"),
        };
        // A calculation of constants is done once. One that fails is left for the rows, because
        // a branch that no row takes may hold it.
        if bound.args().iter().all(|arg| arg.as_constant().is_some())
            && let Ok(value) = bound.run(&Rows {
                columns: Cow::Borrowed(&[]),
                count: 1,
                careful: false,
            })
        {
            let label = bound.label;
            return Self {
                label,
                ..Self::constant(value.array().slice(0, 1))
            };
        }
        bound
    }

    pub(super) fn and(function: &str, a: Self, b: Self) -> Self {
        let nullable = a.nullable || b.nullable;
        let node = Node::And(Box::new(a), Box::new(b));
        Self::new(function, node, DataType::Boolean, nullable)
    }

    pub(super) fn or(function: &str, a: Self, b: Self) -> Self {
        let nullable = a.nullable || b.nullable;
        let node = Node::Or(Box::new(a), Box::new(b));
        Self::new(function, node, DataType::Boolean, nullable)
    }

    pub(super) fn when(function: &str, cases: Vec<(Self, Self)>, last: Option<Self>) -> Self {
        let data_type = cases[0].1.data_type.clone();
        let nullable =
            last.as_ref().is_none_or(|last| last.nullable) || cases.iter().any(|c| c.1.nullable);
        let node = Node::When(cases, last.map(Box::new));
        Self::new(function, node, data_type, nullable)
    }

    pub(super) fn fill_null(function: &str, value: Self, instead: Self) -> Self {
        if !value.nullable {
            return value;
        }
        let data_type = value.data_type.clone();
        let nullable = instead.nullable;
        let node = Node::FillNull(Box::new(value), Box::new(instead));
        Self::new(function, node, data_type, nullable)
    }

    pub(super) fn true_if_fails(condition: Self) -> Result<Self> {
        condition.is_condition()?;
        Ok(Self {
            data_type: DataType::Boolean,
            nullable: condition.nullable,
            label: condition.label.clone(),
            node: Node::TrueIfFails(Box::new(condition)),
        })
    }

    fn args(&self) -> Vec<&Self> {
        match &self.node {
            Node::Column(_) | Node::Constant(_) => vec![],
            Node::TrueIfFails(condition) => vec![condition],
            Node::Strict(args, _) | Node::Seeing(args, _) => args.iter().collect(),
            Node::And(a, b) | Node::Or(a, b) | Node::FillNull(a, b) => vec![a, b],
            Node::When(cases, last) => cases
                .iter()
                .flat_map(|(condition, value)| [condition, value])
                .chain(last.as_deref())
                .collect(),
        }
    }

    /// The type of the result.
    pub fn data_type(&self) -> &DataType {
        &self.data_type
    }

    /// Whether the result can be empty.
    pub fn is_nullable(&self) -> bool {
        self.nullable
    }

    pub(super) fn as_constant(&self) -> Option<&ArrayRef> {
        match &self.node {
            Node::Constant(array) => Some(array),
            _ => None,
        }
    }

    pub(super) fn label(&self) -> &str {
        &self.label
    }

    pub(super) fn labelled(mut self, label: String) -> Self {
        self.label = label;
        self
    }

    /// The same value in another type, under the same name.
    pub(super) fn through(
        self,
        data_type: DataType,
        convert: impl Fn(&ArrayRef) -> Result<ArrayRef> + Send + Sync + 'static,
    ) -> Result<Self> {
        let label = self.label.clone();
        if let Node::Constant(array) = &self.node {
            return Ok(Self {
                label,
                ..Self::constant(convert(array)?)
            });
        }
        Ok(Self {
            nullable: self.nullable,
            data_type,
            node: Node::Strict(
                vec![self],
                Arc::new(move |values: &[Value], _| convert(values[0].array())),
            ),
            label,
        })
    }

    /// Calculates the result for each row of a batch with the columns it was bound to.
    pub fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        self.value(batch)?.into_array(batch.num_rows())
    }

    /// The rows for which a condition is true, not false or empty.
    pub fn matches(&self, batch: &RecordBatch) -> Result<BooleanBuffer> {
        self.is_condition()?;
        Ok(logic::is_true(&self.value(batch)?, batch.num_rows()))
    }

    fn is_condition(&self) -> Result<()> {
        if self.data_type == DataType::Boolean {
            return Ok(());
        }
        Err(Error::Type(format!(
            "a condition is a bool, but {} is {}",
            self.label,
            type_name(&self.data_type)
        )))
    }

    fn value(&self, batch: &RecordBatch) -> Result<Value> {
        self.run(&Rows {
            columns: Cow::Borrowed(batch.columns()),
            count: batch.num_rows(),
            careful: false,
        })
    }

    fn run(&self, rows: &Rows) -> Result<Value> {
        if rows.count == 0 {
            return Ok(Value::Many(new_null_array(&self.data_type, 0)));
        }
        match &self.node {
            Node::Column(position) => match rows.columns.get(*position) {
                Some(column) if *column.data_type() == self.data_type => {
                    Ok(Value::Many(column.clone()))
                }
                _ => Err(Error::Type(format!(
                    "a batch doesn't have {} as {}",
                    self.label,
                    type_name(&self.data_type)
                ))),
            },
            Node::Constant(array) => Ok(Value::One(array.clone())),
            Node::Strict(args, kernel) => {
                let mut values = Vec::with_capacity(args.len());
                for arg in args {
                    values.push(arg.run(rows)?);
                }
                if values.iter().any(Value::is_one_null) {
                    return Ok(self.empty());
                }
                call(kernel, &values, rows.count)
            }
            Node::Seeing(args, kernel) => {
                let values = args
                    .iter()
                    .map(|arg| arg.run(rows))
                    .collect::<Result<Vec<_>>>()?;
                call(kernel, &values, rows.count)
            }
            Node::And(a, b) => {
                let a = a.run(rows)?;
                let open = !&logic::is_false(&a, rows.count);
                let b = b.run_where(rows, &open)?;
                Ok(logic::and(&a, &b, rows.count))
            }
            Node::Or(a, b) => {
                let a = a.run(rows)?;
                let open = !&logic::is_true(&a, rows.count);
                let b = b.run_where(rows, &open)?;
                Ok(logic::or(&a, &b, rows.count))
            }
            Node::When(cases, last) => {
                let mut open = BooleanBuffer::new_set(rows.count);
                let mut taken = Vec::with_capacity(cases.len());
                for (condition, value) in cases {
                    let condition = condition.run_where(rows, &open)?;
                    let chosen = &logic::is_true(&condition, rows.count) & &open;
                    let value = value.run_where(rows, &chosen)?;
                    open = &open & &!&chosen;
                    taken.push((chosen, value));
                }
                let mut result = match last {
                    Some(last) => last.run_where(rows, &open)?,
                    None => self.empty(),
                };
                for (chosen, value) in taken.into_iter().rev() {
                    result = logic::choose(&chosen, value, result)?;
                }
                Ok(result)
            }
            Node::FillNull(value, instead) => {
                let value = value.run(rows)?;
                let present = match &value {
                    Value::One(array) => match absent(array, 0) {
                        true => BooleanBuffer::new_unset(rows.count),
                        false => return Ok(value),
                    },
                    Value::Many(_) => match value.nulls() {
                        Some(nulls) => nulls.inner().clone(),
                        None => return Ok(value),
                    },
                };
                let instead = instead.run_where(rows, &!&present)?;
                logic::choose(&present, value, instead)
            }
            Node::TrueIfFails(condition) => Ok(match condition.run(rows) {
                Ok(value) => value,
                Err(_) if rows.count == 1 => Value::One(Arc::new(BooleanArray::from(vec![true]))),
                // Halves until the rows that fail are alone, which are few in most data.
                Err(_) => {
                    let half = rows.count / 2;
                    let first = self.run(&rows.slice(0, half))?.into_array(half)?;
                    let count = rows.count - half;
                    let second = self.run(&rows.slice(half, count))?.into_array(count)?;
                    Value::Many(arrow_select::concat::concat(&[&first, &second])?)
                }
            }),
        }
    }

    fn empty(&self) -> Value {
        Value::One(new_null_array(&self.data_type, 1))
    }

    /// The result for the rows in `needed`. The other rows get any value.
    fn run_where(&self, rows: &Rows, needed: &BooleanBuffer) -> Result<Value> {
        let count = needed.count_set_bits();
        if count == 0 {
            return Ok(self.empty());
        }
        if count == rows.count {
            return self.run(rows);
        }
        if !rows.careful
            && let Ok(value) = self.run(rows)
        {
            return Ok(value);
        }
        let mut used = vec![false; rows.columns.len()];
        self.mark_used(&mut used);
        let filter = BooleanArray::new(needed.clone(), None);
        let columns = rows.columns.iter().zip(used).map(|(column, used)| {
            Ok(if used {
                arrow_select::filter::filter(column, &filter)?
            } else {
                new_null_array(&DataType::Null, count)
            })
        });
        let value = self.run(&Rows {
            columns: Cow::Owned(columns.collect::<Result<_>>()?),
            count,
            careful: true,
        })?;
        let Value::Many(array) = value else {
            return Ok(value);
        };
        let mut next = 0;
        let places: UInt32Array = needed
            .iter()
            .map(|needed| {
                needed.then(|| {
                    next += 1;
                    next - 1
                })
            })
            .collect();
        Ok(Value::Many(arrow_select::take::take(
            &array, &places, None,
        )?))
    }

    fn mark_used(&self, used: &mut [bool]) {
        if let Node::Column(position) = self.node
            && let Some(used) = used.get_mut(position)
        {
            *used = true;
        }
        for arg in self.args() {
            arg.mark_used(used);
        }
    }
}

/// Runs a kernel. When every argument is one value, so is the result.
fn call(kernel: &Kernel, values: &[Value], rows: usize) -> Result<Value> {
    if !values.is_empty() && values.iter().all(|value| matches!(value, Value::One(_))) {
        let values: Vec<_> = values
            .iter()
            .map(|value| Value::Many(value.array().clone()))
            .collect();
        return Ok(Value::One(kernel(&values, 1)?));
    }
    Ok(Value::Many(kernel(values, rows)?))
}

/// The arguments of a call while it is checked.
pub(super) struct Args {
    function: &'static Function,
    items: Vec<Bound>,
}

impl Args {
    pub fn new(function: &'static Function, items: Vec<Bound>) -> Self {
        Self { function, items }
    }

    pub fn name(&self) -> &'static str {
        self.function.name
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn data_type(&self, place: usize) -> &DataType {
        &self.items[place].data_type
    }

    pub fn item(&self, place: usize) -> &Bound {
        &self.items[place]
    }

    pub fn push(&mut self, item: Bound) {
        self.items.push(item);
    }

    /// The value of a constant int that isn't empty.
    pub fn int_constant(&self, place: usize) -> Option<i64> {
        self.items[place].as_constant()?;
        self.int_option(place).ok().flatten()
    }

    pub fn items(self) -> Vec<Bound> {
        self.items
    }

    /// `mul takes two numbers, but <what>`
    pub fn error(&self, what: impl std::fmt::Display) -> Error {
        let Function { name, takes, .. } = self.function;
        Error::Type(format!("{name} takes {takes}, but {what}"))
    }

    /// The error for an argument of the wrong type.
    pub fn wrong(&self, place: usize) -> Error {
        let item = &self.items[place];
        self.error(format_args!(
            "{} is {}",
            item.label,
            type_name(&item.data_type)
        ))
    }

    pub fn count(&self, least: usize, most: usize) -> Result<()> {
        match self.items.len() {
            count if (least..=most).contains(&count) => Ok(()),
            1 => Err(self.error("1 argument was given")),
            count => Err(self.error(format_args!("{count} arguments were given"))),
        }
    }

    /// Refuses an argument whose type `fits` doesn't accept.
    pub fn check(&self, place: usize, fits: impl Fn(&DataType) -> bool) -> Result<()> {
        if fits(&self.items[place].data_type) {
            Ok(())
        } else {
            Err(self.wrong(place))
        }
    }

    /// Makes an argument an `int` of 64 bits.
    pub fn int(&mut self, place: usize) -> Result<()> {
        self.check(place, is_int)?;
        self.widen(place, &DataType::Int64)
    }

    /// Makes an argument a `float` of 64 bits.
    pub fn float(&mut self, place: usize) -> Result<()> {
        self.check(place, is_number)?;
        self.widen(place, &DataType::Float64)
    }

    pub fn is_never_null(&self, place: usize) -> bool {
        !self.items[place].nullable
    }

    /// An argument that must be the same for every row, and may be empty.
    pub fn constant(&self, place: usize) -> Result<&ArrayRef> {
        let item = &self.items[place];
        item.as_constant().ok_or_else(|| {
            self.error(format_args!(
                "{} differs from row to row where one value is needed",
                item.label
            ))
        })
    }

    pub fn text(&self, place: usize) -> Result<()> {
        self.check(place, |data_type| *data_type == DataType::Utf8)
    }

    /// Gives an argument a type that holds all of its values.
    pub fn widen(&mut self, place: usize, to: &DataType) -> Result<()> {
        if self.items[place].data_type != *to {
            let item = self.items[place].clone();
            self.items[place] = convert::widen(item, to)?;
        }
        Ok(())
    }

    /// Gives the arguments in `places` one type. A constant takes the type of the others when
    /// it fits it exactly, so `quantity > 5` doesn't widen a column of `int32`.
    pub fn unify(&mut self, places: &[usize]) -> Result<DataType> {
        let is_constant = |place: &usize| self.items[*place].as_constant().is_some();
        let (constants, columns): (Vec<_>, Vec<_>) = places.iter().copied().partition(is_constant);
        let mut result = DataType::Null;
        for place in columns {
            result = common(&result, self.data_type(place)).ok_or_else(|| self.differ(places))?;
        }
        for place in constants {
            let item = &self.items[place];
            let Some(value) = item.as_constant() else {
                continue;
            };
            if result != DataType::Null && convert::fit(value, &result).is_some() {
                continue;
            }
            result = common(&result, &item.data_type).ok_or_else(|| self.differ(places))?;
        }
        for place in places {
            self.widen(*place, &result)?;
        }
        Ok(result)
    }

    /// The error for arguments that have no type in common.
    fn differ(&self, places: &[usize]) -> Error {
        let parts: Vec<_> = places
            .iter()
            .map(|place| {
                let item = &self.items[*place];
                format!("{} is {}", item.label, type_name(&item.data_type))
            })
            .collect();
        match parts.split_last() {
            Some((last, others)) if !others.is_empty() => {
                self.error(format_args!("{} and {last}", others.join(", ")))
            }
            _ => self.error("they differ"),
        }
    }

    /// An option that must be the same for every row. `None` when it was left out.
    fn option(&self, place: usize) -> Result<Option<&ArrayRef>> {
        if place >= self.items.len() {
            return Ok(None);
        }
        Ok(Some(self.constant(place)?).filter(|value| !absent(value, 0)))
    }

    pub fn text_option(&self, place: usize) -> Result<Option<String>> {
        match self.option(place)? {
            Some(value) => match value.as_string_opt::<i32>() {
                Some(value) => Ok(Some(value.value(0).to_string())),
                None => Err(self.wrong(place)),
            },
            None => Ok(None),
        }
    }

    pub fn int_option(&self, place: usize) -> Result<Option<i64>> {
        match self.option(place)? {
            Some(value) => match convert::fit(value, &DataType::Int64) {
                Some(value) if is_int(self.data_type(place)) => Ok(Some(
                    value
                        .as_primitive::<arrow_array::types::Int64Type>()
                        .value(0),
                )),
                _ => Err(self.wrong(place)),
            },
            None => Ok(None),
        }
    }

    /// The `errors` option: whether a value that can't be converted becomes empty.
    pub fn errors_option(&self, place: usize) -> Result<bool> {
        match self.text_option(place)?.as_deref() {
            None => Ok(false),
            Some("null") => Ok(true),
            Some(other) => Err(self.error(format_args!("errors is '{other}' instead of 'null'"))),
        }
    }

    /// Leaves only the first `count` arguments: the rest were options.
    pub fn keep(&mut self, count: usize) {
        self.items.truncate(count);
    }

    /// A call whose result is empty where an argument is. `adds_empty` says that the kernel
    /// can give empty values for other rows too.
    pub fn strict(
        self,
        data_type: DataType,
        adds_empty: bool,
        kernel: impl Fn(&[Value], usize, Option<NullBuffer>) -> Result<ArrayRef> + Send + Sync + 'static,
    ) -> Result<Bound> {
        let nullable = adds_empty || self.items.iter().any(|item| item.nullable);
        let kernel: Kernel =
            Arc::new(move |values: &[Value], rows| kernel(values, rows, union(values)));
        let node = Node::Strict(self.items, kernel);
        Ok(Bound::new(self.function.name, node, data_type, nullable))
    }

    /// A call whose kernel handles empty arguments itself.
    pub fn seeing(
        self,
        data_type: DataType,
        nullable: bool,
        kernel: impl Fn(&[Value], usize) -> Result<ArrayRef> + Send + Sync + 'static,
    ) -> Result<Bound> {
        let node = Node::Seeing(self.items, Arc::new(kernel));
        Ok(Bound::new(self.function.name, node, data_type, nullable))
    }
}
