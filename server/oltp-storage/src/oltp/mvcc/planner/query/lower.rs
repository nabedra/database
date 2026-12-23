//! From the plan a client sends to what a scan of one table needs.
//!
//! A plan addresses columns by position and each step sees what the step before it left. Here every
//! position becomes the name of a column of the table, the conditions before the first limit become one
//! filter, and the sorts before it one order. Only what follows a limit stays a list of steps
//! ([`TailStep`]), done in memory over the rows the limit leaves.
//!
//! Conditions whose types are plainly equal are settled here. For the rest, and for the message of
//! whatever is wrong, [`Plan::check`] decides, so both engines accept and refuse the same.
use crate::{
    oltp::failure,
    protocol::{ErrorCode, ProtocolError, Row, Scalar, TableDescriptor},
    query_semantics::{compare, compare_floats},
};
use nabedra_protocol::{
    check::Column,
    functions::Function,
    plan::{Expression, Order, Plan, Step, Value},
    types::{ColumnType, Typed},
    values,
};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
};

pub(in super::super) struct RowQuery {
    pub(in super::super) filter: Option<Node>,
    /// Comparisons of a column with a value of its own type that every row of the result meets. The
    /// key and the indexes seek with them. The filter still holds them all.
    pub(in super::super) tests: Vec<Test>,
    /// Without the key, which settles every tie. Empty means by the key.
    pub(in super::super) order: Vec<SortKey>,
    pub(in super::super) skip: u64,
    pub(in super::super) limit: Option<u64>,
    pub(in super::super) tail: Vec<TailStep>,
    pub(in super::super) output: Vec<OutputColumn>,
}

pub(in super::super) struct OutputColumn {
    pub(in super::super) name: String,
    pub(in super::super) column: String,
    pub(in super::super) ty: Typed,
}

pub(in super::super) enum TailStep {
    Where(Node),
    Sort(Vec<SortKey>),
    Limit { rows: u64, skip: u64 },
}

pub(in super::super) struct SortKey {
    pub(in super::super) column: String,
    pub(in super::super) descending: bool,
    pub(in super::super) empty_first: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in super::super) enum Comparison {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

pub(in super::super) struct Test {
    pub(in super::super) column: String,
    /// Never `Ne`.
    pub(in super::super) comparison: Comparison,
    /// Null only with `Eq`, for the rows where the column is empty.
    pub(in super::super) value: Scalar,
}

#[derive(Clone, PartialEq)]
pub(in super::super) enum Node {
    Column(String),
    Value(Literal),
    /// A number as a float, which is how one compares with a float.
    Float(Box<Node>),
    Compare(Comparison, Box<Node>, Box<Node>),
    IsIn(Box<Node>, Vec<Literal>),
    IsNull(Box<Node>),
    And(Vec<Node>),
    Or(Vec<Node>),
    Not(Box<Node>),
}

#[derive(Clone, PartialEq)]
pub(in super::super) enum Literal {
    Plain(Scalar),
    Decimal { value: i128, scale: u8 },
}

/// What a node is for one row.
#[derive(Clone, Copy)]
enum Datum<'a> {
    Null,
    Text(&'a str),
    Int(i64),
    Float(f64),
    Decimal(i128, u8),
    Bool(bool),
}

impl<'a> From<&'a Scalar> for Datum<'a> {
    fn from(value: &'a Scalar) -> Self {
        match value {
            Scalar::Null | Scalar::Nested(_) => Self::Null,
            Scalar::Utf8(value) => Self::Text(value),
            Scalar::Int64(value) => Self::Int(*value),
            Scalar::Float64(value) => Self::Float(*value),
            Scalar::Bool(value) => Self::Bool(*value),
        }
    }
}
impl<'a> From<&'a Literal> for Datum<'a> {
    fn from(value: &'a Literal) -> Self {
        match value {
            Literal::Plain(value) => value.into(),
            Literal::Decimal { value, scale } => Self::Decimal(*value, *scale),
        }
    }
}

impl Datum<'_> {
    fn float(self) -> Self {
        match self {
            Self::Int(value) => Self::Float(value as f64),
            Self::Decimal(value, scale) => Self::Float(decimal_float(value, scale)),
            other => other,
        }
    }

    /// None when either is empty.
    fn compare(self, other: Self) -> Option<Ordering> {
        Some(match (self, other) {
            (Self::Null, _) | (_, Self::Null) => return None,
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            (Self::Bool(a), Self::Bool(b)) => a.cmp(&b),
            (Self::Int(a), Self::Int(b)) => a.cmp(&b),
            (Self::Float(a), Self::Float(b)) => compare_floats(a, b),
            (Self::Decimal(a, x), Self::Decimal(b, y)) => compare_decimals(a, x, b, y),
            (Self::Int(a), Self::Decimal(b, y)) => compare_decimals(a.into(), 0, b, y),
            (Self::Decimal(a, x), Self::Int(b)) => compare_decimals(a, x, b.into(), 0),
            _ => unreachable!("lowered conditions compare values of one type"),
        })
    }
}

fn decimal_float(value: i128, scale: u8) -> f64 {
    let mut text = String::new();
    values::write_decimal(value, scale, &mut text);
    text.parse().expect("a decimal is a number")
}

fn compare_decimals(a: i128, a_scale: u8, b: i128, b_scale: u8) -> Ordering {
    // What doesn't fit after the shift is larger than anything that fits.
    let shifted = |value: i128, by: u8| {
        10_i128
            .checked_pow(by.into())
            .and_then(|power| value.checked_mul(power))
    };
    if a_scale < b_scale {
        shifted(a, b_scale - a_scale).map_or_else(|| a.cmp(&0), |a| a.cmp(&b))
    } else {
        shifted(b, a_scale - b_scale).map_or_else(|| 0.cmp(&b), |b| a.cmp(&b))
    }
}

impl Node {
    pub(in super::super) fn matches(&self, row: &Row) -> bool {
        self.truth(row) == Some(true)
    }

    fn datum<'a>(&'a self, row: &'a Row) -> Datum<'a> {
        match self {
            Self::Column(name) => row.get(name).map_or(Datum::Null, Datum::from),
            Self::Value(value) => value.into(),
            Self::Float(inner) => inner.datum(row).float(),
            _ => self.truth(row).map_or(Datum::Null, Datum::Bool),
        }
    }

    /// None is SQL's unknown.
    fn truth(&self, row: &Row) -> Option<bool> {
        match self {
            Self::Column(_) | Self::Value(_) | Self::Float(_) => match self.datum(row) {
                Datum::Bool(value) => Some(value),
                _ => None,
            },
            Self::Compare(comparison, a, b) => {
                let order = a.datum(row).compare(b.datum(row))?;
                Some(match comparison {
                    Comparison::Eq => order == Ordering::Equal,
                    Comparison::Ne => order != Ordering::Equal,
                    Comparison::Gt => order == Ordering::Greater,
                    Comparison::Ge => order != Ordering::Less,
                    Comparison::Lt => order == Ordering::Less,
                    Comparison::Le => order != Ordering::Greater,
                })
            }
            Self::IsIn(item, values) => {
                let item = item.datum(row);
                let mut unknown = false;
                for value in values {
                    match item.compare(value.into()) {
                        Some(Ordering::Equal) => return Some(true),
                        Some(_) => {}
                        None => unknown = true,
                    }
                }
                (!unknown).then_some(false)
            }
            Self::IsNull(inner) => Some(matches!(inner.datum(row), Datum::Null)),
            Self::And(all) => logic(all, row, false),
            Self::Or(any) => logic(any, row, true),
            Self::Not(inner) => inner.truth(row).map(|value| !value),
        }
    }

    pub(in super::super) fn columns(&self, found: &mut BTreeSet<String>) {
        match self {
            Self::Column(name) => {
                found.insert(name.clone());
            }
            Self::Value(_) => {}
            Self::Float(inner) | Self::IsNull(inner) | Self::Not(inner) | Self::IsIn(inner, _) => {
                inner.columns(found);
            }
            Self::Compare(_, a, b) => {
                a.columns(found);
                b.columns(found);
            }
            Self::And(nodes) | Self::Or(nodes) => nodes.iter().for_each(|node| node.columns(found)),
        }
    }
}

// False settles an `and` and true an `or`, even after an unknown one.
fn logic(nodes: &[Node], row: &Row, decisive: bool) -> Option<bool> {
    let mut result = Some(!decisive);
    for node in nodes {
        match node.truth(row) {
            Some(value) if value == decisive => return Some(decisive),
            None => result = None,
            _ => {}
        }
    }
    result
}

pub(in super::super) fn compare_by(order: &[SortKey], a: &Row, b: &Row) -> Ordering {
    for key in order {
        let present =
            |row| Row::get(row, &key.column).filter(|value| !matches!(value, Scalar::Null));
        let ordering = match (present(a), present(b)) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) if key.empty_first => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some(_), None) if key.empty_first => Ordering::Greater,
            (Some(_), None) => Ordering::Less,
            (Some(a), Some(b)) if key.descending => compare(b, a),
            (Some(a), Some(b)) => compare(a, b),
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    Ordering::Equal
}

struct Lowering<'a> {
    table: &'a TableDescriptor,
    /// The columns the step sees, with the names they have in it.
    input: Vec<OutputColumn>,
    /// Types that differ meet in a condition, so `check` has the last word.
    mixed: bool,
    /// A value of a type no OLTP column has.
    foreign: Option<ColumnType>,
}

/// Something `check` has the message for.
struct Wrong;

pub(in super::super) fn lower(
    plan: &Plan,
    table: &TableDescriptor,
) -> Result<RowQuery, ProtocolError> {
    let mut lowering = Lowering {
        table,
        input: table
            .schema
            .iter()
            .map(|(name, ty)| OutputColumn {
                name: name.clone(),
                column: name.clone(),
                ty: ty.clone().with(table.is_nullable(name)),
            })
            .collect(),
        mixed: false,
        foreign: None,
    };
    let query = lowering.steps(&plan.steps);
    if query.is_err() || lowering.mixed || lowering.foreign.is_some() {
        let columns: Vec<Column> = table
            .schema
            .iter()
            .map(|(name, ty)| Column {
                name: name.clone(),
                ty: ty.clone(),
                nullable: table.is_nullable(name),
            })
            .collect();
        plan.check(&BTreeMap::from([(table.id, columns)]))?;
    }
    if let Some(ty) = lowering.foreign {
        return Err(failure(
            ErrorCode::ValidationError,
            &format!("an OLTP table has text, int, float and bool, so a {ty} needs an OLAP table"),
        ));
    }
    let mut query = query.map_err(|Wrong| {
        failure(
            ErrorCode::ValidationError,
            "an OLTP table can't answer this query. It needs an OLAP table",
        )
    })?;
    query.output = lowering.input;
    Ok(query)
}

impl Lowering<'_> {
    fn steps(&mut self, steps: &[Step]) -> Result<RowQuery, Wrong> {
        let mut query = RowQuery {
            filter: None,
            tests: Vec::new(),
            order: Vec::new(),
            skip: 0,
            limit: None,
            tail: Vec::new(),
            output: Vec::new(),
        };
        let mut filters = Vec::new();
        for step in steps {
            match step {
                Step::Where(all) => {
                    let mut nodes = Vec::with_capacity(all.len());
                    for condition in all {
                        nodes.push(self.condition(condition)?);
                    }
                    if query.limit.is_none() {
                        filters.append(&mut nodes);
                    } else {
                        query.tail.push(TailStep::Where(Node::And(nodes)));
                    }
                }
                Step::Select(columns) => {
                    self.input = columns
                        .iter()
                        .map(|(name, expression)| {
                            let from = self.column(expression)?;
                            Ok(OutputColumn {
                                name: name.clone(),
                                column: from.column.clone(),
                                ty: from.ty.clone(),
                            })
                        })
                        .collect::<Result<_, Wrong>>()?;
                }
                Step::Sort(by) => {
                    let mut order = self.order(by)?;
                    if query.limit.is_some() {
                        query.tail.push(TailStep::Sort(order));
                    } else {
                        // Rows that are equal in the later sort keep the order of the one before.
                        order.append(&mut query.order);
                        query.order = order;
                    }
                }
                Step::Limit { rows, skip, .. } if query.tail.is_empty() => {
                    query.skip = query.skip.saturating_add(*skip);
                    query.limit = Some(match query.limit {
                        Some(before) => before.saturating_sub(*skip).min(*rows),
                        None => *rows,
                    });
                }
                Step::Limit { rows, skip, .. } => query.tail.push(TailStep::Limit {
                    rows: *rows,
                    skip: *skip,
                }),
                Step::Join { .. } | Step::Distinct | Step::Union(_) | Step::Explode(_) => {
                    return Err(Wrong);
                }
            }
        }
        let mut seen = BTreeSet::new();
        query.order.retain(|key| seen.insert(key.column.clone()));
        // Nothing after the key can break a tie.
        if let Some(at) = query
            .order
            .iter()
            .position(|key| key.column == self.table.key)
        {
            let ascending = !query.order[at].descending;
            query.order.truncate(if ascending { at } else { at + 1 });
        }
        for filter in &filters {
            self.tests(filter, &mut query.tests);
        }
        query.filter = match filters.len() {
            0 => None,
            1 => filters.pop(),
            _ => Some(Node::And(filters)),
        };
        Ok(query)
    }

    fn column(&self, expression: &Expression) -> Result<&OutputColumn, Wrong> {
        match expression {
            Expression::Column(index) => self.input.get(*index).ok_or(Wrong),
            _ => Err(Wrong),
        }
    }

    fn order(&self, by: &[Order]) -> Result<Vec<SortKey>, Wrong> {
        by.iter()
            .map(|order| {
                Ok(SortKey {
                    column: self.column(&order.by)?.column.clone(),
                    descending: order.descending,
                    empty_first: order.empty_first,
                })
            })
            .collect()
    }

    fn condition(&mut self, expression: &Expression) -> Result<Node, Wrong> {
        match self.expression(expression)? {
            (node, ColumnType::Bool) => Ok(node),
            _ => Err(Wrong),
        }
    }

    fn expression(&mut self, expression: &Expression) -> Result<(Node, ColumnType), Wrong> {
        let (function, arguments) = match expression {
            Expression::Column(_) => {
                let column = self.column(expression)?;
                return Ok((Node::Column(column.column.clone()), column.ty.ty.clone()));
            }
            Expression::Value(value) => {
                let (literal, ty) = self.literal(value);
                return Ok((Node::Value(literal), ty));
            }
            Expression::Call {
                function,
                arguments,
                ..
            } => (*function, arguments),
            Expression::Over(_) => return Err(Wrong),
        };
        let node = match function {
            Function::And | Function::Or => {
                let mut nodes = Vec::with_capacity(arguments.len());
                for argument in arguments {
                    nodes.push(self.condition(argument)?);
                }
                if function == Function::And {
                    Node::And(nodes)
                } else {
                    Node::Or(nodes)
                }
            }
            Function::Not => {
                let [argument] = arguments.as_slice() else {
                    return Err(Wrong);
                };
                Node::Not(Box::new(self.condition(argument)?))
            }
            Function::IsNull => {
                let [argument] = arguments.as_slice() else {
                    return Err(Wrong);
                };
                Node::IsNull(Box::new(self.expression(argument)?.0))
            }
            Function::Between => {
                let mut nodes = self.unified(arguments)?.into_iter();
                let (Some(item), Some(low), Some(high), None) =
                    (nodes.next(), nodes.next(), nodes.next(), nodes.next())
                else {
                    return Err(Wrong);
                };
                Node::And(vec![
                    Node::Compare(Comparison::Ge, Box::new(item.clone()), Box::new(low)),
                    Node::Compare(Comparison::Le, Box::new(item), Box::new(high)),
                ])
            }
            Function::IsIn => {
                let mut nodes = self.unified(arguments)?.into_iter();
                let item = nodes.next().ok_or(Wrong)?;
                let values = nodes
                    .map(|node| match node {
                        Node::Value(value) => Ok(value),
                        _ => Err(Wrong),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if values.is_empty() {
                    return Err(Wrong);
                }
                Node::IsIn(Box::new(item), values)
            }
            comparison => {
                let comparison = match comparison {
                    Function::Eq => Comparison::Eq,
                    Function::Ne => Comparison::Ne,
                    Function::Gt => Comparison::Gt,
                    Function::Ge => Comparison::Ge,
                    Function::Lt => Comparison::Lt,
                    Function::Le => Comparison::Le,
                    _ => return Err(Wrong),
                };
                let mut nodes = self.unified(arguments)?.into_iter();
                let (Some(a), Some(b), None) = (nodes.next(), nodes.next(), nodes.next()) else {
                    return Err(Wrong);
                };
                Node::Compare(comparison, Box::new(a), Box::new(b))
            }
        };
        Ok((node, ColumnType::Bool))
    }

    fn literal(&mut self, value: &Value) -> (Literal, ColumnType) {
        let (scalar, ty) = match value {
            Value::Text(value) => (Scalar::Utf8(value.clone()), ColumnType::Utf8),
            Value::Int(value) => (Scalar::Int64(*value), ColumnType::Int64),
            Value::Float(value) => (Scalar::Float64(*value), ColumnType::Float64),
            Value::Bool(value) => (Scalar::Bool(*value), ColumnType::Bool),
            Value::Decimal {
                value,
                digits,
                scale,
            } => {
                return (
                    Literal::Decimal {
                        value: *value,
                        scale: *scale,
                    },
                    ColumnType::Decimal {
                        digits: *digits,
                        scale: *scale,
                    },
                );
            }
            Value::Null(ty) => (Scalar::Null, ty.clone()),
            Value::Date(_) => (Scalar::Null, ColumnType::Date),
            Value::Timestamp(_) => (Scalar::Null, ColumnType::Timestamp),
            Value::Bytes(_) => (Scalar::Null, ColumnType::Bytes),
        };
        if ty.legacy_name().is_none() && !ty.is_number() {
            self.foreign.get_or_insert_with(|| ty.clone());
        }
        (Literal::Plain(scalar), ty)
    }

    /// The arguments of a comparison, all of one type. Beside a float every number is one.
    fn unified(&mut self, arguments: &[Expression]) -> Result<Vec<Node>, Wrong> {
        let mut nodes = Vec::with_capacity(arguments.len());
        let mut types: Vec<ColumnType> = Vec::with_capacity(arguments.len());
        for argument in arguments {
            let (node, ty) = self.expression(argument)?;
            nodes.push(node);
            types.push(ty);
        }
        if types.windows(2).all(|pair| pair[0] == pair[1]) {
            return Ok(nodes);
        }
        self.mixed = true;
        if !types.iter().all(ColumnType::is_number) {
            return Err(Wrong);
        }
        if types.iter().any(ColumnType::is_float) {
            for (node, ty) in nodes.iter_mut().zip(&types) {
                if *ty == ColumnType::Float64 {
                    continue;
                }
                let inner = std::mem::replace(node, Node::And(Vec::new()));
                *node = match inner {
                    Node::Value(value) => {
                        Node::Value(Literal::Plain(match Datum::from(&value).float() {
                            Datum::Float(value) => Scalar::Float64(value),
                            _ => Scalar::Null,
                        }))
                    }
                    other => Node::Float(Box::new(other)),
                };
            }
        }
        Ok(nodes)
    }

    /// What the key and the indexes can seek with, out of a condition that must be true.
    fn tests(&self, node: &Node, tests: &mut Vec<Test>) {
        let mut test = |column: &str, comparison, value: &Scalar| {
            let same_type = match (value, self.table.schema.get(column)) {
                (Scalar::Float64(value), Some(ColumnType::Float64)) => value.is_finite(),
                (Scalar::Int64(_), Some(ColumnType::Int64))
                | (Scalar::Utf8(_), Some(ColumnType::Utf8))
                | (Scalar::Bool(_), Some(ColumnType::Bool)) => true,
                (Scalar::Null, Some(_)) => self.table.is_nullable(column),
                _ => false,
            };
            if same_type {
                tests.push(Test {
                    column: column.to_owned(),
                    comparison,
                    value: value.clone(),
                });
            }
        };
        match node {
            Node::And(nodes) => nodes.iter().for_each(|node| self.tests(node, tests)),
            // A column of bools is a condition too.
            Node::Column(column) => test(column, Comparison::Eq, &Scalar::Bool(true)),
            Node::Not(inner) => {
                if let Node::Column(column) = &**inner {
                    test(column, Comparison::Eq, &Scalar::Bool(false));
                }
            }
            Node::IsNull(inner) => {
                if let Node::Column(column) = &**inner {
                    test(column, Comparison::Eq, &Scalar::Null);
                }
            }
            Node::Compare(comparison, a, b) => {
                let (column, comparison, value) = match (&**a, &**b) {
                    (Node::Column(column), Node::Value(Literal::Plain(value))) => {
                        (column, *comparison, value)
                    }
                    (Node::Value(Literal::Plain(value)), Node::Column(column)) => {
                        let turned = match comparison {
                            Comparison::Gt => Comparison::Lt,
                            Comparison::Ge => Comparison::Le,
                            Comparison::Lt => Comparison::Gt,
                            Comparison::Le => Comparison::Ge,
                            same => *same,
                        };
                        (column, turned, value)
                    }
                    _ => return,
                };
                if comparison != Comparison::Ne && !matches!(value, Scalar::Null) {
                    test(column, comparison, value);
                }
            }
            Node::IsIn(item, values) => {
                let Node::Column(column) = &**item else {
                    return;
                };
                let mut present = Vec::with_capacity(values.len());
                for value in values {
                    match value {
                        Literal::Plain(Scalar::Null) => {}
                        Literal::Plain(value) => present.push(value),
                        Literal::Decimal { .. } => return,
                    }
                }
                let low = present.iter().copied().min_by(|a, b| compare(a, b));
                let high = present.iter().copied().max_by(|a, b| compare(a, b));
                if let (Some(low), Some(high)) = (low, high) {
                    if compare(low, high) == Ordering::Equal {
                        test(column, Comparison::Eq, low);
                    } else {
                        test(column, Comparison::Ge, low);
                        test(column, Comparison::Le, high);
                    }
                }
            }
            Node::Value(_) | Node::Float(_) | Node::Or(_) => {}
        }
    }
}
