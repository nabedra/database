//! From a [`Plan`] to a [`TypedPlan`]: the columns after every step, and the type of every expression.
//!
//! The runner can trust a typed plan. Column positions exist, arguments have the types their function
//! takes, and where two kinds meet the narrower one is inside a [`Kind::Cast`]. Decimals keep their own
//! scales, because a cast to a common one could lose digits. Result types are PySpark 4's.
use crate::{
    functions::{Function, Section},
    plan::{
        BadRows, Expression, FileFormat, Files, JoinKind, Last, MAX_PLAN_COLUMNS, Options, Order,
        Over, Plan, PlanError, Result, Source, Step, Value, in_column,
    },
    protocol::TableDescriptor,
    types::{ColumnType, MAX_DECIMAL_DIGITS, Typed, shorten},
    values,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

/// A column as a step leaves it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub ty: ColumnType,
    pub nullable: bool,
}

impl Column {
    pub fn typed(&self) -> Typed {
        self.ty.clone().with(self.nullable)
    }
}

/// The tables a plan reads, as they are at its moment.
pub trait Schemas {
    fn table(&self, id: Uuid) -> Option<&TableDescriptor>;
}
impl Schemas for BTreeMap<Uuid, TableDescriptor> {
    fn table(&self, id: Uuid) -> Option<&TableDescriptor> {
        self.get(&id)
    }
}
/// The one table of an OLTP plan.
impl Schemas for TableDescriptor {
    fn table(&self, id: Uuid) -> Option<&TableDescriptor> {
        (self.id == id).then_some(self)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TypedPlan {
    pub from: Source,
    /// Where each of `columns` is in the source.
    pub places: Vec<usize>,
    /// What the source gives.
    pub columns: Vec<Column>,
    pub steps: Vec<TypedStep>,
}

impl TypedPlan {
    /// The columns of the result.
    pub fn result(&self) -> &[Column] {
        self.steps
            .last()
            .map_or(&self.columns, |step| &step.columns)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TypedStep {
    pub operation: TypedOperation,
    /// What the step leaves.
    pub columns: Vec<Column>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TypedOperation {
    Where(Vec<Expr>),
    /// A `select` without totals: one expression for each column.
    Select(Vec<Expr>),
    /// A `select` with totals. `columns` see the groups first and the totals after them, so
    /// `sum(price) / count()` is a division of two of those.
    Total {
        groups: Vec<Expr>,
        totals: Vec<Expr>,
        columns: Vec<Expr>,
    },
    Join {
        with: Box<TypedPlan>,
        on: Expr,
        how: JoinKind,
    },
    Sort(Vec<TypedOrder>),
    Limit {
        rows: u64,
        skip: u64,
        per: Vec<Expr>,
    },
    Distinct,
    Union(Box<TypedPlan>),
    Explode(usize),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TypedOrder {
    pub by: Expr,
    pub descending: bool,
    pub empty_first: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Expr {
    pub kind: Kind,
    pub ty: ColumnType,
    /// Whether it can be empty.
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Kind {
    Column(usize),
    Value(Value),
    /// To the type of the expression, which holds every value of the one inside, save that a large
    /// whole number loses digits as a float.
    Cast(Box<Expr>),
    Call {
        function: Function,
        arguments: Vec<Expr>,
        options: Options,
    },
    Over {
        total: Box<Expr>,
        per: Vec<Expr>,
        order: Vec<TypedOrder>,
        last: Option<Last>,
    },
    /// A condition that is also true where it fails. No plan can ask for it: the server's optimizer makes
    /// it to take rows away before the step that the condition itself has to wait for.
    TrueIfFails(Box<Expr>),
}

pub(crate) fn check(plan: &Plan, tables: &impl Schemas) -> Result<TypedPlan> {
    let mut places = None;
    let columns: Vec<_> = match &plan.from {
        Source::Table(known) => {
            let table = tables
                .table(known.id)
                .ok_or_else(|| PlanError::new(format!("there is no table {}", known.id)))?;
            places = Some(known.places(table)?);
            let column = |name: &String| Column {
                name: name.clone(),
                ty: table.schema[name].clone(),
                nullable: table.is_nullable(name),
            };
            known.columns.iter().map(column).collect()
        }
        Source::Files(Files {
            columns,
            format,
            bad_rows,
            ..
        }) => columns
            .iter()
            .map(|(name, typed)| {
                if *format == FileFormat::Csv
                    && matches!(typed.ty, ColumnType::List(_) | ColumnType::Record(_))
                {
                    return Err(PlanError::new(format!(
                        "column \"{name}\": a CSV file can't hold {}",
                        typed.ty
                    )));
                }
                Ok(Column {
                    name: name.clone(),
                    ty: typed.ty.clone(),
                    nullable: typed.nullable,
                })
            })
            // The text of a row that couldn't be read.
            .chain((*bad_rows == BadRows::Keep).then(|| {
                Ok(Column {
                    name: "bad_row".into(),
                    ty: ColumnType::Utf8,
                    nullable: true,
                })
            }))
            .collect::<Result<_>>()?,
    };
    let mut typed = TypedPlan {
        from: plan.from.clone(),
        places: places.unwrap_or_else(|| (0..columns.len()).collect()),
        columns,
        steps: Vec::with_capacity(plan.steps.len()),
    };
    for (index, step) in plan.steps.iter().enumerate() {
        let mut step = typed_step(step, typed.result(), tables)
            .map_err(|error| error.in_step(index, step.kind()))?;
        settle_kept_keys(&typed, &mut step);
        typed.steps.push(step);
    }
    Ok(typed)
}

/// A `select` right after a full join on a name keeps the column once, as `fill_null(left, right)`.
/// Each row has one of the two keys, so the column is empty only where a key was before the join.
fn settle_kept_keys(before: &TypedPlan, step: &mut TypedStep) {
    let TypedOperation::Select(expressions) = &mut step.operation else {
        return;
    };
    let Some((join, earlier)) = before.steps.split_last() else {
        return;
    };
    let TypedOperation::Join {
        with,
        on,
        how: JoinKind::Full,
    } = &join.operation
    else {
        return;
    };
    let left = earlier.last().map_or(&before.columns, |step| &step.columns);
    let mut equal = Vec::new();
    equal_columns(on, &mut equal);
    for (expression, column) in expressions.iter_mut().zip(&mut step.columns) {
        if let Kind::Call {
            function: Function::FillNull,
            arguments,
            ..
        } = &expression.kind
            && let Some(pair) = column_pair(arguments)
            && (pair.0 < left.len()) != (pair.1 < left.len())
            && equal.contains(&pair)
        {
            let could = |index: usize| match index.checked_sub(left.len()) {
                Some(index) => with.result()[index].nullable,
                None => left[index].nullable,
            };
            expression.nullable = could(pair.0) || could(pair.1);
            column.nullable = expression.nullable;
        }
    }
}

/// The columns that `on` wants to be equal.
fn equal_columns(on: &Expr, found: &mut Vec<(usize, usize)>) {
    if let Kind::Call {
        function,
        arguments,
        ..
    } = &on.kind
    {
        match function {
            Function::And => arguments.iter().for_each(|part| equal_columns(part, found)),
            Function::Eq => {
                if let Some((a, b)) = column_pair(arguments) {
                    found.extend([(a, b), (b, a)]);
                }
            }
            _ => {}
        }
    }
}

fn column_pair(arguments: &[Expr]) -> Option<(usize, usize)> {
    let column = |mut expression: &Expr| {
        while let Kind::Cast(inner) = &expression.kind {
            expression = inner;
        }
        match expression.kind {
            Kind::Column(index) => Some(index),
            _ => None,
        }
    };
    match arguments {
        [a, b] => Some((column(a)?, column(b)?)),
        _ => None,
    }
}

fn wrong<T>(message: impl Into<String>) -> Result<T> {
    Err(PlanError::new(message))
}

fn typed_step(step: &Step, input: &[Column], tables: &impl Schemas) -> Result<TypedStep> {
    let row = Scope {
        input,
        place: Place::Row,
    };
    let mut columns = input.to_vec();
    let operation = match step {
        Step::Where(all) => TypedOperation::Where(
            all.iter()
                .map(|condition| row.condition(condition))
                .collect::<Result<_>>()?,
        ),
        Step::Select(selected) => return select(selected, input),
        Step::Join { with, on, how } => {
            let with = check(with, tables)?;
            let left = columns.len();
            columns.extend_from_slice(with.result());
            if columns.len() > MAX_PLAN_COLUMNS {
                return wrong(format!(
                    "both sides have more than {MAX_PLAN_COLUMNS} columns"
                ));
            }
            let on = Scope {
                input: &columns,
                place: Place::Row,
            }
            .condition(on)?;
            let (left_empty, right_empty) = match how {
                JoinKind::Inner | JoinKind::Semi | JoinKind::Anti => (false, false),
                JoinKind::Left => (false, true),
                JoinKind::Right => (true, false),
                JoinKind::Full => (true, true),
            };
            for (index, column) in columns.iter_mut().enumerate() {
                column.nullable |= if index < left {
                    left_empty
                } else {
                    right_empty
                };
            }
            if matches!(how, JoinKind::Semi | JoinKind::Anti) {
                columns.truncate(left);
            }
            TypedOperation::Join {
                with: Box::new(with),
                on,
                how: *how,
            }
        }
        Step::Sort(by) => TypedOperation::Sort(row.orders(by)?),
        Step::Limit { rows, skip, per } => TypedOperation::Limit {
            rows: *rows,
            skip: *skip,
            per: row.all(per)?,
        },
        Step::Distinct => TypedOperation::Distinct,
        Step::Union(with) => {
            let with = check(with, tables)?;
            let other = with.result();
            if other.len() != columns.len() {
                return wrong(format!(
                    "both sides need the same number of columns, and they have {} and {}",
                    columns.len(),
                    other.len()
                ));
            }
            for (column, other) in columns.iter_mut().zip(other) {
                let side = |of: &Column| Expr {
                    kind: Kind::Column(0),
                    ty: of.ty.clone(),
                    nullable: of.nullable,
                };
                let numbers = column.ty.is_number() && other.ty.is_number();
                let ty = if numbers {
                    common(&side(column), &side(other))
                } else {
                    same_shape(&column.ty, &other.ty).then(|| either_empty(&column.ty, &other.ty))
                };
                let Some(ty) = ty else {
                    return wrong(format!(
                        "column \"{}\" is {} here and {} on the other side. Convert one of them",
                        column.name, column.ty, other.ty
                    ));
                };
                *column = Column {
                    name: std::mem::take(&mut column.name),
                    ty,
                    nullable: column.nullable || other.nullable,
                };
            }
            TypedOperation::Union(Box::new(with))
        }
        Step::Explode(index) => {
            let count = columns.len();
            let Some(column) = columns.get_mut(*index) else {
                return wrong(missing_column(*index, count));
            };
            let ColumnType::List(item) = &column.ty else {
                return wrong(format!(
                    "it takes a list, and column \"{}\" is {}",
                    column.name, column.ty
                ));
            };
            let item = Typed::clone(item);
            column.ty = item.ty;
            column.nullable = item.nullable;
            TypedOperation::Explode(*index)
        }
    };
    Ok(TypedStep { operation, columns })
}

fn missing_column(index: usize, count: usize) -> String {
    format!("there is no column {index}: this step has {count}, counted from 0")
}

/// Equal but for which items and fields can be empty.
fn same_shape(a: &ColumnType, b: &ColumnType) -> bool {
    match (a, b) {
        (ColumnType::List(a), ColumnType::List(b)) => same_shape(&a.ty, &b.ty),
        (ColumnType::Record(a), ColumnType::Record(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((a_name, a), (b_name, b))| a_name == b_name && same_shape(&a.ty, &b.ty))
        }
        _ => a == b,
    }
}

/// The type of two of one shape, where an item can be empty if it can in one of them.
fn either_empty(a: &ColumnType, b: &ColumnType) -> ColumnType {
    let both = |a: &Typed, b: &Typed| Typed {
        ty: either_empty(&a.ty, &b.ty),
        nullable: a.nullable || b.nullable,
    };
    match (a, b) {
        (ColumnType::List(a), ColumnType::List(b)) => ColumnType::List(Box::new(both(a, b))),
        (ColumnType::Record(a), ColumnType::Record(b)) => ColumnType::Record(
            a.iter()
                .zip(b)
                .map(|((name, a), (_, b))| (name.clone(), both(a, b)))
                .collect(),
        ),
        _ => a.clone(),
    }
}

fn holds_total(expression: &Expression) -> bool {
    match expression {
        Expression::Column(_) | Expression::Value(_) | Expression::Over(_) => false,
        Expression::Call {
            function,
            arguments,
            ..
        } => function.is_total() || arguments.iter().any(holds_total),
    }
}

/// Whether it can differ from row to row.
fn reads_rows(expression: &Expression) -> bool {
    match expression {
        Expression::Column(_) | Expression::Over(_) => true,
        Expression::Value(_) => false,
        Expression::Call { arguments, .. } => arguments.iter().any(reads_rows),
    }
}

fn holds_over(expression: &Expression) -> bool {
    match expression {
        Expression::Over(_) => true,
        Expression::Call { arguments, .. } => arguments.iter().any(holds_over),
        _ => false,
    }
}

fn select(selected: &[(String, Expression)], input: &[Column]) -> Result<TypedStep> {
    let row = Scope {
        input,
        place: Place::Select,
    };
    let column = |name: &String, expr: &Expr| Column {
        name: name.clone(),
        ty: expr.ty.clone(),
        nullable: expr.nullable,
    };
    if !selected
        .iter()
        .any(|(_, expression)| holds_total(expression))
    {
        let mut expressions = Vec::with_capacity(selected.len());
        let mut columns = Vec::with_capacity(selected.len());
        for (name, expression) in selected {
            let expr = row
                .expression(expression)
                .map_err(|error| in_column(name, error))?;
            columns.push(column(name, &expr));
            expressions.push(expr);
        }
        return Ok(TypedStep {
            operation: TypedOperation::Select(expressions),
            columns,
        });
    }
    // What isn't a total is a group, unless it is the same for every row, as in SQL.
    let mut groups = Vec::new();
    for (name, expression) in selected {
        if holds_over(expression) {
            return wrong(format!(
                "column \"{}\": over keeps every row and a total joins them, so one select can't \
                 hold both. Use two selects",
                shorten(name)
            ));
        }
        if !holds_total(expression) && reads_rows(expression) {
            let expr = row
                .expression(expression)
                .map_err(|error| in_column(name, error))?;
            if !groups.iter().any(|(known, _)| *known == expression) {
                groups.push((expression, expr));
            }
        }
    }
    let mut totals = Totals {
        input,
        groups: &groups,
        totals: Vec::new(),
    };
    let mut expressions = Vec::with_capacity(selected.len());
    let mut columns = Vec::with_capacity(selected.len());
    for (name, expression) in selected {
        let expr = totals
            .expression(expression)
            .map_err(|error| in_column(name, error))?;
        columns.push(column(name, &expr));
        expressions.push(expr);
    }
    let totals = totals.totals.into_iter().map(|(_, expr)| expr).collect();
    Ok(TypedStep {
        operation: TypedOperation::Total {
            groups: groups.into_iter().map(|(_, expr)| expr).collect(),
            totals,
            columns: expressions,
        },
        columns,
    })
}

/// Splits the columns of a `select` with totals into the totals and what is done with them.
struct Totals<'a> {
    input: &'a [Column],
    groups: &'a [(&'a Expression, Expr)],
    totals: Vec<(&'a Expression, Expr)>,
}

impl<'a> Totals<'a> {
    fn expression(&mut self, expression: &'a Expression) -> Result<Expr> {
        let place = |index, expr: &Expr| Expr {
            kind: Kind::Column(index),
            ty: expr.ty.clone(),
            nullable: expr.nullable,
        };
        if let Some(index) = self
            .groups
            .iter()
            .position(|(group, _)| *group == expression)
        {
            return Ok(place(index, &self.groups[index].1));
        }
        match expression {
            Expression::Call { function, .. } if function.is_total() => {
                let index = match self
                    .totals
                    .iter()
                    .position(|(total, _)| *total == expression)
                {
                    Some(index) => index,
                    None => {
                        let expr = Scope {
                            input: self.input,
                            place: Place::Total {
                                groups: !self.groups.is_empty(),
                            },
                        }
                        .expression(expression)?;
                        self.totals.push((expression, expr));
                        self.totals.len() - 1
                    }
                };
                Ok(place(self.groups.len() + index, &self.totals[index].1))
            }
            Expression::Call {
                function,
                arguments,
                options,
            } => {
                let arguments = arguments
                    .iter()
                    .map(|argument| self.expression(argument))
                    .collect::<Result<_>>()?;
                call(*function, arguments, options, self.input, Group::NotTotal)
            }
            Expression::Value(value) => Ok(typed_value(value)),
            Expression::Column(index) => {
                let Some(column) = self.input.get(*index) else {
                    return wrong(missing_column(*index, self.input.len()));
                };
                wrong(format!(
                    "\"{}\" is next to a total and is neither a total nor a group. Put it in a \
                     total, or in a column of its own to make it a group",
                    column.name
                ))
            }
            // `select` refuses it with the name of its column.
            Expression::Over(_) => {
                wrong("over and a total can't be in one select. Use two selects")
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Place {
    /// `where`, `on`, `sort` and `per`: each row alone.
    Row,
    Select,
    /// A total of a `select`, over groups or over everything.
    Total {
        groups: bool,
    },
    /// The total or the rank of an `over`.
    Over {
        ordered: bool,
    },
    /// Inside a total.
    Inside,
}

struct Scope<'a> {
    input: &'a [Column],
    place: Place,
}

impl Scope<'_> {
    fn at(&self, place: Place) -> Scope<'_> {
        Scope {
            input: self.input,
            place,
        }
    }

    fn all(&self, expressions: &[Expression]) -> Result<Vec<Expr>> {
        expressions
            .iter()
            .map(|expression| self.expression(expression))
            .collect()
    }

    fn condition(&self, expression: &Expression) -> Result<Expr> {
        let expr = self.expression(expression)?;
        if expr.ty != ColumnType::Bool {
            return wrong(format!(
                "a condition is a bool, and {} isn't",
                describe(&expr, self.input)
            ));
        }
        Ok(expr)
    }

    fn orders(&self, orders: &[Order]) -> Result<Vec<TypedOrder>> {
        orders
            .iter()
            .map(|order| {
                Ok(TypedOrder {
                    by: self.expression(&order.by)?,
                    descending: order.descending,
                    empty_first: order.empty_first,
                })
            })
            .collect()
    }

    fn expression(&self, expression: &Expression) -> Result<Expr> {
        match expression {
            Expression::Column(index) => match self.input.get(*index) {
                Some(column) => Ok(Expr {
                    kind: Kind::Column(*index),
                    ty: column.ty.clone(),
                    nullable: column.nullable,
                }),
                None => wrong(missing_column(*index, self.input.len())),
            },
            Expression::Value(value) => Ok(typed_value(value)),
            Expression::Call {
                function,
                arguments,
                options,
            } => {
                let (inside, group) = self.enter(*function)?;
                let arguments = self.at(inside).all(arguments)?;
                call(*function, arguments, options, self.input, group)
            }
            Expression::Over(over) => self.over(over),
        }
    }

    /// Where the arguments of a function are, or why the function can't be here.
    fn enter(&self, function: Function) -> Result<(Place, Group)> {
        let name = function.name();
        if function.needs_over() {
            return match self.place {
                Place::Over { ordered: true } => Ok((Place::Inside, Group::Some)),
                Place::Over { ordered: false } => {
                    wrong(format!("\"{name}\" needs an order inside its over"))
                }
                _ => wrong(format!("\"{name}\" needs an over with an order around it")),
            };
        }
        if !function.is_total() {
            return Ok((
                match self.place {
                    Place::Over { .. } => {
                        return wrong(format!(
                            "over takes a total or a rank, and \"{name}\" is neither"
                        ));
                    }
                    place => place,
                },
                Group::NotTotal,
            ));
        }
        match self.place {
            Place::Total { groups: true } | Place::Over { .. } => Ok((Place::Inside, Group::Some)),
            Place::Total { groups: false } => Ok((Place::Inside, Group::PerhapsNone)),
            Place::Inside => wrong(format!(
                "\"{name}\" is a total inside a total. Use two selects"
            )),
            Place::Row | Place::Select => wrong(format!(
                "\"{name}\" is a total, and a total goes in a select, or in an over to keep every row"
            )),
        }
    }

    fn over(&self, over: &Over) -> Result<Expr> {
        match self.place {
            Place::Select => {}
            Place::Row => {
                return wrong(
                    "over looks at other rows, so it goes in a select, with the condition or the \
                     order in a step after it",
                );
            }
            _ => return wrong("over can't be inside a total or another over. Use two selects"),
        }
        let ordered = !over.order.is_empty();
        let inside = self.at(Place::Inside);
        let total = self.at(Place::Over { ordered }).expression(&over.total)?;
        let Kind::Call { function, .. } = &total.kind else {
            return wrong(format!(
                "over takes a total or a rank, and {} is neither",
                describe(&total, self.input)
            ));
        };
        let order = inside.orders(&over.order)?;
        if let Some(last) = over.last {
            if !ordered {
                return wrong("\"last\" needs an order: the last rows of what?");
            }
            if function.section() == Section::OtherRows
                && !matches!(function, Function::First | Function::Last)
            {
                return wrong(format!("\"{}\" doesn't take \"last\"", function.name()));
            }
            if matches!(last, Last::Seconds(_)) {
                match order.as_slice() {
                    [one] if matches!(one.by.ty, ColumnType::Date | ColumnType::Timestamp) => {}
                    [one] => {
                        return wrong(format!(
                            "\"last\" in seconds needs an order by a date or a timestamp, and {} \
                             isn't one",
                            describe(&one.by, self.input)
                        ));
                    }
                    _ => return wrong("\"last\" in seconds needs an order by one column"),
                }
            }
        }
        Ok(Expr {
            ty: total.ty.clone(),
            nullable: total.nullable,
            kind: Kind::Over {
                total: Box::new(total),
                per: inside.all(&over.per)?,
                order,
                last: over.last,
            },
        })
    }
}

/// Whether a total can be over no rows at all.
#[derive(Clone, Copy, PartialEq)]
enum Group {
    NotTotal,
    /// At least one row, as in a group or an `over`.
    Some,
    PerhapsNone,
}

fn typed_value(value: &Value) -> Expr {
    let ty = match value {
        Value::Text(_) => ColumnType::Utf8,
        Value::Int(_) => ColumnType::Int64,
        Value::Float(_) => ColumnType::Float64,
        Value::Decimal { digits, scale, .. } => ColumnType::Decimal {
            digits: *digits,
            scale: *scale,
        },
        Value::Bool(_) => ColumnType::Bool,
        Value::Date(_) => ColumnType::Date,
        Value::Timestamp(_) => ColumnType::Timestamp,
        Value::Bytes(_) => ColumnType::Bytes,
        Value::Null(ty) => ty.clone(),
    };
    Expr {
        ty,
        nullable: matches!(value, Value::Null(_)),
        kind: Kind::Value(value.clone()),
    }
}

/// How a message names an expression.
fn describe(expr: &Expr, input: &[Column]) -> String {
    match &expr.kind {
        Kind::Column(index) => match input.get(*index).filter(|column| column.ty == expr.ty) {
            Some(column) => format!("\"{}\" ({})", column.name, expr.ty),
            None => format!("a total ({})", expr.ty),
        },
        Kind::Value(Value::Text(text)) => format!("the text \"{}\"", shorten(text)),
        Kind::Value(Value::Int(value)) => format!("the number {value}"),
        Kind::Value(Value::Float(value)) => format!("the number {value} (float)"),
        Kind::Value(Value::Decimal { value, scale, .. }) => {
            let mut text = String::new();
            values::write_decimal(*value, *scale, &mut text);
            format!("the number {text} ({})", expr.ty)
        }
        Kind::Value(_) => format!("a value ({})", expr.ty),
        Kind::Cast(inner) | Kind::TrueIfFails(inner) => describe(inner, input),
        Kind::Call { function, .. } => {
            format!("the result of \"{}\" ({})", function.name(), expr.ty)
        }
        Kind::Over { .. } => format!("the result of over ({})", expr.ty),
    }
}

fn cast(expr: Expr, ty: &ColumnType) -> Expr {
    if expr.ty == *ty {
        return expr;
    }
    // A whole number written in the query becomes the value itself.
    let value = match (&expr.kind, ty) {
        (Kind::Value(Value::Null(_)), _) => Some(Value::Null(ty.clone())),
        (Kind::Value(Value::Int(value)), ColumnType::Decimal { digits, scale: 0 }) => {
            Some(Value::Decimal {
                value: i128::from(*value),
                digits: *digits,
                scale: 0,
            })
        }
        _ => None,
    };
    Expr {
        ty: ty.clone(),
        nullable: expr.nullable,
        kind: match value {
            Some(value) => Kind::Value(value),
            None => Kind::Cast(Box::new(expr)),
        },
    }
}

/// The digits PySpark gives a whole number that meets a decimal.
fn as_decimal(expr: &Expr) -> Option<(u8, u8)> {
    Some(match (&expr.ty, &expr.kind) {
        (ColumnType::Decimal { digits, scale }, _) => (*digits, *scale),
        (_, Kind::Value(Value::Int(value))) => {
            let digits = value.unsigned_abs().checked_ilog10().map_or(1, |n| n + 1);
            (digits as u8, 0)
        }
        (ColumnType::Int64, _) => (20, 0),
        (ColumnType::Int32, _) => (10, 0),
        (ColumnType::Int16, _) => (5, 0),
        (ColumnType::Int8, _) => (3, 0),
        _ => return None,
    })
}

fn decimal(digits: i32, scale: i32) -> ColumnType {
    ColumnType::Decimal {
        digits: digits as u8,
        scale: scale as u8,
    }
}

/// `DecimalType.adjustPrecisionScale`: beyond 38 digits the ones after the point go, down to six.
fn adjusted(digits: i32, scale: i32) -> ColumnType {
    let most = i32::from(MAX_DECIMAL_DIGITS);
    if digits <= most {
        return decimal(digits, scale);
    }
    let whole = digits - scale;
    decimal(most, (most - whole).max(scale.min(6)))
}

/// One type for values of two decimals. Beyond 38 digits the ones before the point stay.
fn common_decimal((p1, s1): (u8, u8), (p2, s2): (u8, u8)) -> ColumnType {
    let most = i32::from(MAX_DECIMAL_DIGITS);
    let scale = i32::from(s1.max(s2));
    let digits = i32::from((p1 - s1).max(p2 - s2)) + scale;
    let surplus = (digits - most).max(0);
    decimal(digits - surplus, (scale - surplus).max(0))
}

/// The type two values have in common, or none.
fn common(a: &Expr, b: &Expr) -> Option<ColumnType> {
    use ColumnType::*;
    fn width(ty: &ColumnType) -> u8 {
        match ty {
            Int8 => 1,
            Int16 => 2,
            Int32 => 3,
            _ => 4,
        }
    }
    Some(match (&a.ty, &b.ty) {
        (x, y) if x == y => x.clone(),
        (x, y) if x.is_integer() && y.is_integer() => {
            if width(x) >= width(y) { x } else { y }.clone()
        }
        // As PySpark 4: 32 bits don't hold every whole number, nor every decimal.
        (x, y) if x.is_number() && y.is_number() && (x.is_float() || y.is_float()) => Float64,
        (x, y) if x.is_number() && y.is_number() => common_decimal(as_decimal(a)?, as_decimal(b)?),
        (Date, Timestamp) | (Timestamp, Date) => Timestamp,
        (x, y) if same_shape(x, y) => either_empty(x, y),
        _ => return None,
    })
}

struct Call<'a> {
    function: Function,
    arguments: Vec<Expr>,
    input: &'a [Column],
}

impl Call<'_> {
    fn name(&self) -> &'static str {
        self.function.name()
    }

    fn describe(&self, index: usize) -> String {
        describe(&self.arguments[index], self.input)
    }

    /// Gives the numbers written in the query the size of the columns they meet. One that is too large
    /// for it is refused where it would be part of the answer.
    fn size_values(&mut self) -> Result<()> {
        use Function::*;
        let count = self.arguments.len();
        let places: Vec<usize> = match self.function {
            Add | Sub | Mul | Mod | Div | Floordiv | Eq | Ne | Lt | Le | Gt | Ge | Between
            | IsIn | SameAs | Greatest | Least | FillNull | NullIf | Previous | Next => {
                (0..count).collect()
            }
            When => (0..count)
                .filter(|index| index % 2 == 1 || (index + 1 == count && count % 2 == 1))
                .collect(),
            _ => return Ok(()),
        };
        let written = |expr: &Expr| matches!(expr.kind, Kind::Value(_));
        let mut near: Option<(usize, ColumnType)> = None;
        for index in &places {
            let next = &self.arguments[*index];
            if written(next) {
                continue;
            }
            near = Some(match near {
                None => (*index, next.ty.clone()),
                Some((first, ty)) => {
                    let known = Expr {
                        ty,
                        ..self.arguments[first].clone()
                    };
                    match common(&known, next) {
                        Some(ty) => (first, ty),
                        // `unify` says what is wrong with them.
                        None => return Ok(()),
                    }
                }
            });
        }
        let Some((column, ty)) = near else {
            return Ok(());
        };
        let bits = match ty {
            ColumnType::Int8 => 8,
            ColumnType::Int16 => 16,
            ColumnType::Int32 => 32,
            ColumnType::Float32 => 0,
            _ => return Ok(()),
        };
        let kept = matches!(
            self.function,
            Add | Sub | Mul | Mod | Floordiv | Greatest | Least | When | FillNull | Previous | Next
        );
        for index in places {
            match self.arguments[index].kind {
                Kind::Value(Value::Float(_)) if bits == 0 => self.arguments[index].ty = ty.clone(),
                Kind::Value(Value::Int(value)) if bits > 0 => {
                    let most = (1i64 << (bits - 1)) - 1;
                    if (-most - 1..=most).contains(&value) {
                        self.arguments[index].ty = ty.clone();
                    } else if kept {
                        return wrong(format!(
                            "\"{}\" gives an {ty} here, and {value} doesn't fit in one. Convert {} with \
                             to_int",
                            self.name(),
                            self.describe(column)
                        ));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// One type for all these arguments, each cast to it. Decimals keep their own when `exact`.
    fn unify(
        &mut self,
        places: impl Iterator<Item = usize> + Clone,
        exact: bool,
    ) -> Result<ColumnType> {
        let mut found: Option<(usize, Expr)> = None;
        for index in places.clone() {
            let next = &self.arguments[index];
            found = Some(match found {
                None => (index, next.clone()),
                Some((first, known)) => match common(&known, next) {
                    Some(ty) => (first, Expr { ty, ..known }),
                    None => {
                        return wrong(format!(
                            "\"{}\" needs values of one type, and {} and {} aren't. Convert one of \
                             them",
                            self.name(),
                            self.describe(first),
                            self.describe(index)
                        ));
                    }
                },
            });
        }
        let mut ty = found.expect("a function with arguments").1.ty;
        if let ColumnType::Decimal { .. } = ty {
            // Every whole number counts with its own digits, also the ones before the first decimal.
            ty = places
                .clone()
                .filter_map(|index| as_decimal(&self.arguments[index]))
                .map(|(digits, scale)| ColumnType::Decimal { digits, scale })
                .reduce(|a, b| match (a, b) {
                    (
                        ColumnType::Decimal {
                            digits: p1,
                            scale: s1,
                        },
                        ColumnType::Decimal {
                            digits: p2,
                            scale: s2,
                        },
                    ) => common_decimal((p1, s1), (p2, s2)),
                    (a, _) => a,
                })
                .expect("a decimal");
        }
        for index in places {
            let argument = &mut self.arguments[index];
            if exact && let ColumnType::Decimal { .. } = ty {
                if let Some((digits, scale)) = as_decimal(argument) {
                    let own = ColumnType::Decimal { digits, scale };
                    replace(argument, |expr| cast(expr, &own));
                }
            } else {
                replace(argument, |expr| cast(expr, &ty));
            }
        }
        Ok(ty)
    }
}

fn replace(expr: &mut Expr, with: impl FnOnce(Expr) -> Expr) {
    let empty = Expr {
        kind: Kind::Column(0),
        ty: ColumnType::Bool,
        nullable: false,
    };
    *expr = with(std::mem::replace(expr, empty));
}

fn accepts(word: &str, ty: &ColumnType) -> bool {
    word.split('|').any(|word| match word {
        "num" => ty.is_number(),
        "int" => ty.is_integer(),
        "bool" => *ty == ColumnType::Bool,
        "text" => *ty == ColumnType::Utf8,
        "date" => *ty == ColumnType::Date,
        "timestamp" => *ty == ColumnType::Timestamp,
        "list" => matches!(ty, ColumnType::List(_)),
        "record" => matches!(ty, ColumnType::Record(_)),
        _ => true, // any, same and literal
    })
}

fn call(
    function: Function,
    arguments: Vec<Expr>,
    options: &Options,
    input: &[Column],
    group: Group,
) -> Result<Expr> {
    let mut call = Call {
        function,
        arguments,
        input,
    };
    if function != Function::When {
        // The expressions of the signature, without the words that `plan` read as options.
        let words = function
            .parameters()
            .split_whitespace()
            .filter(|word| !crate::plan::is_option(function, word))
            .flat_map(|word| {
                let times = if word.ends_with('*') { usize::MAX } else { 1 };
                std::iter::repeat_n(word.trim_end_matches(['?', '*']), times)
            });
        for (index, (argument, word)) in call.arguments.iter().zip(words).enumerate() {
            if !accepts(word, &argument.ty) {
                let wanted = word.replace('|', " or ").replace("num", "a number");
                return wrong(format!(
                    "\"{}\" takes {wanted} here, and {} isn't",
                    call.name(),
                    call.describe(index)
                ));
            }
        }
    }
    call.size_values()?;
    let (ty, nullable) = result(&mut call, options, group)?;
    Ok(Expr {
        kind: Kind::Call {
            function,
            arguments: call.arguments,
            options: options.clone(),
        },
        ty,
        nullable,
    })
}

/// The type of a call and whether it can be empty.
fn result(call: &mut Call<'_>, options: &Options, group: Group) -> Result<(ColumnType, bool)> {
    use Function::*;
    let count = call.arguments.len();
    let any_empty = call.arguments.iter().any(|expr| expr.nullable);
    let first = call.arguments.first().map(|expr| expr.ty.clone());
    let first = || first.clone().expect("a function with an argument");
    let total_empty = any_empty || group == Group::PerhapsNone;
    let ty = match call.function {
        Add | Sub | Mul | Mod => arithmetic(call)?,
        Div => match call.unify(0..2, true)? {
            ColumnType::Decimal { .. } => decimal_result(call),
            ColumnType::Float32 => ColumnType::Float32,
            _ => {
                for index in 0..2 {
                    replace(&mut call.arguments[index], |expr| {
                        cast(expr, &ColumnType::Float64)
                    });
                }
                ColumnType::Float64
            }
        },
        Floordiv => call.unify(0..2, true)?,
        // Its digits after the point are zeros, so the type stays.
        Neg | Abs => first(),
        Round => match first() {
            ColumnType::Decimal { digits, scale } => {
                rounded(digits, scale, options.number.unwrap_or(0))
            }
            other => other,
        },
        Floor | Ceil | Sign => ColumnType::Int64,
        Ln | Log10 | Log2 => {
            replace(&mut call.arguments[0], |expr| {
                cast(expr, &ColumnType::Float64)
            });
            // Of 0 or less there is none.
            return Ok((ColumnType::Float64, true));
        }
        Sqrt | Pow | Exp | Sin | Cos | Tan | Atan2 => {
            for argument in &mut call.arguments {
                replace(argument, |expr| cast(expr, &ColumnType::Float64));
            }
            ColumnType::Float64
        }
        Eq | Ne | Lt | Le | Gt | Ge | Between => {
            call.unify(0..count, true)?;
            ColumnType::Bool
        }
        IsIn => {
            if count < 2 {
                return wrong("\"is_in\" needs a value to look for");
            }
            if let Some(index) =
                (1..count).find(|index| !matches!(call.arguments[*index].kind, Kind::Value(_)))
            {
                return wrong(format!(
                    "\"is_in\" takes values, and {} isn't one",
                    call.describe(index)
                ));
            }
            call.unify(0..count, true)?;
            ColumnType::Bool
        }
        SameAs => {
            call.unify(0..count, true)?;
            return Ok((ColumnType::Bool, false));
        }
        IsNull => return Ok((ColumnType::Bool, false)),
        Greatest | Least => {
            let ty = call.unify(0..count, false)?;
            return Ok((ty, call.arguments.iter().all(|expr| expr.nullable)));
        }
        And | Or | Not => ColumnType::Bool,
        When => {
            let pairs = count / 2;
            for index in (0..pairs).map(|pair| pair * 2) {
                if call.arguments[index].ty != ColumnType::Bool {
                    return wrong(format!(
                        "\"when\" takes a condition and its value in turn, and {} isn't a condition",
                        call.describe(index)
                    ));
                }
            }
            let last = (count % 2 == 1).then(|| count - 1);
            let values = (0..pairs).map(|pair| pair * 2 + 1).chain(last);
            let ty = call.unify(values.clone(), false)?;
            let empty = last.is_none()
                || values
                    .into_iter()
                    .any(|index| call.arguments[index].nullable);
            return Ok((ty, empty));
        }
        FillNull => {
            let ty = call.unify(0..2, false)?;
            return Ok((ty, call.arguments[1].nullable));
        }
        NullIf => {
            let ty = first();
            call.unify(0..2, true)?;
            // The answer is the first value as it was, so it isn't cast.
            if let Kind::Cast(inner) = &call.arguments[0].kind {
                call.arguments[0] = Expr::clone(inner);
            }
            return Ok((ty, true));
        }
        Lower | Upper | Title | Trim | TrimStart | TrimEnd | Replace | ReplaceMatches | Slice
        | Concat | PadStart | PadEnd | Repeat | Reverse | Sha256 | Format | ToText => {
            ColumnType::Utf8
        }
        Extract => return Ok((ColumnType::Utf8, true)),
        Split => ColumnType::List(Box::new(ColumnType::Utf8.with(false))),
        Length | Find | Year | Quarter | Month | Week | Day | Weekday | DayOfYear | Hour
        | Minute | Second | DaysUntil | MonthsUntil | SecondsUntil | ListLength => {
            if matches!(call.function, DaysUntil | MonthsUntil) {
                call.unify(0..2, true)?;
            }
            ColumnType::Int64
        }
        Contains | StartsWith | EndsWith | Matches => ColumnType::Bool,
        Trunc | LastDay => ColumnType::Date,
        TruncTime | AddSeconds | InZone => ColumnType::Timestamp,
        AddDays | AddMonths => first(),
        ToInt | ToFloat | ToDecimal | ToBool | ToDate | ToTimestamp => {
            refuse_nested(call)?;
            let ty = match call.function {
                ToInt => ColumnType::Int64,
                ToFloat => ColumnType::Float64,
                ToBool => ColumnType::Bool,
                ToDate => ColumnType::Date,
                ToTimestamp => ColumnType::Timestamp,
                _ => {
                    let (digits, scale) = (
                        options.digits.unwrap_or_default(),
                        options.scale.unwrap_or_default(),
                    );
                    if digits == 0 || scale > digits {
                        return wrong(format!("decimal({digits},{scale}) isn't possible"));
                    }
                    ColumnType::Decimal { digits, scale }
                }
            };
            convertible(call, &ty)?;
            return Ok((ty, any_empty || options.empty_on_error));
        }
        ListContains => {
            let ColumnType::List(item) = first() else {
                unreachable!("checked against the signature");
            };
            let item_expr = Expr {
                kind: Kind::Column(usize::MAX),
                ty: item.ty.clone(),
                nullable: false,
            };
            let Some(ty) = common(&item_expr, &call.arguments[1]) else {
                return wrong(format!(
                    "{} has items of type {}, and {} isn't",
                    call.describe(0),
                    item.ty,
                    call.describe(1)
                ));
            };
            let value = &mut call.arguments[1];
            if let (Kind::Value(Value::Float(_)), ColumnType::Float32) = (&value.kind, &item.ty) {
                // It takes the size of the items, as next to a column.
                value.ty = ColumnType::Float32;
            } else if matches!(ty, ColumnType::List(_) | ColumnType::Record(_)) {
                // They differ at most in what can be empty.
                replace(value, |expr| cast(expr, &ty));
                let list = ColumnType::List(Box::new(ty.with(item.nullable)));
                replace(&mut call.arguments[0], |expr| cast(expr, &list));
            }
            // Numbers of different sizes meet in the engine, which finds the exact value or none.
            return Ok((ColumnType::Bool, any_empty || item.nullable));
        }
        ListGet => {
            let ColumnType::List(item) = first() else {
                unreachable!("checked against the signature");
            };
            return Ok((item.ty, true));
        }
        Field => {
            let ColumnType::Record(fields) = first() else {
                unreachable!("checked against the signature");
            };
            let wanted = options.name.as_deref().unwrap_or_default();
            let Some((_, field)) = fields.iter().find(|(name, _)| name == wanted) else {
                let names: Vec<_> = fields.iter().map(|(name, _)| name.as_str()).collect();
                return wrong(format!(
                    "{} has no field \"{}\". It has {}",
                    call.describe(0),
                    shorten(wanted),
                    names.join(", ")
                ));
            };
            return Ok((field.ty.clone(), any_empty || field.nullable));
        }
        CountRows | Count | CountDistinct => {
            if call.function == CountDistinct && count == 0 {
                return wrong("\"count_distinct\" needs a column");
            }
            return Ok((ColumnType::Int64, false));
        }
        Sum | Avg | Percentile => {
            let ty = match (first(), call.function) {
                (ColumnType::Decimal { scale, .. }, Sum) => ColumnType::Decimal {
                    digits: MAX_DECIMAL_DIGITS,
                    scale,
                },
                (ColumnType::Decimal { digits, scale }, _) => decimal(
                    (i32::from(digits) + 4).min(38),
                    (i32::from(scale) + 4).min(38),
                ),
                (ty, Sum) if ty.is_integer() => ColumnType::Int64,
                _ => ColumnType::Float64,
            };
            return Ok((ty, total_empty));
        }
        Min | Max | MinBy | MaxBy => return Ok((first(), total_empty)),
        // One row has no deviation, so these can always be empty.
        Stddev | Variance | Correlation => return Ok((ColumnType::Float64, true)),
        Any | All => return Ok((ColumnType::Bool, total_empty)),
        ToList => {
            // Empty values are left out, as in PySpark.
            return Ok((ColumnType::List(Box::new(first().with(false))), false));
        }
        RowNumber | Rank | DenseRank => return Ok((ColumnType::Int64, false)),
        Buckets => {
            if options.number.is_none_or(|number| number < 1) {
                return wrong("\"buckets\" makes 1 bucket or more");
            }
            return Ok((ColumnType::Int64, false));
        }
        Previous | Next => {
            if options.number.is_some_and(|number| number < 0) {
                return wrong(format!(
                    "\"{}\" counts rows from 0, and not below",
                    call.name()
                ));
            }
            let ty = first();
            if count == 1 {
                return Ok((ty, true));
            }
            if common(&call.arguments[0], &call.arguments[1])
                .is_none_or(|common| !same_shape(&common, &ty) && !both_decimal(&common, &ty))
            {
                return wrong(format!(
                    "\"{}\" gives {} where there is no such row, and it isn't {ty} as {}",
                    call.name(),
                    call.describe(1),
                    call.describe(0)
                ));
            }
            let ty = call.unify(0..2, false)?;
            return Ok((ty, any_empty));
        }
        First | Last => first(),
    };
    Ok((ty, any_empty))
}

fn both_decimal(a: &ColumnType, b: &ColumnType) -> bool {
    matches!(
        (a, b),
        (ColumnType::Decimal { .. }, ColumnType::Decimal { .. })
    )
}

fn refuse_nested(call: &Call<'_>) -> Result<()> {
    if matches!(
        call.arguments[0].ty,
        ColumnType::List(_) | ColumnType::Record(_)
    ) {
        return wrong(format!(
            "\"{}\" can't convert {}",
            call.name(),
            call.describe(0)
        ));
    }
    Ok(())
}

/// The conversions PySpark 4 has, without the ones that never give a value.
fn convertible(call: &Call<'_>, to: &ColumnType) -> Result<()> {
    use ColumnType::*;
    let from = &call.arguments[0].ty;
    let possible = match to {
        Date | Timestamp => true, // the signature says from what
        _ => match from {
            Date | Bytes => false,
            // Seconds since 1970.
            Timestamp => *to != Bool,
            _ => true,
        },
    };
    if possible {
        Ok(())
    } else {
        wrong(format!(
            "\"{}\" can't convert {}",
            call.name(),
            call.describe(0)
        ))
    }
}

fn arithmetic(call: &mut Call<'_>) -> Result<ColumnType> {
    Ok(match call.unify(0..2, true)? {
        ColumnType::Decimal { .. } => decimal_result(call),
        other => other,
    })
}

/// PySpark's digits for `round`, which can carry into one digit more before the point.
fn rounded(digits: u8, scale: u8, keep: i64) -> ColumnType {
    let whole = i32::from(digits - scale) + 1;
    let most = i32::from(MAX_DECIMAL_DIGITS);
    if keep < 0 {
        // The zeros it puts before the point need their digits too.
        let zeros = 1 + i32::try_from(keep.unsigned_abs()).map_or(most, |zeros| zeros.min(most));
        return decimal(whole.max(zeros).min(most), 0);
    }
    let scale = i32::try_from(keep).map_or(i32::from(scale), |keep| keep.min(scale.into()));
    decimal((whole + scale).min(most), scale)
}

/// PySpark's digits for `+ - * / %` on two decimals, with loss of scale allowed as it does by default.
fn decimal_result(call: &Call<'_>) -> ColumnType {
    let of = |index: usize| match call.arguments[index].ty {
        ColumnType::Decimal { digits, scale } => (i32::from(digits), i32::from(scale)),
        _ => unreachable!("both were made decimals"),
    };
    let ((p1, s1), (p2, s2)) = (of(0), of(1));
    match call.function {
        Function::Mul => adjusted(p1 + p2 + 1, s1 + s2),
        Function::Div => {
            let scale = (s1 + p2 + 1).max(6);
            adjusted(p1 - s1 + s2 + scale, scale)
        }
        Function::Mod => {
            let scale = s1.max(s2);
            adjusted((p1 - s1).min(p2 - s2) + scale, scale)
        }
        _ => {
            let scale = s1.max(s2);
            adjusted((p1 - s1).max(p2 - s2) + scale + 1, scale)
        }
    }
}
