//! What a typed expression refers to, how it moves from one step to another, and its form in the engine.
use crate::columns::data_type;
use crate::protocol::ColumnType;
use nabedra_columnar::functions::{Expr as Engine, Literal};
use nabedra_columnar::operators::Function as Total;
use nabedra_protocol::{
    check::{Column, Expr, Kind},
    functions::{Function, Section},
    plan::{Options, Unit, Value},
};
use std::collections::BTreeSet;

pub(super) fn column(index: usize, of: &Column) -> Expr {
    Expr {
        kind: Kind::Column(index),
        ty: of.ty.clone(),
        nullable: of.nullable,
    }
}

pub(super) fn all_columns(columns: &[Column]) -> Vec<Expr> {
    columns
        .iter()
        .enumerate()
        .map(|(index, of)| column(index, of))
        .collect()
}

/// The expressions directly inside one.
fn inside(expr: &Expr) -> Vec<&Expr> {
    match &expr.kind {
        Kind::Column(_) | Kind::Value(_) => Vec::new(),
        Kind::Cast(value) | Kind::TrueIfFails(value) => vec![value],
        Kind::Call { arguments, .. } => arguments.iter().collect(),
        Kind::Over {
            total, per, order, ..
        } => std::iter::once(total.as_ref())
            .chain(per)
            .chain(order.iter().map(|order| &order.by))
            .collect(),
    }
}

/// The columns an expression reads.
pub(super) fn reads(expr: &Expr) -> BTreeSet<usize> {
    fn walk(expr: &Expr, found: &mut BTreeSet<usize>) {
        if let Kind::Column(index) = expr.kind {
            found.insert(index);
        }
        inside(expr).into_iter().for_each(|part| walk(part, found));
    }
    let mut found = BTreeSet::new();
    walk(expr, &mut found);
    found
}

pub(super) fn reads_all<'a>(exprs: impl IntoIterator<Item = &'a Expr>) -> BTreeSet<usize> {
    exprs.into_iter().flat_map(reads).collect()
}

/// How many functions there are, which is what it costs to calculate twice.
pub(super) fn weight(expr: &Expr) -> usize {
    usize::from(matches!(expr.kind, Kind::Call { .. } | Kind::Cast(_)))
        + inside(expr).into_iter().map(weight).sum::<usize>()
}

/// The same expression with every column replaced.
pub(super) fn replace(expr: &Expr, with: &impl Fn(usize) -> Expr) -> Expr {
    change(expr, &|part| match part.kind {
        Kind::Column(index) => Some(with(index)),
        _ => None,
    })
}

/// The same expression, with the parts for which `with` gives something else.
pub(super) fn change(expr: &Expr, with: &impl Fn(&Expr) -> Option<Expr>) -> Expr {
    if let Some(new) = with(expr) {
        return new;
    }
    let kind = match &expr.kind {
        Kind::Cast(value) => Kind::Cast(Box::new(change(value, with))),
        Kind::TrueIfFails(value) => Kind::TrueIfFails(Box::new(change(value, with))),
        Kind::Call {
            function,
            arguments,
            options,
        } => Kind::Call {
            function: *function,
            arguments: arguments.iter().map(|part| change(part, with)).collect(),
            options: options.clone(),
        },
        other => other.clone(),
    };
    Expr {
        kind,
        ty: expr.ty.clone(),
        nullable: expr.nullable,
    }
}

pub(super) fn moved(expr: &Expr, to: impl Fn(usize) -> usize) -> Expr {
    change(expr, &|part| match part.kind {
        Kind::Column(index) => Some(Expr {
            kind: Kind::Column(to(index)),
            ..part.clone()
        }),
        _ => None,
    })
}

pub(super) fn cast(expr: Expr, ty: &ColumnType) -> Expr {
    if expr.ty == *ty {
        return expr;
    }
    Expr {
        nullable: expr.nullable,
        ty: ty.clone(),
        kind: Kind::Cast(Box::new(expr)),
    }
}

pub(super) fn call(function: Function, arguments: Vec<Expr>, ty: ColumnType) -> Expr {
    Expr {
        nullable: arguments.iter().any(|part| part.nullable),
        kind: Kind::Call {
            function,
            arguments,
            options: Options::default(),
        },
        ty,
    }
}

/// The conditions that must all be true for this one to be true.
pub(super) fn every(expr: &Expr, found: &mut Vec<Expr>) {
    match &expr.kind {
        Kind::Call {
            function: Function::And,
            arguments,
            ..
        } => arguments.iter().for_each(|part| every(part, found)),
        _ => found.push(expr.clone()),
    }
}

pub(super) fn both(all: Vec<Expr>) -> Option<Expr> {
    all.into_iter()
        .reduce(|a, b| call(Function::And, vec![a, b], ColumnType::Bool))
}

/// Conditions that a row must meet, as one that is calculated in their order. A row for which one is false
/// or empty isn't asked the next ones, so it can't fail in them. `and` asks on after an empty one.
pub(super) fn in_turn(all: &[Expr]) -> Option<Expr> {
    all.iter().rev().cloned().reduce(|next, first| Expr {
        nullable: true,
        ..call(Function::When, vec![first, next], ColumnType::Bool)
    })
}

/// Whether some row can make this fail. Such a condition stays where it was written, because earlier
/// steps can take that row away. Only [`early`] of it goes further.
pub(super) fn can_fail(expr: &Expr) -> bool {
    use Function as F;
    let own = match &expr.kind {
        Kind::Column(_) | Kind::Value(_) | Kind::TrueIfFails(_) => return false,
        Kind::Call { .. } if reads(expr).is_empty() => return fails(expr),
        Kind::Call {
            function,
            arguments,
            options,
        } => match function {
            // A float has room for every result, if only as infinity.
            F::Add | F::Sub | F::Mul | F::Neg | F::Abs | F::Round if expr.ty.is_float() => false,
            F::Sqrt
            | F::Pow
            | F::Exp
            | F::Ln
            | F::Log10
            | F::Log2
            | F::Sin
            | F::Cos
            | F::Tan
            | F::Atan2 => false,
            F::Floor | F::Ceil | F::Sign if arguments[0].ty.is_integer() => false,
            F::ToFloat if arguments[0].ty.is_number() => false,
            F::ToInt if arguments[0].ty.is_integer() => false,
            F::ToText => false,
            // Their result can be longer than a text can be.
            F::Repeat | F::PadStart | F::PadEnd => true,
            F::ToInt | F::ToFloat | F::ToDecimal | F::ToBool | F::ToDate | F::ToTimestamp => {
                !options.empty_on_error
            }
            F::ListLength | F::ListContains | F::ListGet | F::Field => false,
            F::Year
            | F::Quarter
            | F::Month
            | F::Week
            | F::Day
            | F::Weekday
            | F::DayOfYear
            | F::Hour
            | F::Minute
            | F::Second
            | F::Trunc
            | F::TruncTime
            | F::LastDay => false,
            _ => !matches!(
                function.section(),
                Section::Compare | Section::Logic | Section::EmptyValues | Section::Text
            ),
        },
        Kind::Over { .. } => true,
        _ => false,
    };
    own || inside(expr).into_iter().any(can_fail)
}

/// Whether a calculation without columns is an error.
fn fails(expr: &Expr) -> bool {
    alone(expr).is_none()
}

/// What a calculation without columns gives, in one row, or nothing when it is an error.
fn alone(expr: &Expr) -> Option<arrow_array::ArrayRef> {
    let nothing = std::sync::Arc::new(arrow_schema::Schema::empty());
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(1));
    let row = arrow_array::RecordBatch::try_new_with_options(nothing.clone(), Vec::new(), &options);
    let bound = engine(expr).bind(&nothing).ok()?;
    bound.evaluate(&row.ok()?).ok()
}

/// Whether a condition is not true in a row where every column that it reads is empty.
pub(super) fn needs_a_value(condition: &Expr) -> bool {
    let empty = change(condition, &|part| {
        matches!(part.kind, Kind::Column(_)).then(|| Expr {
            kind: Kind::Value(Value::Null(part.ty.clone())),
            nullable: true,
            ..part.clone()
        })
    });
    alone(&empty).is_some_and(|value| {
        let value = value.as_any().downcast_ref::<arrow_array::BooleanArray>();
        value.is_some_and(|value| value.iter().next() != Some(Some(true)))
    })
}

/// What a condition that can fail asks of rows before the step that it waits for: it is true where the
/// condition fails, so it takes away only rows that the condition takes away too, and no row's error is
/// told before that step had its chance to take the row away. The condition itself stays.
pub(super) fn early(condition: &Expr) -> Expr {
    Expr {
        kind: Kind::TrueIfFails(Box::new(condition.clone())),
        ..condition.clone()
    }
}

/// The engine's form. Options go after the arguments, in the place each function reads them.
pub(super) fn engine(expr: &Expr) -> Engine {
    match &expr.kind {
        Kind::Column(index) => Engine::Column(*index),
        // The engine's numbers have 64 bits until they are told another size.
        Kind::Value(value @ (Value::Int(_) | Value::Float(_)))
            if !matches!(expr.ty, ColumnType::Int64 | ColumnType::Float64) =>
        {
            Engine::Cast {
                value: Box::new(Engine::Literal(literal(value))),
                to: data_type(&expr.ty),
            }
        }
        Kind::Value(value) => Engine::Literal(literal(value)),
        Kind::Cast(value) => Engine::Cast {
            value: Box::new(engine(value)),
            to: data_type(&expr.ty),
        },
        Kind::TrueIfFails(value) => Engine::TrueIfFails(Box::new(engine(value))),
        Kind::Call {
            function,
            arguments,
            options,
        } => {
            let mut args: Vec<Engine> = arguments.iter().map(engine).collect();
            let mut given: Vec<Option<Literal>> = placed(*function, options);
            while given.last().is_some_and(Option::is_none) {
                given.pop();
            }
            args.extend(given.into_iter().map(|option| {
                Engine::Literal(option.unwrap_or(Literal::Null(arrow_schema::DataType::Null)))
            }));
            Engine::Call {
                function: function.name().into(),
                args,
            }
        }
        // A window calculated it before. Binding says that there is no such function.
        Kind::Over { .. } => Engine::Call {
            function: "over".into(),
            args: Vec::new(),
        },
    }
}

fn placed(function: Function, options: &Options) -> Vec<Option<Literal>> {
    use Function as F;
    let text = |value: &Option<String>| value.clone().map(Literal::Text);
    let whole = |value: Option<i64>| value.map(Literal::Int);
    let errors = options.empty_on_error.then(|| Literal::Text("null".into()));
    match function {
        F::Round => vec![whole(options.number)],
        F::Extract => vec![text(&options.pattern), whole(options.number)],
        F::Matches | F::Format => vec![text(&options.pattern)],
        F::ReplaceMatches => vec![text(&options.pattern), text(&options.replacement)],
        F::Trunc | F::TruncTime => vec![options.unit.map(|unit| Literal::Text(name(unit).into()))],
        F::InZone => vec![text(&options.zone)],
        F::Field => vec![text(&options.name)],
        F::ToInt | F::ToFloat | F::ToBool => vec![errors],
        F::ToDecimal => vec![
            whole(options.digits.map(i64::from)),
            whole(options.scale.map(i64::from)),
            errors,
        ],
        F::ToDate | F::ToTimestamp => vec![text(&options.pattern), errors],
        _ => Vec::new(),
    }
}

fn name(unit: Unit) -> &'static str {
    match unit {
        Unit::Year => "year",
        Unit::Quarter => "quarter",
        Unit::Month => "month",
        Unit::Week => "week",
        Unit::Day => "day",
        Unit::Hour => "hour",
        Unit::Minute => "minute",
        Unit::Second => "second",
    }
}

fn literal(value: &Value) -> Literal {
    match value {
        Value::Text(value) => Literal::Text(value.clone()),
        Value::Int(value) => Literal::Int(*value),
        Value::Float(value) => Literal::Float(*value),
        Value::Decimal {
            value,
            digits,
            scale,
        } => Literal::Decimal {
            value: *value,
            digits: *digits,
            scale: *scale as i8,
        },
        Value::Bool(value) => Literal::Bool(*value),
        Value::Date(value) => Literal::Date(*value),
        Value::Timestamp(value) => Literal::Timestamp(*value),
        Value::Bytes(value) => Literal::Bytes(value.clone()),
        Value::Null(ty) => Literal::Null(data_type(ty)),
    }
}

/// A total over columns that were calculated before it. `place` says where each argument is.
pub(super) fn total(expr: &Expr, mut place: impl FnMut(&Expr) -> usize) -> Total {
    use Function as F;
    let Kind::Call {
        function,
        arguments,
        options,
    } = &expr.kind
    else {
        unreachable!("the checker finds totals by their function");
    };
    let mut at = |index: usize| place(&arguments[index]);
    match function {
        F::CountRows => Total::CountRows,
        F::Count => Total::Count(at(0)),
        F::CountDistinct => Total::CountDistinct {
            columns: arguments.iter().map(place).collect(),
            error: options.error,
        },
        F::Sum => Total::Sum(at(0)),
        F::Avg => Total::Avg(at(0)),
        F::Min => Total::Min(at(0)),
        F::Max => Total::Max(at(0)),
        F::Percentile => Total::Percentile {
            // The engine keeps the type of a decimal, and the result has more digits.
            column: match &arguments[0].ty {
                ColumnType::Decimal { .. } => place(&cast(arguments[0].clone(), &expr.ty)),
                _ => at(0),
            },
            at: options.at.unwrap_or(0.5),
            error: options.error,
        },
        F::Stddev => Total::Stddev(at(0)),
        F::Variance => Total::Variance(at(0)),
        F::Correlation => Total::Correlation(at(0), at(1)),
        F::Any => Total::Any(at(0)),
        F::All => Total::All(at(0)),
        F::MinBy => Total::MinBy {
            value: at(0),
            by: at(1),
        },
        F::MaxBy => Total::MaxBy {
            value: at(0),
            by: at(1),
        },
        F::ToList => Total::ToList(at(0)),
        other => unreachable!("{} is no total", other.name()),
    }
}

/// How a message or an explanation calls an expression: with the names of the user's columns.
pub(super) fn describe(expr: &Expr, columns: &[Column]) -> String {
    match &expr.kind {
        Kind::Column(index) => columns
            .get(*index)
            .map_or_else(|| "?".into(), |column| column.name.clone()),
        Kind::Value(value) => written(value),
        Kind::Cast(value) | Kind::TrueIfFails(value) => describe(value, columns),
        Kind::Call {
            function,
            arguments,
            ..
        } => {
            let parts: Vec<_> = arguments
                .iter()
                .map(|part| describe(part, columns))
                .collect();
            let sign = match function {
                Function::Eq => "=",
                Function::Ne => "!=",
                Function::Lt => "<",
                Function::Le => "<=",
                Function::Gt => ">",
                Function::Ge => ">=",
                Function::And => "and",
                Function::Or => "or",
                Function::Add => "+",
                Function::Sub => "-",
                Function::Mul => "*",
                Function::Div => "/",
                name => return format!("{}({})", name.name(), parts.join(", ")),
            };
            match parts.as_slice() {
                [a, b] if matches!(function, Function::Or) => format!("({a} {sign} {b})"),
                [a, b] => format!("{a} {sign} {b}"),
                _ => format!("{}({})", function.name(), parts.join(", ")),
            }
        }
        Kind::Over { total, .. } => format!("{} over other rows", describe(total, columns)),
    }
}

fn written(value: &Value) -> String {
    use crate::protocol::Scalar;
    match value {
        Value::Text(value) => {
            let short: String = value.chars().take(40).collect();
            format!("'{short}'")
        }
        Value::Int(value) => value.to_string(),
        Value::Float(value) => value.to_string(),
        Value::Decimal { value, scale, .. } => {
            let sign = if *value < 0 { "-" } else { "" };
            let one = 10u128.pow(u32::from(*scale));
            let whole = value.unsigned_abs();
            match scale {
                0 => format!("{sign}{whole}"),
                scale => format!(
                    "{sign}{}.{:0width$}",
                    whole / one,
                    whole % one,
                    width = usize::from(*scale)
                ),
            }
        }
        Value::Bool(value) => value.to_string(),
        Value::Null(_) => "null".into(),
        Value::Date(_) | Value::Timestamp(_) | Value::Bytes(_) => {
            let ty = match value {
                Value::Date(_) => ColumnType::Date,
                Value::Timestamp(_) => ColumnType::Timestamp,
                _ => ColumnType::Bytes,
            };
            let array = nabedra_columnar::functions::Expr::Literal(literal(value))
                .bind(&arrow_schema::Schema::empty())
                .and_then(|bound| {
                    bound.evaluate(&arrow_array::RecordBatch::try_new_with_options(
                        std::sync::Arc::new(arrow_schema::Schema::empty()),
                        Vec::new(),
                        &arrow_array::RecordBatchOptions::new().with_row_count(Some(1)),
                    )?)
                });
            match array
                .ok()
                .and_then(|array| crate::columns::scalar(&array, &ty, 0))
            {
                Some(Scalar::Utf8(text)) => text,
                _ => "a value".into(),
            }
        }
    }
}
