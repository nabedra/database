//! Which files can't have a row that meets the conditions, by the smallest and largest value of their
//! columns.
use super::{
    expression::{both, call, column, engine, reads},
    tree::schema,
};
use crate::{
    protocol::{ColumnType, Key},
    storage::KeyRange,
};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_buffer::BooleanBuffer;
use nabedra_columnar::functions::Bound;
use nabedra_protocol::{
    check::{Column, Expr, Kind},
    functions::Function,
};
use std::sync::Arc;

/// A condition on the smallest and the largest values of some columns.
pub(super) struct Skip {
    /// The columns it looks at. Their bounds are at `2 * i` and `2 * i + 1`.
    pub columns: Vec<usize>,
    condition: Bound,
    schema: arrow_schema::SchemaRef,
}

impl Skip {
    /// Nothing when the conditions don't compare a column that `known` has bounds for with values.
    pub fn new(all: &[Expr], columns: &[Column], known: impl Fn(usize) -> bool) -> Option<Self> {
        let mut used = Vec::new();
        let possible: Vec<_> = all
            .iter()
            .filter_map(|one| possible(one, &known, &mut used))
            .collect();
        let condition = both(possible)?;
        let bounds: Vec<Column> = used
            .iter()
            .flat_map(|at| [&columns[*at]; 2])
            .map(|column| Column {
                nullable: true,
                ..column.clone()
            })
            .collect();
        let schema = schema(&bounds);
        Some(Self {
            columns: used,
            condition: engine(&condition).bind(&schema).ok()?,
            schema,
        })
    }

    /// For each file or row group, whether it can have such a row.
    pub fn keep(&self, bounds: Vec<(ArrayRef, ArrayRef)>) -> Option<BooleanBuffer> {
        let arrays = bounds.into_iter().flat_map(|(low, high)| [low, high]);
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), arrays.collect()).ok()?;
        self.condition.matches(&batch).ok()
    }
}

/// The ranges of the key as arrays, one value for each file.
pub(super) fn ranges(ty: &ColumnType, ranges: &[&KeyRange]) -> (ArrayRef, ArrayRef) {
    let array = |bound: &dyn Fn(&KeyRange) -> Option<Key>| -> ArrayRef {
        match ty {
            ColumnType::Utf8 => {
                Arc::new(StringArray::from_iter(ranges.iter().map(
                    |range| match bound(range) {
                        Some(Key::Utf8(key)) => Some(key),
                        _ => None,
                    },
                )))
            }
            _ => Arc::new(Int64Array::from_iter(ranges.iter().map(
                |range| match bound(range) {
                    Some(Key::Int64(key)) => Some(key),
                    _ => None,
                },
            ))),
        }
    };
    (
        array(&|range| range.lower.clone()),
        array(&|range| range.upper.clone()),
    )
}

/// What the bounds have to meet for some row to meet `one`. Bounds that aren't known always do.
fn possible(one: &Expr, known: &impl Fn(usize) -> bool, used: &mut Vec<usize>) -> Option<Expr> {
    use Function as F;
    let Kind::Call {
        function,
        arguments,
        ..
    } = &one.kind
    else {
        return None;
    };
    let either = |a, b| call(F::Or, vec![a, b], ColumnType::Bool);
    match function {
        F::And => {
            let parts: Vec<_> = arguments
                .iter()
                .filter_map(|part| possible(part, known, used))
                .collect();
            return both(parts);
        }
        F::Or => {
            let parts: Option<Vec<_>> = arguments
                .iter()
                .map(|part| possible(part, known, used))
                .collect();
            return parts?.into_iter().reduce(either);
        }
        _ => {}
    }
    let constant = |expr: &Expr| reads(expr).is_empty();
    // A float can be NaN, which is larger than every bound.
    let ordered = |expr: &Expr| {
        let mut inner = expr;
        while let Kind::Cast(value) = &inner.kind {
            inner = value;
        }
        let whole = |ty: &ColumnType| {
            !matches!(
                ty,
                ColumnType::Float32
                    | ColumnType::Float64
                    | ColumnType::Bytes
                    | ColumnType::Bool
                    | ColumnType::List(_)
                    | ColumnType::Record(_)
            )
        };
        match inner.kind {
            Kind::Column(at) if whole(&inner.ty) && whole(&expr.ty) && known(at) => Some(at),
            _ => None,
        }
    };
    let (function, value, others): (_, _, Vec<&Expr>) = match arguments.as_slice() {
        [a, b] if constant(b) => (*function, a, vec![b]),
        [a, b] if constant(a) => {
            let turned = match function {
                F::Eq => F::Eq,
                F::Lt => F::Gt,
                F::Le => F::Ge,
                F::Gt => F::Lt,
                F::Ge => F::Le,
                _ => return None,
            };
            (turned, b, vec![a])
        }
        [a, rest @ ..] if rest.iter().all(constant) => (*function, a, rest.iter().collect()),
        _ => return None,
    };
    let at = ordered(value)?;
    if !matches!(
        function,
        F::Eq | F::Lt | F::Le | F::Gt | F::Ge | F::Between | F::IsIn
    ) {
        return None;
    }
    let place = used
        .iter()
        .position(|known| *known == at)
        .unwrap_or_else(|| {
            used.push(at);
            used.len() - 1
        });
    let bound = |high: bool| super::expression::moved(value, |_| 2 * place + usize::from(high));
    let compare =
        |function, a: Expr, b: &Expr| call(function, vec![a, b.clone()], ColumnType::Bool);
    let unknown = |high: bool, met: Expr| {
        let mut own = &value.kind;
        let mut ty = &value.ty;
        while let Kind::Cast(inner) = own {
            (own, ty) = (&inner.kind, &inner.ty);
        }
        let bare = column(
            2 * place + usize::from(high),
            &Column {
                name: String::new(),
                ty: ty.clone(),
                nullable: true,
            },
        );
        either(call(F::IsNull, vec![bare], ColumnType::Bool), met)
    };
    let from = |least: &Expr, strict: bool| {
        let function = if strict { F::Gt } else { F::Ge };
        unknown(true, compare(function, bound(true), least))
    };
    let to = |most: &Expr, strict: bool| {
        let function = if strict { F::Lt } else { F::Le };
        unknown(false, compare(function, bound(false), most))
    };
    match function {
        F::Lt | F::Le => Some(to(others[0], function == F::Lt)),
        F::Gt | F::Ge => Some(from(others[0], function == F::Gt)),
        F::Eq => both(vec![from(others[0], false), to(others[0], false)]),
        F::Between => both(vec![from(others[0], false), to(others[1], false)]),
        F::IsIn => others
            .iter()
            .filter_map(|value| both(vec![from(value, false), to(value, false)]))
            .reduce(either),
        _ => None,
    }
}
