//! Pure comparison and predicate semantics for schema-validated rows.
//! Both engines use the same ordering and float signed-zero behavior.
use crate::protocol::{
    ComparisonOp, LogicalPredicate, NullPredicate, Predicate, Query, Row, Scalar, TableDescriptor,
};
use std::cmp::Ordering;

pub fn compare_rows(table: &TableDescriptor, query: &Query, a: &Row, b: &Row) -> Ordering {
    let key_order = || compare(&a[&table.key], &b[&table.key]);
    match &query.order_by {
        Some(order) => {
            let cmp = compare(
                a.get(&order.column).unwrap_or(&Scalar::Null),
                b.get(&order.column).unwrap_or(&Scalar::Null),
            );
            (if order.desc { cmp.reverse() } else { cmp }).then_with(key_order)
        }
        None => key_order(),
    }
}

pub fn matches_filter(query: &Query, row: &Row) -> bool {
    query
        .filter
        .as_ref()
        .is_none_or(|p| evaluate_predicate(p, row) == Some(true))
}

/// Evaluate a validated predicate on a schema-valid row. None is SQL unknown.
pub fn evaluate_predicate(predicate: &Predicate, row: &Row) -> Option<bool> {
    match predicate {
        Predicate::Comparison(p) => {
            let value = row.get(&p.column).unwrap_or(&Scalar::Null);
            if matches!(value, Scalar::Null) || matches!(p.value, Scalar::Null) {
                return None;
            }
            let cmp = compare(value, &p.value);
            Some(match p.op {
                ComparisonOp::Eq => cmp == Ordering::Equal,
                ComparisonOp::Ne => cmp != Ordering::Equal,
                ComparisonOp::Gt => cmp == Ordering::Greater,
                ComparisonOp::Ge => cmp != Ordering::Less,
                ComparisonOp::Lt => cmp == Ordering::Less,
                ComparisonOp::Le => cmp != Ordering::Greater,
            })
        }
        Predicate::Null(test) => {
            let is_null = matches!(row.get(test.column()), None | Some(Scalar::Null));
            Some(match test {
                NullPredicate::IsNull { .. } => is_null,
                NullPredicate::IsNotNull { .. } => !is_null,
            })
        }
        Predicate::Logical(LogicalPredicate::And { args }) => evaluate_logic(args, row, false),
        Predicate::Logical(LogicalPredicate::Or { args }) => evaluate_logic(args, row, true),
        Predicate::Logical(LogicalPredicate::Not { arg }) => {
            evaluate_predicate(arg, row).map(|value| !value)
        }
    }
}

// FALSE settles an AND and TRUE settles an OR, even after an unknown term.
fn evaluate_logic(args: &[Predicate], row: &Row, decisive: bool) -> Option<bool> {
    let mut result = Some(!decisive);
    for arg in args {
        match evaluate_predicate(arg, row) {
            Some(value) if value == decisive => return Some(decisive),
            None => result = None,
            _ => {}
        }
    }
    result
}

/// Sort order places null after all present values in ascending order.
pub fn compare(a: &Scalar, b: &Scalar) -> Ordering {
    match (a, b) {
        (Scalar::Null, Scalar::Null) => Ordering::Equal,
        (Scalar::Null, _) => Ordering::Greater,
        (_, Scalar::Null) => Ordering::Less,
        (Scalar::Utf8(a), Scalar::Utf8(b)) => a.cmp(b),
        (Scalar::Int64(a), Scalar::Int64(b)) => a.cmp(b),
        (Scalar::Bool(a), Scalar::Bool(b)) => a.cmp(b),
        (Scalar::Float64(a), Scalar::Float64(b)) => compare_floats(*a, *b),
        _ => unreachable!("validated query and schema-valid rows have matching types"),
    }
}

/// Both zeros are equal, and NaN equals itself and comes after every number, as in PySpark.
pub fn compare_floats(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b)
        .unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
}
