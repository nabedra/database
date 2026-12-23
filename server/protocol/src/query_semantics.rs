//! How values compare. Both engines use the same order and treat both zeros as equal.
use crate::protocol::Scalar;
use std::cmp::Ordering;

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
