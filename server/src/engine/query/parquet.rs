//! Filtered counts over fully validated partition batches.
use crate::{
    protocol::{
        ColumnType, ComparisonOp, Key, LogicalPredicate, Predicate, Query, Scalar, TableDescriptor,
    },
    snapshot,
    storage::{KeyRange, PartitionFile},
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
};
use bytes::Bytes;

/// Return source rows, source payload bytes and matches for a validated query
/// and a bounded download whose length has been checked. The caller uses the
/// row decoder on failure to preserve its error classification and precedence.
pub(in crate::engine) fn try_count(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    query: &Query,
) -> Option<(usize, usize, u64)> {
    let (reader, expected_rows, payload) =
        snapshot::partition_batches(table, bytes, file.row_count).ok()?;
    if payload as u64 != file.payload_bytes {
        return None;
    }
    let key_type = table.schema[&table.key];
    if expected_rows != 0 {
        file.range.validate(key_type).ok()?;
    }
    let key_index = table.schema.keys().position(|name| name == &table.key)?;
    let mut previous = None;
    let mut source_rows = 0;
    let mut matched_rows = 0;
    // Validate every Arrow column, including fields the predicate never reads.
    for batch in reader {
        let batch = batch.ok()?;
        let rows = batch.num_rows();
        if rows == 0 {
            continue;
        }
        source_rows += rows;
        if source_rows > expected_rows
            || batch.columns().iter().any(|array| array.null_count() != 0)
        {
            return None;
        }
        let keys = batch.column(key_index);
        if !ordered_keys(keys, previous.as_ref(), key_type, &file.range) {
            return None;
        }
        previous = Some(keys.clone());
        matched_rows += match &query.filter {
            Some(p) => (0..rows).filter(|&i| matches(p, &batch, i)).count(),
            None => rows,
        };
    }
    (source_rows == expected_rows).then_some((source_rows, payload, matched_rows as u64))
}

fn array<T: 'static>(array: &ArrayRef) -> &T {
    array
        .as_any()
        .downcast_ref::<T>()
        .expect("validated Arrow schema")
}

fn ordered_keys(
    keys: &ArrayRef,
    previous: Option<&ArrayRef>,
    ty: ColumnType,
    range: &KeyRange,
) -> bool {
    match ty {
        ColumnType::Int64 => {
            let bound = |key: &Key| match key {
                Key::Int64(value) => *value,
                _ => unreachable!("validated range"),
            };
            ordered(
                array::<Int64Array>(keys).values().iter().copied(),
                previous.map(|a| array::<Int64Array>(a).value(a.len() - 1)),
                range.lower.as_ref().map(bound),
                range.upper.as_ref().map(bound),
            )
        }
        ColumnType::Utf8 => {
            fn bound(key: &Key) -> &str {
                match key {
                    Key::Utf8(value) => value,
                    _ => unreachable!("validated range"),
                }
            }
            let keys = array::<StringArray>(keys);
            ordered(
                (0..keys.len()).map(|i| keys.value(i)),
                previous.map(|a| array::<StringArray>(a).value(a.len() - 1)),
                range.lower.as_ref().map(bound),
                range.upper.as_ref().map(bound),
            )
        }
        _ => unreachable!("validated key type"),
    }
}

fn ordered<T: Ord>(
    mut keys: impl Iterator<Item = T>,
    previous: Option<T>,
    lower: Option<T>,
    upper: Option<T>,
) -> bool {
    // Strict order establishes uniqueness and makes the endpoints sufficient
    // for the inclusive lower and exclusive upper bounds.
    let mut last = keys.next().expect("nonempty batch");
    if previous.is_some_and(|key| key >= last) || lower.is_some_and(|key| key > last) {
        return false;
    }
    for key in keys {
        if key <= last {
            return false;
        }
        last = key;
    }
    upper.is_none_or(|key| key > last)
}

fn matches(predicate: &Predicate, batch: &RecordBatch, i: usize) -> bool {
    match predicate {
        Predicate::Comparison(p) => {
            let index = batch
                .schema_ref()
                .fields()
                .binary_search_by(|field| field.name().cmp(&p.column))
                .expect("validated query and sorted snapshot schema");
            let column = batch.column(index);
            let order = match &p.value {
                Scalar::Utf8(value) => array::<StringArray>(column).value(i).cmp(value.as_str()),
                Scalar::Int64(value) => array::<Int64Array>(column).value(i).cmp(value),
                Scalar::Float64(value) => array::<Float64Array>(column)
                    .value(i)
                    .partial_cmp(value)
                    .expect("finite floats"),
                Scalar::Bool(value) => array::<BooleanArray>(column).value(i).cmp(value),
            };
            match p.op {
                ComparisonOp::Eq => order.is_eq(),
                ComparisonOp::Ne => !order.is_eq(),
                ComparisonOp::Lt => order.is_lt(),
                ComparisonOp::Le => order.is_le(),
                ComparisonOp::Gt => order.is_gt(),
                ComparisonOp::Ge => order.is_ge(),
            }
        }
        Predicate::Logical(LogicalPredicate::And { args }) => {
            args.iter().all(|arg| matches(arg, batch, i))
        }
        Predicate::Logical(LogicalPredicate::Or { args }) => {
            args.iter().any(|arg| matches(arg, batch, i))
        }
        Predicate::Logical(LogicalPredicate::Not { arg }) => !matches(arg, batch, i),
    }
}

#[cfg(test)]
mod tests;
