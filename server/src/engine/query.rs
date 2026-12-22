//! Pure synchronous evaluation shared by worker execution and query tests.
//!
//! Each entry point validates the descriptor and query. The snapshot loader must
//! supply schema-valid rows with finite floats and unique primary keys. `collect` bounds the serialized row array and `explain` bounds its
//! serialized string. HTTP must also bound its
//! final envelope, whose request ID and wrapper consume additional bytes.
pub(super) mod parquet;

use crate::protocol::{
    ErrorCode, ExactCount, MAX_BODY_BYTES, MAX_RESULT_ROWS, Outcome, ProtocolError, Query,
    QueryLimit, Row, Scalar, TableDescriptor,
};
pub(crate) use crate::query_semantics::{compare_rows, matches_filter};
use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::BinaryHeap,
    io::{self, Write},
};

/// Filter, order, limit, then project. Oversized results fail without truncation.
#[allow(dead_code)] // Retained pure evaluator API, exercised by query integration tests.
pub fn collect(
    table: &TableDescriptor,
    query: &Query,
    rows: &[Row],
) -> Result<Vec<Row>, ProtocolError> {
    validate(table, query)?;
    crate::snapshot::check_rows_memory(table, rows, 0)?;
    let matched: Vec<&Row> = rows
        .iter()
        .filter(|row| matches_filter(query, row))
        .collect();
    finish_collect(table, query, matched)
}

/// Keep one extra candidate to detect the public result row limit after merging.
pub(crate) fn collect_candidate_limit(query: &Query) -> usize {
    limited_len(MAX_RESULT_ROWS + 1, query.limit_u64())
}

/// Columns needed to combine partition results and project the final rows.
pub(crate) fn retained_collect_table<'a>(
    table: &'a TableDescriptor,
    query: &Query,
) -> Cow<'a, TableDescriptor> {
    let Some(select) = &query.select else {
        return Cow::Borrowed(table);
    };
    let schema: crate::protocol::Schema = select
        .iter()
        .chain(std::iter::once(&table.key))
        .chain(query.order_by.iter().map(|order| &order.column))
        .map(|column| (column.clone(), table.schema[column].clone()))
        .collect();
    Cow::Owned(TableDescriptor {
        id: table.id,
        name: table.name.clone(),
        nullable_columns: table
            .nullable_columns
            .iter()
            .filter(|column| schema.contains_key(*column))
            .cloned()
            .collect(),
        column_ids: table
            .column_ids
            .iter()
            .filter(|(column, _)| schema.contains_key(*column))
            .map(|(column, id)| (column.clone(), *id))
            .collect(),
        schema,
        key: table.key.clone(),
        format: table.format,
    })
}

struct OrderedRow<'a> {
    row: Row,
    table: &'a TableDescriptor,
    query: &'a Query,
}

impl Ord for OrderedRow<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_rows(self.table, self.query, &self.row, &other.row)
    }
}

impl PartialOrd for OrderedRow<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for OrderedRow<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for OrderedRow<'_> {}

/// Filter complete rows before dropping columns and retaining the partition's top rows.
pub(super) fn local_collect(table: &TableDescriptor, query: &Query, rows: Vec<Row>) -> Vec<Row> {
    let limit = collect_candidate_limit(query);
    if limit == 0 {
        return Vec::new();
    }
    let retained = retained_collect_table(table, query);
    let retain = |mut row: Row| {
        if let Cow::Owned(table) = &retained {
            row.retain(|column, _| table.schema.contains_key(column));
        }
        row
    };
    let count = rows.len();
    let matched = rows.into_iter().filter(|row| matches_filter(query, row));
    if count <= limit {
        let mut result: Vec<Row> = matched.map(retain).collect();
        result.sort_unstable_by(|a, b| compare_rows(table, query, a, b));
        return result;
    }
    let mut heap: BinaryHeap<OrderedRow<'_>> = BinaryHeap::new();
    for row in matched {
        if heap.len() < limit {
            heap.push(OrderedRow {
                row: retain(row),
                table,
                query,
            });
        } else if let Some(mut worst) = heap.peek_mut()
            && compare_rows(table, query, &row, &worst.row).is_lt()
        {
            worst.row = retain(row);
        }
    }
    heap.into_sorted_vec()
        .into_iter()
        .map(|entry| entry.row)
        .collect()
}

pub(super) fn local_count(query: &Query, rows: &[Row]) -> u64 {
    rows.iter().filter(|row| matches_filter(query, row)).count() as u64
}

/// Keep only the best global candidates after each completed shard. Both
/// inputs must have been charged before merging.
pub(crate) fn merge_collect_candidates(
    table: &TableDescriptor,
    query: &Query,
    rows: &mut Vec<Row>,
    incoming: Vec<Row>,
) -> Result<(), ProtocolError> {
    rows.try_reserve(incoming.len())
        .map_err(|_| error(ErrorCode::LimitExceeded, "reduction allocation limit"))?;
    rows.extend(incoming);
    let limit = collect_candidate_limit(query);
    if rows.len() > limit {
        rows.select_nth_unstable_by(limit, |a, b| compare_rows(table, query, a, b));
        rows.truncate(limit);
    }
    Ok(())
}

/// Apply global order, one limit, projection, and result budgets.
pub(crate) fn reduce_collect(
    table: &TableDescriptor,
    query: &Query,
    rows: &[Row],
) -> Result<Vec<Row>, ProtocolError> {
    let retained = retained_collect_table(table, query);
    crate::snapshot::check_rows_memory(&retained, rows, 0)?;
    finish_collect(table, query, rows.iter().collect())
}

fn finish_collect(
    table: &TableDescriptor,
    query: &Query,
    mut matched: Vec<&Row>,
) -> Result<Vec<Row>, ProtocolError> {
    let result_len = limited_len(matched.len(), query.limit_u64());
    if result_len > MAX_RESULT_ROWS {
        return Err(error(ErrorCode::LimitExceeded, "result exceeds 10000 rows"));
    }
    if result_len == 0 {
        return Ok(Vec::new());
    }
    let compare = |a: &&Row, b: &&Row| compare_rows(table, query, a, b);
    if result_len < matched.len() {
        matched.select_nth_unstable_by(result_len, compare);
        matched.truncate(result_len);
    }
    matched.sort_unstable_by(compare);
    let result: Vec<Row> = matched
        .into_iter()
        .map(|row| match &query.select {
            Some(columns) => columns
                .iter()
                .map(|c| (c.clone(), row.get(c).unwrap_or(&Scalar::Null).clone()))
                .collect(),
            None => {
                let mut row = row.clone();
                for name in &table.nullable_columns {
                    row.entry(name.clone()).or_insert(Scalar::Null);
                }
                row
            }
        })
        .collect();
    // Count escaped JSON bytes through a bounded writer, without allocating a
    // second result-sized byte buffer. Serialization stops at the first excess.
    check_body_budget(&result)?;
    Ok(result)
}

/// Count matches including the limit, without sorting or projecting rows.
/// The collect row/array limits do not apply to this scalar result.
#[allow(dead_code)] // Retained pure evaluator API, exercised by query integration tests.
pub fn count(table: &TableDescriptor, query: &Query, rows: &[Row]) -> Result<u64, ProtocolError> {
    validate(table, query)?;
    crate::snapshot::check_rows_memory(table, rows, 0)?;
    let cap = query.limit_u64().unwrap_or(u64::MAX);
    let mut count = 0;
    for row in rows {
        if count == cap {
            break;
        }
        if matches_filter(query, row) {
            count += 1;
        }
    }
    Ok(count)
}

/// Describe execution using metadata only. This API cannot scan row data.
pub fn explain(table: &TableDescriptor, query: &Query) -> Result<String, ProtocolError> {
    validate(table, query)?;
    let filter = match &query.filter {
        Some(predicate) => serde_json::to_string(predicate)
            .map_err(|_| error(ErrorCode::InternalError, "filter serialization failed"))?,
        None => "none".into(),
    };
    if let Some(aggregates) = &query.aggregates {
        use crate::protocol::AggregateFn;
        let groups = query.group_by.as_deref().unwrap_or_default().join(", ");
        let grouping = if groups.is_empty() { "global" } else { &groups };
        let specs = aggregates
            .iter()
            .map(|spec| {
                let function = match spec.function {
                    AggregateFn::Count => "count",
                    AggregateFn::Sum => "sum",
                    AggregateFn::Avg => "avg",
                    AggregateFn::Min => "min",
                    AggregateFn::Max => "max",
                };
                format!(
                    "{}={function}({})",
                    spec.name,
                    spec.column.as_deref().unwrap_or("")
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let sort = match &query.order_by {
            Some(order) => {
                let direction = if order.desc { "DESC" } else { "ASC" };
                format!("{} {direction}; tie-breaker {grouping} ASC", order.column)
            }
            None => format!("{grouping} ASC"),
        };
        let limit = query
            .limit
            .as_ref()
            .map_or_else(|| "none".into(), |n| n.to_string());
        let explanation = format!(
            "scan {} ({})\nfilter {filter}\naggregate group by {grouping}: {specs}\nsort {sort}\nlimit {limit}",
            table.name, table.id,
        );
        check_body_budget(&explanation)?;
        return Ok(explanation);
    }
    let sort = match &query.order_by {
        Some(order) => format!(
            "{} {}; tie-breaker {} ASC",
            order.column,
            if order.desc { "DESC" } else { "ASC" },
            table.key
        ),
        None => format!("{} ASC (primary key)", table.key),
    };
    let explanation = format!(
        "scan {} ({})\nfilter {}\nsort {}\nlimit {}\nprojection {}",
        table.name,
        table.id,
        filter,
        sort,
        query
            .limit
            .as_ref()
            .map_or_else(|| "none".into(), |n| n.to_string()),
        query
            .select
            .as_ref()
            .map_or_else(|| "all".into(), |cols| cols.join(", "))
    );
    check_body_budget(&explanation)?;
    Ok(explanation)
}

fn validate(table: &TableDescriptor, query: &Query) -> Result<(), ProtocolError> {
    table.validate()?;
    query.validate(&table.schema)
}

pub(crate) fn limit_count(count: ExactCount, limit: Option<&QueryLimit>) -> ExactCount {
    match limit {
        Some(limit) => limit.cap_count(count),
        None => count,
    }
}

pub(super) fn limited_len(len: usize, limit: Option<u64>) -> usize {
    limit
        .and_then(|n| usize::try_from(n).ok())
        .map_or(len, |n| len.min(n))
}

fn error(code: ErrorCode, message: &str) -> ProtocolError {
    ProtocolError::new(code, message, Outcome::NotApplied)
}

pub(super) fn check_body_budget(value: &impl serde::Serialize) -> Result<(), ProtocolError> {
    body_size(value).map(|_| ())
}

pub(super) fn body_size(value: &impl serde::Serialize) -> Result<usize, ProtocolError> {
    let mut budget = BodyBudget {
        remaining: MAX_BODY_BYTES,
    };
    serde_json::to_writer(&mut budget, value).map_err(|e| {
        if e.is_io() {
            error(ErrorCode::LimitExceeded, "serialized result exceeds 8 MiB")
        } else {
            error(ErrorCode::InternalError, "result serialization failed")
        }
    })?;
    Ok(MAX_BODY_BYTES - budget.remaining)
}

struct BodyBudget {
    remaining: usize,
}
impl Write for BodyBudget {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(io::Error::other("result body budget exceeded"));
        }
        self.remaining -= bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
