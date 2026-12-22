//! Point lookups and queries over fully validated partition batches.
use crate::{
    engine::{
        aggregate::{self, Groups},
        partition_cache::{PartitionBorrow, PartitionBuilder},
    },
    protocol::{
        ColumnType, ComparisonOp, Key, KeyType, LogicalPredicate, NullPredicate, Predicate,
        ProtocolError, Query, Row, Scalar, TableDescriptor,
    },
    query_semantics::compare_floats,
    snapshot,
    storage::{KeyRange, PartitionFile},
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
};
use bytes::Bytes;
use std::{
    borrow::Borrow,
    cmp::Ordering,
    collections::{BTreeSet, BinaryHeap},
    sync::Arc,
};

/// Visit every batch of a bounded download whose length has been checked.
/// On validation failure, callers use the row decoder to preserve error
/// classification and precedence.
fn scan(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    builder: &mut Option<PartitionBuilder>,
    mut visit: impl FnMut(RecordBatch),
) -> Option<(usize, usize)> {
    let (reader, expected_rows, payload) =
        snapshot::partition_batches(table, bytes, file.row_count).ok()?;
    if payload as u64 != file.payload_bytes {
        return None;
    }
    let key = Column::new(table, &table.key);
    if expected_rows != 0 {
        file.range.validate(table.key_type()).ok()?;
    }
    let mut previous = None;
    let mut source_rows = 0;
    for batch in reader {
        let batch = batch.ok()?;
        let rows = batch.num_rows();
        if rows == 0 {
            continue;
        }
        source_rows += rows;
        // Check all columns, even if the operation has found everything it needs.
        if source_rows > expected_rows {
            return None;
        }
        let keys = batch.column(key.index);
        if !ordered_keys(keys, previous.as_ref(), table.key_type(), &file.range) {
            return None;
        }
        previous = Some(keys.clone());
        if let Some(copy) = builder
            && copy.push(&batch).is_none()
        {
            *builder = None;
        }
        visit(batch);
    }
    (source_rows == expected_rows).then_some((source_rows, payload))
}

#[cfg(test)]
fn try_count(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    query: &Query,
) -> Option<(usize, usize, u64)> {
    let mut matched_rows = 0;
    let (source_rows, payload) = scan(table, file, bytes, &mut None, |batch| {
        matched_rows += match &query.filter {
            Some(p) => (0..batch.num_rows())
                .filter(|&i| matches(p, &batch, i))
                .count(),
            None => batch.num_rows(),
        };
    })?;
    Some((source_rows, payload, matched_rows as u64))
}

fn predicate_columns<'a>(predicate: &'a Predicate, names: &mut BTreeSet<&'a str>) {
    match predicate {
        Predicate::Comparison(p) => {
            names.insert(&p.column);
        }
        Predicate::Null(p) => {
            names.insert(p.column());
        }
        Predicate::Logical(LogicalPredicate::And { args } | LogicalPredicate::Or { args }) => {
            for arg in args {
                predicate_columns(arg, names);
            }
        }
        Predicate::Logical(LogicalPredicate::Not { arg }) => predicate_columns(arg, names),
    }
}

pub(in crate::engine) fn count_projected(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    query: &Query,
) -> Result<(usize, usize, u64), ProtocolError> {
    let mut names = BTreeSet::new();
    if let Some(filter) = &query.filter {
        predicate_columns(filter, &mut names);
    }
    let columns = table
        .schema
        .keys()
        .enumerate()
        .filter_map(|(index, name)| names.contains(name.as_str()).then_some(index));
    let mut count = 0u64;
    let (source, payload) =
        snapshot::scan_partition_batches(table, bytes, file, columns, |batch| {
            count += matching_indices(query, batch).count() as u64;
            Ok(())
        })?;
    Ok((source, payload, count))
}

pub(in crate::engine) fn collect_projected(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    query: &Query,
    output_limit: u64,
) -> Result<(usize, usize, Vec<Row>), ProtocolError> {
    let retained = super::retained_collect_table(table, query);
    let mut names: BTreeSet<&str> = retained.schema.keys().map(String::as_str).collect();
    if let Some(filter) = &query.filter {
        predicate_columns(filter, &mut names);
    }
    let mut kept = Vec::new();
    let mut columns = Vec::new();
    for (index, entry) in table
        .schema
        .iter()
        .enumerate()
        .filter(|(_, (name, _))| names.contains(name.as_str()))
    {
        if retained.schema.contains_key(entry.0) {
            kept.push((columns.len(), entry));
        }
        columns.push(index);
    }
    let limit = super::collect_candidate_limit(query);
    let key_ascending = query
        .order_by
        .as_ref()
        .is_none_or(|order| order.column == table.key && !order.desc);
    let mut candidates: BinaryHeap<(super::OrderedRow<'_>, usize)> = BinaryHeap::new();
    let mut payload_bytes = 0usize;
    let (source, payload) =
        snapshot::scan_partition_batches(table, bytes, file, columns, |batch| {
            let take = if key_ascending || limit == 0 {
                limit - candidates.len()
            } else {
                batch.num_rows()
            };
            for index in matching_indices(query, batch).take(take) {
                let candidate = BatchRow { batch, index };
                let payload = candidate.payload(kept.iter().copied());
                crate::scheduling::with_task_limit(output_limit, || {
                    snapshot::check_memory_shape(
                        &retained,
                        candidates.len() + 1,
                        payload_bytes + payload,
                        0,
                    )
                })?;
                let row = super::OrderedRow {
                    row: candidate.materialize(kept.iter().copied())?,
                    table,
                    query,
                };
                if candidates.len() < limit {
                    candidates.push((row, payload));
                    payload_bytes += payload;
                } else if let Some(mut worst) = candidates.peek_mut()
                    && row < worst.0
                {
                    payload_bytes = payload_bytes + payload - worst.1;
                    *worst = (row, payload);
                }
            }
            Ok(())
        })?;
    let candidates = candidates
        .into_sorted_vec()
        .into_iter()
        .map(|(row, _)| row.row)
        .collect();
    Ok((source, payload, candidates))
}

fn matching_indices<'a>(
    query: &'a Query,
    batch: &'a RecordBatch,
) -> impl Iterator<Item = usize> + 'a {
    (0..batch.num_rows()).filter(|&i| query.filter.as_ref().is_none_or(|p| matches(p, batch, i)))
}

pub(in crate::engine) fn try_get(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    key: &Key,
    builder: &mut Option<PartitionBuilder>,
) -> Option<(usize, usize, Option<Row>)> {
    let key_column = Column::new(table, &table.key);
    let mut found = None;
    let (source_rows, payload) = scan(table, file, bytes, builder, |batch| {
        if found.is_some() {
            return;
        }
        let keys = batch.column(key_column.index);
        let index = match key {
            Key::Int64(key) => array::<Int64Array>(keys).values().binary_search(key).ok(),
            Key::Utf8(key) => {
                let keys = array::<StringArray>(keys);
                let key = key.as_str();
                if (keys.value(0)..=keys.value(keys.len() - 1)).contains(&key) {
                    (0..keys.len()).find(|&i| keys.value(i) == key)
                } else {
                    None
                }
            }
        };
        if let Some(index) = index {
            found = Some(BatchRow { batch, index });
        }
    })?;
    let row = found
        .map(|row| row.materialize(table.schema.iter().enumerate()))
        .transpose()
        .ok()?;
    Some((source_rows, payload, row))
}

pub(in crate::engine) fn cached_get(
    table: &TableDescriptor,
    cached: &PartitionBorrow,
    key: &Key,
) -> Result<Option<Row>, ProtocolError> {
    cached
        .find(key)
        .map(|(batch, index)| {
            BatchRow { batch, index }.materialize(table.schema.iter().enumerate())
        })
        .transpose()
}

pub(in crate::engine) fn try_collect(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    query: &Query,
    builder: &mut Option<PartitionBuilder>,
    output_limit: u64,
) -> Option<(usize, usize, Vec<Row>)> {
    let mut collector = Collector::new(table, query);
    let (source_rows, payload) = scan(table, file, bytes, builder, |batch| {
        collector.visit(|| Arc::new(batch));
    })?;
    let rows = crate::scheduling::with_task_limit(output_limit, || collector.finish(table)).ok()?;
    Some((source_rows, payload, rows))
}

pub(in crate::engine) fn cached_collect(
    table: &TableDescriptor,
    cached: &PartitionBorrow,
    query: &Query,
) -> Result<Vec<Row>, ProtocolError> {
    let mut collector = Collector::new(table, query);
    for batch in cached.batches() {
        collector.visit(|| batch);
    }
    collector.finish(table)
}

pub(in crate::engine) fn fold_partition(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    query: &Query,
    memory_limit: u64,
    builder: &mut Option<PartitionBuilder>,
) -> Result<(usize, usize, Groups), ProtocolError> {
    if builder.is_some() {
        let mut groups = Groups::default();
        let mut group_result = Ok(());
        if let Some((source, payload)) = scan(table, file, bytes.clone(), builder, |batch| {
            if group_result.is_ok() {
                group_result = aggregate::fold_arrow_into(
                    &mut groups,
                    table,
                    query,
                    matching_indices(query, &batch).map(|row| (&batch, row)),
                    memory_limit,
                );
            }
        }) {
            group_result?;
            return Ok((source, payload, groups));
        }
        *builder = None;
    }
    let mut names: BTreeSet<&str> = query
        .group_by
        .iter()
        .flatten()
        .map(String::as_str)
        .chain(
            query
                .aggregates
                .iter()
                .flatten()
                .filter_map(|spec| spec.column.as_deref()),
        )
        .collect();
    if let Some(filter) = &query.filter {
        predicate_columns(filter, &mut names);
    }
    let columns = table
        .schema
        .keys()
        .enumerate()
        .filter_map(|(index, name)| names.contains(name.as_str()).then_some(index));
    let mut groups = Groups::default();
    let (source, payload) =
        snapshot::scan_partition_batches(table, bytes, file, columns, |batch| {
            aggregate::fold_arrow_into(
                &mut groups,
                table,
                query,
                matching_indices(query, batch).map(|row| (batch, row)),
                memory_limit,
            )
        })?;
    Ok((source, payload, groups))
}

pub(in crate::engine) fn cached_matches<'a>(
    cached: &'a PartitionBorrow,
    query: &'a Query,
) -> impl Iterator<Item = (&'a RecordBatch, usize)> {
    cached.batches().iter().flat_map(move |batch| {
        (0..batch.num_rows())
            .filter(move |&i| query.filter.as_ref().is_none_or(|p| matches(p, batch, i)))
            .map(move |i| (batch, i))
    })
}

struct Collector<'a, B> {
    query: &'a Query,
    key: Column,
    order: Column,
    desc: bool,
    limit: usize,
    candidates: Vec<BatchRow<B>>,
}

impl<'a, B: Borrow<RecordBatch> + Clone> Collector<'a, B> {
    fn new(table: &TableDescriptor, query: &'a Query) -> Self {
        let key = Column::new(table, &table.key);
        let (order, desc) = query.order_by.as_ref().map_or((key, false), |order| {
            (Column::new(table, &order.column), order.desc)
        });
        Self {
            query,
            key,
            order,
            desc,
            limit: super::collect_candidate_limit(query),
            candidates: Vec::new(),
        }
    }

    fn visit(&mut self, batch: impl FnOnce() -> B) {
        let limit = self.limit;
        let key_order = self.order == self.key;
        let candidates = &mut self.candidates;
        if limit == 0 || (key_order && !self.desc && candidates.len() == limit) {
            return;
        }
        let batch = batch();
        let indices = 0..batch.borrow().num_rows();
        let matched = |&i: &usize| {
            self.query
                .filter
                .as_ref()
                .is_none_or(|p| matches(p, batch.borrow(), i))
        };
        let candidate = |index| BatchRow {
            batch: batch.clone(),
            index,
        };
        if !key_order {
            candidates.extend(indices.filter(matched).map(candidate));
        } else if self.desc {
            candidates.extend(indices.rev().filter(matched).take(limit).map(candidate));
        } else {
            candidates.extend(
                indices
                    .filter(matched)
                    .take(limit - candidates.len())
                    .map(candidate),
            );
        }
        // Keep only Arrow row references during selection. Prune in chunks
        // so a large limit does not require partitioning at every batch.
        if candidates.len() > 2 * limit {
            candidates.select_nth_unstable_by(limit, row_order(self.key, self.order, self.desc));
            candidates.truncate(limit);
        }
    }

    fn finish(mut self, table: &TableDescriptor) -> Result<Vec<Row>, ProtocolError> {
        let compare = row_order(self.key, self.order, self.desc);
        if self.candidates.len() > self.limit {
            self.candidates.select_nth_unstable_by(self.limit, &compare);
            self.candidates.truncate(self.limit);
        }
        if self.order != self.key || self.desc {
            self.candidates.sort_unstable_by(compare);
        }
        let retained = super::retained_collect_table(table, self.query);
        let columns: Vec<_> = table
            .schema
            .iter()
            .enumerate()
            .filter(|(_, (name, _))| retained.schema.contains_key(*name))
            .collect();
        let payload = self
            .candidates
            .iter()
            .map(|row| row.payload(columns.iter().copied()))
            .sum();
        snapshot::check_memory_shape(&retained, self.candidates.len(), payload, 0)?;
        self.candidates
            .iter()
            .map(|row| row.materialize(columns.iter().copied()))
            .collect()
    }
}

fn row_order<B: Borrow<RecordBatch>>(
    key: Column,
    order: Column,
    desc: bool,
) -> impl Fn(&BatchRow<B>, &BatchRow<B>) -> Ordering {
    move |a, b| {
        let cmp = order.compare(a, b);
        (if desc { cmp.reverse() } else { cmp }).then_with(|| key.compare(a, b))
    }
}

pub(in crate::engine) struct BatchRow<B> {
    pub batch: B,
    pub index: usize,
}

impl<B: Borrow<RecordBatch>> BatchRow<B> {
    pub(in crate::engine) fn payload<'a>(
        &self,
        columns: impl Iterator<Item = (usize, (&'a String, &'a ColumnType))>,
    ) -> usize {
        8 + columns
            .map(|(i, (name, ty))| {
                let column = self.batch.borrow().column(i);
                let value = if column.is_null(self.index) {
                    0
                } else {
                    match ty {
                        ColumnType::Utf8 => array::<StringArray>(column).value(self.index).len(),
                        ColumnType::Bool => 1,
                        ColumnType::Int64 | ColumnType::Float64 => 8,
                        _ => crate::columns::value_bytes(column, self.index, self.index + 1),
                    }
                };
                8 + name.len() + value
            })
            .sum::<usize>()
    }

    pub(in crate::engine) fn materialize<'a>(
        &self,
        columns: impl Iterator<Item = (usize, (&'a String, &'a ColumnType))>,
    ) -> Result<Row, ProtocolError> {
        columns
            .map(|(i, (name, ty))| {
                let value = snapshot::scalar(self.batch.borrow().column(i), ty, self.index)?;
                Ok((name.clone(), value))
            })
            .collect()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Column {
    index: usize,
    order: Order,
}

/// How to compare a column. A query has been checked to sort only by one of these.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Order {
    Text,
    Integer,
    Float,
    Boolean,
}

impl Column {
    fn new(table: &TableDescriptor, name: &str) -> Self {
        let (index, (_, ty)) = table
            .schema
            .iter()
            .enumerate()
            .find(|(_, (column, _))| column.as_str() == name)
            .expect("validated query and schema");
        let order = match ty {
            ColumnType::Utf8 => Order::Text,
            ColumnType::Int64 => Order::Integer,
            ColumnType::Float64 => Order::Float,
            ColumnType::Bool => Order::Boolean,
            _ => unreachable!("validated query and schema"),
        };
        Self { index, order }
    }

    fn compare<B: Borrow<RecordBatch>>(self, a: &BatchRow<B>, b: &BatchRow<B>) -> Ordering {
        let lhs = a.batch.borrow().column(self.index);
        let rhs = b.batch.borrow().column(self.index);
        match (lhs.is_null(a.index), rhs.is_null(b.index)) {
            (true, true) => return Ordering::Equal,
            (true, false) => return Ordering::Greater,
            (false, true) => return Ordering::Less,
            (false, false) => {}
        }
        match self.order {
            Order::Text => array::<StringArray>(lhs)
                .value(a.index)
                .cmp(array::<StringArray>(rhs).value(b.index)),
            Order::Integer => array::<Int64Array>(lhs)
                .value(a.index)
                .cmp(&array::<Int64Array>(rhs).value(b.index)),
            Order::Float => compare_floats(
                array::<Float64Array>(lhs).value(a.index),
                array::<Float64Array>(rhs).value(b.index),
            ),
            Order::Boolean => array::<BooleanArray>(lhs)
                .value(a.index)
                .cmp(&array::<BooleanArray>(rhs).value(b.index)),
        }
    }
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
    ty: KeyType,
    range: &KeyRange,
) -> bool {
    match ty {
        KeyType::Int64 => {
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
        KeyType::Utf8 => {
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
    evaluate(predicate, batch, i) == Some(true)
}

fn evaluate(predicate: &Predicate, batch: &RecordBatch, i: usize) -> Option<bool> {
    let column = |name: &str| {
        batch
            .column_by_name(name)
            .expect("validated predicate column")
    };
    match predicate {
        Predicate::Comparison(p) => {
            let column = column(&p.column);
            if column.is_null(i) {
                return None;
            }
            let order = match &p.value {
                Scalar::Utf8(value) => array::<StringArray>(column).value(i).cmp(value.as_str()),
                Scalar::Int64(value) => array::<Int64Array>(column).value(i).cmp(value),
                Scalar::Float64(value) => {
                    compare_floats(array::<Float64Array>(column).value(i), *value)
                }
                Scalar::Bool(value) => array::<BooleanArray>(column).value(i).cmp(value),
                Scalar::Null => return None,
                Scalar::Nested(_) => unreachable!("validated predicate value"),
            };
            Some(match p.op {
                ComparisonOp::Eq => order.is_eq(),
                ComparisonOp::Ne => !order.is_eq(),
                ComparisonOp::Lt => order.is_lt(),
                ComparisonOp::Le => !order.is_gt(),
                ComparisonOp::Gt => order.is_gt(),
                ComparisonOp::Ge => !order.is_lt(),
            })
        }
        Predicate::Null(p) => {
            let is_null = column(p.column()).is_null(i);
            Some(match p {
                NullPredicate::IsNull { .. } => is_null,
                NullPredicate::IsNotNull { .. } => !is_null,
            })
        }
        Predicate::Logical(LogicalPredicate::And { args }) => evaluate_logic(args, batch, i, false),
        Predicate::Logical(LogicalPredicate::Or { args }) => evaluate_logic(args, batch, i, true),
        Predicate::Logical(LogicalPredicate::Not { arg }) => evaluate(arg, batch, i).map(|v| !v),
    }
}

fn evaluate_logic(
    args: &[Predicate],
    batch: &RecordBatch,
    i: usize,
    decisive: bool,
) -> Option<bool> {
    let mut result = Some(!decisive);
    for arg in args {
        match evaluate(arg, batch, i) {
            Some(value) if value == decisive => return Some(decisive),
            None => result = None,
            _ => {}
        }
    }
    result
}

#[cfg(test)]
#[path = "parquet/tests.rs"]
mod olap_oracles;
