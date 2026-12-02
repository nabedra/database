//! Partition-local aggregation and deterministic reduction in partition order.
use crate::protocol::{
    AggregateFn, ColumnType, ErrorCode, MAX_RESULT_ROWS, Outcome, ProtocolError, Query, Row,
    Scalar, TableDescriptor,
};
use crate::query_semantics::{compare, matches_filter};
use arrow_array::{Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use nabedra_protocol::ExactCount;
use serde::{Deserialize, Serialize, Serializer, ser::SerializeMap};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, btree_map::Entry},
    io::{Read, Write},
    mem::size_of,
    sync::Arc,
};

/// Aggregate rows can contain nulls and retain the requested field order.
#[derive(Debug)]
pub struct AggregateRow {
    columns: Arc<[String]>,
    values: Vec<Option<AggregateValue>>,
}

#[derive(Debug, Serialize)]
#[serde(untagged)]
enum AggregateValue {
    Scalar(Scalar),
    Count(ExactCount),
}

impl AggregateValue {
    fn compare(a: Option<&Self>, b: Option<&Self>) -> Ordering {
        match (a, b) {
            (Some(Self::Count(a)), Some(Self::Count(b))) => a.cmp(b),
            (a, b) => compare(Self::scalar(a), Self::scalar(b)),
        }
    }

    fn scalar(value: Option<&Self>) -> &Scalar {
        match value {
            Some(Self::Scalar(value)) => value,
            None => &Scalar::Null,
            Some(Self::Count(_)) => unreachable!("one type per result column"),
        }
    }
}

impl Serialize for AggregateRow {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.columns.len()))?;
        for (column, value) in self.columns.iter().zip(&self.values) {
            map.serialize_entry(column, value)?;
        }
        map.end()
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct GroupKey(Box<[GroupValue]>);

// The internal format tags scalars so a streaming decoder can decode values
// without buffering their raw JSON. Float bits retain the exact scan value.
#[derive(Debug, Serialize, Deserialize)]
struct GroupValue(#[serde(with = "WireScalar")] Scalar);

#[derive(Serialize, Deserialize)]
#[serde(remote = "Scalar", rename_all = "snake_case")]
enum WireScalar {
    Utf8(String),
    Int64(i64),
    Float64(#[serde(with = "float_bits")] f64),
    Bool(bool),
    Null,
}

mod float_bits {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S: Serializer>(value: &f64, s: S) -> Result<S::Ok, S::Error> {
        value.to_bits().serialize(s)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        u64::deserialize(d).map(f64::from_bits)
    }
}

impl Ord for GroupKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .iter()
            .zip(&other.0)
            .map(|(left, right)| compare(&left.0, &right.0))
            .find(|order| !order.is_eq())
            .unwrap_or_else(|| self.0.len().cmp(&other.0.len()))
    }
}

impl PartialOrd for GroupKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for GroupKey {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for GroupKey {}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Group {
    // The row count authenticates a worker shard partial and is local to that shard.
    rows: u64,
    partials: Box<[Partial]>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Partial {
    Count(ExactCount),
    Int { sum: i128, valid: u64 },
    // Store the bits so even an intermediate infinity survives the worker hop.
    Float { bits: u64, valid: u64 },
    Min(Option<GroupValue>),
    Max(Option<GroupValue>),
}

impl Partial {
    fn step(
        &mut self,
        value: Option<ScalarRef<'_>>,
        bytes: &mut u64,
        memory_limit: u64,
    ) -> Result<(), ProtocolError> {
        match (self, value) {
            (_, Some(ScalarRef::Null)) => {}
            (Self::Count(count), _) => *count += 1,
            (Self::Int { sum, valid }, Some(ScalarRef::Int64(value))) => {
                *valid = add_count(*valid, 1)?;
                *sum = sum
                    .checked_add(i128::from(value))
                    .ok_or_else(|| limit("sum exceeds int128"))?;
            }
            (Self::Float { bits, valid }, Some(ScalarRef::Float64(value))) => {
                *bits = (f64::from_bits(*bits) + value).to_bits();
                *valid = add_count(*valid, 1)?;
            }
            (Self::Min(current), Some(value)) => {
                update_extreme(current, value, Ordering::Less, bytes, memory_limit)?
            }
            (Self::Max(current), Some(value)) => {
                update_extreme(current, value, Ordering::Greater, bytes, memory_limit)?
            }
            _ => return Err(invalid_partial()),
        }
        Ok(())
    }

    fn merge(&mut self, other: Self) -> Result<(), ProtocolError> {
        match (self, other) {
            (Self::Count(count), Self::Count(other)) => *count += &other,
            (
                Self::Int { sum, valid },
                Self::Int {
                    sum: other,
                    valid: count,
                },
            ) => {
                *valid = add_count(*valid, count)?;
                *sum = sum
                    .checked_add(other)
                    .ok_or_else(|| limit("sum exceeds int128"))?;
            }
            (
                Self::Float { bits, valid },
                Self::Float {
                    bits: other,
                    valid: count,
                },
            ) => {
                *valid = add_count(*valid, count)?;
                if count != 0 {
                    *bits = (f64::from_bits(*bits) + f64::from_bits(other)).to_bits();
                }
            }
            (Self::Min(current), Self::Min(Some(value))) => {
                if current
                    .as_ref()
                    .is_none_or(|old| compare(&value.0, &old.0).is_lt())
                {
                    *current = Some(value);
                }
            }
            (Self::Max(current), Self::Max(Some(value))) => {
                if current
                    .as_ref()
                    .is_none_or(|old| compare(&value.0, &old.0).is_gt())
                {
                    *current = Some(value);
                }
            }
            (Self::Min(_), Self::Min(None)) | (Self::Max(_), Self::Max(None)) => {}
            _ => return Err(invalid_partial()),
        }
        Ok(())
    }

    fn finish(self, function: AggregateFn) -> Result<Option<AggregateValue>, ProtocolError> {
        let value = match (self, function) {
            (Self::Count(count), AggregateFn::Count) => {
                return Ok(Some(AggregateValue::Count(count)));
            }
            (
                Self::Int { valid: 0, .. } | Self::Float { valid: 0, .. },
                AggregateFn::Sum | AggregateFn::Avg,
            ) => None,
            (Self::Int { sum, .. }, AggregateFn::Sum) => Some(Scalar::Int64(
                i64::try_from(sum).map_err(|_| limit("sum exceeds int64"))?,
            )),
            (Self::Float { bits, .. }, AggregateFn::Sum) => Some(finite(f64::from_bits(bits))?),
            (Self::Int { sum, valid }, AggregateFn::Avg) => {
                Some(Scalar::Float64(integer_average(sum, valid)))
            }
            (Self::Float { bits, valid }, AggregateFn::Avg) => {
                Some(finite(f64::from_bits(bits) / valid as f64)?)
            }
            (Self::Min(value), AggregateFn::Min) | (Self::Max(value), AggregateFn::Max) => {
                value.map(|value| value.0)
            }
            _ => return Err(invalid_partial()),
        };
        Ok(value.map(AggregateValue::Scalar))
    }

    fn heap_bytes(&self) -> u64 {
        match self {
            Self::Count(value) => value.heap_bytes(),
            Self::Min(Some(value)) | Self::Max(Some(value)) => scalar_heap_bytes(&value.0),
            _ => 0,
        }
    }
}

#[derive(Clone, Copy)]
enum ScalarRef<'a> {
    Utf8(&'a str),
    Int64(i64),
    Float64(f64),
    Bool(bool),
    Null,
}

impl<'a> ScalarRef<'a> {
    fn from_scalar(value: &'a Scalar) -> Self {
        match value {
            Scalar::Utf8(value) => Self::Utf8(value),
            Scalar::Int64(value) => Self::Int64(*value),
            Scalar::Float64(value) => Self::Float64(*value),
            Scalar::Bool(value) => Self::Bool(*value),
            Scalar::Null => Self::Null,
        }
    }

    fn from_arrow(batch: &'a RecordBatch, column: &str, row: usize) -> Self {
        let array = batch
            .column_by_name(column)
            .expect("validated aggregate column");
        if array.is_null(row) {
            return Self::Null;
        }
        let array = array.as_any();
        if let Some(array) = array.downcast_ref::<StringArray>() {
            Self::Utf8(array.value(row))
        } else if let Some(array) = array.downcast_ref::<Int64Array>() {
            Self::Int64(array.value(row))
        } else if let Some(array) = array.downcast_ref::<Float64Array>() {
            Self::Float64(array.value(row))
        } else {
            Self::Bool(
                array
                    .downcast_ref::<BooleanArray>()
                    .expect("validated Arrow type")
                    .value(row),
            )
        }
    }

    fn to_scalar(self) -> Scalar {
        match self {
            Self::Utf8(value) => Scalar::Utf8(value.to_owned()),
            Self::Int64(value) => Scalar::Int64(value),
            Self::Float64(value) => Scalar::Float64(value),
            Self::Bool(value) => Scalar::Bool(value),
            Self::Null => Scalar::Null,
        }
    }

    fn compare(self, other: &Scalar) -> Ordering {
        match (self, other) {
            (Self::Utf8(value), Scalar::Utf8(other)) => value.cmp(other),
            (value, other) => compare(&value.to_scalar(), other),
        }
    }

    fn heap_bytes(self) -> u64 {
        match self {
            Self::Utf8(value) => value.len() as u64,
            _ => 0,
        }
    }
}

fn update_extreme(
    current: &mut Option<GroupValue>,
    value: ScalarRef<'_>,
    direction: Ordering,
    bytes: &mut u64,
    memory_limit: u64,
) -> Result<(), ProtocolError> {
    if current
        .as_ref()
        .is_none_or(|old| value.compare(&old.0) == direction)
    {
        let new_bytes = value.heap_bytes();
        check_memory(*bytes + new_bytes, memory_limit)?;
        let old_bytes = current.as_ref().map_or(0, |old| scalar_heap_bytes(&old.0));
        *current = Some(GroupValue(value.to_scalar()));
        *bytes = *bytes + new_bytes - old_bytes;
    }
    Ok(())
}

fn integer_average(sum: i128, rows: u64) -> f64 {
    if sum == 0 {
        return 0.0;
    }
    // Round the exact rational once. Casting the sum to f64 before division
    // can lose precision. The i64 input and u64 count bound all shifts.
    let numerator = sum.unsigned_abs();
    let denominator = u128::from(rows);
    let mut exponent = denominator.leading_zeros() as i32 - numerator.leading_zeros() as i32;
    let below_power = if exponent >= 0 {
        numerator < (denominator << exponent)
    } else {
        (numerator << -exponent) < denominator
    };
    if below_power {
        exponent -= 1;
    }
    let shift = 52 - exponent;
    let (numerator, denominator) = if shift >= 0 {
        (numerator << shift, denominator)
    } else {
        (numerator, denominator << -shift)
    };
    let quotient = numerator / denominator;
    let twice_remainder = 2 * (numerator % denominator);
    let rounded = quotient
        + u128::from(
            twice_remainder > denominator || (twice_remainder == denominator && quotient % 2 != 0),
        );
    let magnitude = rounded as f64 * 2.0_f64.powi(-shift);
    if sum < 0 { -magnitude } else { magnitude }
}

fn finite(value: f64) -> Result<Scalar, ProtocolError> {
    if !value.is_finite() {
        return Err(limit("aggregate exceeds finite float64"));
    }
    Ok(Scalar::Float64(value))
}

// Allow for BTreeMap nodes, including partially occupied nodes and allocator overhead.
const GROUP_NODE_BYTES: u64 = 256;

fn scalar_heap_bytes(value: &Scalar) -> u64 {
    match value {
        Scalar::Utf8(text) => text.len() as u64,
        _ => 0,
    }
}

pub(crate) fn group_fixed_bytes(query: &Query) -> u64 {
    GROUP_NODE_BYTES
        + (query.group_by.as_ref().map_or(0, Vec::len) * size_of::<GroupValue>()) as u64
        + (query.aggregates.as_ref().map_or(0, Vec::len) * size_of::<Partial>()) as u64
}

/// Upper bound for a partition fold, including one distinct group per input
/// row and separate retained strings when an aggregate repeats a column.
pub(crate) fn fold_memory(
    table: &TableDescriptor,
    query: &Query,
    count: u64,
    payload: u64,
    input: u64,
) -> Option<u64> {
    let mut string_copies = BTreeMap::new();
    for column in query.group_by.iter().flatten().chain(
        query
            .aggregates
            .iter()
            .flatten()
            .filter_map(|spec| spec.column.as_ref()),
    ) {
        if table.schema[column] == ColumnType::Utf8 {
            *string_copies.entry(column).or_insert(0u64) += 1;
        }
    }
    let copies = string_copies.into_values().max().unwrap_or_default();
    let groups = if query.group_by.is_some() {
        count
    } else {
        count.min(1)
    };
    input.checked_add(
        group_fixed_bytes(query)
            .checked_mul(groups)?
            .checked_add(payload.checked_mul(copies)?)?,
    )
}

fn group_bytes(key: &GroupKey, group: &Group, fixed: u64) -> u64 {
    fixed
        + key
            .0
            .iter()
            .map(|value| scalar_heap_bytes(&value.0))
            .sum::<u64>()
        + partials_heap_bytes(group)
}

#[derive(Debug, Default)]
pub(crate) struct Groups {
    entries: BTreeMap<GroupKey, Group>,
    bytes: u64,
}

impl Groups {
    pub(crate) fn memory_bytes(&self) -> u64 {
        self.bytes
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// One sorted group per line. JSON newlines within values are escaped.
    pub(crate) fn encode(&self, mut writer: impl Write) -> serde_json::Result<()> {
        for entry in &self.entries {
            serde_json::to_writer(&mut writer, &entry)?;
            writer.write_all(b"\n").map_err(serde_json::Error::io)?;
        }
        Ok(())
    }

    pub(crate) fn decode(
        reader: impl Read,
        table: &TableDescriptor,
        query: &Query,
        source_rows: u64,
        group_count: usize,
        memory_limit: u64,
    ) -> Result<Self, ProtocolError> {
        let specs = query.aggregates.as_ref().ok_or_else(invalid_partial)?;
        let mut groups = Self::default();
        let mut rows = 0;
        let mut seen = 0;
        let fixed = group_fixed_bytes(query);
        let records =
            serde_json::Deserializer::from_reader(reader).into_iter::<(GroupKey, Group)>();
        for record in records {
            seen += 1;
            if seen > group_count {
                return Err(invalid_partial());
            }
            let (mut key, group) = record.map_err(|_| invalid_partial())?;
            let columns = query.group_by.as_deref().unwrap_or_default();
            if key.0.len() != columns.len()
                || group.partials.len() != specs.len()
                || group.rows == 0
                || group.rows > source_rows - rows
            {
                return Err(invalid_partial());
            }
            rows += group.rows;
            for (value, column) in key.0.iter_mut().zip(columns) {
                if !(matches!(value.0, Scalar::Null) && table.nullable_columns.contains(column)) {
                    crate::protocol::validate_scalar(&value.0, table.schema[column])
                        .map_err(|_| invalid_partial())?;
                }
                normalize_key(&mut value.0);
            }
            for (partial, spec) in group.partials.iter().zip(specs) {
                let ty = spec.column.as_ref().map(|column| table.schema[column]);
                let nullable = spec
                    .column
                    .as_ref()
                    .is_some_and(|c| table.nullable_columns.contains(c));
                let valid_count = |count| count <= group.rows && (nullable || count == group.rows);
                let valid = match (partial, spec.function, ty) {
                    (Partial::Count(count), AggregateFn::Count, _) => {
                        count.as_u64().is_some_and(valid_count)
                    }
                    (
                        Partial::Int { sum, valid },
                        AggregateFn::Sum | AggregateFn::Avg,
                        Some(ColumnType::Int64),
                    ) => {
                        let n = i128::from(*valid);
                        valid_count(*valid)
                            && (n * i128::from(i64::MIN)..=n * i128::from(i64::MAX)).contains(sum)
                    }
                    (
                        Partial::Float { bits, valid },
                        AggregateFn::Sum | AggregateFn::Avg,
                        Some(ColumnType::Float64),
                    ) => {
                        valid_count(*valid)
                            && if *valid == 0 {
                                *bits == 0
                            } else {
                                !f64::from_bits(*bits).is_nan()
                            }
                    }
                    (Partial::Min(Some(value)), AggregateFn::Min, Some(ty))
                    | (Partial::Max(Some(value)), AggregateFn::Max, Some(ty)) => {
                        crate::protocol::validate_scalar(&value.0, ty).is_ok()
                    }
                    (Partial::Min(None), AggregateFn::Min, Some(_))
                    | (Partial::Max(None), AggregateFn::Max, Some(_)) => nullable,
                    _ => false,
                };
                if !valid {
                    return Err(invalid_partial());
                }
            }
            if groups
                .entries
                .last_key_value()
                .is_some_and(|(last, _)| last >= &key)
            {
                return Err(invalid_partial());
            }
            groups.bytes += group_bytes(&key, &group, fixed);
            check_memory(groups.bytes, memory_limit)?;
            groups.entries.insert(key, group);
        }
        if seen != group_count {
            return Err(invalid_partial());
        }
        Ok(groups)
    }
}

fn normalize_key(value: &mut Scalar) {
    if matches!(value, Scalar::Float64(v) if *v == 0.0) {
        *value = Scalar::Float64(0.0);
    }
}

fn new_group(table: &TableDescriptor, query: &Query) -> Group {
    let partials = query
        .aggregates
        .as_ref()
        .expect("aggregate query")
        .iter()
        .map(|spec| match spec.function {
            AggregateFn::Count => Partial::Count(ExactCount::ZERO),
            AggregateFn::Sum | AggregateFn::Avg => {
                match table.schema[spec.column.as_ref().expect("aggregate column")] {
                    ColumnType::Int64 => Partial::Int { sum: 0, valid: 0 },
                    ColumnType::Float64 => Partial::Float {
                        bits: 0.0_f64.to_bits(),
                        valid: 0,
                    },
                    _ => unreachable!("validated numeric aggregate"),
                }
            }
            AggregateFn::Min => Partial::Min(None),
            AggregateFn::Max => Partial::Max(None),
        })
        .collect();
    Group { rows: 0, partials }
}

/// Apply the filter, then fold the partition in scan order.
pub(crate) fn fold(
    table: &TableDescriptor,
    query: &Query,
    rows: Vec<Row>,
    memory_limit: u64,
) -> Result<Groups, ProtocolError> {
    let mut groups = Groups::default();
    for row in rows.into_iter().filter(|row| matches_filter(query, row)) {
        fold_row(&mut groups, table, query, memory_limit, |column| {
            ScalarRef::from_scalar(row.get(column).unwrap_or(&Scalar::Null))
        })?;
    }
    Ok(groups)
}

/// Fold matching rows from already validated Arrow data in their original
/// scan order. Only owned grouping keys and partial results leave this loop.
pub(super) fn fold_arrow<'a>(
    table: &TableDescriptor,
    query: &Query,
    rows: impl IntoIterator<Item = (&'a RecordBatch, usize)>,
    memory_limit: u64,
) -> Result<Groups, ProtocolError> {
    let mut groups = Groups::default();
    fold_arrow_into(&mut groups, table, query, rows, memory_limit)?;
    Ok(groups)
}

pub(super) fn fold_arrow_into<'a>(
    groups: &mut Groups,
    table: &TableDescriptor,
    query: &Query,
    rows: impl IntoIterator<Item = (&'a RecordBatch, usize)>,
    memory_limit: u64,
) -> Result<(), ProtocolError> {
    for (batch, row) in rows {
        fold_row(groups, table, query, memory_limit, |column| {
            ScalarRef::from_arrow(batch, column, row)
        })?;
    }
    Ok(())
}

fn fold_row<'a>(
    groups: &mut Groups,
    table: &TableDescriptor,
    query: &Query,
    memory_limit: u64,
    value: impl Fn(&str) -> ScalarRef<'a>,
) -> Result<(), ProtocolError> {
    let columns = query.group_by.as_deref().unwrap_or_default();
    let key_heap = columns
        .iter()
        .map(|column| value(column).heap_bytes())
        .sum::<u64>();
    check_memory(groups.bytes + key_heap, memory_limit)?;
    let key = GroupKey(
        columns
            .iter()
            .map(|column| {
                let mut value = value(column).to_scalar();
                normalize_key(&mut value);
                GroupValue(value)
            })
            .collect(),
    );
    let group = match groups.entries.entry(key) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => {
            groups.bytes += group_fixed_bytes(query) + key_heap;
            check_memory(groups.bytes, memory_limit)?;
            entry.insert(new_group(table, query))
        }
    };
    group.rows = add_count(group.rows, 1)?;
    let specs = query.aggregates.as_ref().expect("aggregate query");
    for (partial, spec) in group.partials.iter_mut().zip(specs) {
        partial.step(
            spec.column.as_deref().map(&value),
            &mut groups.bytes,
            memory_limit,
        )?;
    }
    Ok(())
}

fn partials_heap_bytes(group: &Group) -> u64 {
    group.partials.iter().map(Partial::heap_bytes).sum()
}

/// Merge a completed shard into the bounded reducer. Callers preserve shard
/// order for deterministic floating-point partials.
pub(crate) fn merge_into(
    merged: &mut Groups,
    part: Groups,
    query: &Query,
    memory_limit: u64,
) -> Result<(), ProtocolError> {
    let fixed = group_fixed_bytes(query);
    merged.bytes = merged
        .bytes
        .checked_add(part.bytes)
        .ok_or_else(|| limit("aggregate groups exceed task memory limit"))?;
    check_memory(merged.bytes, memory_limit)?;
    for (key, incoming) in part.entries {
        let incoming_bytes = group_bytes(&key, &incoming, fixed);
        match merged.entries.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(incoming);
            }
            Entry::Occupied(mut entry) => {
                let current = entry.get_mut();
                let prior = partials_heap_bytes(current);
                for (partial, other) in current.partials.iter_mut().zip(incoming.partials) {
                    partial.merge(other)?;
                }
                merged.bytes = merged.bytes - incoming_bytes - prior + partials_heap_bytes(current);
                check_memory(merged.bytes, memory_limit)?;
            }
        }
    }
    Ok(())
}

fn add_count(a: u64, b: u64) -> Result<u64, ProtocolError> {
    a.checked_add(b)
        .ok_or_else(|| limit("numeric aggregate row count exceeds limit"))
}

fn merge(
    table: &TableDescriptor,
    query: &Query,
    parts: impl IntoIterator<Item = Groups>,
    memory_limit: u64,
) -> Result<Groups, ProtocolError> {
    let mut merged = Groups::default();
    for part in parts {
        merge_into(&mut merged, part, query, memory_limit)?;
    }
    let fixed = group_fixed_bytes(query);
    if merged.entries.is_empty() && query.group_by.is_none() {
        let key = GroupKey(Box::new([]));
        let group = new_group(table, query);
        merged.bytes = group_bytes(&key, &group, fixed);
        check_memory(merged.bytes, memory_limit)?;
        merged.entries.insert(key, group);
    }
    Ok(merged)
}

fn finalize(
    query: &Query,
    group: Group,
) -> Result<impl Iterator<Item = Result<Option<AggregateValue>, ProtocolError>> + '_, ProtocolError>
{
    let specs = query.aggregates.as_ref().ok_or_else(invalid_partial)?;
    Ok(group
        .partials
        .into_iter()
        .zip(specs)
        .map(move |(partial, spec)| partial.finish(spec.function)))
}

pub(crate) fn reduce_collect(
    table: &TableDescriptor,
    query: &Query,
    parts: impl IntoIterator<Item = Groups>,
    memory_limit: u64,
) -> Result<Vec<AggregateRow>, ProtocolError> {
    let groups = merge(table, query, parts, memory_limit)?;
    let len = super::query::limited_len(groups.len(), query.limit_u64());
    let columns: Arc<[String]> = query
        .group_by
        .iter()
        .flatten()
        .cloned()
        .chain(
            query
                .aggregates
                .iter()
                .flatten()
                .map(|spec| spec.name.clone()),
        )
        .collect();
    let materialized = if len > MAX_RESULT_ROWS || len == 0 {
        0
    } else if query.order_by.is_some() {
        groups.len()
    } else {
        len
    };
    let row_bytes =
        (size_of::<AggregateRow>() + columns.len() * size_of::<Option<AggregateValue>>()) as u64;
    // Field values move out of partials. Bound the row vectors as well as the group table.
    check_memory(groups.bytes + materialized as u64 * row_bytes, memory_limit)?;
    let mut rows = Vec::new();
    rows.try_reserve_exact(materialized)
        .map_err(|_| limit("aggregate result allocation limit"))?;
    for (index, (key, group)) in groups.entries.into_iter().enumerate() {
        if index >= materialized {
            for value in finalize(query, group)? {
                value?;
            }
            continue;
        }
        let mut values = Vec::with_capacity(columns.len());
        values.extend(
            key.0
                .into_iter()
                .map(|value| Some(AggregateValue::Scalar(value.0))),
        );
        for value in finalize(query, group)? {
            values.push(value?);
        }
        rows.push(AggregateRow {
            columns: columns.clone(),
            values,
        });
    }
    if len > MAX_RESULT_ROWS {
        return Err(limit("result exceeds 10000 rows"));
    }
    if let Some(order) = &query.order_by {
        let column = columns
            .iter()
            .position(|col| col == &order.column)
            .expect("validated sort column");
        let keys = query.group_by.as_ref().map_or(0, Vec::len);
        rows.sort_unstable_by(|a, b| {
            let ordering =
                AggregateValue::compare(a.values[column].as_ref(), b.values[column].as_ref());
            let ordering = if order.desc {
                ordering.reverse()
            } else {
                ordering
            };
            ordering.then_with(|| {
                a.values[..keys]
                    .iter()
                    .zip(&b.values[..keys])
                    .map(|(a, b)| AggregateValue::compare(a.as_ref(), b.as_ref()))
                    .find(|order| !order.is_eq())
                    .unwrap_or(Ordering::Equal)
            })
        });
    }
    rows.truncate(len);
    super::query::check_body_budget(&rows)?;
    Ok(rows)
}

pub(crate) fn reduce_count(
    table: &TableDescriptor,
    query: &Query,
    parts: impl IntoIterator<Item = Groups>,
    memory_limit: u64,
) -> Result<ExactCount, ProtocolError> {
    let groups = merge(table, query, parts, memory_limit)?;
    let len = super::query::limited_len(groups.len(), query.limit_u64());
    for group in groups.entries.into_values() {
        for value in finalize(query, group)? {
            value?;
        }
    }
    Ok(ExactCount::from(len as u64))
}

fn check_memory(bytes: u64, maximum: u64) -> Result<(), ProtocolError> {
    if bytes > maximum {
        return Err(limit("aggregate groups exceed task memory limit"));
    }
    Ok(())
}

fn limit(message: &str) -> ProtocolError {
    ProtocolError::new(ErrorCode::LimitExceeded, message, Outcome::NotApplied)
}

fn invalid_partial() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::InternalError,
        "invalid aggregate partial",
        Outcome::NotApplied,
    )
}

#[cfg(test)]
mod tests;
