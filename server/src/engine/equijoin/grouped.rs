//! Staged grouped output for the in-memory join. No rows are published on spill fallback.
use super::{JoinError, JoinPair, JoinPlan, Side, invalid, reserve, stored_error, workspace_items};
use crate::protocol::{ColumnType, ErrorCode, Outcome, ProtocolError, Scalar, validate_identifier};
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;

const GROUP_COLUMNS: usize = 4;

#[derive(Clone, Copy)]
pub(crate) struct QualifiedColumn<'a> {
    pub(crate) side: Side,
    pub(crate) name: &'a str,
}

pub(crate) enum GroupAggregate<'a> {
    Count {
        label: &'a str,
    },
    Sum {
        label: &'a str,
        column: QualifiedColumn<'a>,
    },
}

impl<'a> GroupAggregate<'a> {
    fn label(&self) -> &'a str {
        match self {
            Self::Count { label } | Self::Sum { label, .. } => label,
        }
    }
}

pub(crate) struct GroupPlan<'a> {
    columns: &'a [QualifiedColumn<'a>],
    aggregates: &'a [GroupAggregate<'a>],
}

impl JoinPlan<'_> {
    pub(crate) fn grouping<'a>(
        &self,
        columns: &'a [QualifiedColumn<'a>],
        aggregates: &'a [GroupAggregate<'a>],
    ) -> Result<GroupPlan<'a>, JoinError> {
        if !(1..=GROUP_COLUMNS).contains(&columns.len()) || !(1..=64).contains(&aggregates.len()) {
            return Err(invalid(
                "join aggregation requires 1–4 group columns and 1–64 aggregates",
            ));
        }
        for column in columns {
            if !self
                .descriptor(column.side)
                .schema
                .contains_key(column.name)
            {
                return Err(invalid("unknown join grouping column"));
            }
        }
        for (index, aggregate) in aggregates.iter().enumerate() {
            validate_identifier(aggregate.label()).map_err(JoinError::Operation)?;
            if aggregates[..index]
                .iter()
                .any(|entry| entry.label() == aggregate.label())
            {
                return Err(invalid("join aggregate labels must be unique"));
            }
            if let GroupAggregate::Sum { column, .. } = aggregate
                && self.descriptor(column.side).schema.get(column.name) != Some(&ColumnType::Int64)
            {
                return Err(invalid("join SUM requires an int64 column"));
            }
        }
        Ok(GroupPlan {
            columns,
            aggregates,
        })
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
enum KeyValue<'a> {
    Null,
    Integer(i64),
    Boolean(bool),
    Float(u64),
    Text(&'a str),
}

impl<'a> KeyValue<'a> {
    fn read(value: Option<&'a Scalar>) -> Result<Self, JoinError> {
        match value {
            None | Some(Scalar::Null) => Ok(Self::Null),
            Some(Scalar::Int64(value)) => Ok(Self::Integer(*value)),
            Some(Scalar::Bool(value)) => Ok(Self::Boolean(*value)),
            Some(Scalar::Float64(value)) if value.is_finite() => {
                Ok(Self::Float(if *value == 0.0 { 0 } else { value.to_bits() }))
            }
            Some(Scalar::Float64(_)) => Err(stored_error()),
            Some(Scalar::Utf8(value)) => Ok(Self::Text(value)),
            Some(Scalar::Nested(_)) => Err(stored_error()),
        }
    }
}

enum StoredKey {
    Null,
    Integer(i64),
    Boolean(bool),
    Float(u64),
    Text(String),
}

impl StoredKey {
    fn view(&self) -> KeyValue<'_> {
        match self {
            Self::Null => KeyValue::Null,
            Self::Integer(value) => KeyValue::Integer(*value),
            Self::Boolean(value) => KeyValue::Boolean(*value),
            Self::Float(value) => KeyValue::Float(*value),
            Self::Text(value) => KeyValue::Text(value),
        }
    }

    fn new(value: KeyValue<'_>) -> Result<Self, JoinError> {
        Ok(match value {
            KeyValue::Null => Self::Null,
            KeyValue::Integer(value) => Self::Integer(value),
            KeyValue::Boolean(value) => Self::Boolean(value),
            KeyValue::Float(value) => Self::Float(value),
            KeyValue::Text(value) => {
                let mut string = String::new();
                string
                    .try_reserve_exact(value.len())
                    .map_err(|_| JoinError::NeedsSpill)?;
                string.push_str(value);
                Self::Text(string)
            }
        })
    }
}

enum Accumulator {
    Count(u128),
    Sum(Option<i128>),
}

fn overflow() -> JoinError {
    JoinError::Operation(ProtocolError::new(
        ErrorCode::LimitExceeded,
        "join aggregate exceeds its numeric representation",
        Outcome::NotApplied,
    ))
}

struct Entry {
    hash: u64,
    keys: [StoredKey; GROUP_COLUMNS],
    values: Vec<Accumulator>,
}

impl Entry {
    fn matches(&self, hash: u64, keys: &[KeyValue<'_>; GROUP_COLUMNS]) -> bool {
        self.hash == hash
            && self
                .keys
                .iter()
                .map(StoredKey::view)
                .eq(keys.iter().copied())
    }

    fn add(&mut self, plan: &GroupPlan<'_>, pair: JoinPair<'_>) -> Result<(), JoinError> {
        for (aggregate, accumulator) in plan.aggregates.iter().zip(&mut self.values) {
            match (aggregate, accumulator) {
                (GroupAggregate::Count { .. }, Accumulator::Count(count)) => {
                    *count = count.checked_add(1).ok_or_else(overflow)?;
                }
                (GroupAggregate::Sum { column, .. }, Accumulator::Sum(sum)) => {
                    match pair.row(column.side).get(column.name) {
                        None | Some(Scalar::Null) => {}
                        Some(Scalar::Int64(value)) => {
                            *sum = Some(
                                sum.unwrap_or(0)
                                    .checked_add(i128::from(*value))
                                    .ok_or_else(overflow)?,
                            );
                        }
                        _ => return Err(stored_error()),
                    }
                }
                _ => unreachable!("aggregate and state are constructed together"),
            }
        }
        Ok(())
    }
}

fn slot(slots: &[Option<Entry>], hash: u64, keys: Option<&[KeyValue<'_>; GROUP_COLUMNS]>) -> usize {
    let mask = slots.len() - 1;
    let mut index = hash as usize & mask;
    while let Some(entry) = &slots[index] {
        if keys.is_some_and(|keys| entry.matches(hash, keys)) {
            break;
        }
        index = (index + 1) & mask;
    }
    index
}

pub(crate) struct GroupState<'a> {
    plan: GroupPlan<'a>,
    slots: Vec<Option<Entry>>,
    hasher: RandomState,
    budget: usize,
    payload: usize,
    groups: usize,
    failed: bool,
}

impl<'a> GroupState<'a> {
    pub(crate) fn new(plan: GroupPlan<'a>, workspace_bytes: usize) -> Self {
        Self {
            plan,
            slots: Vec::new(),
            hasher: RandomState::new(),
            budget: workspace_bytes,
            payload: 0,
            groups: 0,
            failed: false,
        }
    }

    /// Once a batch fails, discard this unpublished state and replay the
    /// original build and probe snapshots on the spill path if applicable.
    pub(crate) fn push_batch<'p>(
        &mut self,
        pairs: impl IntoIterator<Item = JoinPair<'p>>,
    ) -> Result<(), JoinError> {
        if self.failed {
            return Err(invalid(
                "join aggregate state must be discarded after an error",
            ));
        }
        for pair in pairs {
            if let Err(error) = self.add(pair) {
                self.failed = true;
                return Err(error);
            }
        }
        Ok(())
    }

    fn add(&mut self, pair: JoinPair<'_>) -> Result<(), JoinError> {
        let mut keys = [KeyValue::Null; GROUP_COLUMNS];
        for (target, column) in keys.iter_mut().zip(self.plan.columns) {
            *target = KeyValue::read(pair.row(column.side).get(column.name))?;
        }
        let hash = self.hasher.hash_one(keys);
        if !self.slots.is_empty() {
            let index = slot(&self.slots, hash, Some(&keys));
            if let Some(entry) = &mut self.slots[index] {
                return entry.add(&self.plan, pair);
            }
        }
        let mut added_bytes = workspace_items::<Accumulator>(self.plan.aggregates.len())?;
        for key in keys {
            if let KeyValue::Text(text) = key {
                added_bytes = added_bytes
                    .checked_add(text.len())
                    .ok_or(JoinError::NeedsSpill)?;
            }
        }
        self.reserve_entry(added_bytes)?;
        let mut owned = std::array::from_fn(|_| StoredKey::Null);
        for (destination, source) in owned.iter_mut().zip(keys) {
            *destination = StoredKey::new(source)?;
        }
        let mut values = reserve(self.plan.aggregates.len())?;
        values.extend(
            self.plan
                .aggregates
                .iter()
                .map(|aggregate| match aggregate {
                    GroupAggregate::Count { .. } => Accumulator::Count(0),
                    GroupAggregate::Sum { .. } => Accumulator::Sum(None),
                }),
        );
        let mut entry = Entry {
            hash,
            keys: owned,
            values,
        };
        entry.add(&self.plan, pair)?;
        let index = slot(&self.slots, hash, None);
        self.slots[index] = Some(entry);
        self.groups += 1;
        self.payload += added_bytes;
        Ok(())
    }

    fn reserve_entry(&mut self, bytes: usize) -> Result<(), JoinError> {
        let old_capacity = self.slots.len();
        let grow = self.groups >= old_capacity / 2;
        let capacity = if grow {
            old_capacity
                .max(1)
                .checked_mul(2)
                .ok_or(JoinError::NeedsSpill)?
        } else {
            old_capacity
        };
        let old_bytes = workspace_items::<Option<Entry>>(old_capacity)?;
        let table_bytes = workspace_items::<Option<Entry>>(capacity)?;
        // Moving the entries reuses their payloads. The old and new slot
        // arrays coexist during growth, before the next payload allocation.
        let extra = if grow { old_bytes.max(bytes) } else { bytes };
        let peak = self
            .payload
            .checked_add(table_bytes)
            .and_then(|n| n.checked_add(extra))
            .ok_or(JoinError::NeedsSpill)?;
        if peak > self.budget {
            return Err(JoinError::NeedsSpill);
        }
        if grow {
            let mut slots = reserve(capacity)?;
            slots.resize_with(capacity, || None);
            for entry in self.slots.drain(..).flatten() {
                let index = slot(&slots, entry.hash, None);
                slots[index] = Some(entry);
            }
            self.slots = slots;
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<GroupResult<'a>, JoinError> {
        if self.failed {
            return Err(invalid(
                "join aggregate state must be discarded after an error",
            ));
        }
        for entry in self.slots.iter().flatten() {
            for value in &entry.values {
                if let Accumulator::Sum(Some(value)) = value {
                    i64::try_from(*value).map_err(|_| overflow())?;
                }
            }
        }
        Ok(GroupResult(self))
    }
}

pub(crate) struct GroupResult<'a>(GroupState<'a>);

pub(crate) enum GroupKeyValue<'a> {
    Null,
    Integer(i64),
    Boolean(bool),
    Float(f64),
    Text(&'a str),
}

pub(crate) enum GroupValue {
    Count(u128),
    Sum(Option<i64>),
}

pub(crate) struct GroupRow<'a> {
    plan: &'a GroupPlan<'a>,
    entry: &'a Entry,
}

impl GroupResult<'_> {
    pub(crate) fn rows(&self) -> impl Iterator<Item = GroupRow<'_>> {
        self.0.slots.iter().flatten().map(|entry| GroupRow {
            plan: &self.0.plan,
            entry,
        })
    }
}

impl GroupRow<'_> {
    pub(crate) fn key(&self) -> impl Iterator<Item = GroupKeyValue<'_>> {
        self.entry.keys[..self.plan.columns.len()]
            .iter()
            .map(|key| match key.view() {
                KeyValue::Null => GroupKeyValue::Null,
                KeyValue::Integer(value) => GroupKeyValue::Integer(value),
                KeyValue::Boolean(value) => GroupKeyValue::Boolean(value),
                KeyValue::Float(value) => GroupKeyValue::Float(f64::from_bits(value)),
                KeyValue::Text(value) => GroupKeyValue::Text(value),
            })
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = (&str, GroupValue)> {
        self.plan
            .aggregates
            .iter()
            .zip(&self.entry.values)
            .map(|(aggregate, value)| {
                let value = match value {
                    Accumulator::Count(count) => GroupValue::Count(*count),
                    Accumulator::Sum(sum) => GroupValue::Sum(sum.map(|value| {
                        i64::try_from(value).expect("range checked before exposing any group")
                    })),
                };
                (aggregate.label(), value)
            })
    }
}
