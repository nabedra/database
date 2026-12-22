//! In-memory execution over immutable, already decoded join inputs.
//!
//! The caller owns the pin and scheduler grants. Input slices, index workspace,
//! grouping workspace and any materialized output must be charged separately.
use crate::protocol::{
    ColumnType, ErrorCode, Outcome, ProtocolError, Row, Scalar, TableDescriptor,
};
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hash};
use std::mem::size_of;

mod grouped;
#[allow(unused_imports)] // Internal types consumed by the future admitted caller.
pub(crate) use grouped::{
    GroupAggregate, GroupKeyValue, GroupPlan, GroupResult, GroupState, GroupValue, QualifiedColumn,
};

#[cfg(test)]
mod tests;

const END: usize = usize::MAX;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    Left,
    Right,
}

impl Side {
    fn other(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }
}

#[derive(Debug)]
pub(crate) enum JoinError {
    NeedsSpill,
    Operation(ProtocolError),
}

pub(crate) fn invalid(message: &'static str) -> JoinError {
    JoinError::Operation(ProtocolError::new(
        ErrorCode::ValidationError,
        message,
        Outcome::NotApplied,
    ))
}

fn stored_error() -> JoinError {
    JoinError::Operation(ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "stored join value does not match schema",
        Outcome::NotApplied,
    ))
}

fn workspace_items<T>(count: usize) -> Result<usize, JoinError> {
    count
        .checked_mul(size_of::<T>())
        .ok_or(JoinError::NeedsSpill)
}

fn reserve<T>(count: usize) -> Result<Vec<T>, JoinError> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|_| JoinError::NeedsSpill)?;
    Ok(values)
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
enum Key<'a> {
    Integer(i64),
    Boolean(bool),
    Text(&'a str),
}

/// The types that a join of this form can match on.
#[derive(Clone, Copy, PartialEq)]
enum KeyKind {
    Integer,
    Boolean,
    Text,
}

fn read_key<'a>(row: &'a Row, column: &str, ty: KeyKind) -> Result<Option<Key<'a>>, JoinError> {
    match (row.get(column), ty) {
        (None | Some(Scalar::Null), _) => Ok(None),
        (Some(Scalar::Int64(v)), KeyKind::Integer) => Ok(Some(Key::Integer(*v))),
        (Some(Scalar::Bool(v)), KeyKind::Boolean) => Ok(Some(Key::Boolean(*v))),
        (Some(Scalar::Utf8(v)), KeyKind::Text) => Ok(Some(Key::Text(v))),
        _ => Err(stored_error()),
    }
}

pub(crate) struct JoinPlan<'schema> {
    left: &'schema TableDescriptor,
    right: &'schema TableDescriptor,
    left_key: &'schema str,
    right_key: &'schema str,
    key_type: KeyKind,
}

impl<'schema> JoinPlan<'schema> {
    pub(crate) fn new(
        left: &'schema TableDescriptor,
        right: &'schema TableDescriptor,
        left_key: &str,
        right_key: &str,
    ) -> Result<Self, JoinError> {
        let (left_key, key_type) = left
            .schema
            .get_key_value(left_key)
            .ok_or_else(|| invalid("unknown left join key"))?;
        let (right_key, right_type) = right
            .schema
            .get_key_value(right_key)
            .ok_or_else(|| invalid("unknown right join key"))?;
        let kind = match key_type {
            ColumnType::Int64 => Some(KeyKind::Integer),
            ColumnType::Bool => Some(KeyKind::Boolean),
            ColumnType::Utf8 => Some(KeyKind::Text),
            _ => None,
        };
        let Some(kind) = kind.filter(|_| key_type == right_type) else {
            return Err(invalid(
                "join keys require the same int64, bool or UTF-8 type",
            ));
        };
        Ok(Self {
            left,
            right,
            left_key,
            right_key,
            key_type: kind,
        })
    }

    fn column(&self, side: Side) -> &'schema str {
        match side {
            Side::Left => self.left_key,
            Side::Right => self.right_key,
        }
    }

    fn descriptor(&self, side: Side) -> &'schema TableDescriptor {
        match side {
            Side::Left => self.left,
            Side::Right => self.right,
        }
    }

    pub(crate) fn project<'p>(
        &self,
        left: &'p [&'p str],
        right: &'p [&'p str],
    ) -> Result<Projection<'p>, JoinError> {
        if left.is_empty()
            || right.is_empty()
            || left
                .iter()
                .any(|name| !self.left.schema.contains_key(*name))
            || right
                .iter()
                .any(|name| !self.right.schema.contains_key(*name))
        {
            return Err(invalid(
                "join projection requires known columns on both sides",
            ));
        }
        Ok(Projection { left, right })
    }

    pub(crate) fn prepare<'a>(
        &self,
        build_side: Side,
        rows: &'a [Row],
        workspace_bytes: usize,
    ) -> Result<PreparedJoin<'a, 'schema>, JoinError> {
        let build_column = self.column(build_side);
        let mut matches = 0usize;
        let mut minimum = i64::MAX;
        let mut maximum = i64::MIN;
        for row in rows {
            if let Some(key) = read_key(row, build_column, self.key_type)? {
                matches += 1;
                if let Key::Integer(key) = key {
                    minimum = minimum.min(key);
                    maximum = maximum.max(key);
                }
            }
        }
        let probe_column = self.column(build_side.other());
        if matches == 0 {
            return Ok(PreparedJoin {
                build: rows,
                build_side,
                probe_column,
                key_type: self.key_type,
                heads: Heads::Empty,
                next: Vec::new(),
            });
        }
        let next_bytes = workspace_items::<usize>(rows.len())?;
        let head_budget = workspace_bytes
            .checked_sub(next_bytes)
            .ok_or(JoinError::NeedsSpill)?;
        let dense_width = usize::try_from(i128::from(maximum) - i128::from(minimum) + 1)
            .ok()
            .filter(|&width| {
                self.key_type == KeyKind::Integer && width <= matches.saturating_mul(4)
            })
            .filter(|&width| {
                workspace_items::<usize>(width).is_ok_and(|bytes| bytes <= head_budget)
            });
        let dense = dense_width.and_then(|width| {
            reserve(width).ok().map(|mut heads| {
                heads.resize(width, END);
                Heads::Dense { minimum, heads }
            })
        });
        let mut heads = match dense {
            Some(heads) => heads,
            None => {
                let capacity = matches
                    .checked_mul(2)
                    .and_then(usize::checked_next_power_of_two)
                    .ok_or(JoinError::NeedsSpill)?;
                if workspace_items::<Option<(Key<'_>, usize)>>(capacity)? > head_budget {
                    return Err(JoinError::NeedsSpill);
                }
                let mut slots = reserve(capacity)?;
                slots.resize(capacity, None);
                Heads::Hash {
                    hasher: RandomState::new(),
                    slots,
                }
            }
        };
        let mut next = reserve(rows.len())?;
        next.resize(rows.len(), END);
        // Reverse insertion preserves the physical build order within a bucket.
        for (index, row) in rows.iter().enumerate().rev() {
            if let Some(key) = read_key(row, build_column, self.key_type)? {
                next[index] = heads.insert(key, index);
            }
        }
        Ok(PreparedJoin {
            build: rows,
            build_side,
            probe_column,
            key_type: self.key_type,
            heads,
            next,
        })
    }
}

fn dense_offset(key: i64, minimum: i64, length: usize) -> Option<usize> {
    usize::try_from(i128::from(key) - i128::from(minimum))
        .ok()
        .filter(|&n| n < length)
}

enum Heads<'a> {
    Empty,
    Dense {
        minimum: i64,
        heads: Vec<usize>,
    },
    Hash {
        hasher: RandomState,
        slots: Vec<Option<(Key<'a>, usize)>>,
    },
}

fn hash_slot(slots: &[Option<(Key<'_>, usize)>], hasher: &RandomState, key: Key<'_>) -> usize {
    let mask = slots.len() - 1;
    let mut index = hasher.hash_one(key) as usize & mask;
    while slots[index].is_some_and(|(stored, _)| stored != key) {
        index = (index + 1) & mask;
    }
    index
}

impl<'a> Heads<'a> {
    fn insert(&mut self, key: Key<'a>, index: usize) -> usize {
        match self {
            Self::Dense { minimum, heads } => {
                let Key::Integer(key) = key else {
                    unreachable!("dense keys are integers")
                };
                let offset =
                    dense_offset(key, *minimum, heads.len()).expect("validated dense range");
                std::mem::replace(&mut heads[offset], index)
            }
            Self::Hash { hasher, slots } => {
                let offset = hash_slot(slots, hasher, key);
                slots[offset]
                    .replace((key, index))
                    .map_or(END, |(_, previous)| previous)
            }
            Self::Empty => unreachable!("empty index has no build rows to insert"),
        }
    }

    fn find(&self, key: Key<'_>) -> usize {
        match (self, key) {
            (Self::Empty, _) => END,
            (Self::Dense { minimum, heads }, Key::Integer(key)) => {
                dense_offset(key, *minimum, heads.len()).map_or(END, |index| heads[index])
            }
            (Self::Dense { .. }, _) => unreachable!("dense keys are integers"),
            (Self::Hash { hasher, slots }, key) => {
                slots[hash_slot(slots, hasher, key)].map_or(END, |(_, head)| head)
            }
        }
    }
}

pub(crate) struct PreparedJoin<'a, 'schema> {
    build: &'a [Row],
    build_side: Side,
    probe_column: &'schema str,
    key_type: KeyKind,
    heads: Heads<'a>,
    next: Vec<usize>,
}

impl PreparedJoin<'_, '_> {
    pub(crate) fn probe_batch<'a>(&'a self, probe: &'a [Row]) -> Result<PairIter<'a>, JoinError> {
        for row in probe {
            read_key(row, self.probe_column, self.key_type)?;
        }
        Ok(PairIter {
            build: self.build,
            build_side: self.build_side,
            probe_column: self.probe_column,
            key_type: self.key_type,
            heads: &self.heads,
            next: &self.next,
            remaining: probe.iter(),
            probe: None,
            position: END,
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) struct JoinPair<'a> {
    pub(crate) left: &'a Row,
    pub(crate) right: &'a Row,
}

impl<'a> JoinPair<'a> {
    fn row(self, side: Side) -> &'a Row {
        match side {
            Side::Left => self.left,
            Side::Right => self.right,
        }
    }
}

pub(crate) struct PairIter<'a> {
    build: &'a [Row],
    build_side: Side,
    probe_column: &'a str,
    key_type: KeyKind,
    heads: &'a Heads<'a>,
    next: &'a [usize],
    remaining: std::slice::Iter<'a, Row>,
    probe: Option<&'a Row>,
    position: usize,
}

impl<'a> Iterator for PairIter<'a> {
    type Item = JoinPair<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        while self.position == END {
            let probe = self.remaining.next()?;
            self.probe = Some(probe);
            if let Some(key) = read_key(probe, self.probe_column, self.key_type)
                .expect("probe keys validated before emitting rows")
            {
                self.position = self.heads.find(key);
            }
        }
        let build = &self.build[self.position];
        let probe = self.probe.expect("bucket has a probe row");
        self.position = self.next[self.position];
        Some(match self.build_side {
            Side::Left => JoinPair {
                left: build,
                right: probe,
            },
            Side::Right => JoinPair {
                left: probe,
                right: build,
            },
        })
    }
}

pub(crate) struct Projection<'p> {
    left: &'p [&'p str],
    right: &'p [&'p str],
}

impl Projection<'_> {
    pub(crate) fn values<'p, 'a: 'p>(
        &'p self,
        pair: JoinPair<'a>,
    ) -> (
        impl Iterator<Item = &'a Scalar> + 'p,
        impl Iterator<Item = &'a Scalar> + 'p,
    ) {
        let left = self
            .left
            .iter()
            .map(move |column| pair.left.get(*column).unwrap_or(&Scalar::Null));
        let right = self
            .right
            .iter()
            .map(move |column| pair.right.get(*column).unwrap_or(&Scalar::Null));
        (left, right)
    }
}
