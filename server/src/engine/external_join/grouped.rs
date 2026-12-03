//! External grouping spills key/aggregate operands, reduces adjacent groups,
//! and seals only after every final SUM has passed its signed i64 range check.
use super::{
    codec::{Cell, Cells},
    corrupt,
    cursor::{PageBounds, Pair, SpilledJoin, append_json, encode_page},
    limit,
    sort::{RunBuilder, SortLimits, SortedRun},
};
use crate::{
    engine::equijoin::{JoinError, Side, invalid},
    node::spool::SpoolOperation,
    protocol::validate_identifier,
};
use serde::{Serialize, Serializer, ser::SerializeMap};
use std::{cmp::Ordering, sync::Arc};
use uuid::Uuid;

const GROUPS: usize = 4;
const AGGREGATES: usize = 64;

#[derive(Clone, Copy)]
pub(crate) struct SpillGroupColumn {
    pub(crate) side: Side,
    /// Position in the spill run's ordered projection, excluding the join key.
    pub(crate) position: usize,
}

impl SpillGroupColumn {
    fn select<'a>(self, pair: &Pair<'a>) -> Result<Cell<'a>, JoinError> {
        let mut values = match self.side {
            Side::Left => pair.left,
            Side::Right => pair.right,
        };
        values.nth(self.position).ok_or_else(corrupt)
    }
}

pub(crate) enum SpillAggregate<'a> {
    Count {
        label: &'a str,
    },
    Sum {
        label: &'a str,
        column: SpillGroupColumn,
    },
}

impl<'a> SpillAggregate<'a> {
    fn label(&self) -> &'a str {
        match self {
            Self::Count { label } | Self::Sum { label, .. } => label,
        }
    }
}

#[derive(Clone, Copy)]
struct Accumulator {
    count: u128,
    sum: Option<i128>,
}

fn overflow() -> JoinError {
    limit("join aggregate exceeds its numeric representation")
}

pub(crate) struct GroupedSpill<'a> {
    id: Uuid,
    result: SortedRun,
    aggregates: &'a [SpillAggregate<'a>],
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct GroupSpillCursor {
    id: Uuid,
    offset: u64,
}

pub(crate) struct GroupSpillPage {
    pub(crate) json: Vec<u8>,
    pub(crate) rows: usize,
    pub(crate) next: Option<GroupSpillCursor>,
}

impl<'a> GroupedSpill<'a> {
    pub(crate) fn build(
        join: &SpilledJoin,
        spool: Arc<SpoolOperation>,
        sort: SortLimits,
        workspace_bytes: usize,
        keys: &[SpillGroupColumn],
        aggregates: &'a [SpillAggregate<'a>],
    ) -> Result<Self, JoinError> {
        if !(1..=GROUPS).contains(&keys.len()) || !(1..=AGGREGATES).contains(&aggregates.len()) {
            return Err(invalid(
                "join aggregation requires 1–4 group columns and 1–64 aggregates",
            ));
        }
        for (index, aggregate) in aggregates.iter().enumerate() {
            validate_identifier(aggregate.label()).map_err(JoinError::Operation)?;
            if aggregates[..index]
                .iter()
                .any(|entry| entry.label() == aggregate.label())
            {
                return Err(invalid("join aggregate labels must be unique"));
            }
        }
        let readers = join.reader_bytes()?.max(sort.reader_bytes(2)?);
        if readers
            .checked_add(sort.workspace_bytes)
            .is_none_or(|bytes| bytes > workspace_bytes)
        {
            return Err(limit("local grouped join workspace is too small"));
        }

        let mut sorting = RunBuilder::new(spool.clone(), sort)?;
        let mut pairs = join.pairs(join.start())?;
        while let Some(pair) = pairs.next_pair()? {
            let mut selected = [Cell::Null; GROUPS];
            for (output, key) in selected.iter_mut().zip(keys) {
                *output = match key.select(&pair)? {
                    Cell::Float(value) if value == 0.0 => Cell::Float(0.0),
                    value => value,
                };
            }
            sorting.push(
                &selected[..keys.len()],
                aggregates.iter().map(|aggregate| match aggregate {
                    SpillAggregate::Count { .. } => Ok(Cell::Null),
                    SpillAggregate::Sum { column, .. } => match column.select(&pair)? {
                        value @ (Cell::Null | Cell::Integer(_)) => Ok(value),
                        _ => Err(corrupt()),
                    },
                }),
            )?;
        }
        drop(pairs);
        let sorted = sorting.finish()?;

        let mut scan = sorted.reader()?;
        let mut anchor = sorted.reader()?;
        let mut result = RunBuilder::new(spool, sort)?;
        let mut offset = 0;
        while anchor.read_at(offset)? {
            let key = anchor.record();
            let mut state = [Accumulator {
                count: 0,
                sum: None,
            }; AGGREGATES];
            while scan.read_at(offset)? && key.compare_key(scan.record()) == Ordering::Equal {
                for ((aggregate, state), value) in
                    aggregates.iter().zip(&mut state).zip(scan.record().values)
                {
                    match (aggregate, value) {
                        (SpillAggregate::Count { .. }, Cell::Null) => {
                            state.count = state.count.checked_add(1).ok_or_else(overflow)?;
                        }
                        (SpillAggregate::Sum { .. }, Cell::Integer(value)) => {
                            state.sum = Some(
                                state
                                    .sum
                                    .unwrap_or(0)
                                    .checked_add(i128::from(value))
                                    .ok_or_else(overflow)?,
                            );
                        }
                        (SpillAggregate::Sum { .. }, Cell::Null) => {}
                        _ => return Err(corrupt()),
                    }
                }
                offset = scan.next();
            }
            let mut group_key = [Cell::Null; GROUPS];
            for (output, value) in group_key.iter_mut().zip(key.keys) {
                *output = value;
            }
            result.push(
                &group_key[..keys.len()],
                aggregates
                    .iter()
                    .zip(&state)
                    .map(|(aggregate, state)| match aggregate {
                        SpillAggregate::Count { .. } => Ok(Cell::Count(state.count)),
                        SpillAggregate::Sum { .. } => match state.sum {
                            Some(value) => i64::try_from(value)
                                .map(Cell::Integer)
                                .map_err(|_| overflow()),
                            None => Ok(Cell::Null),
                        },
                    }),
            )?;
        }
        drop(scan);
        drop(anchor);
        drop(sorted);
        Ok(Self {
            id: nabedra_rt::ids::uuid_v4(),
            result: result.finish()?,
            aggregates,
        })
    }

    pub(crate) fn start(&self) -> GroupSpillCursor {
        GroupSpillCursor {
            id: self.id,
            offset: 0,
        }
    }

    pub(crate) fn collect(
        &self,
        bytes: usize,
        workspace_bytes: usize,
    ) -> Result<Vec<u8>, JoinError> {
        let bounds = PageBounds {
            rows: usize::MAX,
            bytes,
            workspace_bytes,
        };
        let page = self.read_page(self.start(), bounds)?;
        if page.next.is_some() {
            return Err(limit("join output exceeds the full-result byte budget"));
        }
        Ok(page.json)
    }

    pub(crate) fn read_page(
        &self,
        cursor: GroupSpillCursor,
        bounds: PageBounds,
    ) -> Result<GroupSpillPage, JoinError> {
        if cursor.id != self.id {
            return Err(corrupt());
        }
        if bounds.rows == 0
            || bounds.bytes < 2
            || self
                .result
                .limits
                .reader_bytes(1)?
                .checked_add(bounds.bytes)
                .is_none_or(|bytes| bytes > bounds.workspace_bytes)
        {
            return Err(limit("local grouped join page exceeds workspace"));
        }
        let mut input = self.result.reader()?;
        let mut offset = cursor.offset;
        encode_page(bounds, |json, rows| {
            if !input.read_at(offset)? {
                return Ok((None, false));
            }
            let row = input.record();
            let values = GroupValues {
                aggregates: self.aggregates,
                cells: row.values,
            };
            let added = append_json(
                json,
                rows,
                bounds.bytes,
                &GroupRow {
                    key: row.keys,
                    values,
                },
            )?;
            if added {
                offset = input.next();
            }
            Ok((
                Some(GroupSpillCursor {
                    id: self.id,
                    offset,
                }),
                added,
            ))
        })
        .map(|(json, rows, next)| GroupSpillPage { json, rows, next })
    }
}

#[derive(Serialize)]
struct GroupRow<'a> {
    key: Cells<'a>,
    values: GroupValues<'a>,
}

struct GroupValues<'a> {
    aggregates: &'a [SpillAggregate<'a>],
    cells: Cells<'a>,
}

impl Serialize for GroupValues<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_map(Some(self.aggregates.len()))?;
        for (aggregate, value) in self.aggregates.iter().zip(self.cells) {
            output.serialize_entry(aggregate.label(), &value)?;
        }
        output.end()
    }
}
