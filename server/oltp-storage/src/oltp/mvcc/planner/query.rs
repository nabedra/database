use super::*;
use super::{index::IndexChoice, query_metrics::AccessKind};
use crate::oltp::mvcc::{
    catalog::{decode_canonical, primary},
    store::scan::{ScanDomain, ScanPage, ScanRequest},
};
use crate::{
    oltp::{
        pool::{ByteClass, ScratchLease},
        read_attempt::ScheduledReadError,
    },
    protocol::{PlanPayload, Scalar},
    query_semantics,
};
use nabedra_oltp_types::{authority::ReadScope, owned::OwnedCommand, types::ReadTs};
use nabedra_protocol::plan_query::{Part, Place};
use serde::{Serialize, ser::SerializeSeq};
use std::{
    cmp::Ordering,
    collections::{BTreeSet, BinaryHeap},
};
mod answer;
pub(super) mod lower;
mod routing;
pub(super) mod schedule;
use answer::{Answer, header_bytes, row_bytes};
use lower::{RowQuery, TailStep, compare_by, lower};
use routing::{
    PrimaryConstraint, PrimaryRange, RoutingCursor, checked_scope_increment, validate_route,
};
use schedule::QueryExecution;

/// What a response holds besides its data.
const BODY_BYTES: usize = protocol::MAX_BODY_BYTES - 128;

enum QueryAccess {
    Empty,
    Point {
        key: Key,
        group: GroupIdentity,
    },
    Scan {
        bounds: PrimaryRange,
        index: Option<Arc<IndexChoice>>,
    },
}

impl QueryAccess {
    fn kind(&self) -> AccessKind {
        match self {
            Self::Empty => AccessKind::Empty,
            Self::Point { .. } => AccessKind::Point,
            Self::Scan {
                index: Some(index), ..
            } if index.cover.is_some() => AccessKind::CoveringIndex,
            Self::Scan { index: Some(_), .. } => AccessKind::SecondaryIndex,
            Self::Scan { bounds, .. } if bounds.bounded() => AccessKind::PrimaryRange,
            Self::Scan { .. } => AccessKind::PrimaryScan,
        }
    }
}

struct OrderingContext {
    table: OwnedRecord<TableRecord>,
    query: Arc<RowQuery>,
    _owner: Arc<ScratchLease>,
}
impl OrderingContext {
    fn key<'a>(&self, row: &'a Row) -> &'a Scalar {
        &row[&self.table.descriptor.key]
    }
}
enum RowView {
    Base(OwnedRecord<Row>),
    Cover(OwnedRecord<super::index::IndexPayload>),
}
impl std::ops::Deref for RowView {
    type Target = Row;
    fn deref(&self) -> &Row {
        match self {
            Self::Base(r) => r,
            Self::Cover(r) => &r.cover,
        }
    }
}
struct Item {
    row: RowView,
    /// Its values in the answer, encoded.
    bytes: usize,
    order: Arc<OrderingContext>,
}
impl PartialEq for Item {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for Item {}
impl PartialOrd for Item {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Item {
    fn cmp(&self, o: &Self) -> Ordering {
        compare_by(&self.order.query.order, &self.row, &o.row).then_with(|| {
            query_semantics::compare(self.order.key(&self.row), self.order.key(&o.row))
        })
    }
}
/// The last row that was already given or skipped.
struct After {
    key: Scalar,
    /// None when the key alone is the order.
    row: Option<RowView>,
}
/// One walk over the rows of a query, which keeps the first ones in its order.
struct Pass {
    heap: BinaryHeap<Item>,
    /// Encoded bytes of the rows in the heap, and how many can be there.
    bytes: usize,
    budget: usize,
    cap: usize,
    /// No row from this one on can be kept, because one before it didn't fit.
    cut: Option<Item>,
    /// The result goes on after `cap` rows, so whether there is another row matters.
    goes_on: bool,
    after: Option<Arc<After>>,
    matched: u64,
    /// In a count, the rows after which more change nothing.
    enough: Option<u64>,
    count: bool,
    cover: Option<Arc<BTreeSet<String>>>,
    visited_shards: u64,
    order: Arc<OrderingContext>,
    _container: Arc<ScratchLease>,
}
impl Pass {
    fn accept(&mut self, row: RowView) -> Result<(), ProtocolError> {
        let table = &self.order.table.descriptor;
        if let Some(fields) = &self.cover {
            if fields
                .iter()
                .any(|field| !row.contains_key(field) && !table.is_nullable(field))
            {
                return Err(failure(
                    ErrorCode::StorageUnavailable,
                    "incomplete covering index",
                ));
            }
            for (column, value) in row.iter() {
                let ty = table.schema.get(column).ok_or_else(not_found)?;
                if !matches!(value, Scalar::Null) || !table.is_nullable(column) {
                    protocol::validate_scalar(value, ty)?;
                }
            }
        } else {
            protocol::validate_row(&row, table, protocol::RowMode::Complete)?;
        }
        let query = &self.order.query;
        if query
            .filter
            .as_ref()
            .is_some_and(|filter| !filter.matches(&row))
        {
            return Ok(());
        }
        if let Some(after) = &self.after {
            let order = after
                .row
                .as_ref()
                .map_or(Ordering::Equal, |last| compare_by(&query.order, &row, last))
                .then_with(|| query_semantics::compare(self.order.key(&row), &after.key));
            if order != Ordering::Greater {
                return Ok(());
            }
        }
        self.matched = self
            .matched
            .checked_add(1)
            .ok_or_else(|| failure(ErrorCode::LimitExceeded, "count exceeds u64 representation"))?;
        if self.count {
            return Ok(());
        }
        let item = Item {
            bytes: row_bytes(&query.output, &row),
            row,
            order: self.order.clone(),
        };
        if self.cut.as_ref().is_some_and(|cut| item >= *cut) {
            return Ok(());
        }
        self.bytes = self.bytes.saturating_add(item.bytes);
        self.heap.push(item);
        while self.heap.len() > self.cap || (self.bytes > self.budget && self.heap.len() > 1) {
            let worst = self.heap.pop().expect("a heap over its size");
            self.bytes = self.bytes.saturating_sub(worst.bytes);
            self.cut = Some(worst);
        }
        Ok(())
    }

    fn counted(&self) -> bool {
        self.count && self.enough.is_some_and(|enough| self.matched >= enough)
    }

    /// When rows come by key: no row after this key can change what the pass keeps.
    fn last_key(&self) -> Option<&Scalar> {
        match &self.cut {
            Some(cut) => Some(self.order.key(&cut.row)),
            None if !self.goes_on && self.heap.len() == self.cap => {
                self.heap.peek().map(|worst| self.order.key(&worst.row))
            }
            None => None,
        }
    }
}
struct Cursor {
    key: MvccKey,
    owner: Arc<ScratchLease>,
}

enum ScanShard {
    New(OwnedRecord<RoutingPage>, usize),
    Continue(Arc<ParticipantHandle>, Cursor),
}
struct ScanInputs {
    /// The moment the rows are read at.
    pin: PinnedCatalog,
    /// The moment the request holds. A later part of a result reads an earlier one.
    held: ReadTs,
    table_id: Uuid,
    binding: RequestBinding,
    choice: Option<Arc<IndexChoice>>,
    bounds: PrimaryRange,
    /// Every shard gives its rows by key.
    by_key: bool,
    execution: Arc<QueryExecution>,
}
struct ScannedPage {
    first: bool,
    participant: Arc<ParticipantHandle>,
    response: OwnedCommand<ScanPage>,
}
/// What the scan of a shard does after one of its pages.
enum Onward {
    Next(Cursor),
    ShardDone,
    /// Nor can a shard with later keys add anything.
    RowsDone,
    CountDone,
}

fn bound_label<T>(bound: &Option<(T, bool)>) -> &'static str {
    match bound {
        None => "unbounded",
        Some((_, true)) => "inclusive",
        Some((_, false)) => "exclusive",
    }
}

fn not_a_next() -> ProtocolError {
    failure(
        ErrorCode::ValidationError,
        "\"next\" is the text of the answer before it, and this isn't one",
    )
}

/// A read of one table: at which moment, for which request, and how.
pub(super) struct Reading {
    pub(super) pin: PinnedCatalog,
    pub(super) held: ReadTs,
    pub(super) table: OwnedRecord<TableRecord>,
    pub(super) binding: RequestBinding,
}

impl NativePlanner {
    /// The moment a query reads: the one of its request, or that of the parts before it.
    pub(super) fn query_pin(
        pin: &PinnedCatalog,
        query: &PlanPayload,
    ) -> Result<PinnedCatalog, ProtocolError> {
        let mut pin = pin.clone();
        if let Some(part) = &query.part {
            let read_ts = ReadTs::new(part.read_ts).map_err(|_| not_a_next())?;
            if read_ts > pin.read_ts {
                return Err(not_a_next());
            }
            pin.read_ts = read_ts;
        }
        Ok(pin)
    }

    async fn lowered(
        &self,
        table: &OwnedRecord<TableRecord>,
        query: &PlanPayload,
        owner: &Arc<ScratchLease>,
    ) -> Result<Arc<RowQuery>, ProtocolError> {
        let (plan, table) = (query.plan.clone(), table.clone());
        self.cpu(owner.clone(), move || {
            lower(plan.plan(), &table.descriptor).map(Arc::new)
        })
        .await
    }

    async fn query_access(
        &self,
        pin: &PinnedCatalog,
        table: OwnedRecord<TableRecord>,
        query: Arc<RowQuery>,
        count: bool,
        owner: Arc<ScratchLease>,
    ) -> Result<QueryAccess, PlanError> {
        match PrimaryConstraint::of(&query, &table.descriptor.key) {
            PrimaryConstraint::Empty => Ok(QueryAccess::Empty),
            PrimaryConstraint::Point(key) => {
                match self.catalog.route(pin, table.descriptor.id, &key).await? {
                    RouteRead::Route { page, index } => {
                        let route = &page.shards[index];
                        validate_route(&table, route)?;
                        Ok(QueryAccess::Point {
                            key,
                            group: route.group.clone(),
                        })
                    }
                    RouteRead::Blocked(intent) => Err(PlanError::Blocked(intent)),
                    RouteRead::Missing => Err(not_found().into()),
                }
            }
            PrimaryConstraint::Range(bounds) => {
                let index = self
                    .choose_index(pin, table, query, count, bounds.bounded(), owner)
                    .await?
                    .map(Arc::new);
                Ok(QueryAccess::Scan { bounds, index })
            }
        }
    }

    pub(super) async fn explain(
        &self,
        reading: Reading,
        query: PlanPayload,
        owner: Arc<ScratchLease>,
    ) -> Result<ChargedBytes, PlanError> {
        let Reading { pin, table, .. } = &reading;
        let query = self.lowered(table, &query, &owner).await?;
        let access = self
            .query_access(pin, table.clone(), query.clone(), false, owner.clone())
            .await?;
        let mut shards = 0;
        let mut first = None;
        let mut last = None;
        let mut pages = 0;
        if let QueryAccess::Scan { bounds, .. } = &access {
            let mut routes = RoutingCursor::open(&self.catalog, table, pin, bounds).await?;
            while let Some((page, index)) = routes.next().await? {
                let group = page.shards[index].group.group_id;
                first.get_or_insert(group);
                last = Some(group);
                shards = checked_scope_increment(shards)?;
            }
            pages = routes.pages_read;
        }
        let read_ts = pin.read_ts.get();
        let table = table.clone();
        let shared = self.catalog.resources().clone();
        Ok(self.cpu(owner, move || {
            use std::fmt::Write;
            let key = &table.descriptor.key;
            let (access, scope, merge, data_reads) = match access {
                QueryAccess::Empty => ("empty result".into(), "shards 0".into(), "none".into(), false),
                QueryAccess::Point { group, .. } => (
                    format!("primary point seek on {key}"),
                    format!("shards 1; owning shard {}", group.group_id),
                    "none; one candidate".into(),
                    true,
                ),
                QueryAccess::Scan { bounds, index } => {
                    let access = match index {
                        Some(index) => format!(
                            "secondary {} {}; composite-prefix {}; lower {}; upper {}; covering {}",
                            index.record.definition.name,
                            if index.seeks() { "seek" } else { "scan" },
                            index.equality.len(),
                            bound_label(&index.lower),
                            bound_label(&index.upper),
                            index.cover.is_some(),
                        ),
                        None if bounds.bounded() => format!("primary range seek on {key}"),
                        None => format!("primary scan on {key}"),
                    };
                    let mut scope = format!(
                        "shards {shards}; primary-key lower {}, upper {}; linked routing pages read {pages}",
                        bound_label(&bounds.lower), bound_label(&bounds.upper),
                    );
                    if let (Some(first), Some(last)) = (first, last) {
                        let _ = write!(scope, "; first shard {first}; last shard {last}");
                    }
                    let candidates = query
                        .limit
                        .map_or(u64::MAX, |limit| limit.saturating_add(query.skip))
                        .min(protocol::MAX_RESULT_ROWS as u64);
                    let mut merge = format!("bounded top-k ({candidates} candidates); ");
                    for order in &query.order {
                        let _ = write!(
                            merge,
                            "{} {}{}, ",
                            order.column,
                            if order.descending { "descending" } else { "ascending" },
                            if order.empty_first { " with empty first" } else { "" },
                        );
                    }
                    if query.order.is_empty() {
                        let _ = write!(merge, "primary key {key} ascending");
                    } else {
                        merge.truncate(merge.len() - 2);
                        merge.push_str("; primary-key ascending ties");
                    }
                    if !query.tail.is_empty() {
                        let _ = write!(merge, "; then {} steps in memory", query.tail.len());
                    }
                    (access, scope, merge, shards > 0)
                }
            };
            let residual = if data_reads && query.filter.is_some() { "exact predicate" } else { "none" };
            let data = if data_reads { "; Data leader quorum/applied barrier" } else { "" };
            let explanation = format!(
                "engine oltp; replicated MVCC\naccess {access}\nscope {scope}\nresidual {residual}\nmerge {merge}\nconsistency pinned timestamp {read_ts}; schema epoch {}; routing epoch {}; Catalog leader quorum/applied barrier{data}",
                table.schema_epoch, table.routing_epoch,
            );
            shared.encode(&explanation, BODY_BYTES)
        }).await?)
    }

    pub(super) async fn count(
        &self,
        reading: Reading,
        query: PlanPayload,
        owner: Arc<ScratchLease>,
    ) -> Result<ChargedBytes, PlanError> {
        let mut walk = self.walk(reading, &query, true, owner).await?;
        let rows = if walk.query.tail.is_empty() {
            let enough = walk
                .query
                .limit
                .map(|limit| limit.saturating_add(walk.query.skip));
            let pass = self.pass(&mut walk, None, 0, enough).await?;
            pass.matched
                .min(enough.unwrap_or(u64::MAX))
                .saturating_sub(walk.query.skip)
        } else {
            self.after_tail(&mut walk).await?.len() as u64
        };
        let shared = self.catalog.resources().clone();
        let metrics = self.query_metrics.clone();
        Ok(self
            .cpu(walk.owner.clone(), move || {
                let result = shared.encode(&rows, BODY_BYTES)?;
                walk.record(&metrics, true);
                Ok(result)
            })
            .await?)
    }

    /// One part of a result: as many rows as fit in an answer, and what asks for the rest.
    pub(super) async fn collect(
        &self,
        reading: Reading,
        query: PlanPayload,
        owner: Arc<ScratchLease>,
    ) -> Result<ChargedBytes, PlanError> {
        let mut walk = self.walk(reading, &query, false, owner).await?;
        let part = query.part.as_deref();
        let limit = part.map_or(walk.query.limit, |part| part.left);
        let mut given = 0;
        let (rows, more) = if walk.query.tail.is_empty() {
            let (after, skip) = match part.map(|part| &part.from) {
                None => (None, walk.query.skip),
                Some(Place::After(key)) => (Some(self.after(&walk, key).await?), 0),
                Some(Place::Rows(_)) => return Err(not_a_next().into()),
            };
            self.rows(&mut walk, after, skip, limit).await?
        } else {
            given = match part.map(|part| &part.from) {
                None => 0,
                Some(Place::Rows(given)) => *given,
                Some(Place::After(_)) => return Err(not_a_next().into()),
            };
            let mut rows = self.after_tail(&mut walk).await?;
            let start = usize::try_from(given).unwrap_or(usize::MAX).min(rows.len());
            rows.drain(..start);
            (rows, false)
        };
        let shared = self.catalog.resources().clone();
        let metrics = self.query_metrics.clone();
        Ok(self
            .cpu(walk.owner.clone(), move || {
                let (mut rows, mut more) = (rows, more);
                let tail = !walk.query.tail.is_empty();
                let mut bytes = header_bytes(&walk.query.output)
                    + rows.iter().map(|item| item.bytes).sum::<usize>();
                let next = |last: &Item| {
                    query.next_bytes()
                        + match walk.order.key(&last.row) {
                            Scalar::Utf8(key) if !tail => key.len().saturating_mul(2),
                            _ => 0,
                        }
                };
                // Where the last rows don't fit, the next part has them.
                while rows.len() > 1
                    && bytes
                        + rows
                            .last()
                            .filter(|_| more || bytes > BODY_BYTES)
                            .map_or(0, next)
                        > BODY_BYTES
                {
                    bytes -= rows.pop().map_or(0, |item| item.bytes);
                    more = true;
                }
                let next = match rows.last() {
                    Some(last) if more => Some(
                        query.next(&Part {
                            read_ts: walk.reading.pin.read_ts.get(),
                            left: limit
                                .filter(|_| !tail)
                                .map(|limit| limit.saturating_sub(rows.len() as u64)),
                            from: if tail {
                                Place::Rows(given + rows.len() as u64)
                            } else {
                                Place::After(walk.order.key(&last.row).clone())
                            },
                        })?,
                    ),
                    _ => None,
                };
                let result = shared.encode(
                    &Answer {
                        output: &walk.query.output,
                        rows: &rows,
                        next: next.as_deref(),
                    },
                    BODY_BYTES,
                )?;
                walk.record(&metrics, false);
                Ok(result)
            })
            .await?)
    }

    async fn walk(
        &self,
        reading: Reading,
        query: &PlanPayload,
        count: bool,
        owner: Arc<ScratchLease>,
    ) -> Result<Walk, PlanError> {
        let lowered = self.lowered(&reading.table, query, &owner).await?;
        let access = self
            .query_access(
                &reading.pin,
                reading.table.clone(),
                lowered.clone(),
                count && lowered.tail.is_empty(),
                owner.clone(),
            )
            .await?;
        let execution = match access {
            QueryAccess::Scan { .. } => Some(
                self.query_scheduler
                    .begin(reading.binding, self.catalog.resources())?,
            ),
            _ => None,
        };
        // Rows that another step still changes don't have to fit in the answer.
        let budget = if lowered.tail.is_empty() {
            BODY_BYTES
                .saturating_sub(header_bytes(&lowered.output))
                .saturating_sub(query.next_bytes())
        } else {
            usize::MAX
        };
        Ok(Walk {
            order: Arc::new(OrderingContext {
                table: reading.table.clone(),
                query: lowered.clone(),
                _owner: owner.clone(),
            }),
            reading,
            query: lowered,
            access,
            execution,
            budget,
            visited_shards: 0,
            owner,
        })
    }

    /// Where the part before this one ended.
    async fn after(&self, walk: &Walk, key: &Scalar) -> Result<After, PlanError> {
        let table = &walk.reading.table.descriptor;
        protocol::validate_scalar(key, &table.schema[&table.key]).map_err(|_| not_a_next())?;
        let row = if walk.query.order.is_empty() {
            None
        } else {
            let (pin, key) = (&walk.reading.pin, crate::oltp::codec::scalar_key(key));
            let (participant, _) = self.route(pin, table.id, &key, None).await?;
            let (_, row) = self.row_on(pin, table.id, &key, &participant).await?;
            Some(RowView::Base(row.ok_or_else(not_a_next)?))
        };
        Ok(After {
            key: key.clone(),
            row,
        })
    }

    /// The first rows after `after` and `skip`, and whether there are more.
    async fn rows(
        &self,
        walk: &mut Walk,
        after: Option<After>,
        mut skip: u64,
        limit: Option<u64>,
    ) -> Result<(Vec<Item>, bool), PlanError> {
        let mut after = after.map(Arc::new);
        loop {
            let wanted = limit.unwrap_or(u64::MAX).saturating_add(skip);
            if limit == Some(0) {
                return Ok((Vec::new(), false));
            }
            let cap = wanted.min(protocol::MAX_RESULT_ROWS as u64) as usize;
            let pass = self.pass(walk, after.take(), cap, Some(wanted)).await?;
            let more = pass.cut.is_some() && (pass.heap.len() as u64) < wanted;
            let few = pass.heap.len() <= 128;
            let sorted = move || {
                let mut rows = pass.heap.into_vec();
                rows.sort_unstable();
                Ok(rows)
            };
            // Moving a few rows to a query thread takes longer than sorting them.
            let mut rows = if few {
                sorted()?
            } else {
                self.cpu(walk.owner.clone(), sorted).await?
            };
            if skip < rows.len() as u64 {
                rows.drain(..skip as usize);
                return Ok((rows, more));
            }
            if !more {
                return Ok((Vec::new(), false));
            }
            // All of these are skipped, so go on behind them.
            skip -= rows.len() as u64;
            let last = rows.pop().ok_or_else(not_found)?;
            after = Some(Arc::new(After {
                key: walk.order.key(&last.row).clone(),
                row: (!walk.query.order.is_empty()).then_some(last.row),
            }));
        }
    }

    /// The result of a query whose first limit isn't its last step.
    async fn after_tail(&self, walk: &mut Walk) -> Result<Vec<Item>, PlanError> {
        let (skip, limit) = (walk.query.skip, walk.query.limit);
        // One row more than fits tells a result that is just as large from a larger one.
        let most = limit
            .unwrap_or(u64::MAX)
            .min(protocol::MAX_RESULT_ROWS as u64 + 1);
        let (mut rows, mut more) = self.rows(walk, None, skip, Some(most)).await?;
        while more {
            let last = rows.last().ok_or_else(not_found)?;
            let after = self.after(walk, &walk.order.key(&last.row).clone()).await?;
            let left = most - rows.len() as u64;
            let (mut next, further) = self.rows(walk, Some(after), 0, Some(left)).await?;
            rows.append(&mut next);
            more = further;
        }
        if rows.len() > protocol::MAX_RESULT_ROWS {
            return Err(failure(
                ErrorCode::LimitExceeded,
                "a step after a limit of more than 10000 rows needs an OLAP table",
            )
            .into());
        }
        let query = walk.query.clone();
        Ok(self
            .cpu(walk.owner.clone(), move || {
                for step in &query.tail {
                    match step {
                        TailStep::Where(condition) => {
                            rows.retain(|item| condition.matches(&item.row));
                        }
                        TailStep::Sort(order) => {
                            rows.sort_by(|a, b| compare_by(order, &a.row, &b.row));
                        }
                        TailStep::Limit { rows: most, skip } => {
                            let bound = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
                            rows.drain(..bound(*skip).min(rows.len()));
                            rows.truncate(bound(*most));
                        }
                    }
                }
                Ok(rows)
            })
            .await?)
    }

    /// Walk the rows once. With `cap` 0 they are only counted, and `wanted` is when to stop.
    async fn pass(
        &self,
        walk: &mut Walk,
        after: Option<Arc<After>>,
        cap: usize,
        wanted: Option<u64>,
    ) -> Result<Pass, PlanError> {
        let count = cap == 0;
        let shared = self.catalog.resources();
        let reading = &walk.reading;
        let table = &reading.table;
        // A point has one row at most.
        let room = match (count, &walk.access) {
            (true, _) => 0,
            (false, QueryAccess::Scan { .. }) => cap + 1,
            (false, _) => 1,
        };
        let container = Arc::new(
            shared.reserve_scratch(
                ByteClass::Data,
                room.checked_mul(std::mem::size_of::<Item>() * 2)
                    .and_then(|n| n.checked_add(4096))
                    .ok_or_else(not_found)?,
            )?,
        );
        let mut heap = BinaryHeap::new();
        heap.try_reserve_exact(room)
            .map_err(|_| failure(ErrorCode::LimitExceeded, "top-k metadata exceeds memory"))?;
        let mut state = Pass {
            heap,
            bytes: 0,
            budget: walk.budget,
            cap,
            cut: None,
            goes_on: !count && wanted.is_none_or(|wanted| wanted > cap as u64),
            after,
            matched: 0,
            enough: wanted.filter(|_| count),
            count,
            cover: None,
            visited_shards: 0,
            order: walk.order.clone(),
            _container: container,
        };
        #[cfg(any(test, feature = "test-hooks"))]
        if count && crate::oltp::test_hooks::growth::count_overflow_requested(reading.held.get()) {
            state.matched = u64::MAX - 1;
        }
        let (bounds, choice) = match &walk.access {
            QueryAccess::Empty => return Ok(state),
            QueryAccess::Point { key, group } => {
                let participant = self.resolver.participant(group).await?;
                state.visited_shards = 1;
                let (_, row) = self
                    .row_on(&reading.pin, table.descriptor.id, key, &participant)
                    .await?;
                if let Some(row) = row {
                    state = self
                        .accept_rows(state, vec![RowView::Base(row)], walk.owner.clone())
                        .await?;
                }
                walk.visited_shards = walk.visited_shards.saturating_add(1);
                return Ok(state);
            }
            QueryAccess::Scan { bounds, index } => (bounds, index),
        };
        state.cover = choice.as_ref().and_then(|c| c.cover.clone());
        let has_base_lookup = choice.as_ref().is_some_and(|c| c.cover.is_none());
        let mut bounds = bounds.clone();
        if walk.query.order.is_empty()
            && let Some(after) = &state.after
        {
            bounds.start_after(crate::oltp::codec::scalar_key(&after.key));
            if bounds.has_no_keys() {
                return Ok(state);
            }
        }
        let input = Arc::new(ScanInputs {
            pin: reading.pin.clone(),
            held: reading.held,
            table_id: table.descriptor.id,
            binding: reading.binding,
            by_key: walk.query.order.is_empty()
                && choice.as_ref().is_none_or(|choice| choice.complete),
            choice: choice.clone(),
            bounds,
            execution: walk.execution.clone().ok_or_else(not_found)?,
        });
        let owner = &walk.owner;
        let mut routes =
            RoutingCursor::open(&self.catalog, table, &reading.pin, &input.bounds).await?;
        let mut pages = self.query_scheduler.pages(!has_base_lookup);
        let mut routes_done = false;
        let result = async {
            while !routes_done || !pages.is_empty() {
                tokio::select! {
                    route = routes.next(), if !routes_done && pages.can_start() => {
                        if let Some((page, index)) = route? {
                            pages.start(self.clone().scan_next(input.clone(), ScanShard::New(page, index)));
                        } else {
                            routes_done = true;
                        }
                    }
                    page = pages.next(), if !pages.is_empty() => {
                        let page = page?;
                        if page.first {
                            state.visited_shards = checked_scope_increment(state.visited_shards)?;
                        }
                        let participant = page.participant.clone();
                        let (next, onward) = self
                            .reduce_page(state, page, &input, owner.clone())
                            .await?;
                        state = next;
                        match onward {
                            Onward::Next(cursor) => {
                                #[cfg(any(test, feature = "test-hooks"))]
                                crate::oltp::test_hooks::transaction_checkpoint(
                                    "scan-page",
                                    input.binding.request_id,
                                    &state.matched,
                                ).await;
                                pages.start(self.clone().scan_next(
                                    input.clone(), ScanShard::Continue(participant, cursor),
                                ));
                            }
                            Onward::ShardDone => {}
                            Onward::RowsDone => routes_done = true,
                            Onward::CountDone => break,
                        }
                    }
                }
            }
            Ok::<_, PlanError>(state)
        }
        .await;
        // A blocked intent, limit, or failure stops new dispatch. Previously
        // dispatched pages still own their work through authenticated settlement.
        pages.settle().await;
        let state = result?;
        walk.visited_shards = walk.visited_shards.saturating_add(state.visited_shards);
        Ok(state)
    }

    async fn scan_next(
        self,
        input: Arc<ScanInputs>,
        shard: ScanShard,
    ) -> Result<ScannedPage, PlanError> {
        let grant = input.execution.reserve_page().await?;
        let first = matches!(&shard, ScanShard::New(_, _));
        let (participant, cursor) = match shard {
            ScanShard::New(page, index) => (
                self.resolver.participant(&page.shards[index].group).await?,
                None,
            ),
            ScanShard::Continue(participant, cursor) => (participant, Some(cursor)),
        };
        let key_bytes = |field: &Option<(Key, bool)>| match field {
            Some((Key::Utf8(value), _)) => value.capacity(),
            _ => 0,
        };
        let bound_bytes = match &input.choice {
            Some(choice) => {
                choice.equality.capacity()
                    * std::mem::size_of::<crate::oltp::mvcc::index::IndexValue>()
                    + choice
                        .equality
                        .iter()
                        .map(crate::oltp::mvcc::index::IndexValue::heap_bytes)
                        .sum::<usize>()
                    + choice.lower.as_ref().map_or(0, |(v, _)| v.heap_bytes())
                    + choice.upper.as_ref().map_or(0, |(v, _)| v.heap_bytes())
            }
            None => key_bytes(&input.bounds.lower) + key_bytes(&input.bounds.upper),
        };
        let _request = self.catalog.resources().reserve_scratch(
            ByteClass::Data,
            bound_bytes + cursor.as_ref().map_or(0, |cursor| cursor.key.heap_bytes()) + 4096,
        )?;
        let scope = ReadScope {
            request: input.binding,
            authority: input.pin.authority,
            read_ts: input.held,
        };
        let mut max_bytes = 1 << 20;
        let response = loop {
            let request = ScanRequest {
                domain: match &input.choice {
                    Some(c) => ScanDomain::Index {
                        table_id: input.table_id,
                        index_id: c.record.definition.index_id,
                        equality: c.equality.clone(),
                        complete: c.complete,
                        lower: c.lower.clone(),
                        upper: c.upper.clone(),
                    },
                    None => ScanDomain::Rows {
                        table_id: input.table_id,
                    },
                },
                read_ts: input.held,
                as_of: (input.pin.read_ts != input.held).then_some(input.pin.read_ts),
                after: cursor.as_ref().map(|cursor| cursor.key.clone()),
                after_owner: cursor.as_ref().map(|cursor| cursor.owner.clone()),
                lower: if input.choice.is_none() {
                    input.bounds.lower.clone()
                } else {
                    None
                },
                upper: if input.choice.is_none() {
                    input.bounds.upper.clone()
                } else {
                    None
                },
                max_items: 128,
                max_bytes,
            };
            match participant.scheduled_scan_page(scope, request).await {
                Ok(response) => break response,
                Err(ScheduledReadError::Settled(error))
                    if max_bytes < super::super::MAX_FIXED_COMMAND_BYTES
                        && error.code == ErrorCode::LimitExceeded
                        && error.message
                            == crate::oltp::mvcc::store::scan::SCAN_RECORD_TOO_WIDE =>
                {
                    max_bytes = super::super::MAX_FIXED_COMMAND_BYTES;
                }
                Err(ScheduledReadError::Settled(error)) => return Err(error.into()),
                Err(ScheduledReadError::Uncertain { cause, read }) => {
                    input.execution.quarantine(read, grant);
                    return Err(cause.into());
                }
            }
        };
        Ok(ScannedPage {
            first,
            participant,
            response,
        })
    }

    async fn reduce_page(
        &self,
        mut state: Pass,
        page: ScannedPage,
        input: &ScanInputs,
        owner: Arc<ScratchLease>,
    ) -> Result<(Pass, Onward), PlanError> {
        let (records, exhausted) = match page.response.payload()? {
            ScanPage::Records { records, exhausted } => (records, *exhausted),
            ScanPage::Blocked { txn, manifest } => {
                return Err(PlanError::Blocked(IntentRef {
                    txn: *txn,
                    manifest: *manifest,
                }));
            }
        };
        let mut rows = Vec::with_capacity(records.len());
        for record in records.iter() {
            let Some(value) = &record.value else { continue };
            rows.push(if let Some(c) = &input.choice {
                let payload: OwnedRecord<super::index::IndexPayload> =
                    decode_canonical(self.catalog.resources(), value.clone()).await?;
                if c.cover.is_some() {
                    RowView::Cover(payload)
                } else {
                    let MvccKey::IndexEntry { primary_key, .. } = &record.key else {
                        return Err(not_found().into());
                    };
                    let (version, base) = self
                        .row_on(&input.pin, input.table_id, primary_key, &page.participant)
                        .await?;
                    if version != payload.base_version.or(record.version) {
                        return Err(failure(
                            ErrorCode::StorageUnavailable,
                            "index/base version mismatch",
                        )
                        .into());
                    }
                    // A row that is looked up may be the last one a count needs.
                    let row = RowView::Base(base.ok_or_else(not_found)?);
                    state = self.accept_rows(state, vec![row], owner.clone()).await?;
                    if state.counted() {
                        return Ok((state, Onward::CountDone));
                    }
                    continue;
                }
            } else {
                RowView::Base(decode_canonical(self.catalog.resources(), value.clone()).await?)
            });
        }
        if !rows.is_empty() {
            state = self.accept_rows(state, rows, owner.clone()).await?;
            if state.counted() {
                return Ok((state, Onward::CountDone));
            }
        }
        if input.by_key
            && let Some(MvccKey::Row { primary_key, .. } | MvccKey::IndexEntry { primary_key, .. }) =
                records.last().map(|record| &record.key)
            && state.last_key().is_some_and(|last| {
                primary(primary_key, &crate::oltp::codec::scalar_key(last)) != Ordering::Less
            })
        {
            return Ok((state, Onward::RowsDone));
        }
        if exhausted {
            return Ok((state, Onward::ShardDone));
        }
        let last = records.last().ok_or_else(not_found)?;
        let charge = Arc::new(
            self.catalog
                .resources()
                .reserve_scratch(ByteClass::Data, last.key.heap_bytes() + 512)?,
        );
        let cursor = self
            .cpu(owner, move || {
                let ScanPage::Records { records, .. } = page.response.payload()? else {
                    return Err(not_found());
                };
                Ok(Cursor {
                    key: records.last().ok_or_else(not_found)?.key.clone(),
                    owner: charge,
                })
            })
            .await?;
        Ok((state, Onward::Next(cursor)))
    }
    async fn accept_rows(
        &self,
        mut state: Pass,
        rows: Vec<RowView>,
        owner: Arc<ScratchLease>,
    ) -> Result<Pass, PlanError> {
        Ok(self
            .cpu(owner, move || {
                for row in rows {
                    state.accept(row)?;
                    if state.counted() {
                        break;
                    }
                }
                Ok(state)
            })
            .await?)
    }
    pub(super) async fn list(
        &self,
        pin: &PinnedCatalog,
        owner: Arc<ScratchLease>,
    ) -> Result<ChargedBytes, PlanError> {
        let mut after = None;
        let mut after_owner = None;
        let mut tables: Vec<OwnedRecord<TableRecord>> = Vec::new();
        let mut bytes = 2usize;
        loop {
            let page = self
                .catalog
                .participant()
                .scan_page(ScanRequest {
                    domain: ScanDomain::CatalogNames,
                    read_ts: pin.read_ts,
                    as_of: None,
                    after,
                    after_owner,
                    lower: None,
                    upper: None,
                    max_items: 128,
                    max_bytes: super::super::MAX_FIXED_COMMAND_BYTES,
                })
                .await?;
            let ScanPage::Records { records, exhausted } = page.payload()? else {
                let ScanPage::Blocked { txn, manifest } = page.payload()? else {
                    unreachable!()
                };
                return Err(PlanError::Blocked(IntentRef {
                    txn: *txn,
                    manifest: *manifest,
                }));
            };
            for record in records.iter() {
                if let Some(raw) = &record.value {
                    let name: OwnedRecord<NameRecord> =
                        decode_canonical(self.catalog.resources(), raw.clone()).await?;
                    let (_, table) = value(self.catalog.describe(pin, name.table_id).await?)?;
                    let table = table.ok_or_else(not_found)?;
                    let copy = table.clone();
                    bytes = bytes
                        .checked_add(
                            self.cpu(owner.clone(), move || {
                                crate::oltp::query::check_body(
                                    &copy.descriptor,
                                    protocol::MAX_BODY_BYTES,
                                )
                            })
                            .await?
                                + 1,
                        )
                        .ok_or_else(not_found)?;
                    if bytes > protocol::MAX_BODY_BYTES - 128 {
                        return Err(failure(
                            ErrorCode::LimitExceeded,
                            "table listing exceeds response budget",
                        )
                        .into());
                    }
                    tables.try_reserve(1).map_err(|_| {
                        failure(
                            ErrorCode::LimitExceeded,
                            "table listing metadata allocation",
                        )
                    })?;
                    tables.push(table);
                }
            }
            if *exhausted {
                break;
            }
            let last = records.last().ok_or_else(not_found)?;
            let charge = Arc::new(
                self.catalog
                    .resources()
                    .reserve_scratch(ByteClass::Data, last.key.heap_bytes() + 512)?,
            );
            after = Some(last.key.clone());
            after_owner = Some(charge);
        }
        let shared = self.catalog.resources().clone();
        Ok(self
            .cpu(owner, move || {
                shared.encode(&TableList(&tables), protocol::MAX_BODY_BYTES - 128)
            })
            .await?)
    }
}
/// A query on its way: what it reads, how, and what it has seen.
struct Walk {
    reading: Reading,
    query: Arc<RowQuery>,
    access: QueryAccess,
    execution: Option<Arc<QueryExecution>>,
    order: Arc<OrderingContext>,
    /// Encoded bytes of the rows one part can have.
    budget: usize,
    visited_shards: u64,
    owner: Arc<ScratchLease>,
}
impl Walk {
    fn record(&self, metrics: &query_metrics::QueryMetrics, count: bool) {
        metrics.record(
            &self.reading.table.descriptor,
            &self.query,
            count,
            self.access.kind(),
            self.visited_shards,
        );
    }
}
struct TableList<'a>(&'a [OwnedRecord<TableRecord>]);
impl Serialize for TableList<'_> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut seq = s.serialize_seq(Some(self.0.len()))?;
        for t in self.0 {
            seq.serialize_element(&t.descriptor)?;
        }
        seq.end()
    }
}
