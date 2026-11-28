//! `SearchQuery` serving (contract-w2 2.4, worker rules 1-5; SearchLatest `StartQuery` and
//! `ServeRange`, SearchSnapshot `ServeRange`, SearchAssign `Serve`, IndexLifecycle `ServeRange`,
//! SearchRoute `AnswerLatest`/`AnswerSnapshot`). A range is served only if this worker holds it
//! whole under its current assignment and routing epoch, a column only by its incarnation id, a
//! `latest` read only once the range applied its barrier, and a cut only within the range's bound
//! and floor. `covered` is what the worker itself pinned, never an echo of the request. Every
//! ranking, the rerank, the rows and their selected columns come from one pin.
use super::{
    Phase, Worker,
    convert::{self, Invalid, Layout},
};
use crate::{
    oltp_replication::{
        search_rpc::{
            BarrierAnswer, BarrierRange, Candidate, Covered, FloorsReply, FloorsRequest,
            QueryClass, QueryReply, QueryRequest, ReadMode, Refusal, RowOut, StatsReply,
            StatsRequest, TextStats,
        },
        types::{AppliedPosition, ColumnId, CommitTs, GroupIdentity},
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use bytes::Bytes;
use nabedra_vector::{
    impact,
    index::ReadAt,
    runtime::{Budget, Class},
    types::{Error as IndexError, MAX_LIMIT, RangeId},
    worker::{NOT_SERVED, PinRequest, Ranking, TableQuery},
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use uuid::Uuid;

const MAX_RANGES: usize = 1024;
const MAX_RANKINGS: usize = 16;
const MAX_SELECT: usize = 256;
/// Snapshot interest lasts this long after the last snapshot query or `Floors`.
pub(crate) const INTEREST_MS: u64 = 60_000;

fn invalid(message: &'static str) -> ProtocolError {
    ProtocolError::new(ErrorCode::ValidationError, message, Outcome::NotApplied)
}

pub(crate) fn refusal(e: &IndexError) -> Refusal {
    let ts = |t: u64| CommitTs::new(t.max(1)).ok();
    match e {
        IndexError::NotHeld(_) => Refusal::NotHosted,
        IndexError::Behind { .. } | IndexError::Gap { .. } => Refusal::Behind,
        IndexError::CutTooOld { oldest } => {
            ts(*oldest).map_or(Refusal::NoFloor, |oldest| Refusal::CutTooOld { oldest })
        }
        IndexError::CutTooNew { newest: 0 } => Refusal::NoFloor,
        IndexError::CutTooNew { newest } => {
            ts(*newest).map_or(Refusal::NoFloor, |newest| Refusal::CutTooNew { newest })
        }
        IndexError::InvalidQuery(why) if *why == NOT_SERVED => Refusal::SchemaChanged,
        IndexError::OverBudget(_) => Refusal::OverBudget,
        IndexError::Overloaded | IndexError::Busy => Refusal::Overloaded,
        _ => Refusal::Unavailable,
    }
}

fn range_of(e: &IndexError) -> Option<RangeId> {
    match e {
        IndexError::NotHeld(r)
        | IndexError::Behind { range: r, .. }
        | IndexError::OutOfService { range: r, .. } => Some(*r),
        _ => None,
    }
}

/// A range the query may read: its group, routing epoch and span as this worker holds them.
#[derive(Clone)]
struct Held {
    id: RangeId,
    group: GroupIdentity,
    routing_epoch: u64,
    span: crate::oltp::mvcc::store::KeySpan,
    term: u64,
}

impl Worker {
    fn class(c: QueryClass) -> Class {
        match c {
            QueryClass::Interactive => Class::Interactive,
            QueryClass::Batch => Class::Batch,
            QueryClass::Exact => Class::Exact,
        }
    }

    /// The column a ranking names. By incarnation id only: a column of the same name under another
    /// id is another column (IndexLifecycle `ServeRange`).
    fn column(
        &self,
        layout: &Layout,
        names: &BTreeMap<ColumnId, String>,
        id: ColumnId,
    ) -> Option<ColumnId> {
        if layout.columns.contains_key(&id) {
            return Some(id);
        }
        let name = names.get(&id)?;
        let by_name = names
            .iter()
            .find(|(c, n)| *n == name && **c != id && layout.columns.contains_key(c));
        by_name
            .filter(|_| self.mutants.on("serve_by_name"))
            .map(|(c, _)| *c)
    }

    /// Sorts the requested ranges into those this worker may read and those it refuses; the
    /// third list is what a mutant answers as covered without reading it.
    fn sort_ranges(
        &self,
        table: Uuid,
        req: &[crate::oltp_replication::search_rpc::QueryRange],
    ) -> (Vec<Held>, Vec<(GroupIdentity, Refusal)>, Vec<Covered>) {
        let tables = self.tables();
        let t = tables.get(&table);
        let (mut held, mut refused, mut empty) = (Vec::new(), Vec::new(), Vec::new());
        for q in req {
            let id = convert::range_id(&q.group);
            let info = t
                .and_then(|t| t.ranges.get(&id))
                .filter(|i| i.group == q.group);
            let cover = || Covered {
                group: q.group.clone(),
                routing_epoch: q.routing_epoch,
                span: q.span.clone(),
                at: AppliedPosition {
                    term: 0,
                    node_id: 0,
                    index: 0,
                },
            };
            match info {
                None if self.mutants.on("old_replica_serves_empty") => empty.push(cover()),
                None => refused.push((q.group.clone(), Refusal::NotHosted)),
                Some(i) if i.routing_epoch != q.routing_epoch => {
                    refused.push((q.group.clone(), Refusal::StaleRoute))
                }
                Some(i) if i.phase != Phase::Ready && self.mutants.on("serve_before_whole") => {
                    empty.push(cover())
                }
                Some(i) if i.phase != Phase::Ready => {
                    refused.push((q.group.clone(), Refusal::Behind))
                }
                Some(i) => held.push(Held {
                    id,
                    group: i.group.clone(),
                    routing_epoch: i.routing_epoch,
                    span: i.span.clone(),
                    term: 0,
                }),
            }
        }
        (held, refused, empty)
    }

    /// The barrier of each range (SearchLatest `JoinBarrier` .. `RecvReply`), once more after a
    /// `NotLeader`. Ok: the position each range has to reach.
    async fn barrier_positions(
        self: &Arc<Self>,
        table: Uuid,
        ranges: &[Held],
        columns: &[ColumnId],
        deadline: Duration,
    ) -> (BTreeMap<RangeId, u64>, Vec<(GroupIdentity, Refusal)>) {
        let mut want = BTreeMap::new();
        let mut refused = Vec::new();
        let mut todo: Vec<Held> = ranges.to_vec();
        for attempt in 0..2 {
            let asks: Vec<_> = (todo.iter())
                .filter_map(|h| {
                    let leader = self.leader(&self.range(table, h.id)?)?;
                    Some((
                        leader,
                        BarrierRange {
                            group: h.group.clone(),
                            routing_epoch: h.routing_epoch,
                            columns: columns.to_vec(),
                        },
                    ))
                })
                .collect();
            let answers =
                match nabedra_rt::time::timeout(deadline, self.barriers.wait(table, asks)).await {
                    Ok(a) => a,
                    Err(_) => vec![None; todo.len()],
                };
            let mut again = Vec::new();
            for (h, answer) in todo.into_iter().zip(answers) {
                match answer {
                    Some(BarrierAnswer::At(p)) => {
                        let at = if self.mutants.on("serve_behind_barrier") {
                            0
                        } else {
                            p.index
                        };
                        want.insert(h.id, at);
                        self.update(table, h.id, |r| r.seen = r.seen.max(p.index));
                    }
                    Some(BarrierAnswer::NotLeader { hint }) if attempt == 0 => {
                        self.not_leader(table, h.id, hint);
                        again.push(h);
                    }
                    Some(BarrierAnswer::StaleRoute { .. }) => {
                        refused.push((h.group, Refusal::StaleRoute))
                    }
                    Some(BarrierAnswer::SchemaChanged { .. }) => {
                        refused.push((h.group, Refusal::SchemaChanged))
                    }
                    _ => refused.push((h.group, Refusal::Unavailable)),
                }
            }
            todo = again;
            if todo.is_empty() {
                break;
            }
        }
        (want, refused)
    }

    /// Waits until each range applied its barrier position, within the deadline.
    async fn reach(&self, table: Uuid, want: &BTreeMap<RangeId, u64>, deadline: Duration) -> bool {
        let start = nabedra_rt::time::now();
        let want = want.clone();
        loop {
            let w = want.clone();
            let done = self
                .on_core(table, Class::Interactive, move |t| {
                    w.iter().all(|(r, p)| t.applied(*r).is_ok_and(|a| a >= *p))
                })
                .await;
            if done.unwrap_or(false) {
                return true;
            }
            if nabedra_rt::time::elapsed(start) >= deadline {
                return false;
            }
            nabedra_rt::time::sleep(Duration::from_millis(2)).await;
        }
    }

    pub(crate) async fn query(
        self: &Arc<Self>,
        req: QueryRequest,
        vectors: Bytes,
    ) -> Result<(QueryReply, Bytes), ProtocolError> {
        if req.ranges.len() > MAX_RANGES
            || req.rankings.is_empty()
            || req.rankings.len() > MAX_RANKINGS
            || !(1..=MAX_LIMIT as u32).contains(&req.limit)
            || req.select.len() > MAX_SELECT
            || req.stats.len() > req.rankings.len()
            || !(0.0..=1.0).contains(&req.recall)
        {
            return Err(invalid("query out of bounds"));
        }
        let table = req.table_id;
        let deadline = Duration::from_millis(u64::from(req.budget.deadline_ms.clamp(1, 60_000)));
        let (mut held, mut refused, empty) = self.sort_ranges(table, &req.ranges);
        let queue = || {
            self.tables()
                .get(&table)
                .map_or(0, |t| self.cores.queued(t.core) as u32)
        };
        let built = {
            let tables = self.tables();
            tables.get(&table).map(|t| self.build(t, &req, &vectors))
        };
        let (q, columns) = match built {
            Some(Ok(built)) => built,
            Some(Err(Invalid(_))) if !held.is_empty() => {
                // A ranking on an incarnation this worker does not hold (DB-9, IndexLifecycle).
                refused.extend(held.drain(..).map(|h| (h.group, Refusal::SchemaChanged)));
                (
                    TableQuery {
                        rankings: Vec::new(),
                        limit: 1,
                        candidates: 1,
                        recall: 1.0,
                        exact: true,
                        filter: None,
                        rerank: None,
                    },
                    Vec::new(),
                )
            }
            Some(Err(Invalid(why))) if req.ranges.is_empty() => return Err(invalid(why)),
            Some(Err(_)) | None => (
                TableQuery {
                    rankings: Vec::new(),
                    limit: 1,
                    candidates: 1,
                    recall: 1.0,
                    exact: true,
                    filter: None,
                    rerank: None,
                },
                Vec::new(),
            ),
        };
        let mut reads: BTreeMap<RangeId, ReadAt> = BTreeMap::new();
        match &req.read {
            ReadMode::Latest if !held.is_empty() => {
                let (want, more) = self
                    .barrier_positions(table, &held, &columns, deadline)
                    .await;
                refused.extend(more);
                held.retain(|h| want.contains_key(&h.id));
                if !self.reach(table, &want, deadline).await {
                    // Some range did not catch up in time: the pin below refuses exactly those.
                }
                reads.extend(
                    want.iter()
                        .map(|(r, p)| (*r, ReadAt::Latest { barrier: *p })),
                );
            }
            ReadMode::Latest => {}
            ReadMode::Snapshot { cut } => {
                let until = nabedra_rt::time::unix_ms().saturating_add(INTEREST_MS);
                for h in &held {
                    self.update(table, h.id, |r| {
                        r.interest_until = r.interest_until.max(until)
                    });
                }
                reads.extend(held.iter().map(|h| (h.id, ReadAt::Cut(cut.get()))));
            }
        }
        let budget = Budget {
            cpu: req.budget.cpu_us.saturating_mul(1_000),
            io: req.budget.io_bytes,
            memory: req.budget.memory_bytes,
        };
        let exact = q.exact;
        let found = if reads.is_empty() || q.rankings.is_empty() {
            Ok((Vec::new(), Vec::new(), None))
        } else {
            let reads: Vec<(RangeId, ReadAt)> = reads.into_iter().collect();
            self.on_core(table, Self::class(req.class), move |t| {
                // Pins every range it can in one step; a range that cannot be read is refused alone.
                let mut reads = reads;
                let mut refused = Vec::new();
                loop {
                    let pin = t.pin(&PinRequest {
                        reads: &reads,
                        filter: q.filter.as_ref(),
                        columns: &columns,
                        exact,
                    });
                    match pin {
                        Ok(pin) => {
                            let at = pin.positions();
                            return (at, refused, Some(t.search(&pin, &q, budget)));
                        }
                        Err(e) => match range_of(&e) {
                            Some(r) if reads.iter().any(|(x, _)| *x == r) => {
                                reads.retain(|(x, _)| *x != r);
                                refused.push((r, refusal(&e)));
                                if reads.is_empty() {
                                    return (Vec::new(), refused, None);
                                }
                            }
                            _ => {
                                return (
                                    Vec::new(),
                                    reads.iter().map(|(r, _)| (*r, refusal(&e))).collect(),
                                    None,
                                );
                            }
                        },
                    }
                }
            })
            .await
            .map_err(|e| refusal(&e))
        };
        let groups: BTreeMap<RangeId, Held> = held.iter().map(|h| (h.id, h.clone())).collect();
        let (at, pin_refused, result) = match found {
            Ok(found) => found,
            Err(r) => (
                Vec::new(),
                groups.keys().map(|g| (*g, r.clone())).collect(),
                None,
            ),
        };
        refused.extend(
            pin_refused
                .into_iter()
                .filter_map(|(r, why)| Some((groups.get(&r)?.group.clone(), why))),
        );
        let mut covered: Vec<Covered> = (at.iter())
            .filter_map(|(r, pos)| {
                let h = groups.get(r)?;
                Some(Covered {
                    group: h.group.clone(),
                    routing_epoch: h.routing_epoch,
                    span: h.span.clone(),
                    at: AppliedPosition {
                        term: h.term,
                        node_id: 0,
                        index: *pos,
                    },
                })
            })
            .collect();
        covered.extend(empty);
        let result = match result {
            Some(Ok(r)) => Some(r),
            Some(Err(e)) => {
                let why = refusal(&e);
                refused.extend(covered.drain(..).map(|c| (c.group, why.clone())));
                None
            }
            None => None,
        };
        if covered.is_empty() {
            return Ok((
                QueryReply::Refused {
                    refusals: refused,
                    covered,
                    queue: queue(),
                },
                Bytes::new(),
            ));
        }
        let (lists, rows) = match result {
            Some(r) => {
                let lists = (r.lists.iter())
                    .map(|l| {
                        l.iter()
                            .map(|s| Candidate {
                                row: s.row as u32,
                                score: s.score,
                                rerank: s.rerank,
                            })
                            .collect()
                    })
                    .collect();
                let rows = (r.rows.iter())
                    .filter_map(|h| {
                        Some(RowOut {
                            key: convert::decode_key(&h.key)?,
                            commit_ts: CommitTs::new(h.commit_ts.max(1)).ok()?,
                            columns: convert::select(&h.row.image, &req.select),
                        })
                    })
                    .collect();
                (lists, rows)
            }
            None => (vec![Vec::new(); req.rankings.len()], Vec::new()),
        };
        Ok((
            QueryReply::Done {
                lists,
                covered,
                rows,
                queue: queue(),
            },
            Bytes::new(),
        ))
    }

    /// The index query of a request, and the columns it pins.
    fn build(
        &self,
        t: &super::TableState,
        req: &QueryRequest,
        vectors: &[u8],
    ) -> Result<(TableQuery, Vec<ColumnId>), Invalid> {
        let ranking = |i: Option<usize>,
                       r: &crate::oltp_replication::search_rpc::WorkerRanking|
         -> Result<Ranking, Invalid> {
            let column = self
                .column(&t.layout, &t.names, r.column)
                .ok_or(Invalid("the column is not served here"))?;
            let stats = i
                .and_then(|i| req.stats.get(i).cloned().flatten())
                .map(|s| impact::Stats {
                    docs: s.docs,
                    words: s.words,
                    df: s.df,
                });
            Ok(Ranking {
                column,
                op: convert::rank_op(r.op),
                probe: t.layout.probe(column, &r.probe, vectors)?,
                stats,
            })
        };
        let rankings = (req.rankings.iter().enumerate())
            .map(|(i, r)| ranking(Some(i), r))
            .collect::<Result<Vec<_>, _>>()?;
        let rerank = req.rerank.as_ref().map(|r| ranking(None, r)).transpose()?;
        let filter = req
            .filter
            .as_ref()
            .map(|p| t.layout.filter(p))
            .transpose()?;
        let mut columns: Vec<ColumnId> = rankings.iter().chain(&rerank).map(|r| r.column).collect();
        columns.sort_unstable();
        columns.dedup();
        let candidates = (req.candidates.max(req.rerank_candidates) as usize).clamp(1, MAX_LIMIT);
        let q = TableQuery {
            rankings,
            limit: req.limit as usize,
            candidates,
            recall: req.recall,
            exact: req.exact,
            filter,
            rerank,
        };
        Ok((q, columns))
    }

    /// BM25 counts of the newest versions of the ranges this worker holds whole.
    pub(crate) async fn stats(
        self: &Arc<Self>,
        req: StatsRequest,
    ) -> Result<StatsReply, ProtocolError> {
        if req.ranges.len() > MAX_RANGES || req.text.len() > 64 * 1024 {
            return Err(invalid("stats out of bounds"));
        }
        let (held, _, _) = self.sort_ranges(req.table_id, &req.ranges);
        let ids: Vec<RangeId> = held.iter().map(|h| h.id).collect();
        let (column, text) = (req.column, req.text.clone());
        let got = self.on_core(req.table_id, Class::Interactive, move |t| {
            let at: Vec<(RangeId, u64)> = ids
                .iter()
                .filter_map(|r| Some((*r, t.applied(*r).ok()?)))
                .collect();
            (t.counts(column, &ids, &text), at)
        });
        let (stats, at) = match got.await {
            Ok((Ok(s), at)) => (s, at),
            _ => {
                return Err(ProtocolError::new(
                    ErrorCode::SearchUnavailable,
                    "no counts for these ranges",
                    Outcome::NotApplied,
                ));
            }
        };
        let covered = (held.iter().zip(at))
            .map(|(h, (_, p))| Covered {
                group: h.group.clone(),
                routing_epoch: h.routing_epoch,
                span: h.span.clone(),
                at: AppliedPosition {
                    term: 0,
                    node_id: 0,
                    index: p,
                },
            })
            .collect();
        Ok(StatsReply {
            stats: TextStats {
                docs: stats.docs,
                words: stats.words,
                df: stats.df,
            },
            covered,
        })
    }

    /// The closed floor and bound of each range it holds whole; asks the leaders to keep closing.
    pub(crate) async fn floors(
        self: &Arc<Self>,
        req: FloorsRequest,
    ) -> Result<FloorsReply, ProtocolError> {
        if req.ranges.len() > MAX_RANGES {
            return Err(invalid("floors out of bounds"));
        }
        let (held, _, _) = self.sort_ranges(req.table_id, &req.ranges);
        let until = nabedra_rt::time::unix_ms().saturating_add(INTEREST_MS);
        for h in &held {
            self.update(req.table_id, h.id, |r| {
                r.interest_until = r.interest_until.max(until)
            });
        }
        let ids: Vec<RangeId> = held.iter().map(|h| h.id).collect();
        let got = self
            .on_core(req.table_id, Class::Interactive, move |t| {
                ids.iter()
                    .map(|r| (t.floor(*r), t.bound(*r)))
                    .collect::<Vec<_>>()
            })
            .await;
        let got = got.map_err(|_| {
            ProtocolError::new(
                ErrorCode::SearchUnavailable,
                "no floors here",
                Outcome::NotApplied,
            )
        })?;
        let ts = |t: u64| CommitTs::new(t.max(1)).ok();
        let floors = (held.iter().zip(got))
            .filter_map(|(h, (floor, bound))| {
                let floor = floor.and_then(|(f, ms)| Some((ts(f)?, ms)));
                Some((h.group.clone(), floor, ts(bound)?))
            })
            .collect();
        Ok(FloorsReply { floors })
    }
}

/// The largest reply of one query: its header and its vector section (the SearchQuery lane's
/// reply bound).
pub(crate) const MAX_REPLY_BYTES: usize = 8 << 20;

impl Worker {
    /// Answers one `Query` call and sends the reply with `send`. The reply holds only its own
    /// encoded bytes of the worker's reply budget, never a fixed arena, and both the reservation
    /// and the send end at `deadline`: a slow peer that holds one reply delays nobody else's, and
    /// lets its bytes go when its deadline passes.
    pub(crate) async fn respond<F, Fut>(
        self: &Arc<Self>,
        call: crate::oltp_replication::search_rpc::CallId,
        req: QueryRequest,
        vectors: Bytes,
        deadline: Duration,
        send: F,
    ) -> Result<(), ProtocolError>
    where
        F: FnOnce(Vec<u8>, Bytes) -> Fut,
        Fut: std::future::Future<Output = Result<(), ProtocolError>>,
    {
        use crate::oltp_replication::search_rpc::{SearchAnswer, SearchReplyFrame};
        let start = nabedra_rt::time::now();
        let (reply, out) = self.query(req, vectors).await?;
        let frame = SearchReplyFrame {
            call,
            answer: SearchAnswer::Query(reply),
        };
        let header =
            serde_json::to_vec(&frame).map_err(|_| invalid("the reply cannot be encoded"))?;
        let size = header.len().saturating_add(out.len());
        if size > MAX_REPLY_BYTES.min(self.config.reply_bytes) {
            return Err(ProtocolError::new(
                ErrorCode::LimitExceeded,
                "the reply is over its bound",
                Outcome::NotApplied,
            ));
        }
        let want = if self.mutants.on("reply_takes_the_arena") {
            self.config.reply_bytes
        } else {
            size.max(1)
        };
        let left = deadline.saturating_sub(nabedra_rt::time::elapsed(start));
        let overloaded = || {
            ProtocolError::new(
                ErrorCode::Overloaded,
                "the reply budget is in use",
                Outcome::NotApplied,
            )
        };
        let permits = u32::try_from(want).map_err(|_| overloaded())?;
        let held = nabedra_rt::time::timeout(left, self.replies.acquire_many(permits)).await;
        let _held = held.map_err(|_| overloaded())?.map_err(|_| overloaded())?;
        let left = deadline.saturating_sub(nabedra_rt::time::elapsed(start));
        match nabedra_rt::time::timeout(left, send(header, out)).await {
            Ok(sent) => sent,
            Err(_) => Err(ProtocolError::new(
                ErrorCode::Overloaded,
                "the reply was not taken before its deadline",
                Outcome::NotApplied,
            )),
        }
    }
}
