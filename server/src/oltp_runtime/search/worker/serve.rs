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
    oltp::pool::{ByteClass, ChargedBytes},
    oltp_replication::{
        multiplex::ChargedReply,
        search_rpc::{
            BarrierAnswer, BarrierRange, CallId, Candidate, Covered, FloorsReply, FloorsRequest,
            MAX_PROLOGUE_BYTES, MethodName, QueryClass, QueryReply, QueryRequest, ReadMode,
            Refusal, RowOut, SEARCH_VERSION, SearchAnswer, SearchPrologue, SearchReplyFrame,
            StatsReply, StatsRequest, TextStats,
        },
        types::{AppliedPosition, ColumnId, CommitTs, GroupIdentity},
    },
    protocol::{ErrorCode, Outcome, ProtocolError, RankOp},
};
use bytes::Bytes;
use nabedra_resources::memory::{ByteReservation, CountingWriter};
use nabedra_rt::time::Instant;
use nabedra_vector::{
    impact,
    index::ReadAt,
    runtime::{Budget, Class},
    types::{Error as IndexError, MAX_LIMIT, RangeId},
    worker::{NOT_SERVED, PinRequest, Ranking, TableQuery},
};
use std::{collections::BTreeMap, io::Write, sync::Arc, time::Duration};
use uuid::Uuid;

const MAX_RANGES: usize = 1024;
const MAX_RANKINGS: usize = 16;
const MAX_SELECT: usize = 256;
/// Snapshot interest lasts this long after the last snapshot query or `Floors`.
pub(crate) const INTEREST_MS: u64 = 60_000;

pub(crate) fn query_deadline(start: Instant, deadline_ms: u32) -> Instant {
    start + Duration::from_millis(u64::from(deadline_ms.clamp(1, 60_000)))
}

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
        deadline: Instant,
    ) -> (BTreeMap<RangeId, u64>, Vec<(GroupIdentity, Refusal)>) {
        let mut want = BTreeMap::new();
        let mut refused = Vec::new();
        let mut todo: Vec<Held> = ranges.to_vec();
        for attempt in 0..2 {
            let (mut asked, mut asks) = (Vec::new(), Vec::new());
            for h in todo {
                let Some(info) = self.range(table, h.id) else {
                    refused.push((h.group, Refusal::NotHosted));
                    continue;
                };
                if info.routing_epoch != h.routing_epoch {
                    refused.push((h.group, Refusal::StaleRoute));
                    continue;
                }
                if info.phase != Phase::Ready {
                    refused.push((h.group, Refusal::Behind));
                    continue;
                }
                let Some(leader) = self.leader(&info) else {
                    refused.push((h.group, Refusal::Unavailable));
                    continue;
                };
                asks.push((
                    leader,
                    BarrierRange {
                        group: h.group.clone(),
                        routing_epoch: h.routing_epoch,
                        columns: columns.to_vec(),
                    },
                ));
                asked.push(h);
            }
            let answers = if nabedra_rt::time::now() >= deadline {
                vec![None; asked.len()]
            } else {
                nabedra_rt::time::timeout_at(deadline, self.barriers.wait(table, asks))
                    .await
                    .unwrap_or_else(|_| vec![None; asked.len()])
            };
            let mut again = Vec::new();
            for (h, answer) in asked.into_iter().zip(answers) {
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
                    // No answer by the deadline: the node it asked may be down (a stopped
                    // leader never says NotLeader), so the next barrier asks another voter.
                    None => {
                        self.not_leader(table, h.id, None);
                        refused.push((h.group, Refusal::Unavailable))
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

    /// Waits until each range applied its barrier position, within the query deadline.
    async fn reach(&self, table: Uuid, want: &BTreeMap<RangeId, u64>, deadline: Instant) -> bool {
        let check = async {
            loop {
                let w = want.clone();
                let done = self
                    .on_core(table, Class::Interactive, move |t| {
                        w.iter().all(|(r, p)| t.applied(*r).is_ok_and(|a| a >= *p))
                    })
                    .await;
                if done.unwrap_or(false) {
                    return;
                }
                nabedra_rt::time::sleep(Duration::from_millis(2)).await;
            }
        };
        nabedra_rt::time::now() < deadline
            && nabedra_rt::time::timeout_at(deadline, check).await.is_ok()
    }

    #[cfg(test)]
    pub(crate) async fn query(
        self: &Arc<Self>,
        req: QueryRequest,
        vectors: &[u8],
    ) -> Result<(QueryReply, Bytes), ProtocolError> {
        let deadline = query_deadline(nabedra_rt::time::now(), req.budget.deadline_ms);
        self.query_until(req, vectors, deadline).await
    }

    pub(crate) async fn query_until(
        self: &Arc<Self>,
        req: QueryRequest,
        vectors: &[u8],
        deadline: Instant,
    ) -> Result<(QueryReply, Bytes), ProtocolError> {
        let text_rerank = req.rerank.as_ref().is_some_and(|r| r.op == RankOp::Match);
        if req.ranges.len() > MAX_RANGES
            || req.rankings.is_empty()
            || req.rankings.len() > MAX_RANKINGS
            || !(1..=MAX_LIMIT as u32).contains(&req.limit)
            || req.select.len() > MAX_SELECT
            || req.stats.len() > req.rankings.len() + usize::from(text_rerank)
            || !(0.0..=1.0).contains(&req.recall)
        {
            return Err(invalid("query out of bounds"));
        }
        let table = req.table_id;
        let (mut held, mut refused, empty) = self.sort_ranges(table, &req.ranges);
        let queue = || {
            self.tables()
                .get(&table)
                .map_or(0, |t| self.cores.queued(t.core) as u32)
        };
        let (built, projected_columns) = {
            let tables = self.tables();
            match tables.get(&table) {
                Some(t) => {
                    let projected_columns = t
                        .names
                        .iter()
                        .filter(|(id, name)| {
                            t.layout.columns.contains_key(id)
                                && req.select.iter().any(|selected| selected.as_str() == name.as_str())
                        })
                        .map(|(id, name)| (name.clone(), *id))
                        .collect();
                    (Some(self.build(t, &req, vectors)), projected_columns)
                }
                None => (None, BTreeMap::new()),
            }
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
                if !held.is_empty() && !self.reach(table, &want, deadline).await {
                    refused.extend(held.drain(..).map(|h| (h.group, Refusal::Behind)));
                } else {
                    reads.extend(want.into_iter().map(|(id, barrier)| {
                        (id, ReadAt::Latest { barrier })
                    }));
                }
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
        } else if nabedra_rt::time::now() >= deadline {
            Err(Refusal::Unavailable)
        } else {
            let reads: Vec<(RangeId, ReadAt)> = reads.into_iter().collect();
            let search = self.on_core(table, Self::class(req.class), move |t| {
                if nabedra_rt::time::now() >= deadline {
                    let refused = reads.iter().map(|(r, _)| (*r, Refusal::Unavailable)).collect();
                    return (Vec::new(), refused, None);
                }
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
            });
            nabedra_rt::time::timeout_at(deadline, search)
                .await
                .map_err(|_| Refusal::Unavailable)
                .and_then(|r| r.map_err(|e| refusal(&e)))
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
        let (lists, hits) = match result {
            Some(r) => {
                let lists = r
                    .lists
                    .into_iter()
                    .map(|l| {
                        l.into_iter()
                            .map(|s| Candidate {
                                row: s.row as u32,
                                score: s.score,
                                rerank: s.rerank,
                            })
                            .collect()
                    })
                    .collect();
                (lists, r.rows)
            }
            None => (vec![Vec::new(); req.rankings.len()], Vec::new()),
        };
        let mut reply = QueryReply::Done {
            lists,
            covered,
            rows: Vec::new(),
            queue: queue(),
        };
        let mut count = CountingWriter {
            bytes: 0,
            limit: MAX_REPLY_BYTES,
        };
        serde_json::to_writer(&mut count, &reply).map_err(|_| oversized_reply())?;
        if let QueryReply::Done { rows, .. } = &mut reply {
            for h in hits {
                if nabedra_rt::time::now() >= deadline {
                    return Err(super::refused(
                        ErrorCode::SearchUnavailable,
                        "query deadline expired",
                    ));
                }
                let (Some(key), Ok(commit_ts)) = (
                    convert::decode_key(&h.key),
                    CommitTs::new(h.commit_ts.max(1)),
                ) else {
                    continue;
                };
                if !rows.is_empty() {
                    count.write_all(b",").map_err(|_| oversized_reply())?;
                }
                let columns = convert::select(
                    &h.row,
                    &req.select,
                    &projected_columns,
                    count.limit - count.bytes,
                )
                .map_err(|_| oversized_reply())?;
                let row = RowOut { key, commit_ts, columns };
                serde_json::to_writer(&mut count, &row).map_err(|_| oversized_reply())?;
                rows.push(row);
            }
        }
        if nabedra_rt::time::now() >= deadline {
            return Err(super::refused(
                ErrorCode::SearchUnavailable,
                "query deadline expired",
            ));
        }
        Ok((reply, Bytes::new()))
    }

    /// The index query of a request, and the columns it pins.
    fn build(
        &self,
        t: &super::TableState,
        req: &QueryRequest,
        vectors: &[u8],
    ) -> Result<(TableQuery, Vec<ColumnId>), Invalid> {
        let ranking = |i: usize,
                       r: &crate::oltp_replication::search_rpc::WorkerRanking|
         -> Result<Ranking, Invalid> {
            let column = self
                .column(&t.layout, &t.names, r.column)
                .ok_or(Invalid("the column is not served here"))?;
            let stats = req
                .stats
                .get(i)
                .cloned()
                .flatten()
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
            .map(|(i, r)| ranking(i, r))
            .collect::<Result<Vec<_>, _>>()?;
        let rerank = req
            .rerank
            .as_ref()
            .map(|r| ranking(req.rankings.len(), r))
            .transpose()?;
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

/// The largest reply of one call: its frame and its vector section. It is the SearchQuery lane's
/// payload bound (`TransportConfig::default().payload_bytes[SearchQuery]`), which the transport
/// refuses to send past.
pub(crate) const MAX_REPLY_BYTES: usize = 4 << 20;

fn oversized_reply() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::LimitExceeded,
        "the reply is over its bound",
        Outcome::NotApplied,
    )
}

/// One encoded reply of the SearchQuery lane. Its frame and vectors are charged to the lane's
/// arena by their size and keep the charge for as long as the transport holds them: until the
/// reply is written, or the transport's write deadline closes a session that does not take it.
pub(crate) struct Reply {
    pub header: ChargedBytes,
    pub frame: ChargedBytes,
    pub vectors: Option<ChargedBytes>,
    /// Only under the mutant `reply_takes_the_arena`: the rest of the arena, held with the reply.
    _held: Option<ByteReservation>,
}

impl Reply {
    pub(crate) fn into_charged(self) -> ChargedReply {
        ChargedReply {
            header: self.header,
            sections: [Some(self.frame), self.vectors, None],
        }
    }
}

impl Worker {
    /// Encodes `answer` as the reply of `call`. Its bytes are reserved from the lane's arena by
    /// their size, never the whole arena (the 8 MiB arena of the gateway's Query reads, ledger
    /// 2026-11-27), and the wait for them ends at `deadline` with `Overloaded`: a slow peer holds
    /// only its own reply, and a call behind a full arena does not wait past its deadline.
    pub(crate) async fn reply(
        &self,
        method: MethodName,
        call: CallId,
        answer: SearchAnswer,
        vectors: Bytes,
        deadline: Instant,
    ) -> Result<Reply, ProtocolError> {
        let frame = SearchReplyFrame { call, answer };
        let limit = MAX_REPLY_BYTES
            .min(self.replies.capacity())
            .checked_sub(vectors.len())
            .ok_or_else(oversized_reply)?;
        let mut count = CountingWriter { bytes: 0, limit };
        serde_json::to_writer(&mut count, &frame).map_err(|_| oversized_reply())?;
        let size = count.bytes.saturating_add(vectors.len());
        let share = if self.mutants.on("reply_takes_the_arena") {
            self.replies.capacity()
        } else {
            size
        };
        let overloaded = || {
            ProtocolError::new(
                ErrorCode::Overloaded,
                "the reply budget is in use",
                Outcome::NotApplied,
            )
        };
        let wait = self.replies.reserve_wait(share);
        let mut reserved = if self.mutants.on("reply_waits_forever") {
            wait.await
        } else {
            nabedra_rt::time::timeout_at(deadline, wait)
                .await
                .map_err(|_| overloaded())?
        }
        .map_err(|_| overloaded())?;
        let frame = reserved.split(count.bytes)?.encode(&frame)?;
        let vectors = (!vectors.is_empty())
            .then(|| reserved.copy(&vectors))
            .transpose()?;
        let prologue = SearchPrologue {
            version: SEARCH_VERSION,
            method,
            body_bytes: u32::try_from(frame.len()).map_err(|_| oversized_reply())?,
            vector_bytes: u32::try_from(vectors.as_ref().map_or(0, ChargedBytes::len))
                .map_err(|_| oversized_reply())?,
        };
        let header = self
            .shared
            .encode_in(ByteClass::Progress, &prologue, MAX_PROLOGUE_BYTES)?;
        Ok(Reply {
            header,
            frame,
            vectors,
            _held: (reserved.remaining() > 0).then_some(reserved),
        })
    }

    /// One `Query` call and its reply, as the lane's endpoint answers it.
    pub(crate) async fn respond(
        self: &Arc<Self>,
        call: CallId,
        req: QueryRequest,
        vectors: Bytes,
        deadline: Instant,
    ) -> Result<Reply, ProtocolError> {
        let deadline = deadline.min(query_deadline(nabedra_rt::time::now(), req.budget.deadline_ms));
        let (reply, out) = self.query_until(req, &vectors, deadline).await?;
        self.reply(MethodName::Query, call, SearchAnswer::Query(reply), out, deadline)
            .await
    }
}
