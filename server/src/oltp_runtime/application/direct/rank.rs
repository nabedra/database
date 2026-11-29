//! Owner: I. `query.rank` and `query.rank_many` on the gateway (plan
//! `oltp-vector.md` sections 1 and 4, contract-w2 2.4 gateway rules):
//!
//! 1. validate the request against the table before any search request;
//! 2. resolve each ranking to its published column incarnation (IndexLifecycle
//!    `StartQuery` sends the cached one), embed query strings
//!    (`ports::QueryEmbedder`), and read table-wide BM25 counts for `match`;
//! 3. prune the table's ranges by the key bounds of the filter and ask one
//!    worker per search shard, own zone and shortest queue first, with one
//!    hedge to the other replica (`hedge`);
//! 4. `snapshot`: the cut is the lowest closed floor of the ranges asked
//!    (SearchSnapshot `StartQuery`), 503 when a floor is older than 2 s or a
//!    range has none after one wait of at most 1 s;
//! 5. accept the answers only if the spans that came back tile the requested
//!    key span (SearchRoute `FinishQuery`, `Tiles`), then merge, fuse,
//!    rerank and apply `limit` (`merge`).
//!
//! A stale answer (`NotHosted`, `StaleRoute`, `SchemaChanged`, a worker that
//! cannot be reached, a coverage failure) refreshes the route once
//! (SearchAssign `Retry`) and asks again; a second one is
//! `search_unavailable`. A partial result is never a success, and a ranked
//! query never scans data workers.
use super::{DirectGateway, GATEWAY_DEADLINE, Routed};
use crate::{
    oltp::mvcc::store::KeySpan,
    oltp_replication::{
        search_rpc::{
            Covered, FloorsRequest, Probe, QueryBudget, QueryClass, QueryRange, QueryReply,
            QueryRequest, ReadMode,
            Refusal, StatsRequest, TextStats, VectorSection, WorkerRanking,
        },
        types::{ColumnId, CommitTs, GroupIdentity, Text},
    },
    oltp_runtime::search::{
        ports::{QueryEmbedder, SearchControl, SearchEndpoint, WorkerClient},
        worker::MAX_REPLY_BYTES,
    },
    protocol::{
        ColumnType, Consistency, ErrorCode, MAX_BODY_BYTES, Operation, Outcome, ProtocolError,
        RankOp, RankOptions, RankQuery, RankValue, Ranking, Request, Vector,
    },
    response::{self, EncodedResponse},
};
use bytes::Bytes;
use hedge::Said;
use merge::{Answer, Ranked, Shape};
use nabedra_vector::impact::fusion;
use serde::Serialize;
use serde_json::value::RawValue;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::time::Instant;
use uuid::Uuid;

mod coverage;
mod hedge;
mod merge;
mod route;
mod stats;
#[cfg(test)]
mod tests;

pub(crate) use route::{SearchCatalog, SearchRoute};

/// The snapshot rules of plan section 4.
const FLOOR_MAX_AGE_MS: u64 = 2_000;
const FLOOR_WAIT: Duration = Duration::from_secs(1);
/// Work a worker may spend on one query.
const QUERY_IO_BYTES: u64 = 256 << 20;
const QUERY_MEMORY_BYTES: u64 = 64 << 20;

/// What the gateway calls: Control (J), the Catalog, the search workers (W)
/// and the query embedder (K).
pub(crate) struct RankPorts {
    pub control: Arc<dyn SearchControl>,
    pub catalog: Arc<dyn SearchCatalog>,
    pub workers: Arc<dyn WorkerClient>,
    pub embedder: Arc<dyn QueryEmbedder>,
    /// The gateway's own zone.
    pub zone: String,
}

/// The ranked-query service of one gateway.
pub(crate) struct Ranker {
    ports: RankPorts,
    routes: route::RouteCache,
    stats: stats::StatsCache,
    floors: stats::FloorCache,
    observed: hedge::Observed,
    deadline: Duration,
}

// Test switches that put a broken rule back (spec mutants). Product builds
// have none.
#[cfg(test)]
thread_local! {
    pub(crate) static MUTANT: std::cell::Cell<&'static str> = const { std::cell::Cell::new("none") };
}
#[cfg(test)]
pub(crate) fn mutant(name: &str) -> bool {
    MUTANT.with(|m| m.get() == name)
}
#[cfg(not(test))]
#[inline(always)]
pub(crate) fn mutant(_name: &str) -> bool {
    false
}

/// Why an attempt failed: a stale route is refreshed once, anything else
/// is the answer.
pub(crate) enum Fail {
    Stale(&'static str),
    InvalidRoute(ProtocolError),
    Final(ProtocolError),
}
impl From<ProtocolError> for Fail {
    fn from(error: ProtocolError) -> Self {
        Self::Final(error)
    }
}
pub(crate) fn stale(why: &'static str) -> Fail {
    Fail::Stale(why)
}
pub(crate) fn unavailable(message: &'static str) -> ProtocolError {
    ProtocolError::new(ErrorCode::SearchUnavailable, message, Outcome::NotApplied)
}
fn invalid(message: &'static str) -> ProtocolError {
    ProtocolError::new(ErrorCode::ValidationError, message, Outcome::NotApplied)
}

pub(super) async fn route(
    gateway: &DirectGateway,
    request: &Request,
) -> Result<Routed, ProtocolError> {
    match gateway.ranker() {
        Some(ranker) => ranker.rank(request).await.map(Routed::Done),
        // A gateway without search ports answers as a build without search.
        None => Err(ProtocolError::new(
            ErrorCode::UnsupportedOperation,
            "the operation is not supported yet",
            Outcome::NotApplied,
        )),
    }
}

/// The parts of a `query.rank` or `query.rank_many` request.
struct Plan<'a> {
    table_id: Uuid,
    query: &'a RankQuery,
    options: &'a RankOptions,
    /// `query.rank`: the fused rankings; `query.rank_many`: the batch.
    rankings: &'a [Ranking],
    many: bool,
}
impl<'a> Plan<'a> {
    fn new(request: &'a Request) -> Result<Self, ProtocolError> {
        request.operation.validate()?;
        match &request.operation {
            Operation::Rank(p) => Ok(Self {
                table_id: p.table_id,
                query: &p.query,
                options: &p.rank,
                rankings: &p.rank.rankings,
                many: false,
            }),
            Operation::RankMany(p) => Ok(Self {
                table_id: p.table_id,
                query: &p.query,
                options: &p.rank,
                rankings: &p.batch,
                many: true,
            }),
            _ => Err(invalid("not a ranked query")),
        }
    }
    fn limit(&self) -> usize {
        self.query.limit as usize
    }
    fn pool(&self) -> Option<usize> {
        self.options
            .rerank
            .as_ref()
            .map(|r| r.candidates as usize)
    }
    /// Lists that are fused are truncated at `candidates`; a list that is
    /// its own result needs `limit` rows, or the rerank pool.
    fn depth(&self) -> usize {
        if !self.many && self.rankings.len() > 1 {
            self.options.candidates as usize
        } else {
            self.limit().max(self.pool().unwrap_or(0)).max(1)
        }
    }
    fn empty(&self) -> Data {
        if self.many {
            Data::Many(self.rankings.iter().map(|_| Vec::new()).collect())
        } else {
            Data::One(Vec::new())
        }
    }
}

#[derive(Serialize)]
#[serde(untagged)]
enum Data {
    One(Vec<Box<RawValue>>),
    Many(Vec<Vec<Box<RawValue>>>),
}

/// Query strings embedded during this request, by (column, model, text), so
/// a refreshed attempt does not embed them again.
type Embedded = HashMap<(String, String, String), Arc<[f32]>>;

impl Ranker {
    #[cfg_attr(not(test), allow(dead_code))] // Wired once the ports have production clients.
    pub(crate) fn new(ports: RankPorts) -> Arc<Self> {
        Arc::new(Self {
            ports,
            routes: route::RouteCache::default(),
            stats: stats::StatsCache::default(),
            floors: stats::FloorCache::default(),
            observed: hedge::Observed::default(),
            deadline: GATEWAY_DEADLINE,
        })
    }
    /// Answers one ranked query: its success response, or its error. A ranked
    /// query is a read: whatever a port answered, its error is `not_applied`,
    /// never `outcome_unknown`.
    pub(crate) async fn rank(&self, request: &Request) -> Result<EncodedResponse, ProtocolError> {
        self.rank_once(request).await.map_err(read_error)
    }

    async fn rank_once(&self, request: &Request) -> Result<EncodedResponse, ProtocolError> {
        let plan = Plan::new(request)?;
        let deadline = nabedra_rt::time::now() + self.deadline;
        let mut route = self.table(plan.table_id, None, deadline).await?;
        let mut embedded = Embedded::new();
        let mut refreshed = false;
        loop {
            let result = match request.operation.validate_for_table(&route.table) {
                Err(error) => Err(Fail::InvalidRoute(error)),
                Ok(()) if plan.limit() == 0 => Ok(plan.empty()),
                Ok(()) => self.attempt(&plan, &route, &mut embedded, deadline).await,
            };
            match result {
                Ok(data) => {
                    return Ok(response::encode_success(request.request_id, &data, false));
                }
                Err(Fail::Stale(_) | Fail::InvalidRoute(_)) if !refreshed => {
                    refreshed = true;
                    if !mutant("no_refresh") {
                        route = self.table(plan.table_id, Some(&route), deadline).await?;
                    }
                }
                Err(Fail::Stale(why)) => return Err(unavailable(why)),
                Err(Fail::Final(error) | Fail::InvalidRoute(error)) => return Err(error),
            }
        }
    }

    async fn table(
        &self,
        table_id: Uuid,
        stale: Option<&Arc<SearchRoute>>,
        deadline: Instant,
    ) -> Result<Arc<SearchRoute>, ProtocolError> {
        if nabedra_rt::time::now() >= deadline {
            return Err(unavailable("the search route did not answer in time"));
        }
        nabedra_rt::time::timeout_at(deadline, self.routes.get(&self.ports, table_id, stale))
            .await
            .map_err(|_| unavailable("the search route did not answer in time"))??
            .ok_or_else(|| {
                ProtocolError::new(ErrorCode::NotFound, "table not found", Outcome::NotApplied)
            })
    }

    async fn attempt(
        &self,
        plan: &Plan<'_>,
        route: &SearchRoute,
        embedded: &mut Embedded,
        deadline: Instant,
    ) -> Result<Data, Fail> {
        if route.ranges.is_empty() {
            return Err(stale("the table has no ranges"));
        }
        let mut section = VectorSection::new(MAX_BODY_BYTES);
        let mut rankings = Vec::with_capacity(plan.rankings.len());
        for ranking in plan.rankings {
            rankings.push(
                self.ranking(plan, route, ranking, &mut section, embedded, deadline)
                    .await?,
            );
        }
        let rerank = match &plan.options.rerank {
            Some(r) => Some(
                self.ranking(plan, route, &r.ranking, &mut section, embedded, deadline)
                    .await?,
            ),
            None => None,
        };
        let vectors = Bytes::from(section.into_bytes());
        let key_type = route.table.schema.get(&route.table.key).copied();
        let keys = coverage::key_bounds(
            plan.query.filter.as_ref(),
            &route.table.key,
            key_type.unwrap_or(ColumnType::Utf8),
        );
        let (asks, requested) = route::prune(route, &keys);
        if requested.is_empty() {
            return Ok(plan.empty());
        }
        let mut stats = Vec::with_capacity(rankings.len() + 1);
        // A text rerank needs its own table-wide counts. Vector reranks use
        // only the row's vector and consume no extra stats entry.
        for ranking in rankings.iter().chain(rerank.iter().filter(|r| r.op == RankOp::Match)) {
            stats.push(match &ranking.probe {
                Probe::Text(text) => Some(
                    self.text_stats(plan.table_id, route, ranking.column, text, deadline)
                        .await?,
                ),
                _ => None,
            });
        }
        let read = match plan.options.consistency {
            Consistency::Latest => ReadMode::Latest,
            Consistency::Snapshot => ReadMode::Snapshot {
                cut: self.cut(plan.table_id, &asks, deadline).await?,
            },
        };
        let shape = Shape {
            orders: plan.rankings.iter().map(|r| merge::order(r.op)).collect(),
            fusion: (!plan.many).then(|| match &plan.options.fusion {
                crate::protocol::Fusion::Rrf => fusion::Fusion::Rrf,
                crate::protocol::Fusion::Weights(w) => fusion::Fusion::Weights(w.clone()),
            }),
            depth: plan.depth(),
            rerank: plan
                .options
                .rerank
                .as_ref()
                .map(|r| (merge::order(r.ranking.op), plan.pool().unwrap_or(0))),
            limit: plan.limit(),
        };
        let names = select(plan.query, &route.table)?;
        let bound = reply_bound(&route.table, &names, plan.rankings.len(), shape.worker_depth());
        let base = QueryRequest {
            table_id: plan.table_id,
            assignment_epoch: route.assignment_epoch,
            ranges: Vec::new(),
            read,
            rankings,
            fused: !plan.many,
            filter: plan.query.filter.clone(),
            limit: shape.limit as u32,
            candidates: shape.depth as u32,
            recall: plan.options.recall,
            exact: plan.options.exact,
            rerank,
            rerank_candidates: plan.pool().unwrap_or(0) as u32,
            select: names
                .iter()
                .map(|n| Text::new(n.clone()).map_err(|_| invalid("column name too long")))
                .collect::<Result<_, _>>()?,
            stats,
            budget: QueryBudget {
                // The two time budgets are set when each replica call starts.
                cpu_us: 0,
                io_bytes: QUERY_IO_BYTES,
                memory_bytes: QUERY_MEMORY_BYTES,
                deadline_ms: 0,
            },
            class: if plan.options.exact {
                QueryClass::Exact
            } else if plan.many {
                QueryClass::Batch
            } else {
                QueryClass::Interactive
            },
        };
        let answers = futures_util::future::try_join_all(
            asks.iter()
                .map(|ask| self.ask_shard(ask.shard, &ask.ranges, &base, &vectors, bound, deadline)),
        )
        .await?;
        let covered: Vec<KeySpan> = if mutant("trust_route") {
            asks.iter().flat_map(|a| a.requested.iter().cloned()).collect()
        } else {
            answers.iter().flat_map(|a| a.covered.iter().map(|c| c.span.clone())).collect()
        };
        if !coverage::tiles(&requested, &covered) {
            return Err(stale("the search answers do not cover the ranges exactly"));
        }
        let lists = merge::merge(&answers, &shape)?;
        let mut rows = lists
            .iter()
            .map(|list| list.iter().map(|r| row_json(r, &names, &route.table)).collect())
            .collect::<Result<Vec<Vec<_>>, Fail>>()?;
        Ok(if plan.many {
            Data::Many(rows)
        } else {
            Data::One(rows.pop().unwrap_or_default())
        })
    }

    /// One ranking as a worker evaluates it: the column incarnation and the probe.
    async fn ranking(
        &self,
        plan: &Plan<'_>,
        route: &SearchRoute,
        ranking: &Ranking,
        section: &mut VectorSection,
        embedded: &mut Embedded,
        deadline: Instant,
    ) -> Result<WorkerRanking, Fail> {
        let text = ranking.op == RankOp::Match;
        let column = route
            .column(&ranking.column, text)
            .ok_or_else(|| stale("a ranked column is not published"))?;
        let probe = match &ranking.value {
            RankValue::Vector(Vector::Dense(values)) => Probe::Dense(section.push_f32(values)?),
            RankValue::Vector(Vector::Sparse { indices, weights }) => Probe::Sparse {
                indices: section.push_u32(indices)?,
                weights: section.push_f32(weights)?,
            },
            RankValue::Vector(Vector::Multi { values, count }) => Probe::Tokens {
                n: u32::from(*count),
                values: section.push_f32(values)?,
            },
            RankValue::Text(text) if ranking.op == RankOp::Match => Probe::Text(text.clone()),
            RankValue::Text(text) => {
                let model = &route
                    .table
                    .search
                    .embed
                    .get(&ranking.column)
                    .ok_or_else(|| {
                        Fail::InvalidRoute(invalid("the column has no embedding model for a text query"))
                    })?
                    .model;
                let cache = (ranking.column.clone(), model.clone(), text.clone());
                let vector = match embedded.get(&cache) {
                    Some(vector) => vector.clone(),
                    None => {
                        let vector = nabedra_rt::time::timeout_at(
                            deadline,
                            self.ports
                                .embedder
                                .embed_query(plan.table_id, column.id, model, text, deadline),
                        )
                        .await
                        .map_err(|_| unavailable("the query embedding did not answer in time"))?
                        .map_err(|mut error| match error.code {
                            ErrorCode::NotFound => {
                                error.code = ErrorCode::ValidationError;
                                Fail::InvalidRoute(error)
                            }
                            _ => Fail::Final(error),
                        })?;
                        embedded.insert(cache, vector.clone());
                        vector
                    }
                };
                let dim = match route.table.schema.get(&ranking.column) {
                    Some(ColumnType::Vector(dim)) => usize::from(*dim),
                    _ => 0,
                };
                if vector.len() != dim {
                    return Err(Fail::InvalidRoute(unavailable(
                        "the embedding model returned a vector with the wrong dimension",
                    )));
                }
                if !vector.iter().all(|v| v.is_finite()) {
                    return Err(Fail::Final(unavailable(
                        "the embedding model answered an invalid vector",
                    )));
                }
                if ranking.op == RankOp::Cosine && vector.iter().all(|v| *v == 0.0) {
                    return Err(Fail::Final(invalid("cosine is undefined for a zero query")));
                }
                Probe::Dense(section.push_f32(&vector)?)
            }
        };
        Ok(WorkerRanking {
            column: column.id,
            op: ranking.op,
            probe,
        })
    }

    /// Table-wide BM25 counts of `text` on `column`: summed over one replica
    /// per shard, cached 5 s by the analyzed text.
    async fn text_stats(
        &self,
        table_id: Uuid,
        route: &SearchRoute,
        column: ColumnId,
        text: &str,
        deadline: Instant,
    ) -> Result<TextStats, Fail> {
        let terms = route
            .language(column)
            .and_then(|language| nabedra_vector::text::Analyzer::new(language).ok())
            .map(|analyzer| analyzer.terms(text).terms.into_iter().map(|(t, _)| t).collect())
            .unwrap_or_else(|| vec![text.to_owned()]);
        let key = (table_id, column, terms);
        if let Some(stats) = self.stats.get(&key) {
            return Ok(stats);
        }
        let replies = futures_util::future::try_join_all(
            route.shards.iter().filter(|s| !s.ranges.is_empty()).map(|shard| {
                let request = StatsRequest {
                    table_id,
                    ranges: shard.ranges.clone(),
                    column,
                    text: text.to_owned(),
                };
                self.ask_one(&shard.replicas, deadline, move |worker| {
                    let request = request.clone();
                    async move {
                        let reply = self.ports.workers.stats(&worker, request.clone()).await?;
                        check_coverage(&request.ranges, &reply.covered)?;
                        Ok(Said::Answer(reply))
                    }
                })
            }),
        )
        .await?;
        let mut total: Option<TextStats> = None;
        let mut covered = Vec::new();
        for reply in replies {
            covered.extend(reply.covered.into_iter().map(|c| c.span));
            match &mut total {
                None => total = Some(reply.stats),
                Some(total) if total.df.len() == reply.stats.df.len() => {
                    total.docs = total.docs.saturating_add(reply.stats.docs);
                    total.words = total.words.saturating_add(reply.stats.words);
                    for (a, b) in total.df.iter_mut().zip(&reply.stats.df) {
                        *a = a.saturating_add(*b);
                    }
                }
                Some(_) => return Err(unavailable("search workers counted different terms").into()),
            }
        }
        let all: Vec<KeySpan> = route.ranges.iter().map(|r| r.span.clone()).collect();
        if !coverage::tiles(&all, &covered) {
            return Err(stale("the text counts do not cover the ranges exactly"));
        }
        let total = total.ok_or_else(|| stale("no search shard holds the table"))?;
        self.stats.put(key, total.clone());
        Ok(total)
    }

    /// The `snapshot` cut: the lowest closed floor of the ranges asked.
    async fn cut(
        &self,
        table_id: Uuid,
        asks: &[route::ShardAsk<'_>],
        deadline: Instant,
    ) -> Result<CommitTs, Fail> {
        for fresh in [false, true] {
            let floors = self.floors_of(table_id, asks, fresh, deadline).await?;
            if floors.iter().all(|f| f.is_some()) {
                let (cut, oldest) = floors
                    .iter()
                    .flatten()
                    .fold((None::<CommitTs>, u64::MAX), |(cut, oldest), (ts, ms)| {
                        (Some(cut.map_or(*ts, |c| c.min(*ts))), oldest.min(*ms))
                    });
                if nabedra_rt::time::unix_ms().saturating_sub(oldest) > FLOOR_MAX_AGE_MS {
                    return Err(unavailable("the snapshot floor is older than 2 s").into());
                }
                return cut.ok_or_else(|| stale("no range to read"));
            }
            if !fresh {
                let left = deadline.saturating_duration_since(nabedra_rt::time::now());
                nabedra_rt::time::sleep(FLOOR_WAIT.min(left / 2)).await;
            }
        }
        Err(unavailable("a range has no closed floor yet").into())
    }

    /// The closed floor of every range asked, from one replica per shard.
    async fn floors_of(
        &self,
        table_id: Uuid,
        asks: &[route::ShardAsk<'_>],
        fresh: bool,
        deadline: Instant,
    ) -> Result<Vec<Option<(CommitTs, u64)>>, Fail> {
        let per_shard = futures_util::future::try_join_all(asks.iter().map(|ask| async move {
            let cached: Option<Vec<_>> = (!fresh)
                .then(|| {
                    ask.ranges
                        .iter()
                        .map(|r| self.floors.get(table_id, r.group.group_id))
                        .collect()
                })
                .flatten();
            if let Some(cached) = cached {
                return Ok::<Vec<_>, Fail>(cached.into_iter().map(|(floor, _)| floor).collect());
            }
            let request = FloorsRequest {
                table_id,
                ranges: ask.ranges.clone(),
            };
            let reply = self
                .ask_one(&ask.shard.replicas, deadline, |worker| {
                    let request = request.clone();
                    async move {
                        self.ports
                            .workers
                            .floors(&worker, request)
                            .await
                            .map(Said::Answer)
                    }
                })
                .await?;
            Ok(ask
                .ranges
                .iter()
                .map(|r| {
                    let floor = reply
                        .floors
                        .iter()
                        .find(|(g, _, _)| same_group(g, &r.group))
                        .map(|(_, floor, bound)| (*floor, *bound));
                    if let Some(floor) = floor {
                        self.floors.put(table_id, r.group.group_id, floor);
                    }
                    floor.and_then(|(floor, _)| floor)
                })
                .collect())
        }))
        .await?;
        Ok(per_shard.into_iter().flatten().collect())
    }

    /// One shard's query: one worker, one hedge.
    async fn ask_shard(
        &self,
        shard: &route::RouteShard,
        ranges: &[QueryRange],
        base: &QueryRequest,
        vectors: &Bytes,
        bound: ReplyBound,
        deadline: Instant,
    ) -> Result<Answer, Fail> {
        let request = QueryRequest {
            ranges: ranges.to_vec(),
            ..base.clone()
        };
        let max_reply_bytes = bound.wire_bytes(&request);
        let request = &request;
        self.ask_one(&shard.replicas, deadline, |worker| async move {
            let mut request = request.clone();
            let start = nabedra_rt::time::now();
            let remaining = deadline.saturating_duration_since(start);
            request.budget.cpu_us = u64::try_from(remaining.as_micros()).unwrap_or(u64::MAX);
            request.budget.deadline_ms = u32::try_from(remaining.as_millis()).unwrap_or(u32::MAX);
            let cut = match request.read {
                ReadMode::Latest => None,
                ReadMode::Snapshot { cut } => Some(cut),
            };
            let (reply, _) = self
                .ports
                .workers
                .query(&worker, request, vectors.clone(), max_reply_bytes)
                .await?;
            Ok(match reply {
                QueryReply::Done {
                    lists,
                    covered,
                    rows,
                    queue,
                } => {
                    if !within_bound(bound, &lists, &rows) {
                        return Err(unavailable("a search worker answered more than it was asked"));
                    }
                    check_coverage(ranges, &covered)?;
                    if cut.is_some_and(|cut| rows.iter().any(|row| row.commit_ts > cut)) {
                        return Err(unavailable("a search worker sent a row newer than the snapshot cut"));
                    }
                    let latency = nabedra_rt::time::elapsed(start);
                    self.observed.record(worker.worker_id, Some(latency), queue);
                    Said::Answer(Answer {
                        lists,
                        rows,
                        covered,
                    })
                }
                QueryReply::Refused {
                    refusals, queue, ..
                } => {
                    self.observed.record(worker.worker_id, None, queue);
                    Said::Refused(refusals)
                }
            })
        })
        .await
    }

    /// Asks the shard's replicas in order with one hedge, each call bounded
    /// by the deadline.
    async fn ask_one<T, Fut>(
        &self,
        replicas: &[(SearchEndpoint, bool)],
        deadline: Instant,
        send: impl Fn(SearchEndpoint) -> Fut,
    ) -> Result<T, Fail>
    where
        Fut: std::future::Future<
                Output = Result<Said<T, Vec<(GroupIdentity, Refusal)>>, ProtocolError>,
            >,
    {
        if nabedra_rt::time::now() >= deadline {
            return Err(unavailable("the search deadline elapsed").into());
        }
        let order = self.observed.order(&self.ports.zone, replicas);
        if order.is_empty() {
            return Err(stale("a search shard has no replica"));
        }
        let remaining = deadline.saturating_duration_since(nabedra_rt::time::now());
        hedge::ask(&order, self.observed.hedge_after(remaining), |worker| {
            let send = &send;
            async move {
                if nabedra_rt::time::now() >= deadline {
                    return Err(ReplicaError::Deadline);
                }
                nabedra_rt::time::timeout_at(deadline, send(worker.clone()))
                    .await
                    .map_err(|_| ReplicaError::Deadline)?
                    .map_err(ReplicaError::Remote)
            }
        })
        .await
        .map_err(classify)
    }
}

/// What one shard's answer may hold: its rows and their bytes. Each reply is
/// checked on its own, so an oversized or slow worker costs only its own
/// attempt and the hedge, never another shard's answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReplyBound {
    pub rows: usize,
    pub bytes: usize,
}
impl ReplyBound {
    fn wire_bytes(self, request: &QueryRequest) -> usize {
        // Covered entries repeat the range metadata with an applied position.
        // Count the encoded ranges without allocating a second copy.
        let mut ranges = nabedra_resources::memory::CountingWriter {
            bytes: 0,
            limit: MAX_REPLY_BYTES,
        };
        if serde_json::to_writer(&mut ranges, &request.ranges).is_err() {
            return MAX_REPLY_BYTES;
        }
        // Row columns are already JSON. Keys can expand by up to six times
        // when escaped. Include the row and candidate wrappers and the
        // coverage/refusal metadata even when the worker returns no rows.
        self.bytes
            .saturating_mul(6)
            .saturating_add(self.rows.saturating_mul(128))
            .saturating_add(ranges.bytes)
            .saturating_add(request.ranges.len().saturating_mul(128))
            .saturating_add(request.rankings.len().saturating_mul(3))
            .saturating_add(1024)
            .min(MAX_REPLY_BYTES)
    }
}
/// Rows: one per candidate of every list. Bytes per row: the key and the
/// selected columns at their largest encoding (a dense vector by its
/// dimension; text, lists and sparse vectors up to the 1 MiB row limit),
/// the whole bounded by the 8 MiB reply.
pub(crate) fn reply_bound(
    table: &crate::protocol::TableDescriptor,
    select: &[String],
    lists: usize,
    depth: usize,
) -> ReplyBound {
    use crate::protocol::MAX_ROW_BYTES;
    let column = |name: &String| match table.schema.get(name) {
        // Base64 of `dim` f32s, and the JSON around it.
        Some(ColumnType::Vector(dim)) => usize::from(*dim) * 6 + 64,
        Some(ColumnType::Int64 | ColumnType::Float64 | ColumnType::Bool) => 64,
        _ => MAX_ROW_BYTES,
    };
    let row = select
        .iter()
        .map(column)
        .fold(1024usize, usize::saturating_add)
        .min(MAX_ROW_BYTES + 1024);
    let rows = lists.saturating_mul(depth);
    ReplyBound {
        rows,
        bytes: rows.saturating_mul(row).min(MAX_BODY_BYTES),
    }
}
fn within_bound(
    bound: ReplyBound,
    lists: &[Vec<crate::oltp_replication::search_rpc::Candidate>],
    rows: &[crate::oltp_replication::search_rpc::RowOut],
) -> bool {
    let candidates: usize = lists.iter().map(Vec::len).sum();
    let bytes = rows.iter().fold(0usize, |sum, r| {
        let key = match &r.key {
            crate::protocol::Key::Utf8(k) => k.len(),
            crate::protocol::Key::Int64(_) => 8,
        };
        sum.saturating_add(r.columns.0.get().len()).saturating_add(key)
    });
    rows.len() <= bound.rows && candidates <= bound.rows && bytes <= bound.bytes
}

/// A ranked query reads: an error from any port that left the outcome
/// open, or names one, becomes `search_unavailable`, `not_applied`.
fn read_error(error: ProtocolError) -> ProtocolError {
    if error.outcome == Outcome::Unknown || error.code == ErrorCode::OutcomeUnknown {
        unavailable("a search dependency did not answer")
    } else {
        error
    }
}

fn check_coverage(ranges: &[QueryRange], covered: &[Covered]) -> Result<(), ProtocolError> {
    let epochs: HashMap<_, _> = ranges.iter().map(|r| (&r.group, r.routing_epoch)).collect();
    // The worker reports the pin's applied index; term and node may be absent.
    if covered
        .iter()
        .any(|c| c.at.index == 0 || epochs.get(&c.group) != Some(&c.routing_epoch))
    {
        return Err(unavailable("a search worker sent invalid coverage metadata"));
    }
    Ok(())
}

fn same_group(a: &GroupIdentity, b: &GroupIdentity) -> bool {
    a.group_id == b.group_id && a.group_format_version == b.group_format_version
}

enum ReplicaError {
    Deadline,
    Remote(ProtocolError),
}

/// What the refusals of every replica asked mean for the query: a stale
/// route is refreshed once; an overloaded or invalid answer stands; anything
/// else is `search_unavailable`.
fn classify(failures: Vec<Result<Vec<(GroupIdentity, Refusal)>, ReplicaError>>) -> Fail {
    let mut overloaded = None;
    let mut final_error = None;
    let mut stale_route = failures.is_empty();
    let mut timed_out = false;
    for failure in &failures {
        match failure {
            Ok(refusals) => {
                for (_, refusal) in refusals {
                    match refusal {
                        Refusal::NotHosted | Refusal::StaleRoute | Refusal::SchemaChanged => {
                            stale_route = true
                        }
                        Refusal::Overloaded | Refusal::OverBudget => {
                            overloaded = Some(ProtocolError::new(
                                ErrorCode::Overloaded,
                                "search workers are overloaded",
                                Outcome::NotApplied,
                            ))
                        }
                        _ => {}
                    }
                }
                if refusals.is_empty() {
                    stale_route = true;
                }
            }
            Err(ReplicaError::Deadline) => timed_out = true,
            Err(ReplicaError::Remote(error)) => match error.code {
                ErrorCode::Overloaded => overloaded = Some(error.clone()),
                ErrorCode::ValidationError | ErrorCode::LimitExceeded => {
                    final_error = Some(error.clone())
                }
                // An unreachable worker: Control may have moved the shard.
                _ => stale_route = true,
            },
        }
    }
    if let Some(error) = final_error {
        Fail::Final(error)
    } else if timed_out {
        Fail::Final(unavailable("a search worker did not answer in time"))
    } else if stale_route {
        stale("no search replica of a range could answer")
    } else if let Some(error) = overloaded {
        Fail::Final(error)
    } else {
        Fail::Final(unavailable("no search replica of a range could answer"))
    }
}

/// The selected columns: as asked, or every column but the vectors.
fn select(query: &RankQuery, table: &crate::protocol::TableDescriptor) -> Result<Vec<String>, Fail> {
    Ok(match &query.select {
        Some(names) => names.clone(),
        None => table
            .schema
            .iter()
            .filter(|(_, ty)| !ty.is_vector())
            .map(|(name, _)| name.clone())
            .collect(),
    })
}

/// A result row: the selected columns of the worker's row image, in the
/// order asked, then `_score`.
fn row_json(
    ranked: &Ranked<'_>,
    names: &[String],
    table: &crate::protocol::TableDescriptor,
) -> Result<Box<RawValue>, Fail> {
    let malformed = || Fail::Final(unavailable("a search worker sent a malformed row"));
    let columns: HashMap<String, Box<RawValue>> =
        serde_json::from_str(ranked.row.columns.0.get()).map_err(|_| malformed())?;
    let mut out = String::from("{");
    for name in names {
        let value = columns
            .get(name)
            .map(|value| value.get())
            .or_else(|| table.search.embed.contains_key(name).then_some("null"))
            .ok_or_else(malformed)?;
        out.push_str(&serde_json::to_string(name).map_err(|_| malformed())?);
        out.push(':');
        out.push_str(value);
        out.push(',');
    }
    out.push_str("\"_score\":");
    out.push_str(&serde_json::to_string(&ranked.score).map_err(|_| malformed())?);
    out.push('}');
    RawValue::from_string(out).map_err(|_| malformed())
}
