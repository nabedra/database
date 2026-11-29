//! Fakes of the search ports (contract-w2 section 3). Each fake is scripted:
//! it records every call and answers the replies pushed into it, in order; an
//! empty script answers `UnsupportedOperation`. The owner of a port grows its
//! fake as its tests need (W: `FakeFeed` with generated logs, `FakeLeader` with
//! committed versus applied indexes; I: `FakeWorker` with a brute-force table;
//! K: `FakeProvider` as a local HTTP server).
#![allow(dead_code)]
use super::ports::*;
use crate::{
    oltp::mvcc::{
        MvccKey,
        store::{
            ParticipantHandle,
            row::Columns,
            search::{SearchReply, SearchSchema},
        },
        vector::{SearchColumn, VectorKind},
    },
    oltp_replication::{
        search_rpc::*,
        types::{AppliedPosition, ColumnId, CommitTs},
    },
    protocol::{ErrorCode, Key, Outcome, ProtocolError},
};
use bytes::Bytes;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex},
};
use uuid::Uuid;

/// Replies in order, and every request seen.
pub(crate) struct Script<Req, Rep> {
    calls: Mutex<Vec<Req>>,
    replies: Mutex<VecDeque<Result<Rep, ProtocolError>>>,
}
impl<Req, Rep> Default for Script<Req, Rep> {
    fn default() -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            replies: Mutex::new(VecDeque::new()),
        }
    }
}
impl<Req: Clone, Rep> Script<Req, Rep> {
    pub(crate) fn push(&self, reply: Result<Rep, ProtocolError>) {
        self.replies.lock().unwrap().push_back(reply);
    }
    pub(crate) fn calls(&self) -> Vec<Req> {
        self.calls.lock().unwrap().clone()
    }
    pub(crate) fn has_replies(&self) -> bool {
        !self.replies.lock().unwrap().is_empty()
    }
    pub(crate) fn answer(&self, request: Req) -> Result<Rep, ProtocolError> {
        self.calls.lock().unwrap().push(request);
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(unscripted()))
    }
}
pub(crate) fn unscripted() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::UnsupportedOperation,
        "no scripted reply",
        Outcome::NotApplied,
    )
}

/// One change of a fake range log: a row (an integer key, its JSON, the dense vector of column
/// [`FAKE_DENSE`]) or a closed timestamp. Mirrors SearchLatest's log as the voters apply it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum FakeChange {
    Row {
        key: i64,
        ts: u64,
        row: Option<(String, Option<Vec<f32>>)>,
    },
    Closed {
        ts: u64,
        unix_ms: u64,
    },
}
/// The dense column of the fake tables.
pub(crate) const FAKE_DENSE: ColumnId = 1;

/// A Data group as its voters serve it: its committed log, the prefix each voter applied (a
/// missing voter applied all of it), where the log was purged, and faults.
#[derive(Clone, Default)]
pub(crate) struct FakeGroup {
    pub table: Uuid,
    pub dim: u32,
    /// Entry `i` is at index `i + 1`: its term and changes.
    pub log: Vec<(u64, Vec<FakeChange>)>,
    pub applied: BTreeMap<u64, u64>,
    pub purged: u64,
    pub quarantined: BTreeSet<u64>,
    pub not_hosted: BTreeSet<u64>,
    /// RV-INT2: the schema a snapshot carries instead of the one dense column.
    pub schema: Option<SearchSchema>,
}
impl FakeGroup {
    fn applied(&self, node: u64) -> u64 {
        let all = self.log.len() as u64;
        self.applied.get(&node).map_or(all, |a| (*a).min(all))
    }
    fn position(&self, index: u64) -> AppliedPosition {
        let term = index
            .checked_sub(1)
            .and_then(|i| self.log.get(i as usize))
            .map_or(1, |e| e.0);
        AppliedPosition {
            term,
            node_id: 0,
            index,
        }
    }
    fn schema(&self) -> SearchSchema {
        if let Some(s) = &self.schema {
            return s.clone();
        }
        let column = SearchColumn {
            id: FAKE_DENSE,
            kind: VectorKind::Dense,
            dim: self.dim,
            source: None,
        };
        SearchSchema {
            epoch: 1,
            columns: vec![column],
            high: FAKE_DENSE,
            names: Vec::new(),
            serving: vec![FAKE_DENSE],
            text: Vec::new(),
        }
    }
}
fn fake_ts(ts: u64) -> CommitTs {
    CommitTs::new(ts.max(1)).unwrap()
}
fn fake_row(
    table: Uuid,
    json: &str,
    vec: &Option<Vec<f32>>,
    section: &mut VectorSection,
) -> WireRow {
    let vectors = match vec {
        Some(v) => vec![(FAKE_DENSE, VectorKind::Dense, section.push_f32(v).unwrap())],
        None => Vec::new(),
    };
    let _ = table;
    WireRow {
        value: RowJson(serde_json::value::RawValue::from_string(json.to_owned()).unwrap()),
        blobs: Columns(BTreeMap::new()),
        source: Columns(BTreeMap::new()),
        vectors,
    }
}

/// One row of an open fake image: key, commit ts, row JSON and dense vector.
type FakeImageRow = (i64, u64, String, Option<Vec<f32>>);

/// W's feed: a model of each group's voters (contract-w2 section 3).
#[derive(Default)]
pub(crate) struct FakeFeed {
    pub groups: Mutex<BTreeMap<Uuid, FakeGroup>>,
    /// Every tail call: the voter's node and where it asked from.
    pub tails: Mutex<Vec<(u64, TailFrom)>>,
    pub opens: Mutex<Vec<u64>>,
    /// Nodes whose calls fail with a transport error.
    pub down: Mutex<BTreeSet<u64>>,
    /// Open cursors: the newest row of each key at the voter's applied index.
    cursors: Mutex<BTreeMap<Uuid, (Uuid, Vec<FakeImageRow>)>>,
}
impl FakeFeed {
    pub(crate) fn group(&self, id: Uuid, f: impl FnOnce(&mut FakeGroup)) {
        f(self.groups.lock().unwrap().entry(id).or_default())
    }
    fn fail(&self, voter: &VoterAddr) -> Result<(), ProtocolError> {
        match self.down.lock().unwrap().contains(&voter.node_id) {
            true => Err(ProtocolError::new(
                ErrorCode::SearchUnavailable,
                "down",
                Outcome::NotApplied,
            )),
            false => Ok(()),
        }
    }
}
impl FeedClient for FakeFeed {
    fn tail<'a>(
        &'a self,
        voter: &'a VoterAddr,
        req: TailRequest,
    ) -> SearchFuture<'a, (TailReply, Bytes)> {
        Box::pin(async move {
            self.tails
                .lock()
                .unwrap()
                .push((voter.node_id, req.from.clone()));
            self.fail(voter)?;
            let groups = self.groups.lock().unwrap();
            let Some(g) = groups.get(&req.group.group_id) else {
                return Ok((TailReply::NotHosted, Bytes::new()));
            };
            let node = voter.node_id;
            if g.not_hosted.contains(&node) {
                return Ok((TailReply::NotHosted, Bytes::new()));
            }
            if g.quarantined.contains(&node) {
                return Ok((TailReply::Quarantined, Bytes::new()));
            }
            let applied = g.applied(node);
            let after = match &req.from {
                TailFrom::After(p) => p.index,
                TailFrom::Start => 0,
            };
            if after > applied {
                return Ok((
                    TailReply::Behind {
                        applied: g.position(applied),
                    },
                    Bytes::new(),
                ));
            }
            if after < g.purged {
                let reply = TailReply::SnapshotRequired {
                    purged_through: g.purged,
                    applied: g.position(applied),
                };
                return Ok((reply, Bytes::new()));
            }
            let through = applied.min(after + u64::from(req.max_entries.max(1)));
            let mut section = VectorSection::new(usize::MAX);
            let mut entries = Vec::new();
            for index in after + 1..=through {
                let (_, changes) = &g.log[index as usize - 1];
                let changes: Vec<WireChange> = (changes.iter())
                    .map(|c| match c {
                        FakeChange::Row { key, ts, row } => WireChange::Row {
                            key: MvccKey::Row {
                                table_id: g.table,
                                primary_key: Key::Int64(*key),
                            },
                            commit_ts: fake_ts(*ts),
                            row: row
                                .as_ref()
                                .map(|(json, v)| fake_row(g.table, json, v, &mut section)),
                        },
                        FakeChange::Closed { ts, unix_ms } => WireChange::Closed {
                            ts: fake_ts(*ts),
                            unix_ms: *unix_ms,
                        },
                    })
                    .collect();
                if !changes.is_empty() {
                    entries.push(WireEntry {
                        at: g.position(index),
                        changes,
                    });
                }
            }
            let reply = TailReply::Changes {
                entries,
                through: g.position(through),
                start: 1,
                frozen_at: None,
            };
            Ok((reply, Bytes::from(section.into_bytes())))
        })
    }
    fn snapshot_open<'a>(
        &'a self,
        voter: &'a VoterAddr,
        req: SnapshotOpen,
    ) -> SearchFuture<'a, SnapshotOpenReply> {
        Box::pin(async move {
            let cursor = {
                let mut opens = self.opens.lock().unwrap();
                opens.push(voter.node_id);
                Uuid::from_u128(opens.len() as u128)
            };
            self.fail(voter)?;
            let groups = self.groups.lock().unwrap();
            let Some(g) = groups.get(&req.group.group_id) else {
                return Ok(SnapshotOpenReply::NotHosted);
            };
            let applied = g.applied(voter.node_id);
            let (mut rows, mut bound, mut floor) = (BTreeMap::new(), 1, None);
            for (_, changes) in &g.log[..applied as usize] {
                for c in changes {
                    match c {
                        FakeChange::Row { key, ts, row } => {
                            bound = bound.max(*ts);
                            match row {
                                Some((json, v)) => {
                                    rows.insert(*key, (*ts, json.clone(), v.clone()))
                                }
                                None => rows.remove(key),
                            };
                        }
                        FakeChange::Closed { ts, unix_ms } => {
                            floor = Some((fake_ts(*ts), *unix_ms))
                        }
                    }
                }
            }
            let rows = rows
                .into_iter()
                .map(|(k, (ts, j, v))| (k, ts, j, v))
                .collect();
            self.cursors.lock().unwrap().insert(cursor, (g.table, rows));
            Ok(SnapshotOpenReply::Opened {
                cursor,
                at: g.position(applied),
                bound: fake_ts(bound),
                closed_floor: floor,
                schema: g.schema(),
                frozen_at: None,
                idle_ms: 30_000,
            })
        })
    }
    fn snapshot_page<'a>(
        &'a self,
        voter: &'a VoterAddr,
        req: SnapshotPageRequest,
    ) -> SearchFuture<'a, (SnapshotPageReply, Bytes)> {
        Box::pin(async move {
            self.fail(voter)?;
            let cursors = self.cursors.lock().unwrap();
            let Some((table, rows)) = cursors.get(&req.cursor) else {
                return Ok((SnapshotPageReply::Expired, Bytes::new()));
            };
            let after = match &req.after {
                Some(MvccKey::Row {
                    primary_key: Key::Int64(k),
                    ..
                }) => Some(*k),
                _ => None,
            };
            let mut section = VectorSection::new(usize::MAX);
            let left: Vec<_> = rows
                .iter()
                .filter(|r| after.is_none_or(|a| r.0 > a))
                .collect();
            let page: Vec<WireImageRow> = (left.iter().take(usize::from(req.max_items.max(1))))
                .map(|(k, ts, json, v)| WireImageRow {
                    key: MvccKey::Row {
                        table_id: *table,
                        primary_key: Key::Int64(*k),
                    },
                    commit_ts: fake_ts(*ts),
                    row: fake_row(*table, json, v, &mut section),
                })
                .collect();
            let done = page.len() == left.len();
            let next = page.last().map(|r| r.key.clone());
            Ok((
                SnapshotPageReply::Rows {
                    rows: page,
                    next,
                    done,
                },
                Bytes::from(section.into_bytes()),
            ))
        })
    }
    fn snapshot_close<'a>(
        &'a self,
        _voter: &'a VoterAddr,
        req: SnapshotClose,
    ) -> SearchFuture<'a, ()> {
        Box::pin(async move {
            self.cursors.lock().unwrap().remove(&req.cursor);
            Ok(())
        })
    }
}

/// A barrier call the test answers itself, in any order, late, or never.
pub(crate) struct HeldCall {
    pub call: CallId,
    pub node: VoterAddr,
    pub req: BarrierRequest,
    pub reply: tokio::sync::oneshot::Sender<Result<BarrierReply, ProtocolError>>,
}

/// W's leaders: barrier answers and floors. A barrier call is held for the test while `hold` is
/// set; otherwise the script answers it, or else the committed position the test set per group
/// (`At`), and `NotLeader` for a group without one.
#[derive(Default)]
pub(crate) struct FakeLeader {
    pub barrier: Script<(VoterAddr, CallId, BarrierRequest), BarrierReply>,
    pub close: Script<(VoterAddr, CloseInterest), CloseInterestReply>,
    pub hold: std::sync::atomic::AtomicBool,
    pub held: Mutex<Vec<HeldCall>>,
    pub committed: Mutex<BTreeMap<Uuid, AppliedPosition>>,
    pub interest: Mutex<Vec<CloseInterest>>,
}
impl FakeLeader {
    pub(crate) fn take_held(&self) -> Vec<HeldCall> {
        std::mem::take(&mut *self.held.lock().unwrap())
    }
}
impl LeaderClient for FakeLeader {
    fn barrier<'a>(
        &'a self,
        node: &'a VoterAddr,
        call: CallId,
        req: BarrierRequest,
    ) -> SearchFuture<'a, BarrierReply> {
        Box::pin(async move {
            if self.hold.load(std::sync::atomic::Ordering::SeqCst) {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let held = HeldCall {
                    call,
                    node: node.clone(),
                    req,
                    reply: tx,
                };
                self.held.lock().unwrap().push(held);
                return rx.await.unwrap_or_else(|_| Err(unscripted()));
            }
            if self.barrier.has_replies() {
                return self.barrier.answer((node.clone(), call, req));
            }
            self.barrier
                .calls
                .lock()
                .unwrap()
                .push((node.clone(), call, req.clone()));
            let committed = self.committed.lock().unwrap();
            let ranges = (req.ranges.iter())
                .map(|r| match committed.get(&r.group.group_id) {
                    Some(p) => BarrierAnswer::At(*p),
                    None => BarrierAnswer::NotLeader { hint: None },
                })
                .collect();
            Ok(BarrierReply { ranges })
        })
    }
    fn close_interest<'a>(
        &'a self,
        node: &'a VoterAddr,
        req: CloseInterest,
    ) -> SearchFuture<'a, CloseInterestReply> {
        Box::pin(async move {
            self.interest.lock().unwrap().push(req.clone());
            if self.close.has_replies() {
                return self.close.answer((node.clone(), req));
            }
            Ok(CloseInterestReply {
                floors: vec![None; req.ranges.len()],
            })
        })
    }
}

/// I's search workers: scripted, or, once `brute` is set, brute force over an
/// in-memory table, each worker with the ranges it holds and its faults.
#[derive(Default)]
pub(crate) struct FakeWorker {
    pub query: Script<(SearchEndpoint, QueryRequest, Bytes, usize), (QueryReply, Bytes)>,
    pub stats: Script<(SearchEndpoint, StatsRequest), StatsReply>,
    pub floors: Script<(SearchEndpoint, FloorsRequest), FloorsReply>,
    pub brute: Mutex<Option<brute::Brute>>,
    /// Every brute-force call: the worker and the method.
    pub seen: Mutex<Vec<(Uuid, &'static str)>>,
    /// Every brute-force query with its maximum reply bytes.
    pub queries: Mutex<Vec<(Uuid, QueryRequest, usize)>>,
}
impl FakeWorker {
    pub(crate) fn brute(brute: brute::Brute) -> Arc<Self> {
        let fake = Self::default();
        *fake.brute.lock().unwrap() = Some(brute);
        Arc::new(fake)
    }
    /// Changes one worker of the brute-force table.
    pub(crate) fn replica(&self, worker: Uuid, f: impl FnOnce(&mut brute::FakeReplica)) {
        let mut brute = self.brute.lock().unwrap();
        f(brute.as_mut().unwrap().replicas.entry(worker).or_default());
    }
    pub(crate) fn calls(&self, method: &str) -> usize {
        self.seen.lock().unwrap().iter().filter(|(_, m)| *m == method).count()
    }
    fn faults(
        &self,
        worker: &SearchEndpoint,
        method: &'static str,
    ) -> Result<(brute::FakeReplica, Arc<brute::BruteTable>), ProtocolError> {
        self.seen.lock().unwrap().push((worker.worker_id, method));
        let brute = self.brute.lock().unwrap();
        let brute = brute.as_ref().ok_or_else(unscripted)?;
        let replica = brute
            .replicas
            .get(&worker.worker_id)
            .cloned()
            .ok_or_else(brute::down)?;
        Ok((replica, brute.table.clone()))
    }
    fn is_brute(&self) -> bool {
        self.brute.lock().unwrap().is_some()
    }
}
impl WorkerClient for FakeWorker {
    fn query<'a>(
        &'a self,
        worker: &'a SearchEndpoint,
        req: QueryRequest,
        vectors: Bytes,
        max_reply_bytes: usize,
    ) -> SearchFuture<'a, (QueryReply, Bytes)> {
        Box::pin(async move {
            let (reply, vectors) = if self.is_brute() {
                let (replica, table) = self.faults(worker, "query")?;
                self.queries
                    .lock()
                    .unwrap()
                    .push((worker.worker_id, req.clone(), max_reply_bytes));
                replica.pause().await?;
                (brute::query(&table, &replica, &req, &vectors)?, Bytes::new())
            } else {
                self.query.answer((worker.clone(), req, vectors, max_reply_bytes))?
            };
            let oversized = || ProtocolError::new(
                ErrorCode::LimitExceeded,
                "the reply is over its bound",
                Outcome::NotApplied,
            );
            let frame = SearchReplyFrame {
                call: CallId { process: Uuid::nil(), seq: 0 },
                answer: SearchAnswer::Query(reply),
            };
            let mut count = nabedra_resources::memory::CountingWriter {
                bytes: 0,
                limit: max_reply_bytes.checked_sub(vectors.len()).ok_or_else(oversized)?,
            };
            serde_json::to_writer(&mut count, &frame).map_err(|_| oversized())?;
            match frame.answer {
                SearchAnswer::Query(reply) => Ok((reply, vectors)),
                _ => unreachable!("the fake constructed a Query answer"),
            }
        })
    }
    fn stats<'a>(
        &'a self,
        worker: &'a SearchEndpoint,
        req: StatsRequest,
    ) -> SearchFuture<'a, StatsReply> {
        Box::pin(async move {
            if !self.is_brute() {
                return self.stats.answer((worker.clone(), req));
            }
            let (replica, table) = self.faults(worker, "stats")?;
            replica.pause().await?;
            brute::stats(&table, &replica, &req)
        })
    }
    fn floors<'a>(
        &'a self,
        worker: &'a SearchEndpoint,
        req: FloorsRequest,
    ) -> SearchFuture<'a, FloorsReply> {
        Box::pin(async move {
            if !self.is_brute() {
                return self.floors.answer((worker.clone(), req));
            }
            let (replica, _) = self.faults(worker, "floors")?;
            replica.pause().await?;
            Ok(brute::floors(&replica, &req))
        })
    }
}

/// Brute force for `FakeWorker`, and the scores the gateway tests compare
/// with: every row scored exactly, in f64, rounded once to f32.
pub(crate) mod brute {
    use super::*;
    use crate::{
        oltp::mvcc::store::{KeySpan, compare_primary},
        oltp_replication::types::{AppliedPosition, CommitTs, GroupIdentity},
        protocol::{Key, Query, RankOp, Row, Scalar, TableDescriptor, Vector},
    };
    use nabedra_protocol::query_semantics::matches_filter;
    use nabedra_vector::text::Analyzer;
    use std::{collections::HashMap, time::Duration};

    pub(crate) struct Brute {
        pub table: Arc<BruteTable>,
        pub replicas: HashMap<Uuid, FakeReplica>,
    }
    pub(crate) struct BruteTable {
        pub descriptor: TableDescriptor,
        /// The incarnations the workers serve: id, column, full-text index.
        pub columns: Vec<(ColumnId, String, bool)>,
        /// Row versions: key, commit ts, the row (`None`: deleted).
        pub versions: Vec<(Key, u64, Option<Row>)>,
    }
    /// One worker: what it holds and how it misbehaves.
    #[derive(Clone, Debug, Default)]
    pub(crate) struct FakeReplica {
        /// The ranges it holds whole; others are refused with `unheld`.
        pub holds: Vec<QueryRange>,
        pub unheld: Option<Refusal>,
        /// The spans it really has, instead of what it holds (a gap, an
        /// overlap, a stale parent).
        pub has: Option<Vec<KeySpan>>,
        /// Reports the ranges asked as covered, whatever it has.
        pub echo: bool,
        pub delay: Duration,
        pub refuse: Option<Refusal>,
        pub down: bool,
        /// The error every call answers.
        pub fail: Option<ProtocolError>,
        /// Bytes of padding added to every row it returns (an oversized reply).
        pub pad: usize,
        /// Closed floor `(ts, unix_ms)` and bound of every range it holds.
        pub floor: Option<(u64, u64)>,
        /// The newest cut it serves when it lags behind the floor it reports.
        pub serves: Option<u64>,
        pub bound: u64,
        pub queue: u32,
    }
    pub(crate) fn down() -> ProtocolError {
        ProtocolError::new(
            ErrorCode::StorageUnavailable,
            "search worker unreachable",
            Outcome::NotApplied,
        )
    }
    impl FakeReplica {
        pub(crate) async fn pause(&self) -> Result<(), ProtocolError> {
            if !self.delay.is_zero() {
                nabedra_rt::time::sleep(self.delay).await;
            }
            match (&self.fail, self.down) {
                (Some(error), _) => Err(error.clone()),
                (None, true) => Err(down()),
                (None, false) => Ok(()),
            }
        }
        fn held(&self, range: &QueryRange) -> bool {
            self.holds.contains(range)
        }
    }

    /// A query value, decoded.
    #[derive(Clone, Debug)]
    pub(crate) enum ProbeValue {
        Dense(Vec<f32>),
        Sparse(Vec<u32>, Vec<f32>),
        Tokens(usize, Vec<f32>),
        Text(String),
    }
    impl ProbeValue {
        pub(crate) fn of(probe: &Probe, section: &[u8]) -> Result<Self, ProtocolError> {
            Ok(match probe {
                Probe::Dense(v) => Self::Dense(v.f32s(section)?),
                Probe::Sparse { indices, weights } => {
                    Self::Sparse(indices.u32s(section)?, weights.f32s(section)?)
                }
                Probe::Tokens { n, values } => Self::Tokens(*n as usize, values.f32s(section)?),
                Probe::Text(t) => Self::Text(t.clone()),
            })
        }
        pub(crate) fn of_vector(vector: &Vector) -> Self {
            match vector {
                Vector::Dense(v) => Self::Dense(v.clone()),
                Vector::Sparse { indices, weights } => Self::Sparse(indices.clone(), weights.clone()),
                Vector::Multi { values, count } => Self::Tokens(usize::from(*count), values.clone()),
            }
        }
    }

    fn dense(op: RankOp, a: &[f32], b: &[f32]) -> Option<f64> {
        if a.len() != b.len() {
            return None;
        }
        let (mut dot, mut na, mut nb, mut d2) = (0f64, 0f64, 0f64, 0f64);
        for (x, y) in a.iter().zip(b) {
            let (x, y) = (f64::from(*x), f64::from(*y));
            dot += x * y;
            na += x * x;
            nb += y * y;
            d2 += (x - y) * (x - y);
        }
        match op {
            RankOp::Cosine if na == 0.0 || nb == 0.0 => None,
            RankOp::Cosine => Some(dot / (na.sqrt() * nb.sqrt())),
            RankOp::Dot => Some(dot),
            RankOp::L2 => Some(d2.sqrt()),
            RankOp::Match => None,
        }
    }
    fn sparse(op: RankOp, (ai, aw): (&[u32], &[f32]), (bi, bw): (&[u32], &[f32])) -> Option<f64> {
        let norm = |w: &[f32]| w.iter().map(|x| f64::from(*x) * f64::from(*x)).sum::<f64>();
        let (mut i, mut j, mut dot) = (0, 0, 0f64);
        while i < ai.len() && j < bi.len() {
            match ai[i].cmp(&bi[j]) {
                std::cmp::Ordering::Less => i += 1,
                std::cmp::Ordering::Greater => j += 1,
                std::cmp::Ordering::Equal => {
                    dot += f64::from(aw[i]) * f64::from(bw[j]);
                    i += 1;
                    j += 1;
                }
            }
        }
        match op {
            RankOp::Dot => Some(dot),
            RankOp::Cosine => {
                let (na, nb) = (norm(aw), norm(bw));
                (na > 0.0 && nb > 0.0).then(|| dot / (na.sqrt() * nb.sqrt()))
            }
            _ => None,
        }
    }
    /// MaxSim: for every query vector its best row vector, summed.
    fn maxsim(op: RankOp, (n, q): (usize, &[f32]), (m, r): (usize, &[f32])) -> Option<f64> {
        if n == 0 || m == 0 || q.len() % n != 0 || r.len() % m != 0 || q.len() / n != r.len() / m {
            return None;
        }
        let dim = q.len() / n;
        let mut sum = 0.0;
        for qv in q.chunks_exact(dim) {
            sum += r
                .chunks_exact(dim)
                .filter_map(|rv| dense(op, qv, rv))
                .reduce(f64::max)?;
        }
        Some(sum)
    }
    /// BM25 of `doc` for `query`, with table-wide counts.
    fn bm25(analyzer: &Analyzer, query: &str, doc: &str, stats: &TextStats) -> Option<f64> {
        // The constants of `nabedra_vector::impact` search.
        const K1: f64 = 1.2;
        const B: f64 = 0.75;
        let q = analyzer.terms(query).terms;
        let d = analyzer.terms(doc);
        if stats.docs == 0 || stats.df.len() != q.len() {
            return None;
        }
        let avg = stats.words as f64 / stats.docs as f64;
        let n = stats.docs as f64;
        let mut score = 0.0;
        let mut hit = false;
        for ((term, _), df) in q.iter().zip(&stats.df) {
            let Some((_, tf)) = d.terms.iter().find(|(t, _)| t == term) else {
                continue;
            };
            hit = true;
            let tf = f64::from(*tf);
            let df = *df as f64;
            let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln();
            score += idf * tf * (K1 + 1.0) / (tf + K1 * (1.0 - B + B * d.words as f64 / avg));
        }
        hit.then_some(score)
    }
    /// The score of one row value, `None` when the row does not rank.
    pub(crate) fn score(
        op: RankOp,
        probe: &ProbeValue,
        value: Option<&Scalar>,
        text: Option<(&Analyzer, &TextStats)>,
    ) -> Option<f32> {
        let s = match (probe, value?) {
            (ProbeValue::Dense(q), Scalar::Vector(v)) => match &**v {
                Vector::Dense(r) => dense(op, q, r),
                _ => None,
            },
            (ProbeValue::Sparse(qi, qw), Scalar::Vector(v)) => match &**v {
                Vector::Sparse { indices, weights } => sparse(op, (qi, qw), (indices, weights)),
                _ => None,
            },
            (ProbeValue::Tokens(n, q), Scalar::Vector(v)) => match &**v {
                Vector::Multi { values, count } => {
                    maxsim(op, (*n, q), (usize::from(*count), values))
                }
                _ => None,
            },
            (ProbeValue::Text(q), Scalar::Utf8(doc)) => {
                let (analyzer, stats) = text?;
                bm25(analyzer, q, doc, stats)
            }
            _ => None,
        }?;
        Some(s as f32)
    }
    /// Counts of `query`'s terms over `docs`.
    pub(crate) fn count<'d>(
        analyzer: &Analyzer,
        query: &str,
        docs: impl Iterator<Item = &'d str>,
    ) -> TextStats {
        let terms = analyzer.terms(query).terms;
        let mut stats = TextStats {
            docs: 0,
            words: 0,
            df: vec![0; terms.len()],
        };
        for doc in docs {
            let d = analyzer.terms(doc);
            stats.docs += 1;
            stats.words += d.words;
            for ((term, _), df) in terms.iter().zip(stats.df.iter_mut()) {
                if d.terms.iter().any(|(t, _)| t == term) {
                    *df += 1;
                }
            }
        }
        stats
    }
    pub(crate) fn in_span(span: &KeySpan, key: &Key) -> bool {
        span.start
            .as_ref()
            .is_none_or(|s| compare_primary(s, key).is_le())
            && span.end.as_ref().is_none_or(|e| compare_primary(key, e).is_lt())
    }
    pub(crate) fn best(op: RankOp, a: (&Key, f32), b: (&Key, f32)) -> std::cmp::Ordering {
        let by = match op {
            RankOp::L2 => a.1.total_cmp(&b.1),
            _ => b.1.total_cmp(&a.1),
        };
        by.then_with(|| compare_primary(a.0, b.0))
    }

    impl BruteTable {
        pub(crate) fn column(&self, id: ColumnId) -> Option<(&str, bool)> {
            self.columns
                .iter()
                .find(|(c, _, _)| *c == id)
                .map(|(_, name, text)| (name.as_str(), *text))
        }
        pub(crate) fn analyzer(&self, column: &str) -> Option<Analyzer> {
            Analyzer::new(self.descriptor.search.full_text.get(column)?).ok()
        }
        /// The visible row of every key at `cut` (`None`: the newest).
        pub(crate) fn visible(&self, cut: Option<u64>) -> Vec<(&Key, u64, &Row)> {
            let mut newest: Vec<(&Key, u64, Option<&Row>)> = Vec::new();
            for (key, ts, row) in &self.versions {
                if cut.is_some_and(|cut| *ts > cut) {
                    continue;
                }
                match newest.iter_mut().find(|(k, _, _)| *k == key) {
                    Some(slot) if slot.1 < *ts => *slot = (key, *ts, row.as_ref()),
                    Some(_) => {}
                    None => newest.push((key, *ts, row.as_ref())),
                }
            }
            newest
                .into_iter()
                .filter_map(|(k, ts, row)| Some((k, ts, row?)))
                .collect()
        }
    }

    fn refused(req_ranges: &[QueryRange], refusal: Refusal, queue: u32) -> QueryReply {
        QueryReply::Refused {
            refusals: req_ranges
                .iter()
                .map(|r| (r.group.clone(), refusal.clone()))
                .collect(),
            covered: Vec::new(),
            queue,
        }
    }
    fn covered(group: &GroupIdentity, routing_epoch: u64, span: KeySpan) -> Covered {
        Covered {
            group: group.clone(),
            routing_epoch,
            span,
            at: AppliedPosition {
                term: 1,
                node_id: 1,
                index: 1,
            },
        }
    }
    /// The spans this replica answers for and the spans it reports.
    fn spans(replica: &FakeReplica, ranges: &[QueryRange]) -> (Vec<KeySpan>, Vec<Covered>) {
        let data = replica
            .has
            .clone()
            .unwrap_or_else(|| ranges.iter().map(|r| r.span.clone()).collect());
        let reported = if replica.echo || replica.has.is_none() {
            ranges
                .iter()
                .map(|r| covered(&r.group, r.routing_epoch, r.span.clone()))
                .collect()
        } else {
            let group = ranges.first().map(|r| (r.group.clone(), r.routing_epoch));
            let (group, epoch) = group.unwrap_or_else(|| unreachable!("a query names a range"));
            data.iter()
                .map(|s| covered(&group, epoch, s.clone()))
                .collect()
        };
        (data, reported)
    }

    pub(crate) fn query(
        table: &BruteTable,
        replica: &FakeReplica,
        req: &QueryRequest,
        section: &[u8],
    ) -> Result<QueryReply, ProtocolError> {
        if let Some(refusal) = &replica.refuse {
            return Ok(refused(&req.ranges, refusal.clone(), replica.queue));
        }
        let unheld: Vec<_> = req.ranges.iter().filter(|r| !replica.held(r)).cloned().collect();
        if !unheld.is_empty() {
            let refusal = replica.unheld.clone().unwrap_or(Refusal::NotHosted);
            return Ok(refused(&unheld, refusal, replica.queue));
        }
        let rankings: Vec<_> = req.rankings.iter().chain(&req.rerank).collect();
        if rankings.iter().any(|r| table.column(r.column).is_none()) {
            return Ok(refused(&req.ranges, Refusal::SchemaChanged, replica.queue));
        }
        let cut = match req.read {
            ReadMode::Latest => None,
            ReadMode::Snapshot { cut } => {
                let Some((floor, _)) = replica.floor else {
                    return Ok(refused(&req.ranges, Refusal::NoFloor, replica.queue));
                };
                let floor = replica.serves.unwrap_or(floor);
                if cut.get() > floor {
                    let newest = CommitTs::new(floor).unwrap();
                    return Ok(refused(&req.ranges, Refusal::CutTooNew { newest }, replica.queue));
                }
                if cut.get() < replica.bound {
                    let oldest = CommitTs::new(replica.bound).unwrap();
                    return Ok(refused(&req.ranges, Refusal::CutTooOld { oldest }, replica.queue));
                }
                Some(cut.get())
            }
        };
        let (data, covered) = spans(replica, &req.ranges);
        let filter = Query {
            select: None,
            filter: req.filter.clone(),
            order_by: None,
            limit: None,
        };
        let rows: Vec<(&Key, u64, &Row)> = table
            .visible(cut)
            .into_iter()
            .filter(|(k, _, row)| data.iter().any(|s| in_span(s, k)) && matches_filter(&filter, row))
            .collect();
        let score_of = |ranking: &WorkerRanking, stats: Option<&TextStats>, row: &Row| {
            let (name, _) = table.column(ranking.column)?;
            let probe = ProbeValue::of(&ranking.probe, section).ok()?;
            let analyzer = table.analyzer(name);
            let text = analyzer.as_ref().zip(stats);
            score(ranking.op, &probe, row.get(name), text)
        };
        let mut out_rows: Vec<RowOut> = Vec::new();
        let mut index: HashMap<&Key, u32> = HashMap::new();
        let mut lists = Vec::new();
        for (i, ranking) in req.rankings.iter().enumerate() {
            let stats = req.stats.get(i).and_then(|s| s.as_ref());
            let mut scored: Vec<(&Key, f32, &Row, u64)> = rows
                .iter()
                .filter_map(|(k, ts, row)| Some((*k, score_of(ranking, stats, row)?, *row, *ts)))
                .collect();
            scored.sort_by(|a, b| best(ranking.op, (a.0, a.1), (b.0, b.1)));
            let depth = req.candidates.max(req.rerank_candidates).max(req.limit);
            scored.truncate((depth as usize).min(nabedra_vector::types::MAX_LIMIT));
            let mut list = Vec::new();
            for (key, s, row, ts) in scored {
                let at = match index.get(key) {
                    Some(at) => *at,
                    None => {
                        let selected: std::collections::BTreeMap<&str, &Scalar> = req
                            .select
                            .iter()
                            .filter_map(|c| Some((c.as_str(), row.get(c.as_str())?)))
                            .collect();
                        let mut json = serde_json::to_string(&selected).unwrap();
                        if replica.pad > 0 {
                            json.pop();
                            let comma = if selected.is_empty() { "" } else { "," };
                            json.push_str(&format!("{comma}\"_pad\":\"{}\"}}", "x".repeat(replica.pad)));
                        }
                        out_rows.push(RowOut {
                            key: key.clone(),
                            commit_ts: CommitTs::new(ts).unwrap(),
                            columns: RowJson(serde_json::value::RawValue::from_string(json).unwrap()),
                        });
                        index.insert(key, (out_rows.len() - 1) as u32);
                        (out_rows.len() - 1) as u32
                    }
                };
                let rerank = req.rerank.as_ref().and_then(|r| {
                    score_of(r, req.stats.get(req.rankings.len()).and_then(|s| s.as_ref()), row)
                });
                list.push(Candidate {
                    row: at,
                    score: s,
                    rerank,
                });
            }
            lists.push(list);
        }
        Ok(QueryReply::Done {
            lists,
            covered,
            rows: out_rows,
            queue: replica.queue,
        })
    }

    pub(crate) fn stats(
        table: &BruteTable,
        replica: &FakeReplica,
        req: &StatsRequest,
    ) -> Result<StatsReply, ProtocolError> {
        if replica.refuse.is_some() || req.ranges.iter().any(|r| !replica.held(r)) {
            return Err(down());
        }
        let (name, _) = table
            .column(req.column)
            .ok_or_else(|| ProtocolError::new(ErrorCode::ValidationError, "column", Outcome::NotApplied))?;
        let analyzer = table.analyzer(name).unwrap();
        let (data, covered) = spans(replica, &req.ranges);
        let visible = table.visible(None);
        let docs = visible.iter().filter_map(|(k, _, row)| match row.get(name) {
            Some(Scalar::Utf8(doc)) if data.iter().any(|s| in_span(s, k)) => Some(doc.as_str()),
            _ => None,
        });
        Ok(StatsReply {
            stats: count(&analyzer, &req.text, docs),
            covered,
        })
    }

    pub(crate) fn floors(replica: &FakeReplica, req: &FloorsRequest) -> FloorsReply {
        FloorsReply {
            floors: req
                .ranges
                .iter()
                .filter(|r| replica.held(r))
                .map(|r| {
                    (
                        r.group.clone(),
                        replica
                            .floor
                            .map(|(ts, ms)| (CommitTs::new(ts).unwrap(), ms)),
                        CommitTs::new(replica.bound.max(1)).unwrap(),
                    )
                })
                .collect(),
        }
    }
}

/// Control as W, I and K see it.
#[derive(Default)]
pub(crate) struct FakeControl {
    pub assignment: Script<Uuid, Option<SearchAssignment>>,
    pub members: Script<(), Vec<SearchMember>>,
    pub models: Script<(), Vec<EmbedModel>>,
    pub report: Script<SearchReport, ()>,
    pub routes: Script<RoutesRequest, RoutesReply>,
    /// W: the current assignment and routes of each table, answered when no script reply waits,
    /// and every report received.
    pub assignments: Mutex<BTreeMap<Uuid, SearchAssignment>>,
    pub table_routes: Mutex<BTreeMap<Uuid, RoutesReply>>,
    pub reports: Mutex<Vec<SearchReport>>,
}
impl SearchControl for FakeControl {
    fn assignment<'a>(&'a self, table_id: Uuid) -> SearchFuture<'a, Option<SearchAssignment>> {
        Box::pin(async move {
            if self.assignment.has_replies() {
                return self.assignment.answer(table_id);
            }
            let known = self.assignments.lock().unwrap().get(&table_id).cloned();
            match known {
                Some(a) => Ok(Some(a)),
                None => self.assignment.answer(table_id),
            }
        })
    }
    fn members<'a>(&'a self) -> SearchFuture<'a, Vec<SearchMember>> {
        Box::pin(async move { self.members.answer(()) })
    }
    fn models<'a>(&'a self) -> SearchFuture<'a, Vec<EmbedModel>> {
        Box::pin(async move { self.models.answer(()) })
    }
    fn report<'a>(&'a self, report: SearchReport) -> SearchFuture<'a, ()> {
        Box::pin(async move {
            self.reports.lock().unwrap().push(report.clone());
            if self.report.has_replies() {
                return self.report.answer(report);
            }
            Ok(())
        })
    }
    fn routes<'a>(&'a self, req: RoutesRequest) -> SearchFuture<'a, RoutesReply> {
        Box::pin(async move {
            if self.routes.has_replies() {
                return self.routes.answer(req);
            }
            let routes = self
                .table_routes
                .lock()
                .unwrap()
                .get(&req.table_id)
                .cloned();
            routes.ok_or_else(unscripted)
        })
    }
}

/// K's embedder's leaders.
#[derive(Default)]
pub(crate) struct FakeEmbedLeader {
    pub lease: Script<(VoterAddr, LeaseRequest), LeaseReply>,
    pub set: Script<(VoterAddr, SetRequest, Bytes), SetReply>,
    pub fail: Script<(VoterAddr, FailRequest), FailReply>,
}
impl EmbedLeaderClient for FakeEmbedLeader {
    fn lease<'a>(&'a self, node: &'a VoterAddr, req: LeaseRequest) -> SearchFuture<'a, LeaseReply> {
        Box::pin(async move { self.lease.answer((node.clone(), req)) })
    }
    fn set<'a>(
        &'a self,
        node: &'a VoterAddr,
        req: SetRequest,
        vector: Bytes,
    ) -> SearchFuture<'a, SetReply> {
        Box::pin(async move { self.set.answer((node.clone(), req, vector)) })
    }
    fn fail<'a>(&'a self, node: &'a VoterAddr, req: FailRequest) -> SearchFuture<'a, FailReply> {
        Box::pin(async move { self.fail.answer((node.clone(), req)) })
    }
}

/// K's leader handler without the executor extension.
#[derive(Default)]
pub(crate) struct FakeSetVectorProposer {
    pub set: Script<SetVectorCall, SearchReply>,
}
impl SetVectorProposer for FakeSetVectorProposer {
    fn set_vector<'a>(
        &'a self,
        _handle: &'a ParticipantHandle,
        req: SetVectorCall,
    ) -> SearchFuture<'a, SearchReply> {
        Box::pin(async move { self.set.answer(req) })
    }
}

/// K's provider, in process. K replaces it with a local HTTP server (late,
/// twice, never, 500, 429, oversize, NaN, wrong dimension, redirect).
#[derive(Default)]
pub(crate) struct FakeProvider {
    pub embed: Script<(String, Vec<String>), Vec<Vec<f32>>>,
}
impl EmbeddingProvider for FakeProvider {
    fn embed<'a>(
        &'a self,
        model: &'a EmbedModel,
        texts: &'a [&'a str],
        _call: EmbedCall,
    ) -> SearchFuture<'a, Vec<Vec<f32>>> {
        Box::pin(async move {
            let texts = texts.iter().map(|text| text.to_string()).collect();
            self.embed.answer((model.name.as_str().to_owned(), texts))
        })
    }
}

/// I's query-string embedding.
#[derive(Default)]
pub(crate) struct FakeQueryEmbedder {
    pub embed: Script<(Uuid, ColumnId, String, String), Arc<[f32]>>,
}
impl QueryEmbedder for FakeQueryEmbedder {
    fn embed_query<'a>(
        &'a self,
        table_id: Uuid,
        column: ColumnId,
        model: &'a str,
        text: &'a str,
        _deadline: nabedra_rt::time::Instant,
    ) -> SearchFuture<'a, Arc<[f32]>> {
        Box::pin(async move {
            self.embed
                .answer((table_id, column, model.to_owned(), text.to_owned()))
        })
    }
}

#[tokio::test]
async fn vs00_fakes_answer_their_script_then_unsupported() {
    let control = FakeControl::default();
    control.assignment.push(Ok(None));
    let table = Uuid::from_u128(3);
    assert_eq!(control.assignment(table).await.unwrap(), None);
    assert_eq!(
        control.assignment(table).await.unwrap_err().code,
        ErrorCode::UnsupportedOperation
    );
    assert_eq!(control.assignment.calls(), vec![table, table]);
    let embedder = FakeQueryEmbedder::default();
    embedder.embed.push(Ok(Arc::from(vec![1.0f32, 0.0])));
    let vector = embedder
        .embed_query(table, 1, "m", "hello", nabedra_rt::time::now())
        .await
        .unwrap();
    assert_eq!(&vector[..], &[1.0, 0.0]);
    assert_eq!(
        embedder.embed.calls(),
        vec![(table, 1, "m".to_owned(), "hello".to_owned())]
    );
}
