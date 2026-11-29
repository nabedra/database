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
            self.opens.lock().unwrap().push(voter.node_id);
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
            let cursor = Uuid::from_u128(self.opens.lock().unwrap().len() as u128);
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

/// I's search workers.
#[derive(Default)]
pub(crate) struct FakeWorker {
    pub query: Script<(SearchEndpoint, QueryRequest, Bytes), (QueryReply, Bytes)>,
    pub stats: Script<(SearchEndpoint, StatsRequest), StatsReply>,
    pub floors: Script<(SearchEndpoint, FloorsRequest), FloorsReply>,
}
impl WorkerClient for FakeWorker {
    fn query<'a>(
        &'a self,
        worker: &'a SearchEndpoint,
        req: QueryRequest,
        vectors: Bytes,
    ) -> SearchFuture<'a, (QueryReply, Bytes)> {
        Box::pin(async move { self.query.answer((worker.clone(), req, vectors)) })
    }
    fn stats<'a>(
        &'a self,
        worker: &'a SearchEndpoint,
        req: StatsRequest,
    ) -> SearchFuture<'a, StatsReply> {
        Box::pin(async move { self.stats.answer((worker.clone(), req)) })
    }
    fn floors<'a>(
        &'a self,
        worker: &'a SearchEndpoint,
        req: FloorsRequest,
    ) -> SearchFuture<'a, FloorsReply> {
        Box::pin(async move { self.floors.answer((worker.clone(), req)) })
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
    let vector = embedder.embed_query(table, 1, "m", "hello").await.unwrap();
    assert_eq!(&vector[..], &[1.0, 0.0]);
    assert_eq!(
        embedder.embed.calls(),
        vec![(table, 1, "m".to_owned(), "hello".to_owned())]
    );
}
