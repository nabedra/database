//! The search worker process against `testkit::FakeFeed`, `FakeLeader` and `FakeControl`
//! (contract-w2 1.1 W): the barrier client's coalescing and correlation, the feed's voter choice,
//! installs after a purge, serving rules per range and column, drops by epoch, and reports. Each
//! process-level mutant of the specs breaks the scenario named after its rule.
use super::{assign::Enrollment, *};
use crate::{
    oltp::mvcc::{
        catalog::{CatalogSearchColumn, CatalogSearchKind, ColumnLife, ShardRoute},
        vector::{SearchColumn, VectorKind},
    },
    oltp_replication::{
        search_rpc::*,
        types::{AppliedPosition, CommitTs, Digest, GroupKind, Text, WorkerEnrollment},
    },
    oltp_runtime::search::testkit::{
        FAKE_DENSE, FakeChange, FakeControl, FakeFeed, FakeLeader, HeldCall,
    },
    protocol::{
        ColumnType as WireType, ErrorCode, Key, ProtocolError, RankOp, SearchOptions, TableFormat,
    },
};
use bytes::Bytes;
use std::{sync::atomic::Ordering, time::Duration};

const TABLE: Uuid = Uuid::from_u128(0x7a);
const ME: Uuid = Uuid::from_u128(0x5e);
const G: u128 = 0x91;

fn group(id: u128) -> GroupIdentity {
    GroupIdentity {
        cluster_id: Uuid::from_u128(1),
        database: Text::new("db".into()).unwrap(),
        group_id: Uuid::from_u128(id),
        kind: GroupKind::Data {
            table_id: TABLE,
            shard_id: Uuid::from_u128(id),
        },
        group_format_version: 1,
    }
}

fn voter(g: u128, node: u64) -> VoterAddr {
    let worker = WorkerEnrollment {
        worker_id: Uuid::from_u128(1000 + u128::from(node)),
        incarnation: Uuid::from_u128(1),
        certificate_sha256: Digest::from_bytes([0; 32]),
        endpoint: Text::new("127.0.0.1:1".into()).unwrap(),
        server_name: Text::new("n".into()).unwrap(),
        enrollment_revision: 1,
    };
    VoterAddr {
        group: group(g),
        node_id: node,
        worker,
    }
}

fn all() -> KeySpan {
    KeySpan {
        start: None,
        end: None,
    }
}

#[derive(Default)]
struct FakeDirectory {
    voters: Mutex<BTreeMap<Uuid, Vec<Voter>>>,
    enrolled: Mutex<Vec<Enrollment>>,
}

fn descriptor() -> TableDescriptor {
    let schema = [
        ("id", WireType::Int64),
        ("tag", WireType::Utf8),
        ("emb", WireType::Vector(2)),
    ];
    TableDescriptor {
        id: TABLE,
        name: "t".into(),
        schema: schema.into_iter().map(|(n, t)| (n.to_owned(), t)).collect(),
        key: "id".into(),
        format: TableFormat::Parquet,
        search: SearchOptions::default(),
    }
}

impl Directory for FakeDirectory {
    fn enroll<'a>(&'a self, member: Enrollment) -> SearchFuture<'a, ()> {
        Box::pin(async move {
            self.enrolled.lock().unwrap().push(member);
            Ok(())
        })
    }
    fn voters<'a>(&'a self, group: &'a GroupIdentity) -> SearchFuture<'a, Vec<Voter>> {
        Box::pin(async move {
            Ok(self
                .voters
                .lock()
                .unwrap()
                .get(&group.group_id)
                .cloned()
                .unwrap_or_default())
        })
    }
    fn descriptor<'a>(&'a self, _table_id: Uuid) -> SearchFuture<'a, TableDescriptor> {
        Box::pin(async move { Ok(descriptor()) })
    }
}

struct Fx {
    worker: Arc<Worker>,
    feed: Arc<FakeFeed>,
    leader: Arc<FakeLeader>,
    control: Arc<FakeControl>,
    directory: Arc<FakeDirectory>,
}

fn assignment(epoch: u64, since: u64, draining: Option<Draining>) -> SearchAssignment {
    let replica = SearchReplica {
        worker_id: ME,
        since_epoch: since,
        draining,
    };
    SearchAssignment {
        table_id: TABLE,
        epoch,
        shards: vec![SearchShard {
            spans: vec![all()],
            replicas: vec![replica],
        }],
        next: None,
    }
}

fn routes(columns: &[(u16, &str)]) -> RoutesReply {
    let column = |(id, name): &(u16, &str)| CatalogSearchColumn {
        id: *id,
        name: Text::new((*name).into()).unwrap(),
        kind: CatalogSearchKind::Vector(SearchColumn {
            id: *id,
            kind: VectorKind::Dense,
            dim: 2,
            source: None,
        }),
        state: ColumnLife::Ready,
    };
    let shard = ShardRoute {
        group: group(G),
        span: all(),
        schema_epoch: 1,
        routing_epoch: 1,
    };
    RoutesReply {
        descriptor: descriptor(),
        schema_epoch: 1,
        routing_epoch: 1,
        shards: vec![shard],
        next: None,
        building_embeddings: Vec::new(),
        columns: columns.iter().map(column).collect(),
    }
}

fn config() -> Config {
    Config {
        worker_id: ME,
        database: "db".into(),
        zone: "a".into(),
        tables: vec![TABLE],
        poll: Duration::from_millis(100),
        barrier_retry: Duration::from_millis(40),
        lag_entries: 2,
        reply_bytes: 1 << 20,
        ..Config::default()
    }
}

pub(crate) fn shared() -> Arc<crate::oltp::pool::WorkerSharedResources> {
    crate::oltp::pool::WorkerSharedResources::new(
        2,
        crate::config::WorkerResources {
            max_threads: 4,
            ..Default::default()
        },
        crate::oltp::pool::SharedResourceConfig::default(),
    )
    .unwrap()
}

fn fx(mutant: &'static str) -> Fx {
    fx_with(mutant, |feed| feed)
}

/// `fx` with the worker's feed client wrapped.
fn fx_with(
    mutant: &'static str,
    wrap: impl FnOnce(Arc<dyn FeedClient>) -> Arc<dyn FeedClient>,
) -> Fx {
    let (feed, leader, control) = (
        Arc::new(FakeFeed::default()),
        Arc::new(FakeLeader::default()),
        Arc::new(FakeControl::default()),
    );
    let directory = Arc::new(FakeDirectory::default());
    feed.group(Uuid::from_u128(G), |g| {
        g.table = TABLE;
        g.dim = 2;
    });
    control
        .assignments
        .lock()
        .unwrap()
        .insert(TABLE, assignment(1, 1, None));
    control
        .table_routes
        .lock()
        .unwrap()
        .insert(TABLE, routes(&[(FAKE_DENSE, "emb")]));
    // Node 2 is in this worker's zone, so the feed reads it first.
    let voters = vec![
        Voter {
            addr: voter(G, 1),
            zone: "b".into(),
        },
        Voter {
            addr: voter(G, 2),
            zone: "a".into(),
        },
    ];
    directory
        .voters
        .lock()
        .unwrap()
        .insert(Uuid::from_u128(G), voters);
    let ports = Ports {
        feed: wrap(feed.clone()),
        leader: leader.clone(),
        control: control.clone(),
        directory: directory.clone(),
    };
    let worker = Worker::start(config(), ports, shared(), Mutants(mutant)).unwrap();
    Fx {
        worker,
        feed,
        leader,
        control,
        directory,
    }
}

impl Fx {
    fn push(&self, changes: Vec<FakeChange>) {
        self.feed
            .group(Uuid::from_u128(G), |g| g.log.push((1, changes)));
        self.commit();
    }
    fn put(&self, key: i64, ts: u64, v: [f32; 2]) {
        let json = format!("{{\"id\":{key},\"tag\":\"t{ts}\"}}");
        self.push(vec![FakeChange::Row {
            key,
            ts,
            row: Some((json, Some(v.to_vec()))),
        }]);
    }
    fn delete(&self, key: i64, ts: u64) {
        self.push(vec![FakeChange::Row { key, ts, row: None }]);
    }
    /// The leader's committed position is the end of the log.
    fn commit(&self) {
        let len = self.feed.groups.lock().unwrap()[&Uuid::from_u128(G)]
            .log
            .len() as u64;
        let at = AppliedPosition {
            term: 1,
            node_id: 0,
            index: len,
        };
        self.leader
            .committed
            .lock()
            .unwrap()
            .insert(Uuid::from_u128(G), at);
    }
    fn phase(&self) -> Option<Phase> {
        self.phase_of(G)
    }
    fn phase_of(&self, group_id: u128) -> Option<Phase> {
        self.worker
            .range(TABLE, convert::range_id(&group(group_id)))
            .map(|r| r.phase)
    }
    async fn until(&self, phase: Phase) {
        self.until_group(G, phase).await;
    }
    async fn until_group(&self, group_id: u128, phase: Phase) {
        for _ in 0..500 {
            self.worker.poll().await;
            if self.phase_of(group_id) == Some(phase) {
                return;
            }
            nabedra_rt::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("the range never reached {phase:?}: {:?}", self.phase_of(group_id));
    }
    async fn query(&self, read: ReadMode, ranges: Vec<QueryRange>, column: u16) -> QueryReply {
        let (req, vectors) = query_request(read, ranges, column);
        self.worker
            .query(req, &vectors)
            .await
            .unwrap()
            .0
    }
    async fn latest(&self) -> QueryReply {
        self.query(ReadMode::Latest, vec![whole(G, 1)], FAKE_DENSE)
            .await
    }
}

fn query_request(read: ReadMode, ranges: Vec<QueryRange>, column: u16) -> (QueryRequest, Bytes) {
    let mut section = VectorSection::new(1 << 20);
    let probe = Probe::Dense(section.push_f32(&[1.0, 0.0]).unwrap());
    let req = QueryRequest {
        table_id: TABLE,
        assignment_epoch: 1,
        ranges,
        read,
        rankings: vec![WorkerRanking {
            column,
            op: RankOp::Dot,
            probe,
        }],
        fused: true,
        filter: None,
        limit: 100,
        candidates: 100,
        recall: 1.0,
        exact: true,
        rerank: None,
        rerank_candidates: 0,
        select: vec![Text::new("tag".into()).unwrap()],
        stats: Vec::new(),
        budget: QueryBudget {
            cpu_us: 1 << 40,
            io_bytes: u64::MAX,
            memory_bytes: u64::MAX,
            deadline_ms: 300,
        },
        class: QueryClass::Interactive,
    };
    (req, Bytes::from(section.into_bytes()))
}

fn whole(g: u128, routing_epoch: u64) -> QueryRange {
    QueryRange {
        group: group(g),
        routing_epoch,
        span: all(),
    }
}

/// The keys and commit timestamps of a reply's first list.
fn keys(reply: &QueryReply) -> Option<BTreeMap<i64, u64>> {
    let QueryReply::Done { lists, rows, .. } = reply else {
        return None;
    };
    let key = |c: &Candidate| match &rows[c.row as usize].key {
        Key::Int64(k) => (*k, rows[c.row as usize].commit_ts.get()),
        Key::Utf8(_) => (-1, 0),
    };
    Some(lists[0].iter().map(key).collect())
}

fn refusals(reply: &QueryReply) -> Vec<Refusal> {
    match reply {
        QueryReply::Refused { refusals, .. } => refusals.iter().map(|(_, r)| r.clone()).collect(),
        QueryReply::Done { .. } => Vec::new(),
    }
}

// ----- Barriers (SearchLatest JoinBarrier .. RecvReply).

fn barriers(mutant: &'static str) -> (Arc<Barriers>, Arc<FakeLeader>) {
    let leader = Arc::new(FakeLeader::default());
    leader.hold.store(true, Ordering::SeqCst);
    (
        Barriers::new(
            leader.clone(),
            Uuid::from_u128(9),
            Duration::from_millis(40),
            Mutants(mutant),
        ),
        leader,
    )
}

fn ask(g: u128) -> (VoterAddr, BarrierRange) {
    (
        voter(g, 1),
        BarrierRange {
            group: group(g),
            routing_epoch: 1,
            columns: vec![1],
        },
    )
}

fn at(index: u64) -> BarrierReply {
    BarrierReply {
        ranges: vec![BarrierAnswer::At(AppliedPosition {
            term: 1,
            node_id: 1,
            index,
        })],
    }
}

async fn held(leader: &FakeLeader, n: usize) -> Vec<HeldCall> {
    for _ in 0..400 {
        if leader.held.lock().unwrap().len() >= n {
            return leader.take_held();
        }
        nabedra_rt::time::sleep(Duration::from_millis(2)).await;
    }
    panic!("{n} barrier calls never came");
}

fn answer(h: HeldCall, reply: BarrierReply) {
    let _ = h.reply.send(Ok(reply));
}

async fn answered(rx: &mut tokio::task::JoinHandle<Vec<Option<BarrierAnswer>>>) -> Option<u64> {
    match nabedra_rt::time::timeout(Duration::from_millis(150), rx).await {
        Ok(Ok(a)) => match a.into_iter().next().flatten() {
            Some(BarrierAnswer::At(p)) => Some(p.index),
            _ => None,
        },
        _ => None,
    }
}

async fn join_after_send(mutant: &'static str) -> (Option<u64>, Option<u64>) {
    let (b, leader) = barriers(mutant);
    let (b1, b2) = (b.clone(), b.clone());
    let mut q1 = nabedra_rt::task::spawn(async move { b1.wait(TABLE, vec![ask(G)]).await });
    let first = held(&leader, 1).await.pop().unwrap();
    // A write is acknowledged now; then a second query starts and must not take the first reply.
    let mut q2 = nabedra_rt::task::spawn(async move { b2.wait(TABLE, vec![ask(G)]).await });
    nabedra_rt::time::sleep(Duration::from_millis(5)).await;
    answer(first, at(5));
    let a1 = answered(&mut q1).await;
    // A query that joined the sent barrier needs no second one: only the correct worker sends it.
    nabedra_rt::time::sleep(Duration::from_millis(20)).await;
    for second in leader.take_held() {
        answer(second, at(9));
    }
    (a1, answered(&mut q2).await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs01_a_query_joins_only_a_barrier_that_is_not_sent_yet() {
    assert_eq!(join_after_send("none").await, (Some(5), Some(9)));
    let (_, a2) = join_after_send("join_inflight_barrier").await;
    assert_eq!(
        a2,
        Some(5),
        "the mutant answers the late query with the earlier barrier"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs01_queries_waiting_together_share_one_barrier_rpc() {
    let (b, leader) = barriers("none");
    let (b1, b2) = (b.clone(), b.clone());
    let mut q1 = nabedra_rt::task::spawn(async move { b1.wait(TABLE, vec![ask(G)]).await });
    let first = held(&leader, 1).await.pop().unwrap();
    let mut q2 = nabedra_rt::task::spawn(async move { b2.wait(TABLE, vec![ask(G)]).await });
    let b3 = b.clone();
    let mut q3 = nabedra_rt::task::spawn(async move { b3.wait(TABLE, vec![ask(G)]).await });
    nabedra_rt::time::sleep(Duration::from_millis(5)).await;
    answer(first, at(3));
    assert_eq!(answered(&mut q1).await, Some(3));
    let mut next = held(&leader, 1).await;
    nabedra_rt::time::sleep(Duration::from_millis(5)).await;
    assert!(
        leader.held.lock().unwrap().is_empty(),
        "two waiting queries share one RPC"
    );
    answer(next.pop().unwrap(), at(4));
    assert_eq!(
        (answered(&mut q2).await, answered(&mut q3).await),
        (Some(4), Some(4))
    );
}

async fn late_reply(mutant: &'static str) -> Option<u64> {
    let (b, leader) = barriers(mutant);
    let mut q = nabedra_rt::task::spawn(async move { b.wait(TABLE, vec![ask(G)]).await });
    let first = held(&leader, 1).await.pop().unwrap();
    // The deadline passes: the barrier is sent again under a new identity.
    let retry = held(&leader, 1).await.pop().unwrap();
    assert_ne!(first.call, retry.call);
    assert_eq!(first.call.process, retry.call.process);
    answer(first, at(3));
    nabedra_rt::time::sleep(Duration::from_millis(10)).await;
    answer(retry, at(7));
    answered(&mut q).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs02_a_late_reply_to_an_earlier_try_answers_nothing() {
    assert_eq!(late_reply("none").await, Some(7));
    assert_eq!(late_reply("uncorrelated_reply").await, Some(3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int2_vs03_barrier_retry_shares_the_query_deadline() {
    delayed_barrier(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int2_vs03_reach_shares_the_query_deadline() {
    delayed_barrier(true).await;
}

async fn delayed_barrier(retry_answers: bool) {
    let f = fx("no_barrier_retry");
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    f.leader.hold.store(true, Ordering::SeqCst);
    let (mut req, vectors) = query_request(ReadMode::Latest, vec![whole(G, 1)], FAKE_DENSE);
    req.budget.deadline_ms = 500;
    let start = nabedra_rt::time::now();
    let query = nabedra_rt::time::timeout_at(
        start + Duration::from_millis(650), f.worker.query(req, &vectors),
    );
    let (result, ()) = tokio::join!(query, async {
        let first = held(&f.leader, 1).await.pop().unwrap();
        nabedra_rt::time::sleep_until(start + Duration::from_millis(360)).await;
        answer(first, BarrierReply { ranges: vec![BarrierAnswer::NotLeader { hint: None }] });
        let retry = held(&f.leader, 1).await.pop().unwrap();
        if retry_answers {
            // The follower never reaches this index.
            answer(retry, at(20));
        } else {
            // Keep its reply open until the query deadline has passed.
            nabedra_rt::time::sleep_until(start + Duration::from_millis(650)).await;
            drop(retry);
        }
    });
    let (reply, _) = result.expect("barrier retry and reach must share the query deadline").unwrap();
    let why = if retry_answers { Refusal::Behind } else { Refusal::Unavailable };
    assert_eq!(refusals(&reply), vec![why]);
}

async fn lost_reply(mutant: &'static str) -> Option<u64> {
    let (b, leader) = barriers(mutant);
    let mut q = nabedra_rt::task::spawn(async move { b.wait(TABLE, vec![ask(G)]).await });
    let first = held(&leader, 1).await.pop().unwrap();
    drop(first); // The reply is lost.
    // Reply as soon as the retry arrives, before its own deadline can expire.
    let Ok(retries) = nabedra_rt::time::timeout(Duration::from_millis(150), held(&leader, 1)).await
    else {
        return None;
    };
    for retry in retries {
        answer(retry, at(6));
    }
    answered(&mut q).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs02_a_lost_barrier_is_sent_again() {
    assert_eq!(lost_reply("none").await, Some(6));
    assert_eq!(lost_reply("no_barrier_retry").await, None);
}

// ----- Feed, install and serving.

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs02_the_feed_reads_its_own_zone_first_and_leaves_a_voter_that_lags() {
    let f = fx("none");
    for k in 1..=3 {
        f.put(k, 10 + k as u64, [1.0, 0.0]);
    }
    f.until(Phase::Ready).await;
    assert_eq!(
        f.feed.opens.lock().unwrap()[0],
        2,
        "the own-zone voter first"
    );
    // The own-zone voter stops at 3; the other one applies on.
    f.feed.group(Uuid::from_u128(G), |g| {
        g.applied.insert(2, 3);
    });
    for k in 4..=8 {
        f.put(k, 20 + k as u64, [1.0, 0.0]);
    }
    let reply = f.query(ReadMode::Latest, vec![whole(G, 1)], FAKE_DENSE);
    let reply = nabedra_rt::time::timeout(Duration::from_secs(5), async {
        let mut reply = reply.await;
        for _ in 0..20 {
            if keys(&reply).is_some_and(|k| k.len() == 8) {
                break;
            }
            reply = f.latest().await;
        }
        reply
    })
    .await
    .unwrap();
    assert_eq!(keys(&reply).map(|k| k.len()), Some(8), "{reply:?}");
    assert!(
        f.feed.tails.lock().unwrap().iter().any(|(n, _)| *n == 1),
        "it moved to the other voter"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs02_a_purged_log_installs_a_snapshot_and_serves_after_a_fresh_barrier() {
    let f = fx("none");
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    // The voters purge their log behind the worker while it is stopped from reading.
    f.feed.down.lock().unwrap().extend([1, 2]);
    nabedra_rt::time::sleep(Duration::from_millis(20)).await;
    f.put(2, 12, [0.5, 0.0]);
    f.put(3, 13, [0.25, 0.0]);
    f.feed.group(Uuid::from_u128(G), |g| g.purged = 3);
    f.feed.down.lock().unwrap().clear();
    let mut reply = f.latest().await;
    for _ in 0..50 {
        if keys(&reply).is_some_and(|k| k.len() == 3) {
            break;
        }
        f.worker.poll().await;
        reply = f.latest().await;
    }
    assert_eq!(
        keys(&reply),
        Some(BTreeMap::from([(1, 11), (2, 12), (3, 13)]))
    );
    assert!(f.feed.opens.lock().unwrap().len() >= 2, "a second install");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs05_updates_and_deletes_show_at_the_next_barrier() {
    let f = fx("none");
    f.put(1, 11, [1.0, 0.0]);
    f.put(2, 12, [0.5, 0.0]);
    f.until(Phase::Ready).await;
    assert_eq!(
        keys(&f.latest().await),
        Some(BTreeMap::from([(1, 11), (2, 12)]))
    );
    f.put(1, 21, [0.25, 0.0]);
    f.delete(2, 22);
    assert_eq!(keys(&f.latest().await), Some(BTreeMap::from([(1, 21)])));
    let QueryReply::Done { rows, .. } = f.latest().await else {
        panic!()
    };
    assert_eq!(
        rows[0].columns.0.get(),
        r#"{"tag":"t21"}"#,
        "selected columns of the pinned row"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs14_projection_uses_the_incarnation_in_the_index_layout() {
    let f = fx("none");
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    // The Catalog names can be ahead of the layout applied by the feed.
    {
        let mut tables = f.worker.tables();
        let table = tables.get_mut(&TABLE).unwrap();
        assert!(table.layout.columns.contains_key(&FAKE_DENSE));
        table.names.insert(FAKE_DENSE + 1, "emb".into());
    }
    let (mut req, vectors) = query_request(ReadMode::Latest, vec![whole(G, 1)], FAKE_DENSE);
    req.select = vec![Text::try_from("emb").unwrap()];
    let (QueryReply::Done { rows, .. }, _) = f.worker.query(req, &vectors).await.unwrap() else {
        panic!("the indexed incarnation must remain readable");
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].columns.0.get(), r#"{"emb":{"f32":"AACAPwAAAAA="}}"#);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs06_covered_is_the_workers_own_view_and_other_ranges_are_refused() {
    let f = fx("none");
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    let stale_span = QueryRange {
        span: KeySpan {
            start: Some(Key::Int64(5)),
            end: None,
        },
        ..whole(G, 1)
    };
    let QueryReply::Done { covered, .. } = f
        .query(ReadMode::Latest, vec![stale_span], FAKE_DENSE)
        .await
    else {
        panic!()
    };
    assert_eq!(covered.len(), 1);
    assert_eq!(
        (covered[0].span.clone(), covered[0].at.index),
        (all(), 1),
        "not an echo of the request"
    );
    assert_eq!(
        refusals(
            &f.query(ReadMode::Latest, vec![whole(0x92, 1)], FAKE_DENSE)
                .await
        ),
        vec![Refusal::NotHosted]
    );
    assert_eq!(
        refusals(
            &f.query(ReadMode::Latest, vec![whole(G, 2)], FAKE_DENSE)
                .await
        ),
        vec![Refusal::StaleRoute]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int2_vs06_a_dropped_range_does_not_take_another_ranges_barrier() {
    let f = fx("no_barrier_retry");
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    let dropped = group(G - 1);
    let id = convert::range_id(&dropped);
    let mut info = f.worker.range(TABLE, convert::range_id(&group(G))).unwrap();
    info.group = dropped;
    info.stop = Arc::new(watch::channel(false).0);
    f.worker.tables().get_mut(&TABLE).unwrap().ranges.insert(id, info);

    f.leader.hold.store(true, Ordering::SeqCst);
    let (reply, ()) = tokio::join!(
        f.query(ReadMode::Latest, vec![whole(G - 1, 1), whole(G, 1)], FAKE_DENSE),
        async {
            let first = held(&f.leader, 1).await.pop().unwrap();
            assert_eq!(first.req.ranges.len(), 2);
            f.worker.recv_drop(TABLE, id, 1).await;
            answer(first, BarrierReply {
                ranges: vec![BarrierAnswer::NotLeader { hint: None }; 2],
            });
            let retry = held(&f.leader, 1).await.pop().unwrap();
            assert_eq!(retry.req.ranges[0].group, group(G));
            answer(retry, at(1));
        },
    );
    assert_eq!(keys(&reply), Some(BTreeMap::from([(1, 11)])));
}

async fn behind_barrier(mutant: &'static str) -> QueryReply {
    let f = fx(mutant);
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    // Acknowledged at the leader; no voter applied it yet.
    f.feed.group(Uuid::from_u128(G), |g| {
        g.applied.extend([(1, 1), (2, 1)]);
    });
    f.put(2, 12, [1.0, 0.0]);
    f.latest().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs01_a_range_serves_latest_only_once_it_applied_the_barrier() {
    assert_eq!(
        refusals(&behind_barrier("none").await),
        vec![Refusal::Behind]
    );
    // Served behind its barrier, the acknowledged write at 2 is missing.
    assert_eq!(
        keys(&behind_barrier("serve_behind_barrier").await),
        Some(BTreeMap::from([(1, 11)]))
    );
}

async fn after_drop(mutant: &'static str) -> QueryReply {
    let f = fx(mutant);
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    f.worker
        .recv_drop(TABLE, convert::range_id(&group(G)), 1)
        .await;
    f.latest().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs06_a_replica_that_dropped_its_range_never_answers_for_it() {
    assert_eq!(
        refusals(&after_drop("none").await),
        vec![Refusal::NotHosted]
    );
    assert_eq!(
        keys(&after_drop("old_replica_serves_empty").await),
        Some(BTreeMap::new())
    );
}

async fn while_syncing(mutant: &'static str) -> QueryReply {
    let f = fx(mutant);
    f.put(1, 11, [1.0, 0.0]);
    f.feed.down.lock().unwrap().extend([1, 2]);
    f.worker.poll().await;
    nabedra_rt::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(f.phase(), Some(Phase::Install));
    f.latest().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs06_a_range_being_synced_is_not_served() {
    assert_eq!(
        refusals(&while_syncing("none").await),
        vec![Refusal::Behind]
    );
    assert_eq!(
        keys(&while_syncing("serve_before_whole").await),
        Some(BTreeMap::new())
    );
}

async fn late_drop(mutant: &'static str) -> QueryReply {
    let f = fx(mutant);
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    // Moved away and back: the worker holds the range under epoch 3 now.
    f.control
        .assignments
        .lock()
        .unwrap()
        .insert(TABLE, assignment(3, 3, None));
    f.worker.poll().await;
    // The drop of the assignment that epoch 2 ended arrives late.
    f.worker
        .recv_drop(TABLE, convert::range_id(&group(G)), 2)
        .await;
    f.latest().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs06_a_late_drop_of_an_earlier_epoch_keeps_the_later_assignment() {
    assert_eq!(
        keys(&late_drop("none").await),
        Some(BTreeMap::from([(1, 11)]))
    );
    assert_eq!(
        refusals(&late_drop("drop_without_epoch").await),
        vec![Refusal::NotHosted]
    );
}

async fn re_added(mutant: &'static str) -> QueryReply {
    let f = fx(mutant);
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    // The column was dropped and added again: same name, incarnation 2, not synced here yet.
    f.control
        .table_routes
        .lock()
        .unwrap()
        .insert(TABLE, routes(&[(FAKE_DENSE, "emb"), (2, "emb")]));
    f.worker.poll().await;
    f.query(ReadMode::Latest, vec![whole(G, 1)], 2).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs14_a_column_is_served_by_its_incarnation_never_by_its_name() {
    assert_eq!(
        refusals(&re_added("none").await),
        vec![Refusal::SchemaChanged]
    );
    assert!(keys(&re_added("serve_by_name").await).is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs14_reports_name_each_column_syncing_until_the_range_is_ready() {
    let f = fx("none");
    f.put(1, 11, [1.0, 0.0]);
    f.feed.down.lock().unwrap().extend([1, 2]);
    f.worker.poll().await;
    assert!(f.control.reports.lock().unwrap().is_empty());
    f.feed.down.lock().unwrap().clear();
    f.until(Phase::Ready).await;
    f.worker.poll().await;
    let last = f.control.reports.lock().unwrap().last().cloned().unwrap();
    assert_eq!(
        last.ranges[0].columns,
        vec![(FAKE_DENSE, ColumnState::Ready)]
    );
    assert_eq!(
        (last.worker_id, last.process, last.ranges[0].applied.index),
        (ME, f.worker.process, 1)
    );
    // The heartbeat repeats it every poll.
    let n = f.control.reports.lock().unwrap().len();
    f.worker.poll().await;
    assert_eq!(f.control.reports.lock().unwrap().len(), n + 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs14_move_ready_needs_every_page_of_the_workers_shard_snapshot() {
    use crate::oltp_replication::search_rpc::move_ready;

    let f = fx("none");
    let span = |start, end| KeySpan {
        start: Some(Key::Int64(start)),
        end: Some(Key::Int64(end)),
    };
    let mut a = assignment(1, 1, None);
    a.shards[0].spans = vec![span(0, 1)];
    a.shards.push(SearchShard {
        spans: vec![span(1, 14)],
        replicas: Vec::new(),
    });
    a.next = Some(SearchMove {
        shard: 1,
        add: ME,
        remove: None,
        epoch: 2,
    });
    f.control
        .assignments
        .lock()
        .unwrap()
        .insert(TABLE, a.clone());

    let mut r = routes(&[(FAKE_DENSE, "emb")]);
    r.shards = (0..14)
        .map(|n| ShardRoute {
            group: group(1000 + n as u128),
            span: span(n, n + 1),
            schema_epoch: 1,
            routing_epoch: 1,
        })
        .collect();
    // Each route has an enrolled voter. The fake feed stays unhosted
    // because this test sets the apply positions explicitly.
    for route in &r.shards {
        let id = route.group.group_id;
        f.directory.voters.lock().unwrap().insert(
            id,
            vec![Voter { addr: voter(id.as_u128(), 1), zone: "a".into() }],
        );
    }
    let mut second = r.clone();
    second.shards = r.shards.split_off(13);
    let cursor = RoutesCursor {
        page_id: Uuid::from_u128(13),
        table_version: CommitTs::new(1).unwrap(),
        shard_offset: 0,
    };
    r.next = Some(cursor.clone());
    f.control.routes.push(Ok(r));
    f.control.routes.push(Ok(second));
    f.worker.poll().await;
    assert!(f.control.reports.lock().unwrap().is_empty());
    assert_eq!(f.control.routes.calls()[1].after, Some(cursor));

    let ready = |n: u128| {
        let worker = &f.worker;
        async move {
            let id = RangeId(1000 + n);
            worker
                .on_core(TABLE, Class::Apply, move |t| {
                    t.begin_install(id, 1, 1)?;
                    t.set_schema(id, 1, vec![FAKE_DENSE], Vec::new(), vec![FAKE_DENSE])?;
                    t.set_tag(
                        id,
                        nabedra_vector::worker::RangeTag {
                            group_format_version: 1,
                            routing_epoch: 1,
                        },
                    )?;
                    t.finish_install(id)?;
                    t.caught_up(id, 1)
                })
                .await
                .unwrap()
                .unwrap();
            worker.update(TABLE, id, |r| r.phase = Phase::Ready);
        }
    };
    for n in 0..13 {
        ready(n).await;
    }
    f.worker.report(TABLE).await;
    let stable = std::mem::take(&mut *f.control.reports.lock().unwrap());
    assert_eq!(stable.len(), 1);
    assert_eq!((stable[0].shard, stable[0].assignment_epoch), (0, 1));
    assert!(!move_ready(&a, &stable));

    ready(13).await;
    // Page 1 fails after page 0 reaches Control. The replay is the same snapshot.
    f.control.report.push(Ok(()));
    f.control.report.push(Ok(()));
    f.control
        .report
        .push(Err(super::super::testkit::unscripted()));
    f.worker.report(TABLE).await;
    let sent = std::mem::take(&mut *f.control.reports.lock().unwrap());
    assert_eq!(sent.len(), 3);
    assert_eq!(
        (
            sent[1].shard,
            sent[1].assignment_epoch,
            sent[1].page,
            sent[1].pages
        ),
        (1, 2, 0, 2)
    );
    assert_eq!((sent[2].page, sent[2].pages), (1, 2));
    assert_eq!(sent[1].ranges.len(), 12);
    assert_eq!(sent[2].ranges.len(), 1);
    assert!(!move_ready(&a, &sent[..2]));
    assert!(!move_ready(&a, &sent[2..]));
    assert!(move_ready(&a, &sent));

    f.worker.report(TABLE).await;
    let retried = std::mem::take(&mut *f.control.reports.lock().unwrap());
    assert_eq!(retried[1..], sent[1..]);
    f.worker.report(TABLE).await;
    let heartbeat = f.control.reports.lock().unwrap();
    assert!(heartbeat[1].report_id > retried[1].report_id);
    assert!(move_ready(&a, &heartbeat));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs09_snapshot_reads_use_the_floor_and_ask_the_leader_to_keep_closing() {
    let f = fx("none");
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    // An installed range has no floor until its feed brings a `Closed`.
    f.push(vec![FakeChange::Closed { ts: 50, unix_ms: 1 }]);
    f.put(2, 60, [1.0, 0.0]);
    let mut floor = None;
    for _ in 0..200 {
        let floors = f
            .worker
            .floors(FloorsRequest {
                table_id: TABLE,
                ranges: vec![whole(G, 1)],
            })
            .await
            .unwrap();
        floor = floors.floors[0].1.map(|(ts, _)| ts.get());
        if floor.is_some() {
            break;
        }
        nabedra_rt::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(floor, Some(50));
    let cut = |c: u64| ReadMode::Snapshot {
        cut: CommitTs::new(c).unwrap(),
    };
    assert_eq!(
        keys(&f.query(cut(50), vec![whole(G, 1)], FAKE_DENSE).await),
        Some(BTreeMap::from([(1, 11)]))
    );
    assert!(matches!(
        refusals(&f.query(cut(70), vec![whole(G, 1)], FAKE_DENSE).await)[..],
        [Refusal::CutTooNew { .. }]
    ));
    f.worker.poll().await;
    let asked = f.leader.interest.lock().unwrap().clone();
    assert!(
        asked
            .iter()
            .any(|i| i.table_id == TABLE && i.until_unix_ms > nabedra_rt::time::unix_ms()),
        "{asked:?}"
    );
}

#[test]
fn vs17_the_configuration_is_bounded_and_strict() {
    let text = "worker_id = \"00000000-0000-0000-0000-00000000005e\"\ndatabase = \"db\" # comment\ntables = [\"00000000-0000-0000-0000-00000000007a\"]\ncores = 2\n";
    let c = Config::parse(text).unwrap();
    assert_eq!(
        (c.worker_id, c.tables.clone(), c.cores),
        (ME, vec![TABLE], 2)
    );
    assert!(Config::parse(&format!("{text}unknown = 1\n")).is_err());
    assert!(Config::parse("database = \"db\"\n").is_err());
    assert!(Config::parse(&"#".repeat(70_000)).is_err());
}

#[test]
fn vs06_key_bytes_sort_like_primary_keys() {
    use crate::oltp::mvcc::store::compare_primary;
    let keys = [
        Key::Int64(i64::MIN),
        Key::Int64(-1),
        Key::Int64(0),
        Key::Int64(7),
        Key::Int64(i64::MAX),
        Key::Utf8(String::new()),
        Key::Utf8("a".into()),
        Key::Utf8("ab".into()),
        Key::Utf8("b".into()),
    ];
    for a in &keys {
        assert_eq!(
            convert::decode_key(&convert::encode_key(a)).as_ref(),
            Some(a)
        );
        for b in &keys {
            assert_eq!(
                convert::encode_key(a).cmp(&convert::encode_key(b)),
                compare_primary(a, b),
                "{a:?} {b:?}"
            );
        }
    }
}

/// One reply held by a peer that never takes it, then a second query: the arena bytes in use
/// while the first is held, and the second reply's frame size.
async fn slow_peer(mutant: &'static str) -> (usize, Result<usize, ProtocolError>) {
    let f = fx(mutant);
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    let request = || {
        let mut section = VectorSection::new(1 << 20);
        let probe = Probe::Dense(section.push_f32(&[1.0, 0.0]).unwrap());
        let req = QueryRequest {
            table_id: TABLE,
            assignment_epoch: 1,
            ranges: vec![whole(G, 1)],
            read: ReadMode::Latest,
            rankings: vec![WorkerRanking {
                column: FAKE_DENSE,
                op: RankOp::Dot,
                probe,
            }],
            fused: true,
            filter: None,
            limit: 10,
            candidates: 10,
            recall: 1.0,
            exact: true,
            rerank: None,
            rerank_candidates: 0,
            select: Vec::new(),
            stats: Vec::new(),
            budget: QueryBudget {
                cpu_us: 1 << 40,
                io_bytes: u64::MAX,
                memory_bytes: u64::MAX,
                deadline_ms: 300,
            },
            class: QueryClass::Interactive,
        };
        (req, Bytes::from(section.into_bytes()))
    };
    let call = |seq| CallId {
        process: f.worker.process,
        seq,
    };
    let soon = |ms| nabedra_rt::time::now() + Duration::from_millis(ms);
    // A peer that never takes its reply: the transport holds it, and its charge, until the
    // session's write deadline.
    let (req, vectors) = request();
    let held = f.worker.respond(call(1), req, vectors, soon(600)).await;
    assert!(held.is_ok(), "{:?}", held.as_ref().err());
    let (req, vectors) = request();
    let fast = f.worker.respond(call(2), req, vectors, soon(300));
    let fast = nabedra_rt::time::timeout(Duration::from_millis(1_000), fast)
        .await
        .expect("a reply wait ends at its deadline")
        .map(|reply| {
            let frame: SearchReplyFrame = serde_json::from_slice(reply.frame.as_slice()).unwrap();
            assert_eq!(frame.call, call(2));
            let head: SearchPrologue = serde_json::from_slice(reply.header.as_slice()).unwrap();
            assert_eq!(head.body_bytes as usize, reply.frame.len());
            reply.frame.len()
        });
    let used = f.worker.replies.used();
    drop(held);
    (used, fast)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs11_a_slow_peer_holding_one_reply_does_not_block_another_query() {
    let (used, fast) = slow_peer("none").await;
    let size = fast.expect("the second reply went out at once");
    assert!(size < 4096);
    // Each reply holds only its own bytes of the lane's arena.
    assert!(used <= 2 * 4096, "{used}");
    // A reply that reserves the whole arena makes every later one wait for it, so the second
    // query ends at its own deadline with `Overloaded`, never answered.
    let (used, fast) = slow_peer("reply_takes_the_arena").await;
    assert_eq!(fast.unwrap_err().code, ErrorCode::Overloaded);
    assert_eq!(used, 1 << 20);
}

/// The wait for reply bytes ends at the call's deadline: a full arena answers `Overloaded`
/// instead of holding the call (and its handler slot) for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs11_a_reply_behind_a_full_arena_ends_at_its_deadline() {
    async fn behind_full(mutant: &'static str) -> Option<Result<usize, ProtocolError>> {
        let f = fx(mutant);
        let arena = f.worker.replies.clone();
        let _full = arena.reserve(arena.capacity()).unwrap();
        let call = CallId {
            process: f.worker.process,
            seq: 1,
        };
        let deadline = nabedra_rt::time::now() + Duration::from_millis(100);
        let reply = f
            .worker
            .reply(MethodName::Ping, call, SearchAnswer::Ping, Bytes::new(), deadline);
        nabedra_rt::time::timeout(Duration::from_millis(1_000), reply)
            .await
            .ok()
            .map(|r| r.map(|reply| reply.frame.len()))
    }
    let refused = behind_full("none").await.expect("ends at its deadline");
    assert_eq!(refused.unwrap_err().code, ErrorCode::Overloaded);
    assert!(behind_full("reply_waits_forever").await.is_none());
}

/// No reply is built that the SearchQuery lane would refuse to send.
#[test]
fn vs11_the_largest_reply_fits_the_query_lane() {
    use crate::oltp_replication::multiplex::{TrafficClass, TransportConfig};
    let lane = TransportConfig::default().payload_bytes[TrafficClass::SearchQuery as usize];
    assert!(serve::MAX_REPLY_BYTES <= lane, "{} > {lane}", serve::MAX_REPLY_BYTES);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int2_vs17_query_probes_remain_charged_while_waiting_for_a_barrier() {
    use crate::{
        oltp::pool::ByteClass,
        oltp_replication::multiplex::{AuthenticatedSession, ChargedSections, Endpoint, Purpose},
    };
    struct Role;
    impl RoleCheck for Role {
        fn role(&self, _: &crate::oltp_replication::types::WorkerIdentity) -> Option<CallerRole> {
            Some(CallerRole::Worker)
        }
    }
    let f = fx("no_barrier_retry");
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    f.leader.hold.store(true, Ordering::SeqCst);

    let (mut req, vectors) = query_request(ReadMode::Latest, vec![whole(G, 1)], FAKE_DENSE);
    req.budget.deadline_ms = 2_000;
    let wire = SearchHeader {
        version: SEARCH_VERSION,
        call: CallId { process: ME, seq: 1 },
        deadline_ms: 2_000,
        method: SearchMethod::Query(req),
    };
    let shared = &f.worker.shared;
    let before = shared.buffer_bytes_used(ByteClass::Data);
    let body = shared.encode_in(ByteClass::Data, &wire, 1 << 20).unwrap();
    let body_bytes = body.len();
    let header = SearchPrologue {
        version: SEARCH_VERSION,
        method: MethodName::Query,
        body_bytes: body.len() as u32,
        vector_bytes: vectors.len() as u32,
    };
    let header = shared.encode_in(ByteClass::Progress, &header, MAX_PROLOGUE_BYTES).unwrap();
    let sections = ChargedSections::for_test(
        shared,
        ByteClass::Data,
        [Some(body), Some(shared.copy_bytes(&vectors).unwrap()), None],
        0,
    ).unwrap();
    let group = GroupIdentity { kind: GroupKind::Control, ..group(0xc0) };
    let identity = crate::oltp_replication::types::WorkerIdentity::from(&voter(G, 1).worker);
    let session = AuthenticatedSession::for_test(
        identity, identity, group.clone(), Purpose::SearchQuery, Uuid::nil(),
    );
    let endpoint = QueryEndpoint::new(f.worker.clone(), group, Arc::new(Role));
    let handling = endpoint.handle(session, header, sections);
    let (reply, held_bytes) = tokio::join!(handling, async {
        let pending = held(&f.leader, 1).await.pop().unwrap();
        let bytes = shared.buffer_bytes_used(ByteClass::Data);
        answer(pending, at(1));
        bytes
    });
    drop(reply.unwrap());
    assert_eq!(
        held_bytes,
        before + body_bytes + vectors.len(),
        "the request body and probe section stay charged during the query",
    );
    assert_eq!(shared.buffer_bytes_used(ByteClass::Data), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int2_vs17_query_caps_selected_rows_before_building_a_reply() {
    let f = fx("none");
    let tag = "a".repeat((serve::MAX_REPLY_BYTES / 3) + 1);
    f.push((1..=3).map(|key| FakeChange::Row {
        key,
        ts: 11,
        row: Some((format!(r#"{{"id":{key},"tag":"{tag}"}}"#), Some(vec![1.0, 0.0]))),
    }).collect());
    f.until(Phase::Ready).await;
    let (mut req, vectors) = query_request(ReadMode::Latest, vec![whole(G, 1)], FAKE_DENSE);
    req.budget.deadline_ms = 2_000;
    let query = f.worker.query(req, &vectors).await;
    assert_eq!(query.err().map(|e| e.code), Some(ErrorCode::LimitExceeded));
}

/// A sparse value travels as E writes it (contract-w2 2.7): one buffer of `n` indices then `n`
/// weights, under one `VecRef`. The worker indexes exactly those pairs.
#[test]
fn vs16_a_sparse_value_is_read_as_one_buffer_of_indices_then_weights() {
    let mut layout = Layout::new(&descriptor());
    layout.columns.insert(
        7,
        convert::Column::Vector {
            kind: VectorKind::Sparse,
            dim: 0,
        },
    );
    let (indices, weights) = ([3u32, 9, 70_000], [0.5f32, -1.25, 8.0]);
    let bytes: Vec<u8> = indices
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .chain(weights.iter().flat_map(|v| v.to_le_bytes()))
        .collect();
    let mut section = VectorSection::new(1 << 10);
    let words: Vec<u32> = bytes
        .chunks_exact(4)
        .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
        .collect();
    let at = section.push_u32(&words).unwrap();
    let row = WireRow {
        value: RowJson(
            serde_json::value::RawValue::from_string(r#"{"id":4,"tag":"x"}"#.into()).unwrap(),
        ),
        blobs: Default::default(),
        source: Default::default(),
        vectors: vec![(7, VectorKind::Sparse, at)],
    };
    let key = crate::oltp::mvcc::MvccKey::Row {
        table_id: TABLE,
        primary_key: Key::Int64(4),
    };
    let (_, out) = layout.row(&key, &row, &section.into_bytes()).unwrap();
    let [(7, ref i, ref w)] = out.sparse[..] else {
        panic!("{:?}", out.sparse)
    };
    assert_eq!((&i[..], &w[..]), (&indices[..], &weights[..]));
    // An odd number of words cannot be n indices and n weights.
    assert!(convert::sparse(&bytes[..20]).is_err());
}

/// A voter refuses a page whose first entry does not fit the asked size. The worker asks
/// again with the largest page a voter serves, so one big entry never stops its range.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs02_an_entry_larger_than_a_page_is_asked_again_in_a_larger_page() {
    /// A feed whose voters hold one entry larger than the worker's usual page.
    struct Big(Arc<dyn FeedClient>);
    impl FeedClient for Big {
        fn tail<'a>(
            &'a self,
            voter: &'a VoterAddr,
            req: TailRequest,
        ) -> SearchFuture<'a, (TailReply, Bytes)> {
            Box::pin(async move {
                if req.max_bytes < 8 << 20 {
                    return Err(ProtocolError::new(
                        ErrorCode::LimitExceeded,
                        "one log entry's changes exceed the page budget",
                        crate::protocol::Outcome::NotApplied,
                    ));
                }
                self.0.tail(voter, req).await
            })
        }
        fn snapshot_open<'a>(
            &'a self,
            voter: &'a VoterAddr,
            req: SnapshotOpen,
        ) -> SearchFuture<'a, SnapshotOpenReply> {
            self.0.snapshot_open(voter, req)
        }
        fn snapshot_page<'a>(
            &'a self,
            voter: &'a VoterAddr,
            req: SnapshotPageRequest,
        ) -> SearchFuture<'a, (SnapshotPageReply, Bytes)> {
            self.0.snapshot_page(voter, req)
        }
        fn snapshot_close<'a>(
            &'a self,
            voter: &'a VoterAddr,
            req: SnapshotClose,
        ) -> SearchFuture<'a, ()> {
            self.0.snapshot_close(voter, req)
        }
    }
    let f = fx_with("none", |feed| Arc::new(Big(feed)));
    f.put(1, 11, [1.0, 0.0]);
    f.until(Phase::Ready).await;
    f.put(2, 12, [0.0, 1.0]);
    assert_eq!(keys(&f.latest().await), Some([(1, 11), (2, 12)].into()));
}

/// VS11 on lane 21: the query endpoint checks the session's lane and group and the caller's
/// role before any payload; an `Api` caller only for this worker's database, never a search or
/// embedder process, and a call that is not a query carries no vectors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs11_the_query_lane_checks_lane_role_and_database_before_the_payload() {
    use crate::oltp_replication::multiplex::{AuthenticatedSession, Endpoint, Purpose};
    struct Role(Option<CallerRole>);
    impl RoleCheck for Role {
        fn role(&self, _: &crate::oltp_replication::types::WorkerIdentity) -> Option<CallerRole> {
            self.0.clone()
        }
    }
    let f = fx("none");
    let control = GroupIdentity {
        kind: GroupKind::Control,
        ..group(0xc0)
    };
    let identity = crate::oltp_replication::types::WorkerIdentity::from(&voter(G, 1).worker);
    let session = |group: &GroupIdentity, purpose| {
        AuthenticatedSession::for_test(identity, identity, group.clone(), purpose, Uuid::nil())
    };
    let prologue = |method, vector_bytes| {
        serde_json::to_vec(&SearchPrologue {
            version: SEARCH_VERSION,
            method,
            body_bytes: 64,
            vector_bytes,
        })
        .unwrap()
    };
    let text = |s: &str| Text::new(s.into()).unwrap();
    let ask = |role: Option<CallerRole>, group: &GroupIdentity, purpose, method, vectors| {
        let endpoint = QueryEndpoint::new(f.worker.clone(), control.clone(), Arc::new(Role(role)));
        let session = session(group, purpose);
        let header = prologue(method, vectors);
        async move {
            endpoint
                .preflight(&session, &header)
                .await
                .map(|plan| plan.section_lengths)
                .map_err(|e| e.code)
        }
    };
    let api = || Some(CallerRole::Api(text("db")));
    let q = Purpose::SearchQuery;
    assert_eq!(
        ask(api(), &control, q, MethodName::Query, 8).await,
        Ok([64, 8, 0])
    );
    assert_eq!(
        ask(Some(CallerRole::Worker), &control, q, MethodName::Ping, 0).await,
        Ok([64, 0, 0])
    );
    let unauthorized = Err(ErrorCode::Unauthorized);
    assert_eq!(ask(api(), &control, q, MethodName::QueryEmbed, 0).await, unauthorized);
    for role in [
        None,
        Some(CallerRole::Api(text("other"))),
        Some(CallerRole::Search(text("db"))),
        Some(CallerRole::Embed(text("db"))),
    ] {
        assert_eq!(ask(role, &control, q, MethodName::Query, 0).await, unauthorized);
    }
    // Another lane, another group, or a feed method on this lane.
    assert_eq!(
        ask(api(), &control, Purpose::SearchFeed, MethodName::Query, 0).await,
        unauthorized
    );
    assert_eq!(ask(api(), &group(G), q, MethodName::Query, 0).await, unauthorized);
    assert_eq!(ask(api(), &control, q, MethodName::Tail, 0).await, unauthorized);
    assert_eq!(
        ask(api(), &control, q, MethodName::Stats, 4).await,
        Err(ErrorCode::ValidationError)
    );
}

fn rv_text<const N: usize>(s: &str) -> Text<N> {
    Text::new(s.into()).unwrap()
}

/// The first search column must reach FinishSync while Catalog routes still have no columns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs14_the_first_search_column_publishes_after_a_fenced_catch_up_barrier() {
    use crate::oltp::mvcc::{
        planner::{
            ResolveFuture,
            search_ddl::{BuildingTable, PublishPort, RangeReadiness, publish_tick},
        },
        store::{search::SearchSchema, search_leader::serves},
    };
    use crate::oltp_replication::search_rpc::range_status;

    struct Publish {
        control: Arc<FakeControl>,
    }

    impl PublishPort for Publish {
        fn building(&self) -> ResolveFuture<'_, Vec<BuildingTable>> {
            Box::pin(async {
                Ok(vec![BuildingTable {
                    table_id: TABLE,
                    groups: vec![Uuid::from_u128(G)],
                    building: vec![FAKE_DENSE],
                }])
            })
        }

        fn readiness(&self, _: Uuid) -> ResolveFuture<'_, Vec<RangeReadiness>> {
            Box::pin(async {
                Ok(range_status(&self.control.reports.lock().unwrap())
                    .into_iter()
                    .map(|status| RangeReadiness {
                        group_id: status.group_id,
                        ready: status.ready,
                        ..RangeReadiness::default()
                    })
                    .collect())
            })
        }

        fn publish(&self, table: Uuid, column: u16) -> ResolveFuture<'_, ()> {
            Box::pin(async move {
                assert_eq!((table, column), (TABLE, FAKE_DENSE));
                self.control
                    .table_routes
                    .lock()
                    .unwrap()
                    .insert(table, routes(&[(column, "emb")]));
                Ok(())
            })
        }
    }

    let f = fx("none");
    f.control
        .table_routes
        .lock()
        .unwrap()
        .insert(TABLE, routes(&[]));
    let publish = Publish {
        control: f.control.clone(),
    };
    assert_eq!(publish_tick(&publish).await.unwrap(), 0);

    let fenced = SearchSchema {
        epoch: 1,
        high: FAKE_DENSE,
        columns: vec![SearchColumn {
            id: FAKE_DENSE,
            kind: VectorKind::Dense,
            dim: 2,
            source: None,
        }],
        serving: Vec::new(),
        text: Vec::new(),
        names: Vec::new(),
    };
    f.feed
        .group(Uuid::from_u128(G), |g| g.schema = Some(fenced.clone()));
    f.put(1, 11, [1.0, 0.0]);
    f.leader.hold.store(true, Ordering::SeqCst);
    f.worker.poll().await;
    let mut calls = held(&f.leader, 1).await;
    let call = calls.pop().unwrap();
    let requested = &call.req.ranges[0].columns;
    assert_eq!(requested, &[FAKE_DENSE]);
    assert!(serves(&fenced, requested));
    assert!(!serves(&fenced, &[]));
    assert!(!serves(&fenced, &[FAKE_DENSE + 1]));
    assert_eq!(f.phase(), Some(Phase::CatchingUp));
    f.worker.report(TABLE).await;
    assert_eq!(
        f.control.reports.lock().unwrap().last().unwrap().ranges[0].columns,
        vec![(FAKE_DENSE, ColumnState::Syncing)]
    );
    assert_eq!(publish_tick(&publish).await.unwrap(), 0);
    assert!(
        f.control.table_routes.lock().unwrap()[&TABLE]
            .columns
            .is_empty()
    );

    f.leader.hold.store(false, Ordering::SeqCst);
    answer(call, at(1));
    f.until(Phase::Ready).await;
    f.worker.report(TABLE).await;
    assert_eq!(publish_tick(&publish).await.unwrap(), 1);
    assert_eq!(
        f.control.table_routes.lock().unwrap()[&TABLE].columns[0].id,
        FAKE_DENSE
    );
}

/// RV-INT2 proof: a range whose published search columns are all full-text must catch up and
/// serve (F's `serves` accepts a serving text column). The catch-up barrier names only
/// `TableIndex::serving` (vector columns), so it is never sent and the range stays CatchingUp.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rv_int2_a_range_serving_only_full_text_catches_up() {
    use crate::oltp::mvcc::store::search::{SearchSchema, TextColumn};
    let f = fx("none");
    f.feed.group(Uuid::from_u128(G), |g| {
        g.schema = Some(SearchSchema {
            epoch: 1,
            columns: Vec::new(),
            high: 2,
            names: Vec::new(),
            serving: Vec::new(),
            text: vec![TextColumn {
                id: 2,
                column: rv_text("tag"),
                language: rv_text("simple"),
                serving: true,
            }],
        });
    });
    let mut r = routes(&[]);
    r.columns = vec![CatalogSearchColumn {
        id: 2,
        name: rv_text("tag_text"),
        kind: CatalogSearchKind::FullText {
            column: rv_text("tag"),
            language: rv_text("simple"),
        },
        state: ColumnLife::Ready,
    }];
    f.control.table_routes.lock().unwrap().insert(TABLE, r);
    f.push(vec![FakeChange::Row {
        key: 1,
        ts: 11,
        row: Some((r#"{"id":1,"tag":"hello"}"#.into(), None)),
    }]);
    f.until(Phase::Ready).await;
    let calls = f.leader.barrier.calls();
    assert!(calls.iter().any(|(_, _, req)| {
        req.ranges
            .iter()
            .any(|r| r.group == group(G) && r.columns == [2])
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs07_rank_match_rerank_uses_global_stats_on_a_real_worker() {
    use crate::{
        oltp::mvcc::store::search::{SearchSchema, TextColumn},
        oltp_runtime::{
            application::direct::{RankPorts, Ranker, SearchCatalog},
            search::{
                ports::{SearchEndpoint, WorkerClient},
                testkit::FakeQueryEmbedder,
            },
        },
        protocol::{Scalar, Vector, parse_oltp_request},
    };
    use serde_json::{Value, json};

    struct Catalog(TableDescriptor);
    impl SearchCatalog for Catalog {
        fn describe(&self, _: Uuid) -> SearchFuture<'_, Option<(TableDescriptor, u64)>> {
            Box::pin(async { Ok(Some((self.0.clone(), 1))) })
        }
    }

    // Use the actual worker's feed, barrier, index, stats and query paths.
    struct LocalWorker(Arc<Worker>);
    impl WorkerClient for LocalWorker {
        fn query<'a>(
            &'a self,
            _: &'a SearchEndpoint,
            request: QueryRequest,
            vectors: Bytes,
            _: usize,
        ) -> SearchFuture<'a, (QueryReply, Bytes)> {
            assert_eq!(request.ranges.len(), 1);
            Box::pin(async move { self.0.query(request, &vectors).await })
        }

        fn stats<'a>(
            &'a self,
            _: &'a SearchEndpoint,
            req: StatsRequest,
        ) -> SearchFuture<'a, StatsReply> {
            Box::pin(self.0.stats(req))
        }

        fn floors<'a>(
            &'a self,
            _: &'a SearchEndpoint,
            req: FloorsRequest,
        ) -> SearchFuture<'a, FloorsReply> {
            Box::pin(self.0.floors(req))
        }
    }

    const RIGHT: u128 = G + 1;
    const TEXT_COLUMN: u16 = 2;
    let f = fx("none");
    let mut routes = routes(&[(FAKE_DENSE, "emb")]);
    routes
        .descriptor
        .search
        .full_text
        .insert("tag".into(), "simple".into());
    routes.columns.push(CatalogSearchColumn {
        id: TEXT_COLUMN,
        name: rv_text("tag"),
        kind: CatalogSearchKind::FullText {
            column: rv_text("tag"),
            language: rv_text("simple"),
        },
        state: ColumnLife::Ready,
    });
    routes.shards[0].span.end = Some(Key::Int64(2));
    routes.shards.push(ShardRoute {
        group: group(RIGHT),
        span: KeySpan {
            start: Some(Key::Int64(2)),
            end: None,
        },
        schema_epoch: 1,
        routing_epoch: 1,
    });
    f.control
        .table_routes
        .lock()
        .unwrap()
        .insert(TABLE, routes.clone());
    for (group_id, key, tag) in [(G, 1, "apple"), (RIGHT, 2, "pear pear pear")] {
        f.feed.group(Uuid::from_u128(group_id), |g| {
            g.table = TABLE;
            g.schema = Some(SearchSchema {
                epoch: 1,
                columns: vec![SearchColumn {
                    id: FAKE_DENSE,
                    kind: VectorKind::Dense,
                    dim: 2,
                    source: None,
                }],
                high: TEXT_COLUMN,
                names: Vec::new(),
                serving: vec![FAKE_DENSE],
                text: vec![TextColumn {
                    id: TEXT_COLUMN,
                    column: rv_text("tag"),
                    language: rv_text("simple"),
                    serving: true,
                }],
            });
            g.log.push((
                1,
                vec![FakeChange::Row {
                    key,
                    ts: 11,
                    row: Some((
                        json!({"id": key, "tag": tag}).to_string(),
                        Some(vec![1.0, 0.0]),
                    )),
                }],
            ));
        });
        f.directory.voters.lock().unwrap().insert(
            Uuid::from_u128(group_id),
            vec![Voter {
                addr: voter(group_id, 2),
                zone: "a".into(),
            }],
        );
        f.leader.committed.lock().unwrap().insert(
            Uuid::from_u128(group_id),
            AppliedPosition {
                term: 1,
                node_id: 0,
                index: 1,
            },
        );
    }
    f.until(Phase::Ready).await;
    f.until_group(RIGHT, Phase::Ready).await;

    let mut enrollment = voter(G, 2).worker;
    enrollment.worker_id = ME;
    f.control.members.push(Ok(vec![SearchMember {
        database: rv_text("db"),
        role: SearchRole::Worker,
        enrollment,
        zone: rv_text("a"),
        budget_bytes: 1 << 30,
    }]));
    let gateway = Ranker::new(RankPorts {
        control: f.control.clone(),
        catalog: Arc::new(Catalog(routes.descriptor)),
        workers: Arc::new(LocalWorker(f.worker.clone())),
        embedder: Arc::new(FakeQueryEmbedder::default()),
        zone: "a".into(),
    });
    let request = json!({
        "request_id": Uuid::from_u128(0xa),
        "operation": "query.rank",
        "payload": {
            "table_id": TABLE,
            "query": {"select": ["id"], "filter": {"column": "id", "op": "lt", "value": 2}, "limit": 1},
            "rank": {
                "rankings": [{"column": "emb", "op": "dot", "value": Scalar::Vector(Box::new(Vector::Dense(vec![1.0, 0.0])))}],
                "rerank": {"ranking": {"column": "tag", "op": "match", "value": "apple"}, "candidates": 1},
            },
        },
    });
    let response = gateway
        .rank(&parse_oltp_request(&serde_json::to_vec(&request).unwrap()).unwrap())
        .await;
    f.worker.shutdown();
    let body: Value = serde_json::from_slice(&response.unwrap().body).unwrap();
    let row = &body["data"][0];
    assert_eq!(row["id"], 1);
    // Both ranges contribute to BM25 (2 documents, 4 words, df=1), even though
    // the key filter prunes the right range from the ranked query.
    let expected = 2.0_f64.ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / 2.0));
    assert!(
        (row["_score"].as_f64().unwrap() - expected).abs() < 1e-6,
        "{row}"
    );
}

/// RV-INT2 proof: a routing change that lands while an install of the old routing epoch is in
/// flight must not be overwritten by that install's `CatchingUp` (feed.rs `install` ends with an
/// unconditional phase update). Otherwise the range turns Ready under the new routing epoch from
/// the snapshot of the old one, and no install of the new epoch runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rv_int2_a_routing_change_during_an_install_installs_again() {
    struct Gated {
        inner: Arc<dyn FeedClient>,
        gate: Arc<tokio::sync::Semaphore>,
        entered: Arc<tokio::sync::Notify>,
    }
    impl FeedClient for Gated {
        fn tail<'a>(
            &'a self,
            voter: &'a VoterAddr,
            req: TailRequest,
        ) -> SearchFuture<'a, (TailReply, Bytes)> {
            self.inner.tail(voter, req)
        }
        fn snapshot_open<'a>(
            &'a self,
            voter: &'a VoterAddr,
            req: SnapshotOpen,
        ) -> SearchFuture<'a, SnapshotOpenReply> {
            self.inner.snapshot_open(voter, req)
        }
        fn snapshot_page<'a>(
            &'a self,
            voter: &'a VoterAddr,
            req: SnapshotPageRequest,
        ) -> SearchFuture<'a, (SnapshotPageReply, Bytes)> {
            Box::pin(async move {
                self.entered.notify_one();
                let _permit = self.gate.acquire().await;
                self.inner.snapshot_page(voter, req).await
            })
        }
        fn snapshot_close<'a>(
            &'a self,
            voter: &'a VoterAddr,
            req: SnapshotClose,
        ) -> SearchFuture<'a, ()> {
            self.inner.snapshot_close(voter, req)
        }
    }
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let (g, e) = (gate.clone(), entered.clone());
    let f = fx_with("none", move |inner| {
        Arc::new(Gated {
            inner,
            gate: g,
            entered: e,
        })
    });
    f.put(1, 11, [1.0, 0.0]);
    f.worker.poll().await;
    nabedra_rt::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("the install reads its first page");
    let mut moved = routes(&[(FAKE_DENSE, "emb")]);
    moved.routing_epoch = 2;
    moved.shards[0].routing_epoch = 2;
    let span = KeySpan {
        start: None,
        end: Some(Key::Int64(5)),
    };
    moved.shards[0].span = span.clone();
    f.control.table_routes.lock().unwrap().insert(TABLE, moved);
    f.worker.poll().await;
    let id = convert::range_id(&group(G));
    assert_eq!(
        f.worker.range(TABLE, id).map(|r| (r.routing_epoch, r.phase)),
        Some((2, Phase::Install))
    );
    gate.add_permits(1 << 20);
    f.until(Phase::Ready).await;
    let tag = f
        .worker
        .on_core(TABLE, Class::Maintenance, move |t| {
            t.status(id).map(|s| s.tag.routing_epoch)
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        tag,
        2,
        "Ready under routing epoch 2 from a snapshot of epoch 1 ({} snapshot opens)",
        f.feed.opens.lock().unwrap().len()
    );
    assert_eq!(f.worker.range(TABLE, id).unwrap().span, span);
}

/// RV-MI proof: one data worker leads 100 ranges and one query needs them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rv_mi_a_barrier_rpc_fits_the_request_bound() {
    let (b, leader) = barriers("none");
    let asks: Vec<_> = (1..=100).map(|g| ask(10_000 + g)).collect();
    let q = nabedra_rt::task::spawn(async move { b.wait(TABLE, asks).await });
    let mut sent = std::collections::BTreeSet::new();
    while sent.len() < 100 {
        for call in held(&leader, 1).await {
            let count = call.req.ranges.len();
            assert_wire_batch(SearchMethod::Barrier(call.req.clone()), count);
            for r in &call.req.ranges {
                assert!(sent.insert(r.group.group_id));
            }
            answer(
                call,
                BarrierReply {
                    ranges: vec![at(1).ranges[0].clone(); count],
                },
            );
        }
    }
    assert!(q.await.unwrap().into_iter().all(|r| r.is_some()));
}

fn assert_wire_batch(method: SearchMethod, ranges: usize) {
    let header = SearchHeader {
        version: SEARCH_VERSION,
        call: CallId {
            process: ME,
            seq: u64::MAX,
        },
        deadline_ms: 10_000,
        method,
    };
    let bytes = serde_json::to_vec(&header).unwrap().len();
    assert!(
        bytes <= 16 << 10 && ranges <= 256,
        "one leader RPC of {ranges} ranges is {bytes} bytes"
    );
}

#[tokio::test]
async fn vs02_a_refused_barrier_splits_on_retry() {
    let (b, leader) = barriers("none");
    let q = {
        let b = b.clone();
        nabedra_rt::task::spawn(async move { b.wait(TABLE, (1..=4).map(ask).collect()).await })
    };
    let first = held(&leader, 1).await.pop().unwrap();
    assert_eq!(first.req.ranges.len(), 4);
    let first_call = first.call;
    first
        .reply
        .send(Err(refused(
            ErrorCode::LimitExceeded,
            "test peer range limit",
        )))
        .unwrap();
    let retry = held(&leader, 2).await;
    assert_eq!(retry.len(), 2);
    for call in retry {
        assert_ne!(call.call, first_call);
        assert_eq!(call.req.ranges.len(), 2);
        let ranges = call
            .req
            .ranges
            .iter()
            .map(|r| at(r.group.group_id.as_u128() as u64).ranges.remove(0))
            .collect();
        answer(call, BarrierReply { ranges });
    }
    let answers = q.await.unwrap();
    for (i, reply) in answers.into_iter().enumerate() {
        assert_eq!(reply, Some(at(i as u64 + 1).ranges.remove(0)));
    }
    assert_eq!(b.refused_batches.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs01_vs09_three_hundred_ranges_at_one_leader_get_ready_and_close() {
    let f = fx("none");
    let mut routes = routes(&[(FAKE_DENSE, "emb")]);
    routes.shards.clear();
    let mut ranges = Vec::new();
    for i in 0..300 {
        let id = 10_000 + i as u128;
        let group = group(id);
        let span = KeySpan {
            start: Some(Key::Int64(i)),
            end: Some(Key::Int64(i + 1)),
        };
        f.directory.voters.lock().unwrap().insert(
            group.group_id,
            vec![Voter {
                addr: voter(id, 1),
                zone: "a".into(),
            }],
        );
        f.feed.group(group.group_id, |g| {
            g.table = TABLE;
            g.dim = 2;
            g.log.push((
                1,
                vec![FakeChange::Row {
                    key: i,
                    ts: 10,
                    row: Some((format!(r#"{{"id":{i},"tag":"t"}}"#), Some(vec![1.0, 0.0]))),
                }],
            ));
        });
        f.leader.committed.lock().unwrap().insert(
            group.group_id,
            AppliedPosition {
                term: 1,
                node_id: 1,
                index: 1,
            },
        );
        routes.shards.push(ShardRoute {
            group: group.clone(),
            span: span.clone(),
            schema_epoch: 1,
            routing_epoch: 1,
        });
        ranges.push(QueryRange {
            group,
            span,
            routing_epoch: 1,
        });
    }
    f.control.table_routes.lock().unwrap().insert(TABLE, routes);
    f.worker.poll().await;
    nabedra_rt::time::timeout(Duration::from_secs(10), async {
        while !ranges.iter().all(|r| {
            f.worker
                .range(TABLE, convert::range_id(&r.group))
                .is_some_and(|r| r.phase == Phase::Ready)
        }) {
            nabedra_rt::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("all 300 ranges reach Ready");

    let (mut req, vectors) = query_request(ReadMode::Latest, ranges.clone(), FAKE_DENSE);
    req.budget.deadline_ms = 2_000;
    let (reply, _) = f.worker.query(req, &vectors).await.unwrap();
    let QueryReply::Done { covered, .. } = reply else {
        panic!("{reply:?}")
    };
    assert_eq!(covered.len(), 300);

    let request = FloorsRequest {
        table_id: TABLE,
        ranges,
    };
    let before = f.worker.floors(request.clone()).await.unwrap();
    assert_eq!(before.floors.len(), 300);
    assert!(before.floors.iter().all(|entry| entry.1.is_none()));
    f.leader.close.push(Err(refused(
        ErrorCode::LimitExceeded,
        "test peer range limit",
    )));
    f.worker.poll().await;

    let sent = f.leader.interest.lock().unwrap().clone();
    assert!(sent.len() > 2);
    for req in &sent {
        assert_wire_batch(SearchMethod::Close(req.clone()), req.ranges.len());
    }
    let (refused, accepted) = sent.split_first().unwrap();
    let n = refused.ranges.len().div_ceil(2);
    assert_eq!(accepted[0].ranges, refused.ranges[..n]);
    assert_eq!(accepted[1].ranges, refused.ranges[n..]);
    let refused_calls = f.leader.close.calls();
    assert_eq!(refused_calls.len(), 1);
    assert_eq!(refused_calls[0].0.group, refused.ranges[0].0);
    assert_eq!(f.worker.close_refused_batches.load(Ordering::Relaxed), 1);
    // The fake data worker writes a Closed entry only for accepted interest.
    let mut interested = std::collections::BTreeSet::new();
    for req in accepted {
        for (group, _) in &req.ranges {
            assert!(interested.insert(group.group_id));
            f.feed.group(group.group_id, |g| {
                g.log
                    .push((1, vec![FakeChange::Closed { ts: 50, unix_ms: 1 }]))
            });
        }
    }
    assert_eq!(interested.len(), 300);
    nabedra_rt::time::timeout(Duration::from_secs(10), async {
        loop {
            let after = f.worker.floors(request.clone()).await.unwrap();
            assert_eq!(after.floors.len(), 300);
            if after
                .floors
                .iter()
                .all(|entry| entry.1 == Some((CommitTs::new(50).unwrap(), 1)))
            {
                break;
            }
            nabedra_rt::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the closed floor advances for all 300 ranges");
    f.worker.shutdown();
}

#[tokio::test]
async fn vs06_search_assignment_retries_when_voters_are_temporarily_unknown() {
    let f = fx("none");
    let group = Uuid::from_u128(G);
    let voters = f.directory.voters.lock().unwrap().remove(&group).unwrap();
    f.worker.poll().await;
    assert!(f.worker.range(TABLE, RangeId(G)).is_none());
    f.directory.voters.lock().unwrap().insert(group, voters);
    f.worker.poll().await;
    assert!(f.worker.range(TABLE, RangeId(G)).is_some());
    f.worker.shutdown();
}

#[tokio::test]
async fn vs06_the_first_search_move_syncs_before_an_assignment_is_published() {
    let f = fx("none");
    let mut first = assignment(0, 0, None);
    first.shards[0].replicas.clear();
    first.next = Some(crate::oltp_replication::search_rpc::SearchMove {
        shard: 0,
        add: ME,
        remove: None,
        epoch: 1,
    });
    f.control.assignments.lock().unwrap().insert(TABLE, first);
    f.worker.poll().await;
    assert_eq!(f.worker.range(TABLE, RangeId(G)).unwrap().epoch, 1);
    f.worker.recv_drop(TABLE, RangeId(G), 1).await;
    f.worker.poll().await;
    assert!(f.worker.range(TABLE, RangeId(G)).is_none(), "the dropped move cannot sync again");
    f.worker.shutdown();
}
