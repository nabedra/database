//! INT2 (contract-w2 section 3, "W on the real feed"): W's search worker as its own process on
//! the hosted 3-voter cluster. Its feed and barrier are E's and F's RPCs over the mTLS worker
//! transport, and a gateway's `Query` reaches it on the SearchQuery lane (21). Control is the
//! testkit's `FakeControl` (J is not merged) and the directory a test port.
//!
//! The oracle: every `latest` answer a query gets holds exactly the acknowledged rows, keys,
//! versions and columns (`specs/vector/latest/SearchLatest.tla` `FinishQuery`); a refusal is
//! allowed and asked again. Each test asserts that its scenarios happened: a leader change, an
//! entry larger than the feed lane's old bound, a restart from the worker's checkpoint without an
//! install, a log purge that sends the restarted worker to an install (`SnapshotRequired`), and
//! a voter whose range is quarantined.
use super::*;
use super::feed::Rng;
use crate::{
    oltp::mvcc::{
        catalog::{CatalogSearchColumn, CatalogSearchKind, ColumnLife, ShardRoute},
        store::direct::{DirectCommit, DirectReply, DirectWrite},
        vector::{RowSearch, VectorChange, VectorValue},
    },
    oltp::pool::ChargedBytes,
    oltp_replication::{
        multiplex::{ChargedReply, EndpointFuture, ReceivePlan, RequestTarget},
        search_rpc::{
            MethodName, Probe, QueryBudget, QueryClass, QueryRange, QueryReply, QueryRequest,
            ReadMode, RoutesReply, SearchAssignment, SearchReplica, SearchRpcEndpoint, SearchShard,
            VectorSection, WorkerRanking,
        },
    },
    oltp_runtime::search::{
        ports::{SearchFuture, VoterAddr},
        testkit::FakeControl,
        worker::{self, Config, Directory, Enrollment, Running, SearchClient},
    },
    protocol::{RankOp, SearchOptions},
};

/// The model of the acknowledged rows: key to (commit ts, `n`); `None` is a delete.
type Rows = BTreeMap<i64, (u64, Option<i64>)>;
fn live(rows: &Rows) -> BTreeMap<i64, (u64, i64)> {
    rows.iter()
        .filter_map(|(k, (ts, n))| n.map(|n| (*k, (*ts, n))))
        .collect()
}

/// The gateway's role on the query lane; the voters' transports carry it.
struct Gateway;
impl RoleCheck for Gateway {
    fn role(&self, _: &WorkerIdentity) -> Option<CallerRole> {
        Some(CallerRole::Api(Text::try_from("t5").unwrap()))
    }
}

/// J's directory as a test port: the voters with a zone each, and the table's descriptor.
struct Voters {
    voters: Vec<VoterAddr>,
    zones: Mutex<BTreeMap<u64, String>>,
    table: Uuid,
}
impl Directory for Voters {
    fn enroll<'a>(&'a self, _: Enrollment) -> SearchFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn voters<'a>(&'a self, _: &'a GroupIdentity) -> SearchFuture<'a, Vec<worker::Voter>> {
        Box::pin(async move {
            let zones = self.zones.lock().unwrap();
            Ok(self
                .voters
                .iter()
                .map(|addr| worker::Voter {
                    addr: addr.clone(),
                    zone: zones.get(&addr.node_id).cloned().unwrap_or_default(),
                })
                .collect())
        })
    }
    fn descriptor<'a>(&'a self, _: Uuid) -> SearchFuture<'a, TableDescriptor> {
        Box::pin(async move { Ok(descriptor(self.table)) })
    }
}

fn descriptor(table: Uuid) -> TableDescriptor {
    let schema = [
        ("id", ColumnType::Int64),
        ("n", ColumnType::Int64),
        ("emb", ColumnType::Vector(2)),
    ];
    TableDescriptor {
        id: table,
        name: "t".into(),
        schema: schema.into_iter().map(|(n, t)| (n.to_owned(), t)).collect(),
        key: "id".into(),
        format: TableFormat::Parquet,
        search: SearchOptions::default(),
    }
}

/// One search worker process: its transport, registry and the running worker.
struct Search {
    running: Running,
    /// The process's memory: a worker id has one live owner, so a restart waits for it.
    shared: std::sync::Weak<WorkerSharedResources>,
    registry: Arc<EndpointRegistry>,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<(), ProtocolError>>,
}

struct Fx {
    cluster: Cluster,
    rows: Rows,
    control: Arc<FakeControl>,
    directory: Arc<Voters>,
    /// The Control identity the query lane is bound under.
    control_group: GroupIdentity,
    data: PathBuf,
    search: Option<Search>,
    seq: u64,
}

impl Fx {
    async fn new() -> Self {
        Self::with_cluster(Cluster::new().await)
    }

    fn with_cluster(cluster: Cluster) -> Self {
        let table = cluster.table;
        let (me, _) = &cluster.search;
        let control = Arc::new(FakeControl::default());
        let assignment = SearchAssignment {
            table_id: table,
            epoch: 1,
            shards: vec![SearchShard {
                spans: vec![full()],
                replicas: vec![SearchReplica {
                    worker_id: me.worker_id,
                    since_epoch: 1,
                    draining: None,
                }],
            }],
            next: None,
        };
        control.assignments.lock().unwrap().insert(table, assignment);
        let column = CatalogSearchColumn {
            id: 1,
            name: Text::try_from("emb").unwrap(),
            kind: CatalogSearchKind::Vector(SearchColumn {
                id: 1,
                kind: VectorKind::Dense,
                dim: 2,
                source: None,
            }),
            state: ColumnLife::Ready,
        };
        let routes = RoutesReply {
            descriptor: descriptor(table),
            schema_epoch: 1,
            routing_epoch: 1,
            shards: vec![ShardRoute {
                group: cluster.group.clone(),
                span: full(),
                schema_epoch: 1,
                routing_epoch: 1,
            }],
            next: None,
            building_embeddings: Vec::new(),
            columns: vec![column],
        };
        control.table_routes.lock().unwrap().insert(table, routes);
        let voters = cluster
            .voters
            .iter()
            .map(|v| VoterAddr {
                group: cluster.group.clone(),
                node_id: v.node,
                worker: cluster.peers.0[&v.identity.worker_id].clone(),
            })
            .collect();
        let directory = Arc::new(Voters {
            voters,
            zones: Mutex::default(),
            table,
        });
        let control_group = GroupIdentity {
            cluster_id: cluster.group.cluster_id,
            database: Text::try_from("t5").unwrap(),
            group_id: nabedra_rt::ids::uuid_v4(),
            kind: GroupKind::Control,
            group_format_version: 1,
        };
        let data = cluster._dir.0.join("search");
        Self {
            cluster,
            rows: Rows::new(),
            control,
            directory,
            control_group,
            data,
            search: None,
            seq: 0,
        }
    }

    /// Starts the search worker process on its enrolled address, from its data directory.
    async fn start(&mut self) {
        let (enrollment, tls) = self.cluster.search.clone();
        let shared = shared();
        let registry = Arc::new(EndpointRegistry::new(shared.clone()));
        let transport = Arc::new(
            WorkerTransport::new(
                &enrollment,
                &tls,
                shared.clone(),
                self.cluster.peers.clone(),
                registry.clone(),
                TransportConfig::default(),
            )
            .unwrap(),
        );
        let listener = match self.cluster.search_listener.take() {
            Some(listener) => listener,
            None => TcpListener::bind(enrollment.endpoint.as_str()).await.unwrap(),
        };
        let (stop, stopped) = oneshot::channel();
        let task = nabedra_rt::task::spawn(transport.clone().run(listener, async {
            let _ = stopped.await;
        }));
        let config = Config {
            worker_id: enrollment.worker_id,
            database: "t5".into(),
            zone: "a".into(),
            data_dir: Some(self.data.clone()),
            tables: vec![self.cluster.table],
            poll: Duration::from_millis(50),
            barrier_retry: Duration::from_millis(300),
            checkpoint: Duration::from_secs(3600),
            reply_bytes: 1 << 20,
            ..Config::default()
        };
        let query = registry.reserve(self.control_group.clone()).unwrap();
        let weak = Arc::downgrade(&shared);
        let running = worker::launch(
            config,
            transport.client(),
            shared,
            query,
            Arc::new(Gateway),
            self.control.clone(),
            self.directory.clone(),
        )
        .await
        .unwrap();
        self.search = Some(Search {
            running,
            shared: weak,
            registry,
            stop,
            task,
        });
    }

    /// Checkpoints the worker's index, then stops the process.
    async fn stop(&mut self) {
        let search = self.search.take().expect("a running search worker");
        search.running.worker.checkpoint_all().await;
        search.running.shutdown();
        let _ = search.registry.close_worker();
        drop(search.registry);
        let _ = search.stop.send(());
        let _ = search.task.await;
        let shared = search.shared;
        watchdog(|| async { (shared.strong_count() == 0).then_some(()) }).await;
    }

    fn client(&self) -> &SearchClient {
        &self.search.as_ref().unwrap().running.client
    }

    /// One direct commit of `rows` on the leader: `Some(n)` a row with its vector, `None` a
    /// tombstone; `pad` bytes of text in each row make the entry as large as a test needs.
    async fn commit(&mut self, rows: &[(i64, Option<i64>)], pad: usize) {
        let cluster = &self.cluster;
        let at = cluster.stamps.next.fetch_add(1, Ordering::SeqCst);
        let shared = &cluster.voters[0].shared;
        let writes = rows
            .iter()
            .map(|(key, n)| {
                let value = n.map(|n| {
                    let json = serde_json::json!({ "id": key, "n": n, "pad": "p".repeat(pad) });
                    CanonicalJson::from_serializable(shared, &json, crate::protocol::MAX_BODY_BYTES)
                        .unwrap()
                });
                let vectors = n
                    .map(|n| {
                        let bytes: Vec<u8> = [1.0 + n as f32, -(n as f32)]
                            .iter()
                            .flat_map(|v| v.to_le_bytes())
                            .collect();
                        VectorChange {
                            column: 1,
                            value: Some(VectorValue::new(shared, VectorKind::Dense, &bytes).unwrap()),
                        }
                    })
                    .into_iter()
                    .collect();
                DirectWrite {
                    key: MvccKey::Row {
                        table_id: cluster.table,
                        primary_key: Key::Int64(*key),
                    },
                    expected_version: self.rows.get(key).map(|(head, _)| ts(*head)),
                    value,
                    index: Vec::new(),
                    search: Some(Box::new(RowSearch {
                        vectors,
                        backfill: Vec::new(),
                    })),
                }
            })
            .collect();
        let json = CanonicalJson::from_serializable(shared, &serde_json::json!({ "ts": at }), 1024)
            .unwrap();
        let commit = DirectCommit {
            authority: cluster.authority,
            table_id: cluster.table,
            schema_epoch: cluster.direct_epoch,
            routing_epoch: 1,
            request_id: nabedra_rt::ids::uuid_v4(),
            digest: digest((at % 251) as u8),
            commit_ts: ts(at),
            writes,
            result: json,
            applied_unix_ms: at,
        };
        let (_, reply) = cluster.until(ParticipantCommand::Direct(commit)).await;
        assert_eq!(
            reply,
            ParticipantReply::Direct(DirectReply::Applied { commit_ts: ts(at) })
        );
        for (key, n) in rows {
            self.rows.insert(*key, (at, *n));
        }
    }

    /// A few single-row commits: upserts and deletes over ten keys.
    async fn writes(&mut self, rng: &mut Rng, count: u64) {
        for _ in 0..count {
            let key = rng.below(10) as i64;
            let n = (rng.below(4) != 0).then(|| rng.below(1000) as i64);
            self.commit(&[(key, n)], 0).await;
        }
    }

    /// One `latest` query from a gateway (a running voter's transport) on lane 21. `None`: the
    /// worker refused it.
    async fn query(&mut self) -> Result<BTreeMap<i64, (u64, i64)>, String> {
        let voter = (self.cluster.voters.iter())
            .find(|v| v.running)
            .expect("a running voter");
        let (gateway, shared) = (voter.client.clone(), voter.shared.clone());
        let mut section = VectorSection::new(1 << 10);
        let probe = Probe::Dense(section.push_f32(&[1.0, 0.0]).unwrap());
        let request = QueryRequest {
            table_id: self.cluster.table,
            assignment_epoch: 1,
            ranges: vec![QueryRange {
                group: self.cluster.group.clone(),
                routing_epoch: 1,
                span: full(),
            }],
            read: ReadMode::Latest,
            rankings: vec![WorkerRanking {
                column: 1,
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
            select: vec![Text::try_from("n").unwrap()],
            stats: Vec::new(),
            budget: QueryBudget {
                cpu_us: 1 << 40,
                io_bytes: u64::MAX,
                memory_bytes: u64::MAX,
                deadline_ms: 2_000,
            },
            class: QueryClass::Interactive,
        };
        self.seq += 1;
        let call = CallId {
            process: Uuid::from_u128(9),
            seq: self.seq,
        };
        let header = SearchHeader {
            version: SEARCH_VERSION,
            call,
            deadline_ms: 5_000,
            method: SearchMethod::Query(request),
        };
        let body = shared.encode_in(ByteClass::Data, &header, 1 << 20).unwrap();
        let vectors = shared.copy_bytes(&section.into_bytes()).unwrap();
        let prologue = SearchPrologue {
            version: SEARCH_VERSION,
            method: MethodName::Query,
            body_bytes: body.len() as u32,
            vector_bytes: vectors.len() as u32,
        };
        let prologue = shared.encode_in(ByteClass::Progress, &prologue, 1024).unwrap();
        let target = self.cluster.search.0.worker_id;
        let reply = gateway
            .request_classified(
                &self.control_group,
                RequestTarget::WorkerId(target),
                Purpose::SearchQuery,
                prologue,
                [Some(body), Some(vectors), None],
                64 << 10,
            )
            .await
            .map_err(|e| format!("{e:?}"))?;
        let head = reply.decode_header::<SearchPrologue>().unwrap();
        assert_eq!(head.method, MethodName::Query);
        drop(head);
        let budget = nabedra_resources::decode_budget::json_decode_budget(
            reply.sections[0].as_ref().unwrap().as_slice(),
        )
        .unwrap();
        let reply = reply.reserve_decode(&shared, budget).unwrap();
        let frame = reply.decode_section::<SearchReplyFrame>(0).unwrap();
        assert_eq!(frame.call, call);
        match &frame.answer {
            SearchAnswer::Query(QueryReply::Done {
                lists,
                rows,
                covered,
                ..
            }) => {
                assert_eq!(covered.len(), 1, "{covered:?}");
                assert_eq!(covered[0].group, self.cluster.group);
                assert_eq!(lists.len(), 1);
                let got = lists[0]
                    .iter()
                    .map(|c| {
                        let row = &rows[c.row as usize];
                        let Key::Int64(key) = row.key else {
                            panic!("{:?}", row.key)
                        };
                        let n: serde_json::Value = serde_json::from_str(row.columns.0.get()).unwrap();
                        (key, (row.commit_ts.get(), n["n"].as_i64().unwrap()))
                    })
                    .collect();
                Ok(got)
            }
            SearchAnswer::Query(refused @ QueryReply::Refused { .. }) => Err(format!("{refused:?}")),
            other => panic!("{other:?}"),
        }
    }

    /// Asks until the worker answers, and checks the answer against every acknowledged row.
    async fn exact(&mut self, when: &str) {
        let want = live(&self.rows);
        let deadline = nabedra_rt::time::now() + Duration::from_secs(60);
        loop {
            let why = match self.query().await {
                Ok(got) => {
                    assert_eq!(got, want, "{when}: a latest answer misses acknowledged rows");
                    return;
                }
                Err(why) => why,
            };
            let phase = self.search.as_ref().and_then(|s| {
                let id = nabedra_vector::types::RangeId(self.cluster.group.group_id.as_u128());
                s.running.worker.range(self.cluster.table, id).map(|r| (r.phase, r.voter))
            });
            assert!(
                nabedra_rt::time::now() < deadline,
                "{when}: never answered: {why}; range {phase:?}"
            );
            nabedra_rt::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn shutdown(mut self) {
        if self.search.is_some() {
            self.stop().await;
        }
        self.cluster.shutdown().await;
    }
}

/// VS01, VS02, VS05, VS10 on the real feed: a search worker follows the range through a leader
/// change, an entry larger than the feed lane's old 256 KiB bound, a restart from its
/// checkpoint (no install) and a log purge that sends the restarted worker to an install
/// (`SnapshotRequired`); after each, a `latest` query on lane 21 returns exactly the
/// acknowledged rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs01_vs10_a_search_worker_on_the_real_feed_answers_every_acknowledged_write() {
    let mut rng = super::feed::test_rng(0x1a7e_0021);
    let mut fx = Fx::new().await;
    fx.writes(&mut rng, 12).await;
    fx.start().await;
    fx.exact("first install").await;
    assert!(fx.client().sent(MethodName::SnapshotOpen) >= 1);
    for round in 0..4 {
        fx.writes(&mut rng, 3).await;
        fx.exact(&format!("round {round}")).await;
    }
    // One entry of 40 rows of 8 KiB: one page holds whole entries, so the feed lane has to
    // carry more than 256 KiB in one reply.
    let big: Vec<(i64, Option<i64>)> = (100..140).map(|k| (k, Some(k))).collect();
    fx.commit(&big, 8 << 10).await;
    fx.exact("an entry larger than 256 KiB").await;
    // Leader change: the old leader stops; the barrier and the feed find the new one.
    let old = fx.cluster.leader().await;
    fx.cluster.stop(old).await;
    fx.writes(&mut rng, 4).await;
    fx.exact("after a leader change").await;
    // Restart from the checkpoint: the range catches up from its checkpointed position.
    fx.stop().await;
    fx.writes(&mut rng, 4).await;
    fx.start().await;
    fx.exact("restart from the checkpoint").await;
    assert_eq!(
        fx.client().sent(MethodName::SnapshotOpen),
        0,
        "a restart from a whole checkpoint installs nothing"
    );
    // A purge past the checkpoint: the restarted worker's tail answers SnapshotRequired.
    fx.stop().await;
    fx.writes(&mut rng, 8).await;
    let through = fx.cluster.voters.iter().position(|v| v.running).unwrap();
    let last = fx.cluster.last_index(through);
    for voter in 0..3 {
        if fx.cluster.voters[voter].running {
            fx.cluster.purge(voter, last).await;
        }
    }
    fx.writes(&mut rng, 3).await;
    fx.start().await;
    fx.exact("after a purge").await;
    assert!(
        fx.client().sent(MethodName::SnapshotOpen) >= 1,
        "the purged log sends the worker to an install"
    );
    fx.writes(&mut rng, 3).await;
    fx.exact("after the install").await;
    fx.shutdown().await;
}

/// VS02: a voter in the worker's own zone loses its vector records; its next page quarantines
/// the range (L6) and answers `Quarantined`, and the worker leaves it for another voter and
/// still answers exactly the acknowledged rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs02_a_search_worker_leaves_a_quarantined_voter() {
    let mut rng = super::feed::test_rng(0x1a7e_0022);
    let mut fx = Fx::new().await;
    fx.writes(&mut rng, 6).await;
    fx.start().await;
    fx.exact("first install").await;
    fx.stop().await;
    // Rows the stopped worker has not read reach a follower `c`, whose vector records then go
    // missing; `c` becomes the voter of the worker's own zone, so the restart reads it first.
    let leader = fx.cluster.leader().await;
    let c = (0..3).find(|v| *v != leader).unwrap();
    for key in 0..4 {
        fx.commit(&[(key, Some(500 + key))], 0).await;
    }
    let last = fx.cluster.last_index(leader);
    watchdog(|| async {
        let applied = fx.cluster.voters[c].consensus.applied_index().unwrap_or(0);
        (applied >= last).then_some(())
    })
    .await;
    assert!(fx.cluster.lose_vectors(c).await >= 4);
    let node = fx.cluster.voters[c].node;
    fx.directory.zones.lock().unwrap().insert(node, "a".into());
    fx.start().await;
    fx.exact("after the quarantine").await;
    assert!(
        fx.cluster.voters[c]
            .pool
            .is_group_quarantined(fx.cluster.group.group_id),
        "the worker's page found the damage"
    );
    fx.writes(&mut rng, 4).await;
    fx.exact("with the quarantined voter left").await;
    fx.cluster.halt(c).await;
    fx.shutdown().await;
}

/// Pauses one feed method before it reads the voter's state.
pub(super) struct SnapshotGate {
    method: MethodName,
    armed: AtomicBool,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

pub(super) struct GatedSnapshot {
    pub endpoint: Arc<SearchRpcEndpoint>,
    pub gate: Arc<SnapshotGate>,
}

impl Endpoint for GatedSnapshot {
    fn preflight<'a>(
        &'a self,
        session: &'a AuthenticatedSession,
        header: &'a [u8],
    ) -> EndpointFuture<'a, ReceivePlan> {
        self.endpoint.preflight(session, header)
    }

    fn handle<'a>(
        &'a self,
        session: AuthenticatedSession,
        header: ChargedBytes,
        sections: ChargedSections,
    ) -> EndpointFuture<'a, ChargedReply> {
        Box::pin(async move {
            if self.gate.armed.load(Ordering::Acquire)
                && self.endpoint.admit(&session, header.as_slice())?.method
                    == self.gate.method
            {
                self.gate.entered.notify_one();
                let _permit = self.gate.release.acquire().await;
            }
            self.endpoint.handle(session, header, sections).await
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs14_a_new_column_reinstalls_ready_ranges_and_old_columns_are_behind() {
    let gate = Arc::new(SnapshotGate {
        method: MethodName::SnapshotPage,
        armed: AtomicBool::new(false),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    });
    let mut fx = Fx::with_cluster(Cluster::with_snapshot_gate(Some(gate.clone())).await);
    fx.commit(&[(1, Some(20))], 0).await;
    fx.start().await;
    fx.exact("before add_column").await;
    let opens = fx.client().sent(MethodName::SnapshotOpen);
    gate.armed.store(true, Ordering::Release);
    let table = fx.cluster.table;
    // Apply the data-group fence of add_column. The Catalog still publishes only emb.
    let vector = |id| SearchColumn {
        id,
        kind: VectorKind::Dense,
        dim: 2,
        source: None,
    };
    let name = |id, name| VectorName {
        id,
        name: Text::try_from(name).unwrap(),
        model: None,
    };
    let (position, reply) = fx
        .cluster
        .until(ParticipantCommand::SearchFence(SearchFence {
            authority: fx.cluster.authority,
            table_id: table,
            epoch: 2,
            expected_epoch: Some(1),
            lifecycle: Some(table),
            columns: vec![vector(1), vector(2)],
            serving: vec![1],
            text: Vec::new(),
            names: vec![name(1, "v"), name(2, "new_emb")],
        }))
        .await;
    assert!(
        matches!(reply, ParticipantReply::Search(SearchReply::Fenced { .. })),
        "{reply:?}"
    );
    for voter in &fx.cluster.voters {
        voter
            .consensus
            .raft
            .wait(Some(Duration::from_secs(10)))
            .applied_index_at_least(Some(position.index), "new search column fenced")
            .await
            .unwrap();
    }
    nabedra_rt::time::timeout(Duration::from_secs(5), gate.entered.notified())
        .await
        .expect("tailing an add_column fence must start a fresh snapshot");
    assert!(fx.client().sent(MethodName::SnapshotOpen) > opens);
    let began = nabedra_rt::time::now();
    let refusal = fx.query().await.unwrap_err();
    assert!(refusal.contains("Behind"), "{refusal}");
    let released = nabedra_rt::time::now();
    gate.armed.store(false, Ordering::Release);
    gate.release.close();
    fx.exact("after add_column reinstall").await;
    let ended = nabedra_rt::time::now();
    println!(
        "L28 unavailable_observed_us={} recovery_after_release_us={}",
        (ended - began).as_micros(),
        (ended - released).as_micros()
    );
    fx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs16_collection_keeps_a_live_worker_serving_without_an_image() {
    use crate::oltp_runtime::search::collector::{Sweep, TICK_PAGES, visit};

    let gate = Arc::new(SnapshotGate {
        method: MethodName::Tail,
        armed: AtomicBool::new(false),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    });
    let mut fx = Fx::with_cluster(Cluster::with_snapshot_gate(Some(gate.clone())).await);
    fx.commit(&[(1, Some(1))], 0).await;
    fx.start().await;
    fx.exact("before collection").await;
    let opens = fx.client().sent(MethodName::SnapshotOpen);
    gate.armed.store(true, Ordering::Release);
    nabedra_rt::time::timeout(Duration::from_secs(10), gate.entered.notified())
        .await
        .unwrap();
    fx.commit(&[(1, Some(2))], 0).await;
    fx.commit(&[(1, Some(3))], 0).await;
    let leader = fx.cluster.leader().await;
    let through = fx.cluster.last_index(leader);
    for voter in &fx.cluster.voters {
        watchdog(|| async { voter.consensus.applied_index().filter(|at| *at >= through) }).await;
    }
    visit(
        &fx.cluster.voters[leader].handle,
        &*fx.cluster.stamps,
        |_| Box::pin(async { Ok(u64::MAX) }),
        &mut None,
        &mut Sweep::default(),
        &mut { TICK_PAGES },
    )
    .await
    .unwrap();
    gate.armed.store(false, Ordering::Release);
    gate.release.add_permits(1);
    fx.exact("after collection with a pending tail").await;
    assert_eq!(fx.client().sent(MethodName::SnapshotOpen), opens);
    fx.shutdown().await;
}
