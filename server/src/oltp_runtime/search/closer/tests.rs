//! Task F on a hosted 3-voter Raft Data group over mTLS worker transports
//! (the `direct/tests.rs` fixture, trimmed): the `Barrier` and `Close` RPCs
//! through the SearchFeed endpoint, the barrier's resolution of open intents,
//! and the closer (`specs/vector/latest/SearchLatest.tla`,
//! `snapshot/SearchSnapshot.tla`, `route/SearchRoute.tla`).
//!
//! Real: Raft, elections, ReadIndex, the participant machine, `Closed` apply,
//! the range clock, the transaction resolver's participant step. Modelled:
//! Status (`Decided`), the Timestamp group (`Stamped`), the Catalog (none:
//! a frozen source answers `Unavailable` without it).
use super::*;
use crate::{
    config::WorkerResources,
    oltp::{
        mvcc::{
            CanonicalJson, Change, MvccKey, PreparedWrite,
            catalog::{CatalogSearch, CatalogSearchColumn, CatalogSearchKind, ColumnLife},
            store::{
                KeySpan, ParticipantMachine, initial_root,
                lifecycle::{GuardMode, LifecycleBinding, VerifiedLifecycleGuard},
                lineage::SplitBinding,
                page_root,
                search::{SearchFence, VectorName},
                search_image::ImageCursors,
            },
            vector::{SearchColumn, VectorKind},
        },
        pool::{OltpPool, PoolIdentity, SharedResourceConfig},
    },
    oltp_replication::{
        authority::{
            config::DataConfig,
            consensus::Consensus,
            timestamp::{DirectTimestampClient, DirectTimestampRange},
        },
        hosted::{HostedState, RaftConsensus, batched_config, direct_leadership},
        multiplex::{
            AuthenticatedSession, ChargedSections, Endpoint, EndpointRegistry, PeerDirectory,
            Purpose, ResidentGroup, TransportConfig, TransportTrust, WorkerTransport,
        },
        search_rpc::{
            BarrierAnswer, BarrierRange, BarrierRequest, CallId, CallerRole, CloseInterest,
            RoleCheck, SEARCH_VERSION, SearchAnswer, SearchHeader, SearchMethod, SearchPrologue,
            SearchReplyFrame, feed_endpoint,
        },
        service_rpc::direct::{DirectData, DirectRequest, DirectResponse, register_replica},
        typed_log::TypedLogStore,
        typed_network::{ReplicaEndpoint, TypedNetworkFactory, collection_log_reader},
        types::{
            AbortReason, AppliedPosition, DecisionStatement, Digest, GroupKind, Page,
            ParticipantPlan, ReplicaMember, RequestBinding, Text, WorkerEnrollment, WorkerIdentity,
        },
    },
    oltp_runtime::direct::{DirectConfig, DirectExecutor, DirectGate, DirectTable, StaticSchema},
    protocol::{ColumnType, Key, TableDescriptor, TableFormat},
};
use openraft::type_config::async_runtime::watch::WatchReceiver;
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::{net::TcpListener, sync::oneshot};
use uuid::Uuid;

#[path = "../../../../tests/support/tls.rs"]
mod tls;
/// INT1: the real feed and the barrier together (contract-w2 section 3, E+F).
mod feed;
/// INT2: W's search worker on the real feed, barrier and query lane (contract-w2 section 3).
mod worker;

struct Dir(PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Peers(BTreeMap<Uuid, WorkerEnrollment>);
impl PeerDirectory for Peers {
    fn verify(
        &self,
        peer: WorkerIdentity,
        _group: &GroupIdentity,
        _purpose: Purpose,
    ) -> Result<TransportTrust, ProtocolError> {
        if WorkerIdentity::from(&self.resolve(peer.worker_id)?) != peer {
            return Err(unknown("foreign fixture peer"));
        }
        Ok(TransportTrust::AppliedEnrollment)
    }
    fn resolve(&self, worker: Uuid) -> Result<WorkerEnrollment, ProtocolError> {
        self.0
            .get(&worker)
            .cloned()
            .ok_or_else(|| unknown("unknown fixture peer"))
    }
}

/// The Timestamp group: strictly increasing, and it remembers when (on the
/// test's clock) it handed out each timestamp.
struct Stamped {
    next: AtomicU64,
    clock: Arc<AtomicU64>,
    handed: Mutex<Vec<(u64, u64)>>,
}
impl Stamped {
    fn new(clock: &Arc<AtomicU64>) -> Arc<Self> {
        Arc::new(Self {
            next: AtomicU64::new(1_000),
            clock: clock.clone(),
            handed: Mutex::default(),
        })
    }
    fn handed_at(&self, ts: CommitTs) -> u64 {
        let handed = self.handed.lock().unwrap();
        handed
            .iter()
            .find(|(t, _)| *t == ts.get())
            .expect("handed out")
            .1
    }
}
impl DirectTimestampSource for Stamped {
    fn allocate_direct(&self, count: u64) -> ConsensusFuture<'_, DirectTimestampRange> {
        let first = self.next.fetch_add(count, Ordering::SeqCst);
        let now = self.clock.load(Ordering::SeqCst);
        let mut handed = self.handed.lock().unwrap();
        handed.extend((first..first + count).map(|ts| (ts, now)));
        drop(handed);
        Box::pin(async move {
            DirectTimestampRange::new(
                CommitTs::new(first).unwrap(),
                CommitTs::new(first + count - 1).unwrap(),
            )
        })
    }
}

/// Status: commit or abort decisions by transaction; `down` is unavailable.
#[derive(Default)]
struct Decided {
    decisions: Mutex<HashMap<TxnId, DecisionStatement>>,
    down: AtomicBool,
    /// The range of every lookup, in order.
    sources: Mutex<Vec<Uuid>>,
}

/// The replica one voter's search endpoints serve from (the hosted manager's
/// `HostedReplicas` in production). `hosted` false: the replica is gone.
struct Local {
    handle: Arc<ParticipantHandle>,
    shared: Arc<WorkerSharedResources>,
    hosted: AtomicBool,
}
impl crate::oltp_replication::search_rpc::LocalReplicas for Local {
    fn participant(&self, group: &GroupIdentity) -> Option<Arc<ParticipantHandle>> {
        (self.hosted.load(Ordering::SeqCst) && self.handle.identity() == group)
            .then(|| self.handle.clone())
    }
    fn resources(&self) -> &Arc<WorkerSharedResources> {
        &self.shared
    }
}
impl Decisions for Decided {
    fn decision<'a>(
        &'a self,
        source: &'a GroupIdentity,
        txn: TxnId,
        _manifest: ManifestRef,
    ) -> ConsensusFuture<'a, Option<VerifiedStatusDecision>> {
        Box::pin(async move {
            self.sources.lock().unwrap().push(source.group_id);
            if self.down.load(Ordering::SeqCst) {
                return Err(unknown("status down"));
            }
            let statement = self.decisions.lock().unwrap().get(&txn).cloned();
            statement
                .map(VerifiedStatusDecision::model_for_test)
                .transpose()
        })
    }
}

struct AnyRole;
impl RoleCheck for AnyRole {
    fn role(&self, _: &WorkerIdentity) -> Option<CallerRole> {
        Some(CallerRole::Search(Text::try_from("t5").unwrap()))
    }
}

struct Gate;
impl DirectGate for Gate {
    fn direct_active(&self) -> bool {
        true
    }
    fn direct_batch(&self) -> bool {
        true
    }
    fn vector(&self) -> bool {
        true
    }
}

fn shared() -> Arc<WorkerSharedResources> {
    WorkerSharedResources::new(
        2,
        WorkerResources {
            max_threads: 4,
            ..Default::default()
        },
        SharedResourceConfig::default(),
    )
    .unwrap()
}

struct Voter {
    node: u64,
    identity: WorkerIdentity,
    consensus: Arc<RaftConsensus<DataConfig, ParticipantMachine>>,
    handle: Arc<ParticipantHandle>,
    shared: Arc<WorkerSharedResources>,
    client: WorkerClient,
    leader: Arc<SearchLeader>,
    /// This voter's SearchFeed endpoint, as the hosted manager binds it.
    endpoint: Arc<crate::oltp_replication::search_rpc::SearchRpcEndpoint>,
    local: Arc<Local>,
    pool: OltpPool,
    _resident: ResidentGroup,
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<Result<(), ProtocolError>>>,
    running: bool,
}

struct Cluster {
    voters: Vec<Voter>,
    group: GroupIdentity,
    table: Uuid,
    authority: Authority,
    catalog_group_id: Uuid,
    status: Arc<Decided>,
    clock: Arc<AtomicU64>,
    stamps: Arc<Stamped>,
    /// The direct schema epoch after the search fence.
    direct_epoch: u64,
    seq: AtomicU64,
    /// The enrollment, certificate and directory of a search worker the voters know (INT2).
    search: (WorkerEnrollment, crate::oltp_replication::TlsMaterial),
    search_listener: Option<TcpListener>,
    peers: Arc<Peers>,
    _dir: Dir,
}

async fn watchdog<T, F: Future<Output = Option<T>>>(mut probe: impl FnMut() -> F) -> T {
    nabedra_rt::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Some(value) = probe().await {
                return value;
            }
            nabedra_rt::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("search fixture watchdog")
}

fn ts(value: u64) -> CommitTs {
    CommitTs::new(value).unwrap()
}
fn digest(byte: u8) -> Digest {
    Digest::from_bytes([byte; 32])
}
fn full() -> KeySpan {
    KeySpan {
        start: None,
        end: None,
    }
}

impl Cluster {
    /// A serving search range on three voters, every one an elector.
    async fn new() -> Self {
        Self::with_snapshot_gate(None).await
    }

    async fn with_snapshot_gate(gate: Option<Arc<worker::SnapshotGate>>) -> Self {
        let dir =
            Dir(std::env::temp_dir().join(format!("f-search-{}", nabedra_rt::ids::uuid_v4())));
        std::fs::create_dir_all(&dir.0).unwrap();
        // Three voters, and a search worker (INT2) the voters' directory knows.
        let mut certificates = tls::certificates(&dir.0, 4);
        let search_tls = certificates.pop().unwrap();
        let cluster_id = nabedra_rt::ids::uuid_v4();
        let table = nabedra_rt::ids::uuid_v4();
        let group = GroupIdentity {
            cluster_id,
            database: Text::try_from("t5").unwrap(),
            group_id: nabedra_rt::ids::uuid_v4(),
            kind: GroupKind::Data {
                table_id: table,
                shard_id: nabedra_rt::ids::uuid_v4(),
            },
            group_format_version: 1,
        };
        let mut listeners = Vec::new();
        let mut workers = Vec::new();
        for tls in &certificates {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            workers.push(WorkerEnrollment {
                worker_id: nabedra_rt::ids::uuid_v4(),
                incarnation: nabedra_rt::ids::uuid_v4(),
                certificate_sha256: Digest::parse(tls.certificate_sha256()).unwrap(),
                enrollment_revision: 1,
                endpoint: Text::new(listener.local_addr().unwrap().to_string()).unwrap(),
                server_name: Text::try_from("localhost").unwrap(),
            });
            listeners.push(listener);
        }
        let members: BTreeMap<u64, ReplicaMember> = workers
            .iter()
            .enumerate()
            .map(|(index, worker)| {
                let node = index as u64 + 1;
                let member = ReplicaMember {
                    node_id: node,
                    worker_id: worker.worker_id,
                    pool_id: nabedra_rt::ids::uuid_v4(),
                };
                (node, member)
            })
            .collect();
        // Keep the enrolled port reserved until the search worker starts.
        let search_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let search_port = search_listener.local_addr().unwrap();
        let search = WorkerEnrollment {
            worker_id: nabedra_rt::ids::uuid_v4(),
            incarnation: nabedra_rt::ids::uuid_v4(),
            certificate_sha256: Digest::parse(search_tls.certificate_sha256()).unwrap(),
            enrollment_revision: 1,
            endpoint: Text::new(search_port.to_string()).unwrap(),
            server_name: Text::try_from("localhost").unwrap(),
        };
        let peers = Arc::new(Peers(
            workers
                .iter()
                .chain([&search])
                .map(|w| (w.worker_id, w.clone()))
                .collect(),
        ));
        let status = Arc::new(Decided::default());
        let clock = Arc::new(AtomicU64::new(1_000_000));
        let stamps = Stamped::new(&clock);
        let mut voters = Vec::new();
        for (index, ((worker, tls), listener)) in
            workers.iter().zip(&certificates).zip(listeners).enumerate()
        {
            let node = index as u64 + 1;
            let shared = shared();
            let pool = OltpPool::open_development(
                dir.0.join(format!("pool{node}")),
                PoolIdentity {
                    engine: "oltp".into(),
                    pool_format_version: 2,
                    cluster_id,
                    worker_id: worker.worker_id,
                    pool_id: members[&node].pool_id,
                },
                shared.clone(),
            )
            .unwrap();
            let store = pool.group(group.clone()).await.unwrap();
            let registry = Arc::new(EndpointRegistry::new(shared.clone()));
            let transport = Arc::new(
                WorkerTransport::new(
                    worker,
                    tls,
                    shared.clone(),
                    peers.clone(),
                    registry.clone(),
                    TransportConfig::default(),
                )
                .unwrap(),
            );
            let (resident, lease) = registry.reserve_replica(group.clone(), node).unwrap();
            let log = TypedLogStore::<DataConfig>::new(store.clone(), node)
                .await
                .unwrap()
                .with_resident(lease.clone())
                .unwrap();
            let machine = ParticipantMachine::new(store.clone()).unwrap();
            let state = HostedState::new(machine.clone(), lease.clone()).unwrap();
            let config = batched_config(openraft::Config {
                heartbeat_interval: 150,
                election_timeout_min: 1500,
                election_timeout_max: 3000,
                ..Default::default()
            })
            .unwrap();
            let network = TypedNetworkFactory::<DataConfig>::new(
                transport.client(),
                members[&node].clone(),
                lease.clone(),
                shared.clone(),
            )
            .unwrap();
            let consensus = RaftConsensus::start(config, network, log, state)
                .await
                .unwrap();
            direct_leadership::watch(&consensus);
            let endpoint = Arc::new(
                ReplicaEndpoint::new(
                    consensus.raft.clone(),
                    consensus.state.clone(),
                    lease,
                    shared.clone(),
                    members.clone(),
                )
                .unwrap(),
            );
            for purpose in [Purpose::Raft, Purpose::RaftProgress, Purpose::Snapshot] {
                resident.bind(purpose, endpoint.clone()).unwrap();
            }
            let (stop, stopped) = oneshot::channel();
            let client = transport.client();
            let task = nabedra_rt::task::spawn(transport.run(listener, async {
                let _ = stopped.await;
            }));
            let dyn_consensus: Arc<dyn Consensus<ParticipantCommand, ParticipantReply>> =
                consensus.clone();
            let handle = Arc::new(ParticipantHandle::new(machine, dyn_consensus)
                .with_collection_log(collection_log_reader(consensus.clone(), client.clone())));
            register_replica(&handle);
            let services = Arc::new(LeaderServices {
                status: status.clone(),
                catalog: None,
            });
            let leader = SearchLeader::install(&shared, services).unwrap();
            let local = Arc::new(Local {
                handle: handle.clone(),
                shared: shared.clone(),
                hosted: AtomicBool::new(true),
            });
            // As the hosted manager binds it: the SearchFeed lane of the group's replica.
            let endpoint = feed_endpoint(
                group.clone(),
                Arc::new(AnyRole),
                local.clone(),
                ImageCursors::default(),
            );
            let bound: Arc<dyn Endpoint> = match &gate {
                Some(gate) => Arc::new(worker::GatedSnapshot {
                    endpoint: endpoint.clone(),
                    gate: gate.clone(),
                }),
                None => endpoint.clone(),
            };
            resident.bind(Purpose::SearchFeed, bound).unwrap();
            voters.push(Voter {
                node,
                identity: WorkerIdentity::from(worker),
                consensus,
                handle,
                shared,
                client,
                leader,
                endpoint,
                local,
                pool,
                _resident: resident,
                stop: Some(stop),
                task: Some(task),
                running: true,
            });
        }
        voters[0].consensus.raft.initialize(members).await.unwrap();
        let mut cluster = Self {
            voters,
            direct_epoch: 0,
            group,
            table,
            authority: Authority {
                run_id: nabedra_rt::ids::uuid_v4(),
                owner_term: 1,
            },
            catalog_group_id: nabedra_rt::ids::uuid_v4(),
            status,
            clock,
            stamps,
            seq: AtomicU64::new(0),
            search: (search, search_tls),
            search_listener: Some(search_listener),
            peers,
            _dir: dir,
        };
        let (transition, catalog) = (nabedra_rt::ids::uuid_v4(), cluster.catalog_group_id);
        watchdog(|| async {
            let leader = cluster.leader().await;
            cluster.voters[leader]
                .handle
                .fence_initial(transition, cluster.authority, catalog, 1, 1, full())
                .await
                .ok()
        })
        .await;
        let lifecycle = cluster.table;
        cluster
            .until(ParticipantCommand::DirectSchema(
                crate::oltp::mvcc::store::direct::DirectSchemaFence {
                    authority: cluster.authority,
                    table_id: table,
                    change: crate::oltp::mvcc::store::direct::DirectSchemaChange::Activate {
                        lifecycle,
                    },
                },
            ))
            .await;
        let (position, fenced) = cluster.until(cluster.search_fence()).await;
        let ParticipantReply::Search(SearchReply::Fenced {
            direct: Some(direct),
            ..
        }) = fenced
        else {
            panic!("{fenced:?}")
        };
        cluster.direct_epoch = direct.epoch;
        // Wait for every voter to install the published column through Raft.
        for voter in &cluster.voters {
            voter
                .consensus
                .raft
                .wait(Some(Duration::from_secs(10)))
                .applied_index_at_least(Some(position.index), "search fence applied")
                .await
                .unwrap();
        }
        cluster
    }

    fn search_fence(&self) -> ParticipantCommand {
        ParticipantCommand::SearchFence(SearchFence {
            authority: self.authority,
            table_id: self.table,
            epoch: 1,
            expected_epoch: Some(0),
            lifecycle: Some(self.table),
            columns: vec![SearchColumn {
                id: 1,
                kind: VectorKind::Dense,
                dim: 2,
                source: None,
            }],
            // Published: the search worker serves it (DB-9, INT2).
            serving: vec![1],
            text: Vec::new(),
            names: vec![VectorName {
                id: 1,
                name: "v".try_into().unwrap(),
                model: None,
            }],
        })
    }

    /// The voter that leads and serves.
    async fn leader(&self) -> usize {
        watchdog(|| async {
            for (index, voter) in self.voters.iter().enumerate() {
                let metrics = voter.consensus.raft.metrics().borrow_watched().clone();
                if voter.running
                    && metrics.current_leader == Some(voter.node)
                    && voter
                        .handle
                        .direct_clock()
                        .unwrap()
                        .leader_token()
                        .is_some()
                {
                    return Some(index);
                }
            }
            None
        })
        .await
    }
    /// Proposes `command` on the current leader until one attempt applies;
    /// the acknowledged position.
    async fn until(&self, command: ParticipantCommand) -> (AppliedPosition, ParticipantReply) {
        watchdog(|| async {
            let leader = self.leader().await;
            let handle = &self.voters[leader].handle;
            let owned =
                OwnedCommand::new_owned(command.clone(), handle.resources(), ByteClass::Progress)
                    .unwrap();
            handle
                .propose(owned)
                .await
                .ok()
                .map(|applied| (applied.position, applied.reply))
        })
        .await
    }
    /// An acknowledged write: a `Closed` the range takes or keeps.
    async fn write(&self) -> AppliedPosition {
        let at = self.stamps.next.fetch_add(1, Ordering::SeqCst);
        let closed = ParticipantCommand::Closed(Closed {
            authority: self.authority,
            ts: ts(at),
            unix_ms: at,
        });
        self.until(closed).await.0
    }
    fn session(&self, voter: usize) -> AuthenticatedSession {
        let identity = self.voters[voter].identity;
        AuthenticatedSession::for_test(
            identity,
            identity,
            self.group.clone(),
            Purpose::SearchFeed,
            nabedra_rt::ids::uuid_v4(),
        )
    }
    /// One search RPC to `voter` through the SearchFeed endpoint: preflight,
    /// then the handler; the reply frame must echo the call.
    async fn call(
        &self,
        voter: usize,
        method: SearchMethod,
    ) -> Result<SearchAnswer, ProtocolError> {
        self.call_with_vectors(voter, method)
            .await
            .map(|(answer, _)| answer)
    }
    /// `call`, with the reply's section 1 (the vector bytes, empty if none).
    async fn call_with_vectors(
        &self,
        voter: usize,
        method: SearchMethod,
    ) -> Result<(SearchAnswer, Vec<u8>), ProtocolError> {
        self.call_with_deadline(voter, method, 5_000).await
    }
    async fn call_with_deadline(
        &self,
        voter: usize,
        method: SearchMethod,
        deadline_ms: u32,
    ) -> Result<(SearchAnswer, Vec<u8>), ProtocolError> {
        let shared = &self.voters[voter].shared;
        let call = CallId {
            process: Uuid::from_u128(7),
            seq: self.seq.fetch_add(1, Ordering::SeqCst),
        };
        let header = SearchHeader {
            version: SEARCH_VERSION,
            call,
            deadline_ms,
            method,
        };
        let body = serde_json::to_vec(&header).unwrap();
        let prologue = serde_json::to_vec(&SearchPrologue {
            version: SEARCH_VERSION,
            method: header.method.name(),
            body_bytes: body.len() as u32,
            vector_bytes: 0,
        })
        .unwrap();
        let session = self.session(voter);
        let endpoint = &self.voters[voter].endpoint;
        let plan = endpoint.preflight(&session, &prologue).await?;
        let sections = ChargedSections::for_test(
            shared,
            ByteClass::Data,
            [Some(shared.copy_bytes(&body).unwrap()), None, None],
            plan.decode_budget_bytes.max(body.len() * 4),
        )
        .unwrap();
        let reply = endpoint
            .handle(session, shared.copy_bytes(&prologue).unwrap(), sections)
            .await?;
        let frame: SearchReplyFrame =
            serde_json::from_slice(reply.sections[0].as_ref().unwrap().as_slice()).unwrap();
        let vectors = reply.sections[1]
            .as_ref()
            .map(|bytes| bytes.as_slice().to_vec())
            .unwrap_or_default();
        let echoed: SearchPrologue = serde_json::from_slice(reply.header.as_slice()).unwrap();
        assert_eq!(frame.call, call);
        assert_eq!(echoed.method, header.method.name());
        assert_eq!(
            echoed.body_bytes as usize,
            reply.sections[0].as_ref().unwrap().len()
        );
        assert_eq!(echoed.vector_bytes as usize, vectors.len());
        Ok((frame.answer, vectors))
    }
    fn range(&self) -> BarrierRange {
        BarrierRange {
            group: self.group.clone(),
            routing_epoch: 1,
            columns: vec![1],
        }
    }
    async fn barrier(&self, voter: usize) -> BarrierAnswer {
        let request = BarrierRequest {
            table_id: self.table,
            ranges: vec![self.range()],
        };
        match self
            .call(voter, SearchMethod::Barrier(request))
            .await
            .unwrap()
        {
            SearchAnswer::Barrier(reply) => {
                assert_eq!(reply.ranges.len(), 1);
                reply.ranges[0].clone()
            }
            other => panic!("{other:?}"),
        }
    }
    async fn interest(&self, voter: usize, until_unix_ms: u64) -> Vec<Option<(CommitTs, u64)>> {
        let interest = CloseInterest {
            table_id: self.table,
            ranges: vec![(self.group.clone(), 1)],
            until_unix_ms,
        };
        match self
            .call(voter, SearchMethod::Close(interest))
            .await
            .unwrap()
        {
            SearchAnswer::Close(reply) => reply.floors,
            other => panic!("{other:?}"),
        }
    }
    fn closer(&self, voter: usize) -> Closer {
        let clock = self.clock.clone();
        let read: Clock = Arc::new(move || clock.load(Ordering::SeqCst));
        Closer::new(
            &self.voters[voter].shared,
            self.voters[voter].leader.clone(),
            self.stamps.clone(),
            read,
        )
    }
    fn advance(&self, ms: u64) -> u64 {
        self.clock.fetch_add(ms, Ordering::SeqCst) + ms
    }
    fn now(&self) -> u64 {
        self.clock.load(Ordering::SeqCst)
    }
    /// The floor `voter`'s closer saw apply (it records only `Closed` replies
    /// whose floor is the proposed timestamp).
    async fn floor(&self, voter: usize) -> Option<CommitTs> {
        self.voters[voter]
            .leader
            .floor(self.group.group_id)
            .map(|(floor, _)| floor)
    }
    fn last_index(&self, voter: usize) -> u64 {
        self.voters[voter]
            .consensus
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .unwrap_or(0)
    }
    async fn stop(&mut self, voter: usize) {
        let v = &mut self.voters[voter];
        if !v.running {
            return;
        }
        v.running = false;
        v.consensus.shutdown().await.unwrap();
        if let Some(stop) = v.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = v.task.take() {
            let _ = task.await;
        }
    }
    async fn shutdown(mut self) {
        for voter in 0..self.voters.len() {
            self.stop(voter).await;
        }
    }

    /// A prepared and sealed one-row transaction: an open intent whose
    /// coordinator never resolves it.
    async fn prepare(&self, key: i64) -> (TxnId, RequestBinding, ManifestRef) {
        let txn = TxnId {
            request_id: nabedra_rt::ids::uuid_v4(),
            attempt: 0,
        };
        let request = RequestBinding {
            run_id: self.authority.run_id,
            request_id: txn.request_id,
            digest: digest(1),
            accepted_context: digest(2),
        };
        let manifest = ManifestRef {
            status_group_id: nabedra_rt::ids::uuid_v4(),
            digest: digest(3),
            participant_count: 1,
        };
        let shared = &self.voters[0].shared;
        let value = CanonicalJson::from_serializable(
            shared,
            &serde_json::json!({"id": key}),
            crate::protocol::MAX_BODY_BYTES,
        )
        .unwrap();
        let writes = vec![PreparedWrite {
            key: MvccKey::Row {
                table_id: self.table,
                primary_key: Key::Int64(key),
            },
            expected_version: None,
            change: Change::PutRow {
                value,
                search: Box::default(),
            },
        }];
        let mut plan = ParticipantPlan {
            group: self.group.clone(),
            schema_epoch: 1,
            routing_epoch: 1,
            read_ts: ts(20),
            write_root: digest(0),
            write_count: 1,
            page_count: 1,
        };
        let root = initial_root(txn, &plan).unwrap();
        plan.write_root = page_root(root, 0, &writes).unwrap();
        let guard = VerifiedLifecycleGuard::model_for_test(
            LifecycleBinding {
                guard_id: nabedra_rt::ids::uuid_v4(),
                catalog_group_id: self.catalog_group_id,
                table_id: self.table,
                lifecycle_version: None,
                schema_epoch: 1,
                txn,
                request,
                read_ts: plan.read_ts,
                authority: self.authority,
            },
            GuardMode::Shared,
        )
        .into_sealed();
        let (_, prepared) = self
            .until(ParticipantCommand::PreparePage {
                authority: self.authority,
                txn,
                request,
                manifest,
                plan,
                page_index: 0,
                previous_root: root,
                guards: Page::new(vec![guard]).unwrap(),
                writes: Page::new(writes).unwrap(),
            })
            .await;
        assert!(
            matches!(prepared, ParticipantReply::PreparedPage { .. }),
            "{prepared:?}"
        );
        let (_, sealed) = self
            .until(ParticipantCommand::Seal {
                authority: self.authority,
                txn,
                manifest,
                result_digest: digest(4),
            })
            .await;
        assert!(matches!(sealed, ParticipantReply::Sealed(_)), "{sealed:?}");
        (txn, request, manifest)
    }
    fn decide(
        &self,
        (txn, request, manifest): (TxnId, RequestBinding, ManifestRef),
        commit: Option<u64>,
    ) {
        let decision = match commit {
            Some(at) => TxnDecision::Commit { commit_ts: ts(at) },
            None => TxnDecision::Abort {
                reason: AbortReason::Conflict,
            },
        };
        self.status.decisions.lock().unwrap().insert(
            txn,
            DecisionStatement {
                txn,
                request,
                manifest,
                decided_at: AppliedPosition {
                    term: 1,
                    node_id: 1,
                    index: 1,
                },
                decision,
            },
        );
    }
    /// The row's newest committed value on `voter`, `None` while an intent
    /// blocks it or it has none.
    async fn row(&self, voter: usize, key: i64) -> Option<String> {
        let read = self.voters[voter]
            .handle
            .direct_latest(MvccKey::Row {
                table_id: self.table,
                primary_key: Key::Int64(key),
            })
            .await
            .unwrap();
        match read {
            crate::oltp::mvcc::store::LatestRead::Value { value, .. } => {
                value.map(|value| value.get().to_owned())
            }
            _ => None,
        }
    }
}

fn at(answer: &BarrierAnswer) -> AppliedPosition {
    match answer {
        BarrierAnswer::At(position) => *position,
        other => panic!("expected an answer, got {other:?}"),
    }
}

/// VS01: every acknowledged write is at or below the answer of a barrier
/// that starts after the acknowledgment, for two barriers in flight at once,
/// across a leader change, and an isolated old leader never answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs01_a_barrier_after_an_ack_covers_it_across_a_leader_change() {
    let mut cluster = Cluster::new().await;
    for _ in 0..3 {
        let acked = cluster.write().await;
        let leader = cluster.leader().await;
        let (a, b) = tokio::join!(cluster.barrier(leader), cluster.barrier(leader));
        assert!(at(&a).index >= acked.index && at(&b).index >= acked.index);
    }
    // A follower refuses, with the leader as a hint.
    let leader = cluster.leader().await;
    let follower = (leader + 1) % 3;
    assert_eq!(
        cluster.barrier(follower).await,
        BarrierAnswer::NotLeader {
            hint: Some(cluster.voters[leader].node)
        }
    );
    // Leader change: the old leader stops, a new one serves; a write it
    // acknowledged is covered by its barriers.
    cluster.stop(leader).await;
    let acked = cluster.write().await;
    let next = cluster.leader().await;
    assert_ne!(next, leader);
    assert!(at(&cluster.barrier(next).await).index >= acked.index);
    // Isolated: the new leader loses its last follower, so its ReadIndex
    // cannot complete, and it refuses instead of answering what it applied.
    let other = (0..3).find(|v| *v != leader && *v != next).unwrap();
    cluster.stop(other).await;
    match cluster.barrier(next).await {
        BarrierAnswer::NotLeader { .. } => {}
        other => panic!("an isolated leader answered {other:?}"),
    }
    cluster.shutdown().await;
}

/// A quorum can commit while the leader's state machine is paused. The
/// barrier must wait before reading Status and include any resolution in
/// its final position.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs01_vs03_a_lagging_leader_waits_then_resolves_open_intents() {
    let cluster = Cluster::new().await;
    let committed = cluster.prepare(1).await;
    cluster.prepare(2).await;
    cluster.decide(committed, Some(30));
    let leader = cluster.leader().await;
    let voter = &cluster.voters[leader];
    let applied = voter
        .consensus
        .ensure_linearizable()
        .await
        .unwrap()
        .applied
        .index;
    let resume = voter.consensus.state.pause_apply_for_test();
    let mut write = Box::pin(cluster.write());
    // Drive the proposal until another voter has durably applied it.
    let committed_index = tokio::select! {
        index = watchdog(|| async {
            cluster.voters[(leader + 1) % 3]
                .consensus.applied_index().filter(|index| *index > applied)
        }) => index,
        _ = &mut write => panic!("the paused leader applied the proposal"),
    };
    assert!(voter.consensus.applied_index().unwrap() < committed_index);
    assert_eq!(cluster.row(leader, 1).await, None);
    let request = SearchMethod::Barrier(BarrierRequest {
        table_id: cluster.table,
        ranges: vec![cluster.range()],
    });

    // A Status lookup while apply is paused is observable and cannot block.
    cluster.status.down.store(true, Ordering::SeqCst);
    let (SearchAnswer::Barrier(reply), _) =
        cluster
            .call_with_deadline(leader, request.clone(), 500)
            .await
            .unwrap()
    else {
        panic!("expected a barrier reply");
    };
    assert_eq!(reply.ranges, vec![BarrierAnswer::Unavailable]);
    assert!(
        cluster.status.sources.lock().unwrap().is_empty(),
        "settled before apply"
    );
    assert!(voter.consensus.applied_index().unwrap() < committed_index);

    resume.send(()).unwrap();
    assert_eq!(write.await.index, committed_index);
    cluster.status.down.store(false, Ordering::SeqCst);
    let SearchAnswer::Barrier(reply) = cluster.call(leader, request).await.unwrap() else {
        panic!("expected a barrier reply");
    };
    let answer = at(&reply.ranges[0]);
    assert!(
        answer.index > committed_index,
        "the answer must include the resolution"
    );
    assert_eq!(cluster.row(leader, 1).await.as_deref(), Some(r#"{"id":1}"#));
    assert_eq!(cluster.row(leader, 2).await, None);
    cluster.shutdown().await;
}

/// VS03: an `insert_many` batch whose coordinator died after Status decided
/// it: the leader resolves it before it answers, so a worker that reaches the
/// answer sees the row. An undecided batch is not waited for, and Status
/// unavailable answers `Unavailable`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs03_a_decided_batch_whose_coordinator_died_is_resolved_by_the_barrier() {
    let cluster = Cluster::new().await;
    let committed = cluster.prepare(1).await;
    let undecided = cluster.prepare(2).await;
    let leader = cluster.leader().await;
    assert_eq!(cluster.row(leader, 1).await, None);
    cluster.decide(committed, Some(30));
    let before = cluster.last_index(leader);
    let answer = at(&cluster.barrier(leader).await);
    assert!(answer.index > before, "the resolution is in the answer");
    assert_eq!(cluster.row(leader, 1).await.as_deref(), Some(r#"{"id":1}"#));
    // Every voter that reaches the answer holds the row.
    for voter in 0..3 {
        watchdog(|| async {
            let applied = cluster.voters[voter].consensus.applied_index().unwrap_or(0);
            (applied >= answer.index).then_some(())
        })
        .await;
        assert_eq!(cluster.row(voter, 1).await.as_deref(), Some(r#"{"id":1}"#));
    }
    assert_eq!(
        cluster.row(leader, 2).await,
        None,
        "the undecided batch stays open"
    );
    let _ = undecided;
    // Every Status lookup was made as a member of this range.
    let sources = cluster.status.sources.lock().unwrap().clone();
    assert!(!sources.is_empty());
    assert!(sources.iter().all(|group| *group == cluster.group.group_id));
    cluster.status.down.store(true, Ordering::SeqCst);
    assert_eq!(cluster.barrier(leader).await, BarrierAnswer::Unavailable);
    cluster.shutdown().await;
}

/// The barrier RPC checks what the role check cannot: every range is a Data
/// group of the endpoint's database and the request's table, within bounds;
/// a range this worker does not host is `NotLeader` without a hint; column
/// incarnations the range does not serve are `SchemaChanged` (DB-9).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs11_barrier_requests_are_checked_before_any_read() {
    let cluster = Cluster::new().await;
    let leader = cluster.leader().await;
    let mut foreign = cluster.range();
    foreign.group.database = Text::try_from("other").unwrap();
    let mut table = cluster.range();
    table.group.kind = GroupKind::Data {
        table_id: nabedra_rt::ids::uuid_v4(),
        shard_id: nabedra_rt::ids::uuid_v4(),
    };
    let mut stranger = cluster.range();
    stranger.group.group_id = nabedra_rt::ids::uuid_v4();
    let mut columns = cluster.range();
    columns.columns = vec![2];
    let ask = |ranges| {
        SearchMethod::Barrier(BarrierRequest {
            table_id: cluster.table,
            ranges,
        })
    };
    let code = |result: Result<SearchAnswer, ProtocolError>| result.err().map(|e| e.code);
    assert_eq!(
        code(cluster.call(leader, ask(vec![foreign])).await),
        Some(ErrorCode::Unauthorized)
    );
    assert_eq!(
        code(cluster.call(leader, ask(vec![table])).await),
        Some(ErrorCode::ValidationError)
    );
    assert_eq!(
        code(cluster.call(leader, ask(Vec::new())).await),
        Some(ErrorCode::ValidationError)
    );
    let mut empty = cluster.range();
    empty.columns.clear();
    assert_eq!(
        code(cluster.call(leader, ask(vec![empty])).await),
        Some(ErrorCode::ValidationError)
    );
    // `barrier::MAX_RANGES` is 256.
    let many = vec![cluster.range(); 257];
    assert_eq!(
        code(cluster.call(leader, ask(many)).await),
        Some(ErrorCode::ValidationError)
    );
    match cluster
        .call(leader, ask(vec![stranger, columns, cluster.range()]))
        .await
        .unwrap()
    {
        SearchAnswer::Barrier(reply) => {
            assert_eq!(reply.ranges[0], BarrierAnswer::NotLeader { hint: None });
            assert_eq!(reply.ranges[1], BarrierAnswer::SchemaChanged { epoch: 1 });
            at(&reply.ranges[2]);
        }
        other => panic!("{other:?}"),
    }
    // Another routing epoch than the range's: a stale route.
    let mut stale = cluster.range();
    stale.routing_epoch = 9;
    match cluster.call(leader, ask(vec![stale])).await.unwrap() {
        SearchAnswer::Barrier(reply) => {
            assert_eq!(
                reply.ranges[0],
                BarrierAnswer::StaleRoute { routing_epoch: 1 }
            )
        }
        other => panic!("{other:?}"),
    }
    cluster.shutdown().await;
}

/// Mutant `close_unallocated`, and "one `Closed` per second per range while
/// there is interest": the closer proposes only a timestamp the Timestamp
/// group handed out at least 1 s before, at most one per tick, and nothing
/// without interest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs04_the_closer_closes_only_timestamps_handed_out_a_second_before() {
    let cluster = Cluster::new().await;
    let leader = cluster.leader().await;
    let mut closer = cluster.closer(leader);
    // No interest: no fetch, no entry.
    let before = cluster.last_index(leader);
    assert_eq!(closer.tick().await, Some(0));
    assert!(cluster.stamps.handed.lock().unwrap().is_empty());
    assert_eq!(cluster.last_index(leader), before);
    // Interest for 5 s. Ticks every 250 ms: nothing is ripe in the first second.
    let until = cluster.now() + 5_000;
    assert_eq!(cluster.interest(leader, until).await, vec![None]);
    let mut floors = Vec::new();
    for _ in 0..24 {
        let closed = closer.tick().await.unwrap();
        assert!(closed <= 1);
        if let Some(floor) = cluster.floor(leader).await
            && floors.last() != Some(&floor)
        {
            // Handed out at least a second before it closed.
            assert!(
                cluster.stamps.handed_at(floor) + 1_000 <= cluster.now(),
                "{floor:?}"
            );
            floors.push(floor);
        }
        cluster.advance(250);
    }
    assert!(floors.len() >= 3, "{floors:?}");
    assert!(floors.windows(2).all(|pair| pair[0] < pair[1]));
    // The interest ended: nothing more is fetched or written.
    let handed = cluster.stamps.handed.lock().unwrap().len();
    let before = cluster.last_index(leader);
    assert_eq!(closer.tick().await, Some(0));
    assert_eq!(cluster.stamps.handed.lock().unwrap().len(), handed);
    assert_eq!(cluster.last_index(leader), before);
    // The interest reply reports the floor this leader applied.
    let last = *floors.last().unwrap();
    let floors = cluster.interest(leader, cluster.now() + 1_000).await;
    assert_eq!(floors[0].map(|(floor, _)| floor), Some(last));
    cluster.shutdown().await;
}

/// Mutants `closed_ignores_intents` and `prefix_frozen_source_closes`: an
/// open intent refuses the floor until its batch resolves, and the closer
/// tries again on the next tick; a frozen split source never closes again,
/// and its barrier asks the Catalog (none here: `Unavailable`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs04_vs08_an_open_intent_or_a_frozen_source_holds_the_floor() {
    let cluster = Cluster::new().await;
    let leader = cluster.leader().await;
    let mut closer = cluster.closer(leader);
    cluster.interest(leader, cluster.now() + 60_000).await;
    let batch = cluster.prepare(1).await;
    for _ in 0..6 {
        assert_eq!(closer.tick().await, Some(0));
        cluster.advance(500);
    }
    assert_eq!(cluster.floor(leader).await, None);
    // The batch resolves (here through the barrier); the next tick closes.
    cluster.decide(batch, Some(30));
    at(&cluster.barrier(leader).await);
    assert_eq!(closer.tick().await, Some(1));
    let closed = cluster.floor(leader).await.unwrap();
    // A split freezes the range: no later floor, and no barrier answer
    // without the Catalog.
    let split = nabedra_rt::ids::uuid_v4();
    let (_, frozen) = cluster
        .until(ParticipantCommand::SplitFreeze {
            authority: cluster.authority,
            children: Box::new(cluster.bindings(split, 40)),
        })
        .await;
    assert!(
        matches!(frozen, ParticipantReply::SplitSourceFrozen(_)),
        "{frozen:?}"
    );
    for _ in 0..6 {
        cluster.advance(500);
        assert_eq!(closer.tick().await, Some(0));
    }
    assert_eq!(cluster.floor(leader).await, Some(closed));
    assert_eq!(cluster.barrier(leader).await, BarrierAnswer::Unavailable);
    cluster.shutdown().await;
}

/// SearchSnapshot `Elect`: after a leader change the old leader's closer
/// proposes nothing, and the new leader's closer starts from its own fetches;
/// the floor only grows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs04_a_new_leader_closes_from_its_own_fetches() {
    let mut cluster = Cluster::new().await;
    let first = cluster.leader().await;
    let mut old = cluster.closer(first);
    cluster.interest(first, cluster.now() + 60_000).await;
    for _ in 0..3 {
        old.tick().await;
        cluster.advance(600);
    }
    let floor = cluster.floor(first).await.unwrap();
    cluster.stop(first).await;
    let next = cluster.leader().await;
    assert_eq!(old.tick().await, Some(0), "a stopped leader closes nothing");
    let mut new = cluster.closer(next);
    assert_eq!(
        cluster.interest(next, cluster.now() + 60_000).await,
        vec![None]
    );
    assert_eq!(new.tick().await, Some(0), "nothing it fetched is ripe yet");
    cluster.advance(1_000);
    assert_eq!(new.tick().await, Some(1));
    let later = cluster.floor(next).await.unwrap();
    assert!(later > floor);
    assert!(cluster.stamps.handed_at(later) + 1_000 <= cluster.now());
    cluster.shutdown().await;
}

impl Cluster {
    fn bindings(&self, split_id: Uuid, cut: u64) -> [SplitBinding; 2] {
        let txn = TxnId {
            request_id: split_id,
            attempt: 1,
        };
        let guard = VerifiedLifecycleGuard::model_for_test(
            LifecycleBinding {
                guard_id: split_id,
                catalog_group_id: self.catalog_group_id,
                table_id: self.table,
                lifecycle_version: Some(ts(1)),
                schema_epoch: 1,
                txn,
                request: RequestBinding {
                    run_id: self.authority.run_id,
                    request_id: split_id,
                    digest: digest(1),
                    accepted_context: digest(2),
                },
                read_ts: ts(2),
                authority: self.authority,
            },
            GuardMode::Exclusive,
        )
        .into_sealed();
        let spans = [
            KeySpan {
                start: None,
                end: Some(Key::Int64(3)),
            },
            KeySpan {
                start: Some(Key::Int64(3)),
                end: None,
            },
        ];
        [0, 1].map(|i| {
            let mut target = self.group.clone();
            target.group_id = Uuid::from_u128(split_id.as_u128() ^ (i as u128 + 1));
            target.kind = GroupKind::Data {
                table_id: self.table,
                shard_id: Uuid::from_u128(split_id.as_u128() ^ (i as u128 + 11)),
            };
            SplitBinding {
                split_id,
                source: self.group.clone(),
                source_schema_epoch: 1,
                source_routing_epoch: 1,
                source_span: full(),
                target,
                target_span: spans[i].clone(),
                read_ts: ts(cut),
                guard: guard.clone(),
            }
        })
    }
}

#[derive(Default)]
struct StuckTimestamps(tokio::sync::Notify);

impl DirectTimestampSource for StuckTimestamps {
    fn allocate_direct(&self, _: u64) -> ConsensusFuture<'_, DirectTimestampRange> {
        self.0.notify_one();
        Box::pin(std::future::pending())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs04_a_stuck_timestamp_allocation_obeys_the_tick_deadline() {
    let cluster = Cluster::new().await;
    let leader = cluster.leader().await;
    let mut closer = cluster.closer(leader);
    let stamps = Arc::new(StuckTimestamps::default());
    closer.timestamps = stamps.clone();
    cluster.interest(leader, cluster.now() + 5_000).await;

    let before = nabedra_rt::time::now();
    let ticked = nabedra_rt::time::timeout(TICK * 3, closer.tick())
        .await
        .expect("closer stayed blocked after its tick deadline");
    assert_eq!(ticked, Some(0));
    assert!(nabedra_rt::time::now() >= before + TICK);
    nabedra_rt::time::timeout(TICK, stamps.0.notified())
        .await
        .expect("closer requested a timestamp");
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs04_direct_switch_stop_ends_the_closer_and_refuses_barriers() {
    use crate::oltp_replication::authority::control::PublishedControlRoutes;
    use crate::oltp_runtime::{search::LeaderTasks, worker_runtime::direct_capability::DirectSwitch};

    let cluster = Cluster::new().await;
    let leader = cluster.leader().await;
    let voter = &cluster.voters[leader];
    let control = ControlClient::new(
        voter.client.clone(),
        voter.shared.clone(),
        GroupIdentity {
            kind: GroupKind::Control,
            group_id: nabedra_rt::ids::uuid_v4(),
            ..cluster.group.clone()
        },
        PublishedControlRoutes::new(vec![voter.identity.worker_id]).unwrap(),
    )
    .unwrap();
    let switch = DirectSwitch::new(control, voter.identity, true);
    let stamps = Arc::new(StuckTimestamps::default());
    let running = start(
        &voter.shared,
        Arc::new(LeaderServices {
            status: cluster.status.clone(),
            catalog: None,
        }),
        stamps.clone(),
    )
    .unwrap();
    switch.install_leader_tasks_for_test(LeaderTasks {
        _closer: Some(running),
        _collector: None,
        backfill: None,
    });
    at(&cluster.barrier(leader).await);
    cluster.interest(leader, nabedra_rt::time::unix_ms() + 5_000).await;
    nabedra_rt::time::timeout(TICK * 3, stamps.0.notified())
        .await
        .unwrap();
    let weak_stamps = Arc::downgrade(&stamps);
    drop(stamps);
    switch.stop().await;

    let request = SearchMethod::Barrier(BarrierRequest {
        table_id: cluster.table,
        ranges: vec![cluster.range()],
    });
    let error = cluster.call(leader, request).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::StorageUnavailable);
    assert!(
        weak_stamps.upgrade().is_none(),
        "the closer must join before stop returns"
    );
    cluster.shutdown().await;
}

/// The closer ends with its owner. Its clients hold the worker's shared
/// resources (as the production Timestamp, Catalog and Status clients do), so
/// a task that outlived the worker would keep its pool directory owned: a
/// restore or a restart in the same process could not open it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vs04_the_closer_ends_with_its_owner_and_holds_nothing_after() {
    struct Holding {
        _shared: Arc<WorkerSharedResources>,
        stamps: Arc<Stamped>,
    }
    impl DirectTimestampSource for Holding {
        fn allocate_direct(&self, count: u64) -> ConsensusFuture<'_, DirectTimestampRange> {
            self.stamps.allocate_direct(count)
        }
    }
    let dir = Dir(std::env::temp_dir().join(format!("f-closer-{}", nabedra_rt::ids::uuid_v4())));
    std::fs::create_dir_all(&dir.0).unwrap();
    let shared = shared();
    let pool = OltpPool::open_development(
        dir.0.join("pool"),
        PoolIdentity {
            engine: "oltp".into(),
            pool_format_version: 2,
            cluster_id: nabedra_rt::ids::uuid_v4(),
            worker_id: nabedra_rt::ids::uuid_v4(),
            pool_id: nabedra_rt::ids::uuid_v4(),
        },
        shared.clone(),
    )
    .unwrap();
    let worker = shared.worker_id().unwrap();
    let services = Arc::new(LeaderServices {
        status: Arc::new(Decided::default()),
        catalog: None,
    });
    let stamps = Stamped::new(&Arc::new(AtomicU64::new(0)));
    let holding = Holding {
        _shared: shared.clone(),
        stamps,
    };
    let running = start(&shared, services, Arc::new(holding)).unwrap();
    assert!(SearchLeader::of(worker).is_some());
    drop(pool);
    let weak = Arc::downgrade(&shared);
    drop(shared);
    nabedra_rt::time::sleep(TICK * 2).await;
    assert!(weak.upgrade().is_some(), "alive while its owner keeps it");
    drop(running);
    watchdog(|| async { weak.upgrade().is_none().then_some(()) }).await;
    assert!(SearchLeader::of(worker).is_none());
}

/// A data leader reads a decision from the partition its manifest names, as
/// `ParticipantProof` of its own range; a manifest that names another
/// partition, or a source that is not a Data group, reads nothing.
#[test]
fn vs03_a_leader_reads_status_as_a_member_of_its_range() {
    let cluster_id = Uuid::from_u128(1);
    let partitions: Vec<GroupIdentity> = (0..4)
        .map(|bucket| GroupIdentity {
            cluster_id,
            database: Text::try_from("t5").unwrap(),
            group_id: Uuid::from_u128(100 + bucket as u128),
            kind: GroupKind::Status { bucket },
            group_format_version: 1,
        })
        .collect();
    let topology = StatusTopology::new(partitions.clone()).unwrap();
    let range = GroupIdentity {
        cluster_id,
        database: Text::try_from("t5").unwrap(),
        group_id: Uuid::from_u128(7),
        kind: GroupKind::Data {
            table_id: Uuid::from_u128(8),
            shard_id: Uuid::from_u128(9),
        },
        group_format_version: 1,
    };
    for n in 0..64u128 {
        let txn = TxnId {
            request_id: Uuid::from_u128(1_000 + n),
            attempt: 0,
        };
        let home = topology.request(txn.request_id).clone();
        let manifest = ManifestRef {
            status_group_id: home.group_id,
            digest: digest(3),
            participant_count: 1,
        };
        assert_eq!(
            decision_route(&topology, &range, txn, manifest).unwrap(),
            (
                home.clone(),
                ServiceAction::ParticipantProof {
                    source_group: range.group_id
                }
            )
        );
        let elsewhere = partitions
            .iter()
            .find(|group| group.group_id != home.group_id)
            .unwrap();
        let foreign = ManifestRef {
            status_group_id: elsewhere.group_id,
            ..manifest
        };
        assert!(decision_route(&topology, &range, txn, foreign).is_err());
        assert!(decision_route(&topology, &home, txn, manifest).is_err());
    }
}

/// `Stamps` keeps only fetches, never invents one, and offers the newest at
/// least `AGE` old (mutant `close_unallocated` at the lowest level).
#[test]
fn vs04_stamps_offer_only_fetched_timestamps_a_second_old() {
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    for _ in 0..200 {
        let mut stamps = Stamps::default();
        let mut fetched = Vec::new();
        let (mut now, mut next) = (0u64, 1u64);
        for _ in 0..30 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            now += seed % 700;
            if !seed.is_multiple_of(3) {
                next += 1 + seed % 5;
                stamps.fetched(ts(next), now);
                // The model: the last `KEPT` fetches since the last offer.
                fetched.push((next, now));
                if fetched.len() > KEPT {
                    fetched.remove(0);
                }
            }
            let ripe = |(_, at): &(u64, u64)| at + AGE.as_millis() as u64 <= now;
            match stamps.ripe(now) {
                Some((offered, at)) => {
                    assert!(fetched.contains(&(offered.get(), at)));
                    assert!(at + AGE.as_millis() as u64 <= now);
                    let newest = fetched.iter().filter(|f| ripe(f)).map(|f| f.0).max();
                    assert_eq!(Some(offered.get()), newest);
                    fetched.retain(|(ts, _)| *ts >= offered.get());
                }
                None => assert!(!fetched.iter().any(ripe)),
            }
        }
    }
}

/// The floor check of contract 1.1 F: a direct commit and a `DirectBatch`
/// member refused at or below the closed floor (`Fault::Conflict`) are
/// retried with a new timestamp through the executor's conflict retry path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs04_commits_refused_at_the_floor_retry_with_a_new_timestamp() {
    struct Stale(AtomicU64);
    impl DirectTimestampSource for Stale {
        fn allocate_direct(&self, count: u64) -> ConsensusFuture<'_, DirectTimestampRange> {
            let first = self.0.fetch_add(count, Ordering::SeqCst);
            Box::pin(async move { DirectTimestampRange::new(ts(first), ts(first + count - 1)) })
        }
    }
    let cluster = Cluster::new().await;
    let leader = cluster.leader().await;
    let close = |floor| {
        let cluster = &cluster;
        async move {
            let (_, reply) = cluster
                .until(ParticipantCommand::Closed(Closed {
                    authority: cluster.authority,
                    ts: floor,
                    unix_ms: 1,
                }))
                .await;
            assert!(
                matches!(reply, ParticipantReply::Search(SearchReply::Closed { floor: got }) if got == floor),
                "{reply:?}"
            );
        }
    };
    close(ts(50_000)).await;
    let stale = Arc::new(Stale(AtomicU64::new(50_000)));
    let schema = Arc::new(StaticSchema::default());
    let descriptor = TableDescriptor {
        id: cluster.table,
        name: "items".into(),
        schema: BTreeMap::from([
            ("id".to_string(), ColumnType::Int64),
            ("v".to_string(), ColumnType::Vector(2)),
        ]),
        key: "id".into(),
        format: TableFormat::Parquet,
        search: Default::default(),
    };
    schema.insert(DirectTable {
        descriptor,
        schema_epoch: 1,
        lifecycle_id: cluster.table,
        indexes: Vec::new(),
        search: Some(CatalogSearch {
            epoch: 1,
            high: 1,
            columns: vec![CatalogSearchColumn {
                id: 1,
                name: "v".try_into().unwrap(),
                kind: CatalogSearchKind::Vector(SearchColumn {
                    id: 1,
                    kind: VectorKind::Dense,
                    dim: 2,
                    source: None,
                }),
                state: ColumnLife::Ready,
            }],
        }),
    });
    let voter = &cluster.voters[leader];
    let executor = DirectExecutor::new(
        voter.shared.clone(),
        DirectConfig::default(),
        Arc::new(Gate),
        schema,
        DirectTimestampClient::new(None, stale.clone()),
    );
    let request = |operation, payload: serde_json::Value| {
        let request_id = nabedra_rt::ids::uuid_v4();
        let body = serde_json::to_vec(&serde_json::json!({
            "request_id": request_id,
            "operation": operation,
            "payload": payload
        }))
        .unwrap();
        DirectRequest {
            database: cluster.group.database.clone(),
            table_id: cluster.table,
            schema_epoch: 1,
            routing_epoch: 1,
            group: cluster.group.group_id,
            request_id,
            digest: Digest::from_bytes(Sha256::digest(&body).into()),
            body: voter.shared.copy_bytes(&body).unwrap(),
            deadline: Duration::from_secs(10),
        }
    };
    let row = |id| serde_json::json!({"id": id, "v": {"f32": "AACAPwAAAEA="}});
    let lone = request(
        "table.insert",
        serde_json::json!({"table_id": cluster.table, "row": row(1)}),
    );
    assert_eq!(
        executor.execute(&voter.handle, lone).await,
        DirectResponse::Done(DirectData::from_json("null").unwrap())
    );
    let retries = || {
        executor
            .stats()
            .retries
            .get("conflict")
            .copied()
            .unwrap_or(0)
    };
    let lone_retries = retries();
    assert_eq!(lone_retries, 1);

    // The two window seats gather the first attempts into one DirectBatch.
    // Both timestamps lie at or below the new floor, so both members retry.
    close(ts(50_100)).await;
    stale.0.store(50_099, Ordering::SeqCst);
    let batch = request(
        "table.upsert_many",
        serde_json::json!({"table_id": cluster.table, "rows": [row(2), row(3)]}),
    );
    assert_eq!(
        executor.execute(&voter.handle, batch).await,
        DirectResponse::Done(DirectData::from_json(r#"[{"done":null},{"done":null}]"#).unwrap())
    );
    assert_eq!(retries() - lone_retries, 2);
    assert!(
        executor.stats().batch_entries >= 1,
        "no member rode in a batch"
    );
    cluster.shutdown().await;
}

/// The barrier round trip on this test cluster (ReadIndex), through the
/// endpoint handler, measured on a shared machine: contended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement; run with --ignored --nocapture"]
async fn measure_barrier_round_trip_contended() {
    let cluster = Cluster::new().await;
    let leader = cluster.leader().await;
    for _ in 0..50 {
        cluster.barrier(leader).await;
    }
    let mut micros = Vec::new();
    for _ in 0..1_000 {
        let started = nabedra_rt::time::now();
        at(&cluster.barrier(leader).await);
        micros.push(nabedra_rt::time::elapsed(started).as_micros() as u64);
    }
    // The bare ReadIndex of the same leader, for comparison.
    let mut bare = Vec::new();
    for _ in 0..1_000 {
        let started = nabedra_rt::time::now();
        cluster.voters[leader]
            .consensus
            .ensure_linearizable()
            .await
            .unwrap();
        bare.push(nabedra_rt::time::elapsed(started).as_micros() as u64);
    }
    for (name, mut micros) in [("barrier RPC handler", micros), ("bare ReadIndex", bare)] {
        micros.sort_unstable();
        let pick = |q: f64| micros[((micros.len() as f64 * q) as usize).min(micros.len() - 1)];
        println!(
            "{name} (3 voters on one host, contended): n={} p50={}us p99={}us max={}us",
            micros.len(),
            pick(0.50),
            pick(0.99),
            micros[micros.len() - 1]
        );
    }
    cluster.shutdown().await;
}
