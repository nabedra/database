//! OLAP-041: 3 to 50 machines on one simulated network and bucket, without heartbeats.
//!
//! Real here: SWIM's core, [`Lead`] with its lease, its losses and its clean-up, the control root,
//! the catalog with its fence, the pins and the reads that follow them, and the commit protocol of a
//! table. A query reads one table or two at one moment, some results are read on in pages, and a save
//! writes what a long query of one or two tables gives. Every machine is a node of the simulated world with a clock of its own, so a freeze stops
//! it between any two steps, with a request to the bucket under way or not.
//!
//! Played by the harness: the network, the clients, the offer of work to a machine, and the rows of
//! a partition, which are the numbers of the inserts. A client sends a request again, with the same
//! identity, until it is answered or accepted. How accepted changes survive is in `desk`.
//!
//! A run: work while machines join, and are split, frozen and crashed, and lose their disks, one after
//! the other. Then the network
//! is whole, everything is answered and cleaned up, and nobody asks for anything for half an hour.
//! `NABEDRA_SEED=7 NABEDRA_CASES=1` runs one seed again.
#![allow(clippy::disallowed_methods)] // The test measures its own real time.
use super::{
    configuration::{Template, Timing},
    leading::{LOOK_ANYWAY, Lead, Others, Silence, Start},
    member::{Node, NodeState, Registration},
    membership::{
        ReadinessInput, RegistrationPlan, ready_candidate, registration_plan, unassigned_candidate,
    },
    olap::MaintenanceCursor,
    state::{Control, LeaseState},
    store::LoadedControl,
};
use crate::{
    api::response,
    engine::create_descriptor,
    node::{
        auth::verify_enrollment,
        http::{Result, unavailable},
        queue_runtime::{
            QueueCapture, capture_request, members, now_ms, pin_at_one_moment, plan_tables,
            release_pin, release_settled_capture,
        },
    },
    protocol::{ErrorCode, Key, KeyType, Operation, parse_request},
    storage::{
        CatalogFence, Clock, Decision, Download, EXTEND_BELOW_MS, HeldPin, HistoryBudget,
        IndexedShard, KeyRange, Namespace, ObjectHash, ObjectKey, ObjectStore, PartitionFile,
        PreparedTablePublication, PublicationOutcome, ReaderPin, Storage, StorageError,
        TableHeadState, TableSnapshot, WriteCondition,
        sim::{Applied, Fault, SimObjectStore},
    },
};
use nabedra_check::rng::SplitMix64;
use nabedra_rt::{
    ids,
    sim::{NodeClock, World, run},
    time,
};
use nabedra_swim::{Config, Input, Liveness, Message, Output, Swim};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

mod desk;
use desk::{DISK, Desk, Told, Whereabouts};

const NAMESPACE: &str = "sim/";
/// Of a hundred messages, how many are lost.
const LOSS: u64 = 20;
const DEAD_WITHIN: Duration = Duration::from_secs(10);
const AGREE_WITHIN: Duration = Duration::from_secs(30);
/// How far a clock is from the right time at most, in milliseconds.
const CLOCK_MS: u64 = 2_000;
const IDLE: Duration = Duration::from_secs(1_800);
const REQUESTS_AN_HOUR: u64 = 60;
/// How long the pages of a result are kept. The server keeps them for 30 minutes.
const PAGES_MS: u64 = 300_000;
const EVERYTHING: KeyRange = KeyRange {
    lower: None,
    upper: None,
};
/// Longer than any trouble lasts. A change that nobody has for this long is lost.
const LOST_AFTER: Duration = Duration::from_secs(1_200);
/// Longer than any query of the workload takes, with all its retries.
const EVERYTHING_ANSWERED: Duration = Duration::from_secs(2_400);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Build {
    Real,
    /// The negative control: whoever cleans up takes a suspicion as proof that a machine is gone,
    /// and lets go of what its queries have pinned.
    SuspicionIsProof,
    /// The other one: a change is called accepted with one copy fewer than it should have.
    OneCopyTooFew,
}

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}
fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}
fn id(machine: usize) -> Uuid {
    Uuid::from_u128(
        (machine as u128 + 1).wrapping_mul(0x5851_F42D_4C95_7F2D_1405_7B7E_F767_814F) >> 1,
    )
}
fn cluster_id() -> Uuid {
    Uuid::from_u128(1)
}
fn addr(machine: usize) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, machine as u8], 8000))
}
fn node(machine: usize) -> u64 {
    machine as u64 + 1
}
fn between(random: &mut SplitMix64, low: u64, high: u64) -> u64 {
    low + random.next_u64() % (high - low + 1)
}
fn budget() -> HistoryBudget {
    HistoryBudget::new(4096, 64 << 20, time::now() + secs(30)).unwrap()
}

type Requests = Arc<Mutex<BTreeMap<String, u64>>>;

/// The bucket as one machine reaches it: every request takes a while, before and after it is done.
#[derive(Clone)]
struct Bucket {
    store: SimObjectStore,
    /// How often it asked for what.
    requests: Requests,
    /// The harness itself looks at once and is not counted.
    slow: bool,
    /// What its answers say about the clock of the machine.
    clock: Arc<Clock>,
    /// The right time at one moment.
    time: (tokio::time::Instant, std::time::SystemTime),
    /// The hours that were left out since.
    left_out: Arc<AtomicU64>,
}
impl Bucket {
    /// The date of an answer, in whole seconds.
    fn date(&self) -> std::time::SystemTime {
        let left_out = secs(3_600 * self.left_out.load(Ordering::Relaxed));
        let now = self.time.1 + time::elapsed(self.time.0) + left_out;
        let since = now.duration_since(std::time::UNIX_EPOCH).unwrap();
        std::time::UNIX_EPOCH + secs(since.as_secs())
    }
    async fn way(&self) {
        if self.slow {
            time::sleep(ms(2 + ids::random_u64() % 25)).await;
        }
    }
    fn count(&self, what: &str) {
        let mut requests = self.requests.lock().unwrap();
        *requests.entry(what.to_owned()).or_default() += 1;
    }
    async fn ask<T>(&self, what: &str, request: impl Future<Output = T>) -> T {
        self.count(what);
        let sent = Clock::sent();
        self.way().await;
        let answer = request.await;
        let date = self.date();
        self.way().await;
        if self.slow {
            self.clock.compare(sent, date);
        }
        answer
    }
}
impl ObjectStore for Bucket {
    fn clock(&self) -> Option<&Clock> {
        Some(&self.clock)
    }
    async fn get(&self, key: &str) -> std::result::Result<Download, StorageError> {
        self.ask(key, self.store.get(key)).await
    }
    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> std::result::Result<String, StorageError> {
        self.ask(key, self.store.put(key, bytes, condition)).await
    }
    async fn list_keys(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> std::result::Result<crate::storage::KeyPage, StorageError> {
        self.ask(prefix, self.store.list_keys(prefix, after, limit))
            .await
    }
    async fn list_versions(
        &self,
        prefix: &str,
        cursor: Option<&crate::storage::VersionCursor>,
        limit: usize,
    ) -> std::result::Result<crate::storage::VersionPage, StorageError> {
        self.ask(prefix, self.store.list_versions(prefix, cursor, limit))
            .await
    }
    async fn delete_version(
        &self,
        key: &str,
        version: &str,
    ) -> std::result::Result<(), StorageError> {
        self.ask(key, self.store.delete_version(key, version)).await
    }
}

struct Net {
    random: SplitMix64,
    loss: u64,
    /// The side of the split that each machine is on, and after them the clients.
    side: Vec<u64>,
}
impl Net {
    /// How long one packet takes, if it arrives.
    fn packet(&mut self, from: usize, to: usize) -> Option<Duration> {
        let lost = between(&mut self.random, 1, 100) <= self.loss;
        let takes = ms(between(&mut self.random, 1, 30));
        (!lost && self.side[from] == self.side[to]).then_some(takes)
    }
}

/// What really happened, which no machine can see.
#[derive(Default)]
struct Truth {
    /// The rows of every version that was ever planned, by the root of its index.
    versions: BTreeMap<[u8; 32], BTreeSet<u64>>,
    acknowledged: BTreeMap<Uuid, BTreeSet<u64>>,
    /// When each insert was first sent, and when it was acknowledged.
    sent_at: BTreeMap<u64, tokio::time::Instant>,
    done_at: BTreeMap<u64, tokio::time::Instant>,
    /// Inserts that the database said will never happen.
    refused: BTreeSet<u64>,
    dropping: BTreeSet<Uuid>,
    dropped: BTreeSet<Uuid>,
    /// The machines that read what a query pinned, until the query lets go of it itself.
    pins: BTreeMap<Uuid, (Uuid, BTreeSet<usize>)>,
    problems: Vec<String>,
    crashed_at: BTreeMap<usize, tokio::time::Instant>,
    thawed_at: BTreeMap<usize, tokio::time::Instant>,
    reads: usize,
    writes: Vec<Duration>,
    /// How long the saves took that were made, and those that began again because a pin ended.
    saves: Vec<Duration>,
    saves_again: u64,
    /// Results whose pages were read to the end after the query was over.
    pages: u64,
    pins_ended: u64,
    missing: u64,
    dead_ms: u64,
    agree_ms: u64,
    work: BTreeMap<Uuid, Whereabouts>,
    /// Changes that the next coordinator found on a disk, and those that nobody had any more.
    revived: u64,
    lost: u64,
    disks_lost: u64,
    /// How long it took until everything had three copies again, when the coordinator stayed and when
    /// it was one of those that were lost.
    copies_ms: u64,
    copies_by_next_ms: u64,
}

struct Cluster {
    world: Arc<World>,
    began: tokio::time::Instant,
    time: (tokio::time::Instant, std::time::SystemTime),
    left_out: Arc<AtomicU64>,
    build: Build,
    count: usize,
    store: SimObjectStore,
    net: Mutex<Net>,
    running: Mutex<BTreeMap<usize, Arc<Machine>>>,
    truth: Mutex<Truth>,
    tables: Mutex<Vec<(String, Uuid)>>,
    next: AtomicU64,
}

impl Cluster {
    fn problem(&self, what: String) {
        let at = time::elapsed(self.began).as_secs_f64();
        self.truth
            .lock()
            .unwrap()
            .problems
            .push(format!("{what} (at {at:.1} s)"));
    }
    fn machine(&self, n: usize) -> Option<Arc<Machine>> {
        self.running.lock().unwrap().get(&n).cloned()
    }
    fn direct(&self) -> Storage<Bucket> {
        let bucket = Bucket {
            store: self.store.clone(),
            requests: Arc::default(),
            slow: false,
            clock: Arc::new(Clock::quiet()),
            time: self.time,
            left_out: self.left_out.clone(),
        };
        Storage::new(bucket, Namespace::new(NAMESPACE).unwrap())
    }

    /// One message over a connection, which sends it again until it arrives.
    async fn message(&self, from: usize, to: usize) {
        let mut again = ms(200);
        loop {
            let packet = self.net.lock().unwrap().packet(from, to);
            if let Some(takes) = packet {
                return time::sleep(takes).await;
            }
            time::sleep(again).await;
            again = (again * 2).min(secs(3));
        }
    }
    /// Asks a machine to do something. It goes on with it when the caller gives up.
    async fn call<T, F>(
        self: &Arc<Self>,
        from: usize,
        to: usize,
        limit: Duration,
        work: impl FnOnce(Arc<Machine>) -> F + Send,
    ) -> Option<T>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        time::timeout(limit, async {
            self.message(from, to).await;
            let work = work(self.machine(to)?);
            let cluster = self.clone();
            self.world
                .spawn_node(node(to), async move {
                    let answer = work.await;
                    cluster.message(to, from).await;
                    answer
                })
                .await
                .ok()
        })
        .await
        .ok()
        .flatten()
    }

    fn boot(self: &Arc<Self>, n: usize) {
        let machine = Machine::start(self, n);
        self.running.lock().unwrap().insert(n, machine);
        self.truth.lock().unwrap().crashed_at.remove(&n);
    }
    fn crash(&self, n: usize) {
        self.world.crash(node(n));
        self.running.lock().unwrap().remove(&n);
        let mut truth = self.truth.lock().unwrap();
        truth.crashed_at.insert(n, time::now());
    }
    fn thaw(&self, n: usize) {
        self.world.thaw(node(n));
        let mut truth = self.truth.lock().unwrap();
        truth.thawed_at.insert(n, time::now());
    }
    fn split(&self, sides: u64) {
        let mut net = self.net.lock().unwrap();
        for at in 0..net.side.len() {
            net.side[at] = between(&mut net.random, 0, sides - 1);
        }
    }

    /// A machine that was never there before starts.
    fn join(self: &Arc<Self>) {
        if let Some(n) = (0..self.count).find(|n| self.machine(*n).is_none()) {
            self.boot(n);
        }
    }

    /// Why somebody still leads.
    fn reasons(&self) -> Vec<String> {
        let running = self.running.lock().unwrap();
        let lead = running.iter().filter(|(_, m)| m.lead.has_reason());
        lead.map(|(n, m)| format!("{n}: {}", m.lead.reasons()))
            .collect()
    }
    /// Every running machine offers work to every running one and to no other.
    fn agree(&self) -> bool {
        let running = self.running.lock().unwrap();
        running.values().all(|machine| {
            let swim = machine.view.swim.lock().unwrap();
            (0..self.count).all(|other| {
                let offered = matches!(
                    swim.liveness(id(other)),
                    Some(Liveness::Alive | Liveness::Suspect)
                );
                offered == running.contains_key(&other)
            })
        })
    }
    async fn agrees(&self, after: &str) {
        let began = time::now();
        while !self.agree() {
            if time::elapsed(began) > AGREE_WITHIN {
                return self.problem(format!("(5) the machines do not agree 30 s after {after}"));
            }
            time::sleep(ms(100)).await;
        }
        let mut truth = self.truth.lock().unwrap();
        truth.agree_ms = truth.agree_ms.max(time::elapsed(began).as_millis() as u64);
    }

    /// `from` offers work to `to`.
    fn offers(&self, from: usize, to: usize) {
        let now = time::now();
        let mut truth = self.truth.lock().unwrap();
        // A machine that was frozen has 10 s from there on.
        let since = truth
            .crashed_at
            .get(&to)
            .copied()
            .map(|at| at.max(truth.thawed_at.get(&from).copied().unwrap_or(at)));
        let Some(dead) = since.map(|since| now.saturating_duration_since(since)) else {
            return;
        };
        truth.dead_ms = truth.dead_ms.max(dead.as_millis() as u64);
        if dead > DEAD_WITHIN {
            drop(truth);
            self.problem(format!("(4) a dead machine got new work after {dead:?}"));
        }
    }
}

/// What SWIM tells one machine.
struct View {
    n: usize,
    cluster: Arc<Cluster>,
    swim: Mutex<Swim>,
    news: watch::Sender<u64>,
    silence: Silence,
    doubtful: Mutex<BTreeSet<Uuid>>,
}
impl View {
    fn liveness(&self, node: Uuid) -> Option<Liveness> {
        self.swim.lock().unwrap().liveness(node)
    }
    /// Whether it gets offered work, as `Directory::answers` says it. To write a machine down as lost
    /// takes more, see `Silence`.
    fn gets_work(&self, machine: usize) -> bool {
        matches!(
            self.liveness(id(machine)),
            Some(Liveness::Alive | Liveness::Suspect)
        )
    }
    fn hears_half(&self) -> bool {
        let swim = self.swim.lock().unwrap();
        let hears = (0..self.cluster.count)
            .filter(|n| {
                matches!(
                    swim.liveness(id(*n)),
                    Some(Liveness::Alive | Liveness::Suspect)
                )
            })
            .count();
        2 * hears >= self.cluster.count
    }

    /// The socket and the timer of SWIM.
    async fn gossip(self: Arc<Self>, mut inbox: mpsc::Receiver<Message>) {
        let start = time::now();
        let now = || time::elapsed(start).as_millis() as u64;
        self.step(
            now(),
            Input::Members {
                revision: 1,
                members: (0..self.cluster.count).map(|n| (id(n), addr(n))).collect(),
            },
        );
        loop {
            let due = start + ms(self.swim.lock().unwrap().due());
            tokio::select! {
                biased;
                message = inbox.recv() => match message {
                    Some(message) => self.step(now(), Input::Receive(message)),
                    None => return,
                },
                () = time::sleep_until(due) => self.step(now(), Input::Tick),
            }
        }
    }
    fn step(&self, now: u64, input: Input) {
        let out = {
            let mut swim = self.swim.lock().unwrap();
            let before = swim.me();
            let out = swim.step(now, input);
            if swim.me() != before {
                self.news.send_modify(|count| *count += 1);
            }
            out
        };
        for output in out {
            match output {
                Output::Send { to, message } => {
                    let SocketAddr::V4(to) = to else { continue };
                    let to = usize::from(to.ip().octets()[3]);
                    let packet = self.cluster.net.lock().unwrap().packet(self.n, to);
                    if let Some(takes) = packet {
                        let cluster = self.cluster.clone();
                        // On its way it belongs to nobody, so no freeze and no crash stops it.
                        tokio::spawn(async move {
                            tokio::time::sleep(takes).await;
                            if let Some(machine) = cluster.machine(to) {
                                let _ = machine.inbox.try_send(message);
                            }
                        });
                    }
                }
                Output::Changed(_) => self.news.send_modify(|count| *count += 1),
                Output::Refresh => {}
            }
        }
    }
}
impl Others for Arc<View> {
    fn looks_dead(&self, node: Uuid) -> bool {
        self.doubtful.lock().unwrap().contains(&node)
            || self
                .silence
                .doubts(node, self.liveness(node), || self.hears_half())
    }
    async fn answers(&self, _root: &Control, node: &Node) -> bool {
        let Some(to) = (0..self.cluster.count).find(|n| id(*n) == node.node_id) else {
            return false;
        };
        let asked = node.incarnation;
        let answers = self
            .cluster
            .call(self.n, to, secs(2), move |machine| async move {
                *machine.incarnation.lock().unwrap() == asked
            })
            .await
            == Some(true);
        if answers {
            self.doubtful.lock().unwrap().remove(&node.node_id);
        }
        answers
    }
}

/// The answer to a client.
#[derive(Debug, Clone)]
enum Answer {
    /// The version and the rows of each table that it read.
    Rows(Vec<Seen>),
    Done {
        table: Uuid,
        status: u16,
    },
    /// The change was not made and never will be, or the table is not there.
    Refused,
    /// Three machines have the change on their disks. The client asks how it ended.
    Accepted,
    /// Nobody has the change, and the bucket does not know how it ended.
    Unknown,
    /// The query could not extend its pin.
    PinEnded,
}

/// A version of a table, by the root of its index, and its rows in order.
type Seen = ([u8; 32], Vec<u64>);

/// One process: its API, its worker and SWIM.
struct Machine {
    n: usize,
    cluster: Arc<Cluster>,
    storage: Arc<Storage<Bucket>>,
    requests: Requests,
    lead: Lead<Bucket, Arc<View>>,
    view: Arc<View>,
    inbox: mpsc::Sender<Message>,
    /// The worker as it enrolled last.
    incarnation: Mutex<Option<Uuid>>,
    /// How many queries it coordinates.
    queries: AtomicU64,
    /// Once its disk is open.
    copies: std::sync::OnceLock<Arc<crate::request_queue::copies::Copies>>,
    desk: Mutex<Desk>,
}

impl Machine {
    fn start(cluster: &Arc<Cluster>, n: usize) -> Arc<Self> {
        let requests = Requests::default();
        let bucket = Bucket {
            store: cluster.store.clone(),
            requests: requests.clone(),
            slow: true,
            clock: Arc::new(Clock::quiet()),
            time: cluster.time,
            left_out: cluster.left_out.clone(),
        };
        let storage = Arc::new(Storage::new(bucket, Namespace::new(NAMESPACE).unwrap()));
        let view = Arc::new(View {
            n,
            cluster: cluster.clone(),
            swim: Mutex::new(Swim::new(Config::default(), id(n), ids::random_u64())),
            news: watch::Sender::new(0),
            silence: Silence::default(),
            doubtful: Mutex::default(),
        });
        let lead = Lead::new(
            storage.clone(),
            None,
            view.clone(),
            ids::uuid_v4(),
            Some(id(n)),
            Start::default(),
        );
        // What a process that stopped left behind.
        lead.owes_clean_up();
        let (inbox, messages) = mpsc::channel(256);
        let machine = Arc::new(Self {
            n,
            cluster: cluster.clone(),
            storage,
            requests,
            lead,
            view,
            inbox,
            incarnation: Mutex::default(),
            queries: AtomicU64::new(0),
            copies: std::sync::OnceLock::new(),
            desk: Mutex::default(),
        });
        let world = &cluster.world;
        world.spawn_node(node(n), machine.view.clone().gossip(messages));
        let this = machine.clone();
        world.spawn_node(node(n), async move {
            let renewal = ms(Timing::default().renew_ms);
            loop {
                this.lead.tend(renewal).await;
            }
        });
        for (lane, cursor) in MaintenanceCursor::lanes().into_iter().enumerate() {
            world.spawn_node(node(n), machine.clone().clean(lane, cursor));
        }
        world.spawn_node(node(n), machine.clone().repair());
        world.spawn_node(node(n), machine.clone().observe());
        world.spawn_node(node(n), machine.clone().hear());
        world.spawn_node(node(n), machine.clone().work());
        world.spawn_node(node(n), machine.clone().tend());
        machine
    }

    async fn clean(self: Arc<Self>, lane: usize, mut cursor: MaintenanceCursor) {
        loop {
            time::sleep(secs(2)).await;
            if self.cluster.build == Build::SuspicionIsProof && self.lead.leads() {
                self.let_go_of_suspects().await;
            }
            self.lead.clean_page(lane, &mut cursor).await;
        }
    }
    async fn let_go_of_suspects(&self) {
        let pins: Vec<_> = self
            .cluster
            .truth
            .lock()
            .unwrap()
            .pins
            .iter()
            .filter(|(_, (_, readers))| {
                readers.iter().any(|reader| {
                    matches!(
                        self.view.liveness(id(*reader)),
                        Some(Liveness::Suspect | Liveness::Dead)
                    )
                })
            })
            .map(|(pin, (table, _))| (*table, *pin))
            .collect();
        for (table, pin) in pins {
            let _ = self.storage.release_reader_pin(table, pin).await;
        }
    }

    /// Brings root and catalog together again, and lets in who waits.
    async fn repair(self: Arc<Self>) {
        loop {
            time::sleep(ms(500)).await;
            if !self.lead.in_order.load(Ordering::Acquire) {
                let _work = self.lead.work.read().await;
                if let Ok(owner) = self.lead.owner()
                    && let Ok(loaded) = self.lead.ensure_catalog_fence(owner).await
                    && loaded.root().scheduler.coordinator_node.is_none()
                {
                    let _ = self.fill(loaded).await;
                }
            }
            let waits = self
                .lead
                .seen()
                .is_some_and(|root| root.nodes.iter().any(|n| n.state == NodeState::Starting));
            if waits {
                let _work = self.lead.work.read().await;
                if self.lead.leads() {
                    let _ = self.let_in().await;
                }
            }
        }
    }
    async fn input(&self, loaded: &LoadedControl, member: Node) -> Option<ReadinessInput> {
        if !self.view.answers(loaded.root(), &member).await {
            return None;
        }
        let challenge = ids::uuid_v4();
        Some(ReadinessInput {
            cluster_id: cluster_id(),
            member,
            observation: super::controller::OwnershipObservation::new(loaded.root()).ok()?,
            challenge,
            verified_challenge: challenge,
            initialized: true,
        })
    }
    async fn inputs(&self, loaded: &LoadedControl, state: NodeState) -> Vec<ReadinessInput> {
        let waiting = loaded.root().nodes.iter().filter(|n| n.state == state);
        let asked = waiting.map(|n| self.input(loaded, n.clone()));
        let answers = futures_util::future::join_all(asked).await;
        answers.into_iter().flatten().collect()
    }
    /// Without a coordinator, the first member that answers becomes it.
    async fn fill(&self, loaded: LoadedControl) -> Result<()> {
        let state = if members(loaded.root()).is_empty() {
            NodeState::Starting
        } else {
            NodeState::Ready
        };
        let inputs = self.inputs(&loaded, state).await;
        let input = inputs.into_iter().next().ok_or_else(unavailable)?;
        let _serial = self.lead.changes.lock().await;
        let now = self.lead.load().await?;
        let catalog = self.storage.load_table_namespace().await;
        let fence = catalog.map_err(|_| unavailable())?.fence();
        if now != loaded || fence.scheduler_term != now.root().scheduler.scheduler_term {
            return Err(unavailable());
        }
        let owner = self.lead.owner()?;
        let run = fence.run_id;
        let candidate = unassigned_candidate(now.root(), owner, &input, fence, run, ids::uuid_v4())
            .map_err(|_| unavailable())?;
        self.lead.publish(now, candidate).await.map(|_| ())
    }
    async fn let_in(&self) -> Result<()> {
        let loaded = self.lead.load().await?;
        if loaded.root().scheduler.coordinator_node.is_none() {
            return self.fill(loaded).await;
        }
        let inputs = self.inputs(&loaded, NodeState::Starting).await;
        if inputs.is_empty() {
            return Ok(());
        }
        let _serial = self.lead.changes.lock().await;
        if self.lead.load().await? != loaded {
            return Err(unavailable());
        }
        let candidate = ready_candidate(loaded.root(), self.lead.owner()?, &inputs, ids::uuid_v4())
            .map_err(|_| unavailable())?;
        self.lead.publish(loaded, candidate).await.map(|_| ())
    }
    async fn observe(self: Arc<Self>) {
        loop {
            if self.lead.leads() {
                let _work = self.lead.work.read().await;
                let _ = self.lead.observe_losses().await;
            }
            time::sleep(ms(250)).await;
        }
    }
    async fn hear(self: Arc<Self>) {
        loop {
            let _ = self.view.news.subscribe().changed().await;
            time::sleep(ms(500)).await;
            let _ = self.lead.load().await;
        }
    }

    /// The worker: enrolls, and again when the cluster no longer counts on it.
    async fn work(self: Arc<Self>) {
        while self.copies.get().is_none() {
            time::sleep(ms(10)).await;
        }
        'worker: loop {
            let me = ids::uuid_v4();
            *self.incarnation.lock().unwrap() = Some(me);
            let mut news = self.view.news.subscribe();
            // A worker that gets no place in 30 s begins again as another one. An answer may have been
            // lost, and what was written down as lost never comes back as it was.
            let end = time::now() + secs(30);
            while !self.finds_a_place(me).await {
                if time::now() > end {
                    continue 'worker;
                }
                time::sleep(ms(100)).await;
            }
            'counted_on: loop {
                let looks = tokio::select! {
                    _ = news.changed() => 3,
                    () = frozen() => 3,
                    () = time::sleep(LOOK_ANYWAY) => 1,
                };
                for _ in 0..looks {
                    time::sleep(secs(1)).await;
                    if let Ok(root) = self.lead.load().await
                        && !root.root().nodes.iter().any(|n| {
                            n.incarnation == Some(me)
                                && matches!(n.state, NodeState::Starting | NodeState::Ready)
                        })
                    {
                        break 'counted_on;
                    }
                }
            }
        }
    }
    /// Asks one API after another, because only the one that leads lets a worker in.
    async fn finds_a_place(&self, me: Uuid) -> bool {
        let who = self.n;
        // First its own, then the others from any of them on.
        let first = ids::random_u64() as usize % self.cluster.count;
        let others = (0..self.cluster.count).map(|n| (first + n) % self.cluster.count);
        for to in [who].into_iter().chain(others) {
            if to != who && !self.view.gets_work(to) {
                continue;
            }
            let asked = self
                .cluster
                .call(who, to, secs(10), move |machine| async move {
                    machine.enroll(who, me).await
                });
            if let Some(Ok(())) = asked.await {
                return true;
            }
        }
        false
    }
    async fn enroll(&self, who: usize, me: Uuid) -> Result<()> {
        let _work = self.lead.work.read().await;
        self.lead.ownership().await?;
        let _serial = self.lead.changes.lock().await;
        let loaded = self.lead.load().await?;
        let owner = self.lead.owner()?;
        let proof = verify_enrollment(&enrollment(who, me)).expect("a good enrollment");
        match registration_plan(loaded.root(), owner, &proof, ids::uuid_v4()) {
            Ok(RegistrationPlan::Existing(_)) => Ok(()),
            Ok(RegistrationPlan::Change(candidate)) => {
                self.lead.publish(loaded, candidate).await.map(|_| ())
            }
            Err(_) => {
                // The place is taken by the process before this one, which may be over.
                self.view.doubtful.lock().unwrap().insert(id(who));
                Err(unavailable())
            }
        }
    }

    /// A client's request: this machine answers a read by itself, and for a change it finds the
    /// coordinator. That one accepts the change, and says how it ended when it is asked again.
    async fn route(
        self: Arc<Self>,
        body: Arc<Vec<u8>>,
        pace: Duration,
        accepted: bool,
    ) -> Option<Answer> {
        let request = parse_request(&body).unwrap();
        let (mutation, request) = (request.operation.is_mutation(), request.request_id);
        let end = time::now() + secs(25);
        while time::now() < end {
            if !mutation && self.is_ready().await {
                match self.clone().execute(body.clone(), pace).await {
                    Ok(answer) => {
                        self.lead.owes_clean_up();
                        return Some(answer);
                    }
                    // Its clock is wrong. The client asks another machine.
                    Err(error) if crate::storage::is_final(&error) => return None,
                    Err(_) => time::sleep(ms(250)).await,
                }
                continue;
            }
            let coordinator = match self.lead.load().await {
                Ok(root) => root.root().scheduler.coordinator_node,
                Err(_) => None,
            };
            if let Some(to) = (0..self.cluster.count).find(|n| Some(id(*n)) == coordinator)
                && (to == self.n || self.view.gets_work(to))
            {
                self.cluster.offers(self.n, to);
                if !mutation {
                    time::sleep(ms(250)).await;
                    continue;
                }
                let work = body.clone();
                let told = self
                    .until_dead(to, secs(60), move |machine| async move {
                        match accepted {
                            true => machine.look_up(request).await,
                            false => machine.submit(work, pace).await,
                        }
                    })
                    .await;
                match told {
                    Some(Ok(Told::Ended(answer))) => {
                        self.lead.owes_clean_up();
                        return Some(answer);
                    }
                    Some(Ok(Told::Runs)) if !accepted => return Some(Answer::Accepted),
                    Some(Ok(Told::Unknown)) => return Some(Answer::Unknown),
                    _ => {}
                }
            }
            time::sleep(ms(250)).await;
        }
        None
    }
    async fn is_ready(&self) -> bool {
        let root = self.lead.load().await;
        root.is_ok_and(|root| self.is_ready_in(root.root()))
    }
    fn is_ready_in(&self, root: &Control) -> bool {
        root.nodes.iter().any(|n| {
            n.node_id == id(self.n)
                && n.incarnation == *self.incarnation.lock().unwrap()
                && n.state == NodeState::Ready
        })
    }
    /// Work on another machine, for as long as that one does not look dead from here.
    async fn until_dead<T, F>(
        &self,
        to: usize,
        limit: Duration,
        work: impl FnOnce(Arc<Machine>) -> F + Send,
    ) -> Option<T>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let dead = async {
            while to == self.n || self.view.gets_work(to) {
                time::sleep(ms(250)).await;
            }
        };
        tokio::select! {
            answer = self.cluster.call(self.n, to, limit, work) => answer,
            () = dead => None,
        }
    }

    /// The root and the fence, if this machine may do such a request now.
    async fn authority(&self, mutation: bool) -> Result<(LoadedControl, CatalogFence)> {
        let root = self.lead.load().await?;
        let catalog = self.storage.load_table_namespace().await;
        let catalog = catalog.map_err(|_| unavailable())?;
        let fence = catalog.fence();
        if !self.is_ready_in(root.root())
            || mutation && !self.coordinates(root.root())
            || catalog.is_frozen()
            || fence.scheduler_term != root.root().scheduler.scheduler_term
        {
            return Err(unavailable());
        }
        Ok((root, fence))
    }
    /// Any machine runs a read.
    async fn execute(self: Arc<Self>, body: Arc<Vec<u8>>, pace: Duration) -> Result<Answer> {
        let (root, fence) = self.authority(false).await?;
        let root = root.root();
        let capture = match capture_request(&self.storage, fence, &body).await {
            Ok(capture) => capture,
            Err(error) if matches!(error.code, ErrorCode::NotFound | ErrorCode::Interrupted) => {
                return Ok(Answer::Refused);
            }
            Err(error) => return Err(error),
        };
        match capture {
            QueueCapture::Reader { tables } => {
                let held: Vec<_> = tables.iter().map(|table| table.held()).collect();
                let pins: Vec<_> = held.iter().map(Kept::new).collect();
                self.reads(&held);
                let query = async {
                    let rows = self.query(root, fence, &pins, pace).await?;
                    Ok(match rows {
                        Some(rows) => {
                            if ids::random_u64() % 4 == 0 {
                                self.clone().turn_pages(root, fence, &held, pace).await;
                            }
                            Answer::Rows(rows)
                        }
                        None => Answer::PinEnded,
                    })
                };
                let answer = tokio::select! {
                    answer = query => answer,
                    () = self.keep(&pins) => unreachable!(),
                };
                self.read(&held);
                let capture = Some(QueueCapture::Reader { tables });
                release_settled_capture(&self.storage, capture, fence).await;
                answer
            }
            _ => Err(unavailable()),
        }
    }
    /// From now on until `read` nobody else may let go of these pins.
    fn reads(&self, held: &[HeldPin]) {
        self.queries.fetch_add(1, Ordering::Relaxed);
        let mut truth = self.cluster.truth.lock().unwrap();
        for held in held {
            truth.pins.insert(held.pin, (held.table, BTreeSet::new()));
        }
    }
    fn read(&self, held: &[HeldPin]) {
        let mut truth = self.cluster.truth.lock().unwrap();
        for held in held {
            truth.pins.remove(&held.pin);
        }
        self.queries.fetch_sub(1, Ordering::Relaxed);
    }
    /// As a machine does it for every read it answers.
    async fn keep(&self, pins: &[Kept]) {
        loop {
            time::sleep(secs(5)).await;
            for Kept { table, pin, end } in pins {
                if end.load(Ordering::Relaxed) < now_ms() + EXTEND_BELOW_MS
                    && let Ok(next) = self.storage.extend_reader_pin(*table, *pin).await
                {
                    end.store(next, Ordering::Relaxed);
                }
            }
        }
    }
    /// The rows of all the tables, or nothing if one of the pins ended.
    async fn query(
        &self,
        root: &Control,
        fence: CatalogFence,
        pins: &[Kept],
        pace: Duration,
    ) -> Result<Option<Vec<Seen>>> {
        let tables = pins.iter().map(|pin| self.table(root, fence, pin, pace));
        let tables = futures_util::future::try_join_all(tables).await?;
        Ok(tables.into_iter().collect())
    }
    async fn table(
        &self,
        root: &Control,
        fence: CatalogFence,
        &Kept {
            table,
            pin,
            ref end,
        }: &Kept,
        pace: Duration,
    ) -> Result<Option<Seen>> {
        let parts = 1 + ids::random_u64() as usize % 3;
        let rows = futures_util::future::try_join_all((0..parts).map(|part| async move {
            loop {
                let alive: Vec<_> = (0..self.cluster.count)
                    .filter(|n| {
                        let ready = root.nodes.iter().any(|node| {
                            node.node_id == id(*n)
                                && node.state == NodeState::Ready
                                && node.registration == Registration::Verified
                        });
                        ready && (*n == self.n || self.view.gets_work(*n))
                    })
                    .collect();
                if alive.is_empty() {
                    return Err(unavailable());
                }
                let to = alive[ids::random_u64() as usize % alive.len()];
                self.cluster.offers(self.n, to);
                let read = self
                    .until_dead(to, EVERYTHING_ANSWERED, move |machine| async move {
                        machine.scan(table, pin, fence, (part, parts), pace).await
                    })
                    .await;
                match read {
                    Some(Ok(None)) => {
                        // Clean-up let go of the pin. Before its end nobody may.
                        if now_ms() < end.load(Ordering::Relaxed) {
                            let mut truth = self.cluster.truth.lock().unwrap();
                            truth.missing += 1;
                            drop(truth);
                            self.cluster
                                .problem("(3) a running query lost its pin before the end".into());
                        }
                        return Ok(None);
                    }
                    Some(Ok(rows)) => return Ok(rows),
                    Some(Err(StorageError::PinEnded)) => return Ok(None),
                    // The part goes to another machine, and this one may still be reading.
                    _ => time::sleep(ms(250)).await,
                }
            }
        }))
        .await?;
        let Some(rows) = rows.into_iter().collect::<Option<Vec<_>>>() else {
            return Ok(None);
        };
        let pinned = self.storage.load_reader_pin(table, pin).await;
        let root = pinned.map_err(|_| unavailable())?.snapshot().index.root;
        let mut rows: Vec<u64> = rows.into_iter().flatten().collect();
        rows.sort_unstable();
        Ok(Some((*root.as_bytes(), rows)))
    }

    /// The client reads the result on in pages. As `continue_result` does it, with pins that keep the
    /// same files until a fixed end: on the coordinator the reader that the query began goes on, and
    /// another machine has the coordinator read.
    async fn turn_pages(
        self: Arc<Self>,
        root: &Control,
        fence: CatalogFence,
        held: &[HeldPin],
        pace: Duration,
    ) {
        let load = held
            .iter()
            .map(|held| self.storage.load_reader_pin(held.table, held.pin));
        let Ok(pins) = futures_util::future::try_join_all(load).await else {
            return;
        };
        let reads = self.storage.following(&pins);
        let end = now_ms() + PAGES_MS;
        let mut kept = Vec::new();
        for pin in &pins {
            match self.storage.pin_stream_of(pin, fence, end).await {
                Ok(pin) => kept.push(pin),
                // Those before it stay until they end.
                Err(_) => return,
            }
        }
        let coordinator = root.scheduler.coordinator_node;
        if coordinator == Some(id(self.n)) {
            reads.follow(&kept);
            self.give_pages(reads, kept, pace);
        } else if let Some(to) = (0..self.cluster.count).find(|n| Some(id(*n)) == coordinator) {
            let give = move |machine: Arc<Machine>| async move {
                let reads = machine.storage.following(&kept);
                machine.give_pages(reads, kept, pace);
            };
            // Without an answer the pins stay until they end.
            self.cluster.call(self.n, to, secs(5), give).await;
        }
    }
    fn give_pages(self: Arc<Self>, reads: Storage<Bucket>, kept: Vec<ReaderPin>, pace: Duration) {
        let held: Vec<_> = kept.iter().filter_map(ReaderPin::held).collect();
        self.reads(&held);
        let world = self.cluster.world.clone();
        world.spawn_node(node(self.n), async move {
            for pin in &kept {
                let table = pin.snapshot().descriptor.id;
                let read = self.rows(&reads, pin, (0, 1), pace.max(secs(2))).await;
                match read {
                    Ok(rows) => {
                        let mut truth = self.cluster.truth.lock().unwrap();
                        truth.pages += 1;
                        let root = pin.snapshot().index.root;
                        let version = truth.versions.get(root.as_bytes());
                        let right = version.is_some_and(|version| version.iter().eq(&rows));
                        drop(truth);
                        if !right {
                            self.cluster
                                .problem("(1) the pages of a result equal no version".into());
                        }
                    }
                    Err(error) => self.missed(&reads, pin.pin_id(), error),
                }
                release_pin(&self.storage, table, pin.pin_id()).await;
            }
            self.read(&held);
        });
    }
    /// A read failed. Before its pin has ended no file may be gone.
    fn missed(&self, reads: &Storage<Bucket>, pin: Uuid, error: StorageError) {
        let gone = matches!(error, StorageError::NotFound | StorageError::InvalidCatalog);
        let mut truth = self.cluster.truth.lock().unwrap();
        if gone && !reads.pin_ended() && truth.pins.contains_key(&pin) {
            truth.missing += 1;
            drop(truth);
            self.cluster
                .problem(format!("(3) a query found a file missing: {error}"));
        }
    }
    /// One part of a query, on whichever machine got it. Nothing if the pin is not there any more.
    async fn scan(
        self: Arc<Self>,
        table: Uuid,
        pin_id: Uuid,
        fence: CatalogFence,
        (part, parts): (usize, usize),
        pace: Duration,
    ) -> std::result::Result<Option<Vec<u64>>, StorageError> {
        let read = async {
            let pin = match self.storage.load_reader_pin(table, pin_id).await {
                Err(StorageError::NotFound) => return Ok(None),
                pin => pin?,
            };
            if pin.fence().run_id != fence.run_id
                || pin.fence().scheduler_term > fence.scheduler_term
            {
                return Err(StorageError::Conflict);
            }
            if let Some((_, readers)) = self.cluster.truth.lock().unwrap().pins.get_mut(&pin_id) {
                readers.insert(self.n);
            }
            let reads = self.storage.following(std::slice::from_ref(&pin));
            let rows = self.rows(&reads, &pin, (part, parts), pace).await;
            if let Err(error) = rows {
                self.missed(&reads, pin_id, error);
            }
            rows.map(Some)
        };
        read.await
    }
    /// The rows of every partition that belongs to this part.
    async fn rows(
        &self,
        reads: &Storage<Bucket>,
        pin: &ReaderPin,
        (part, parts): (usize, usize),
        pace: Duration,
    ) -> std::result::Result<Vec<u64>, StorageError> {
        let table = pin.snapshot().descriptor.id;
        let head = &pin.snapshot().index;
        let index = reads.open_range_index(table, head, KeyType::Int64).await?;
        let mut shards = index.cursor(&EVERYTHING)?;
        let mut rows = Vec::new();
        let mut at = 0;
        while let Some(found) = shards.next().await? {
            if at % parts == part {
                time::sleep(pace).await;
                rows.extend(rows_of(reads, table, &found.shard).await?);
            }
            at += 1;
        }
        Ok(rows)
    }

    /// Makes a change of a table at this fence, or finds that it was made.
    async fn change(
        &self,
        root: &Control,
        body: &[u8],
        fence: CatalogFence,
        pace: Duration,
    ) -> Result<Answer> {
        let failed = |_: StorageError| unavailable();
        let storage = &self.storage;
        let request = parse_request(body)?;
        let binding = storage
            .load_table_request(request.request_id)
            .await
            .map_err(failed)?;
        let table = binding.table_id();
        let mut saved = None;
        for _ in 0..5 {
            if let Some(found) = super::olap::replay(storage, &binding).await? {
                return Ok(Answer::Done {
                    table,
                    status: found.response_status,
                });
            }
            if let Operation::Create(payload) = &request.operation {
                let descriptor = create_descriptor(table, payload)?;
                let index = storage.build_range_index(table, KeyType::Int64, &[]);
                let index = index.await.map_err(failed)?;
                self.cluster
                    .truth
                    .lock()
                    .unwrap()
                    .versions
                    .insert(*index.root.as_bytes(), BTreeSet::new());
                let answer = response::encode_success(request.request_id, &descriptor, false);
                let snapshot = TableSnapshot {
                    last_column_id: descriptor.schema.len() as u64,
                    descriptor,
                    index,
                    loaded: Vec::new(),
                };
                let decision = decision(None, request.request_id, body, answer.body);
                match storage
                    .publish_table_create(fence, &binding, &payload.name, snapshot, decision)
                    .await
                {
                    Ok(Some(found)) => {
                        return Ok(Answer::Done {
                            table,
                            status: found.response_status,
                        });
                    }
                    Ok(None) | Err(StorageError::Conflict | StorageError::Ambiguous) => continue,
                    Err(error) => return Err(failed(error)),
                }
            }
            let base = storage.load_table_head(table).await.map_err(failed)?;
            if base.state() != TableHeadState::Live {
                // It may be this very request that dropped it.
                let found = super::olap::replay(storage, &binding).await?;
                return Ok(found.map_or(Answer::Refused, |found| Answer::Done {
                    table,
                    status: found.response_status,
                }));
            }
            if base.fence() != fence {
                return Err(unavailable());
            }
            if let Operation::Save(payload) = &request.operation
                && saved.is_none()
            {
                let tables = plan_tables(payload.plan.plan());
                match self.collect_to_save(root, fence, &tables, pace).await? {
                    Some(rows) => saved = Some(rows),
                    None => return Ok(Answer::Refused),
                }
            }
            let answer = json!({"request_id": request.request_id, "data": {}}).to_string();
            let drops = matches!(request.operation, Operation::Drop(_));
            let decision = decision(
                Some((base.decision_head(), base.revision())),
                request.request_id,
                body,
                answer.into_bytes(),
            );
            let prepared = if drops {
                PreparedTablePublication::prepare_drop(base, fence, binding.clone(), decision)
            } else if let Some(rows) = &saved {
                let next = self.replace(base.snapshot(), decision.id, rows).await;
                let next = next.map_err(failed)?;
                PreparedTablePublication::prepare(base, fence, binding.clone(), next, decision)
            } else {
                let row = serde_json::from_slice::<Value>(body).unwrap()["payload"]["row"]["id"]
                    .as_u64()
                    .unwrap();
                let next = self.insert(base.snapshot(), decision.id, row).await;
                let next = next.map_err(failed)?;
                PreparedTablePublication::prepare(base, fence, binding.clone(), next, decision)
            }
            .map_err(failed)?;
            match prepared.publish(storage, budget()).await.map_err(failed)? {
                PublicationOutcome::Terminal(found) => {
                    if drops {
                        let _ = storage.finish_table_drop(fence, table).await;
                    }
                    return Ok(Answer::Done {
                        table,
                        status: found.response_status,
                    });
                }
                PublicationOutcome::NeedsRecompute => {}
                _ => break,
            }
        }
        Err(unavailable())
    }
    /// What a save writes, as the engine does it: it pins its tables itself and extends the pins for as
    /// long as it reads. Nothing if one of them is dropped.
    async fn collect_to_save(
        &self,
        root: &Control,
        fence: CatalogFence,
        tables: &[Uuid],
        pace: Duration,
    ) -> Result<Option<BTreeSet<u64>>> {
        let pins = pin_at_one_moment(&self.storage, tables, |table| {
            self.storage.pin_table_reader(table, fence, ids::uuid_v4())
        });
        let pins = match pins.await {
            Ok(pins) => pins,
            Err(error) if error.code == ErrorCode::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let held: Vec<_> = pins.iter().filter_map(ReaderPin::held).collect();
        let kept: Vec<_> = held.iter().map(Kept::new).collect();
        self.reads(&held);
        let read = self.query(root, fence, &kept, pace);
        let read = self.storage.while_extending(&pins, read).await;
        self.read(&held);
        for held in &held {
            release_pin(&self.storage, held.table, held.pin).await;
        }
        let mut truth = self.cluster.truth.lock().unwrap();
        let Some(tables) = read? else {
            // It begins again with new pins when the client asks again.
            truth.saves_again += 1;
            return Err(unavailable());
        };
        let wrong = tables.iter().any(|(root, rows)| {
            let version = truth.versions.get(root);
            !version.is_some_and(|version| version.iter().eq(rows))
        });
        drop(truth);
        if wrong {
            self.cluster
                .problem("(1) a save read what equals no version of the table".into());
        }
        Ok(Some(
            tables.into_iter().flat_map(|(_, rows)| rows).collect(),
        ))
    }
    /// The next version has these rows and no other.
    async fn replace(
        &self,
        base: &TableSnapshot,
        commit: Uuid,
        rows: &BTreeSet<u64>,
    ) -> std::result::Result<TableSnapshot, StorageError> {
        let table = base.descriptor.id;
        let all: Vec<_> = rows.iter().copied().collect();
        let mut shards = Vec::new();
        let mut lower = None;
        for (ordinal, some) in all.chunks(6).enumerate() {
            let next = all.get(6 * (ordinal + 1));
            let upper = next.map(|row| Key::Int64(*row as i64));
            let range = KeyRange {
                lower: lower.take(),
                upper: upper.clone(),
            };
            lower = upper;
            let shard = self.partition(table, commit, ordinal, range, some).await?;
            rows_of(&self.storage, table, &shard).await?;
            shards.push(shard);
        }
        let index = self
            .storage
            .build_range_index(table, KeyType::Int64, &shards)
            .await?;
        let mut truth = self.cluster.truth.lock().unwrap();
        truth.versions.insert(*index.root.as_bytes(), rows.clone());
        Ok(TableSnapshot {
            index,
            ..base.clone()
        })
    }
    async fn partition(
        &self,
        table: Uuid,
        commit: Uuid,
        ordinal: usize,
        range: KeyRange,
        rows: &[u64],
    ) -> std::result::Result<IndexedShard, StorageError> {
        let key = ObjectKey::partition(table, commit, ordinal as u32);
        let bytes = serde_json::to_vec(rows).unwrap();
        let shard = IndexedShard {
            file: PartitionFile {
                object: key.as_str().into(),
                range,
                row_count: rows.len() as u64,
                byte_size: bytes.len() as u64,
                payload_bytes: 8 * rows.len() as u64,
            },
            object_sha256: ObjectHash::digest(&bytes),
        };
        match self.storage.put(&key, bytes, WriteCondition::Create).await {
            Ok(_) | Err(StorageError::Ambiguous) => Ok(shard),
            Err(error) => Err(error),
        }
    }
    /// The next version: the partition that the row belongs to is written again with it.
    async fn insert(
        &self,
        base: &TableSnapshot,
        commit: Uuid,
        row: u64,
    ) -> std::result::Result<TableSnapshot, StorageError> {
        let table = base.descriptor.id;
        let everything = KeyRange {
            lower: None,
            upper: None,
        };
        let index = self
            .storage
            .open_range_index(table, &base.index, KeyType::Int64)
            .await?;
        let mut cursor = index.cursor(&everything)?;
        let mut shards = Vec::new();
        while let Some(found) = cursor.next().await? {
            shards.push(found.shard);
        }
        let at = shards
            .iter()
            .position(|shard| match shard.file.range.upper {
                Some(Key::Int64(upper)) => (row as i64) < upper,
                _ => true,
            });
        let (at, range, mut rows) = match at {
            Some(at) => {
                let old = shards.remove(at);
                let rows = rows_of(&self.storage, table, &old).await?;
                (at, old.file.range, rows)
            }
            None => (0, everything, Vec::new()),
        };
        rows.push(row);
        rows.sort_unstable();
        let middle = (rows.len() > 6).then(|| rows[rows.len() / 2]);
        let pieces = match middle {
            Some(middle) => {
                let bound = Some(Key::Int64(middle as i64));
                let (low, high) = rows.iter().partition::<Vec<u64>, _>(|row| **row < middle);
                vec![
                    (low, range.lower, bound.clone()),
                    (high, bound, range.upper),
                ]
            }
            None => vec![(rows, range.lower, range.upper)],
        };
        for (ordinal, (rows, lower, upper)) in pieces.into_iter().enumerate() {
            let range = KeyRange { lower, upper };
            let shard = self.partition(table, commit, ordinal, range, &rows).await?;
            shards.insert(at + ordinal, shard);
        }
        for shard in shards.iter().skip(at).take(2) {
            // An answer that was lost: the file has to be there before anybody refers to it.
            rows_of(&self.storage, table, shard).await?;
        }
        let next = self
            .storage
            .build_range_index(table, KeyType::Int64, &shards)
            .await?;
        let mut truth = self.cluster.truth.lock().unwrap();
        let mut rows = truth.versions[base.index.root.as_bytes()].clone();
        rows.insert(row);
        truth.versions.insert(*next.root.as_bytes(), rows);
        Ok(TableSnapshot {
            index: next,
            ..base.clone()
        })
    }
}

/// A pin that a query holds, and until when it is extended.
struct Kept {
    table: Uuid,
    pin: Uuid,
    end: AtomicU64,
}
impl Kept {
    fn new(held: &HeldPin) -> Self {
        Self {
            table: held.table,
            pin: held.pin,
            end: AtomicU64::new(held.end),
        }
    }
}

async fn rows_of(
    storage: &Storage<Bucket>,
    table: Uuid,
    shard: &IndexedShard,
) -> std::result::Result<Vec<u64>, StorageError> {
    let key = ObjectKey::parse_partition(&shard.file.object, table)?;
    let bytes = storage.read(&key, 1 << 20).await?.bytes;
    if ObjectHash::digest(&bytes) != shard.object_sha256 {
        return Err(StorageError::InvalidCatalog);
    }
    serde_json::from_slice(&bytes).map_err(|_| StorageError::InvalidCatalog)
}

/// Returns after this process stood still, as `machine/serve.rs` finds it out.
async fn frozen() {
    loop {
        let began = time::now();
        time::sleep(secs(1)).await;
        if time::elapsed(began) >= secs(5) {
            return;
        }
    }
}

fn decision(
    base: Option<(Option<Uuid>, u64)>,
    request_id: Uuid,
    body: &[u8],
    answer: Vec<u8>,
) -> Decision {
    let (parent, base_revision) = base.unwrap_or_default();
    Decision {
        version: Decision::TABLE_FORMAT,
        id: ids::uuid_v4(),
        parent,
        base_revision,
        revision: base_revision + 1,
        request_id,
        request_body: String::from_utf8(body.to_vec()).unwrap(),
        response_status: 200,
        response_body: String::from_utf8(answer).unwrap(),
    }
}

fn enrollment(n: usize, incarnation: Uuid) -> Vec<u8> {
    let hex = |bytes: &[u8]| -> String { bytes.iter().map(|b| format!("{b:02x}")).collect() };
    let mut seed = [n as u8; 32];
    seed[..16].copy_from_slice(incarnation.as_bytes());
    let key = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
    let mut session = *incarnation.as_bytes();
    session[15] ^= 1;
    let unsigned = format!(
        r#"{{"version":1,"cluster_id":"{}","node_id":"{}","request_id":null,"incarnation":"{incarnation}","session_id":"{}","public_key":"{}","endpoint":"http://worker-{n}:8000","operation_slots":4,"partition_slots":4,"queue_size":64"#,
        cluster_id(),
        id(n),
        Uuid::from_bytes(session),
        hex(key.public_key().as_ref()),
    );
    let message = [b"nabedra.enroll.v1\0", unsigned.as_bytes(), b"}"].concat();
    let proof = hex(key.sign(&message).as_ref());
    format!(r#"{unsigned},"proof":"{proof}"}}"#).into_bytes()
}

fn first_root() -> Control {
    let template = json!({"api_urls":["http://api/"],"listen":"worker:0","storage":{"driver":"http","options":{"base_url":"http://store/","namespace":"nabedra/","token_file":"/synthetic-token","ca_file":null}},"tls":null,"operation_slots":4,"partition_slots":4,"queue_size":64,"partition_size":"64 MiB"});
    let fingerprint = Template::decode(&serde_json::to_vec(&template).unwrap())
        .unwrap()
        .fingerprint()
        .unwrap();
    let root = json!({"version":2,"cluster_id":cluster_id(),"name":"Fleet",
        "config":{"generation":2,"worker_semantic_fingerprint":"d".repeat(64),"storage_fingerprint":"a".repeat(64),"auth_fingerprint":"b".repeat(64),"template_fingerprint":fingerprint,"lifecycle_fingerprint":"c".repeat(64),"adapter_contract":null},
        "provisioning":"external","template":template,"timing":Timing::default(),"revision":1,"change_id":Uuid::from_u128(2),
        "policy":{"revision":1,"mode":"fixed","desired":0,"min_nodes":0,"max_nodes":0},
        "controller":{"owner_id":null,"epoch":0,"lease_state":"released","lease_until_ms":null},
        "scheduler":{"cooldown_until_ms":0,"backoff_until_ms":0,"failures":0,"low_since_ms":null},
        "admin_seq":0,"admin_head":null,"nodes":[],"intents":[]});
    Control::decode(&serde_json::to_vec(&root).unwrap()).unwrap()
}

/// One client: a request after another, each until it knows how it ended.
struct Client {
    cluster: Arc<Cluster>,
    /// Where its saves go. Nobody else changes this table.
    saves: Option<(String, Uuid)>,
    /// Its place on the network.
    at: usize,
    random: SplitMix64,
}
impl Client {
    fn pick(&mut self, n: usize) -> usize {
        (self.random.next_u64() % n as u64) as usize
    }
    /// Sends a request to one machine after another until one answers. An accepted change is not sent
    /// again.
    async fn ask(&mut self, body: Vec<u8>, pace: Duration) -> Answer {
        let body = Arc::new(body);
        let mut accepted = false;
        let mut unknown = None;
        loop {
            let to = self.pick(self.cluster.count);
            let cluster = self.cluster.clone();
            let at = self.at;
            // A connection to a machine that is gone is noticed after a few seconds.
            let gone = async {
                let mut silent = 0;
                while silent < 10 {
                    time::sleep(ms(500)).await;
                    let apart = {
                        let net = cluster.net.lock().unwrap();
                        net.side[at] != net.side[to]
                    };
                    if cluster.machine(to).is_none() {
                        break;
                    }
                    silent = if apart || cluster.world.is_frozen(node(to)) {
                        silent + 1
                    } else {
                        0
                    };
                }
            };
            let work = body.clone();
            let answer = tokio::select! {
                answer = self.cluster.call(at, to, EVERYTHING_ANSWERED, move |machine| {
                    machine.route(work, pace, accepted)
                }) => answer,
                () = gone => None,
            };
            match answer {
                Some(Some(Answer::Accepted)) => accepted = true,
                Some(Some(Answer::Unknown)) => {
                    let since = *unknown.get_or_insert_with(time::now);
                    if time::elapsed(since) > LOST_AFTER {
                        self.cluster.truth.lock().unwrap().lost += 1;
                        return Answer::Unknown;
                    }
                    time::sleep(secs(1)).await;
                }
                Some(Some(answer)) => return answer,
                _ => unknown = None,
            }
            time::sleep(ms(200)).await;
        }
    }
    async fn send(&mut self, operation: &str, payload: Value, pace: Duration) -> Answer {
        let request = Uuid::from_u128(
            u128::from(self.random.next_u64()) << 64 | u128::from(self.random.next_u64()),
        );
        let request = uuid::Builder::from_random_bytes(*request.as_bytes()).into_uuid();
        let body = json!({"request_id": request, "operation": operation, "payload": payload});
        let body = body.to_string().into_bytes();
        parse_request(&body).expect("a request that the server knows");
        let began = time::now();
        let answer = self.ask(body, pace).await;
        let mut truth = self.cluster.truth.lock().unwrap();
        match operation {
            "query.collect" => truth.reads += 1,
            "query.save" => truth.saves.push(time::elapsed(began)),
            _ => truth.writes.push(time::elapsed(began)),
        }
        drop(truth);
        answer
    }

    async fn create(&mut self) -> Option<(String, Uuid)> {
        let k = self.cluster.next.fetch_add(1, Ordering::Relaxed);
        let name = format!("t{k}");
        let payload =
            json!({"name": name, "columns": [["id", "int"]], "key": "id", "format": "parquet"});
        match self.send("table.create", payload, Duration::ZERO).await {
            Answer::Done { table, status: 200 } => return Some((name, table)),
            // Its machine lost the lead before it was made. The next one has another name.
            Answer::Refused => {}
            other => self
                .cluster
                .problem(format!("a create ended with {other:?}")),
        }
        None
    }
    async fn insert(&mut self, table: Uuid) {
        let k = self.cluster.next.fetch_add(1, Ordering::Relaxed);
        // Unique, and all over the range of the keys.
        let row = k.wrapping_mul(0x9E37_79B1) % (1 << 32);
        let payload = json!({"table_id": table, "row": {"id": row}});
        let sent = time::now();
        self.cluster.truth.lock().unwrap().sent_at.insert(row, sent);
        let answer = self.send("table.insert", payload, Duration::ZERO).await;
        let mut truth = self.cluster.truth.lock().unwrap();
        match answer {
            Answer::Done { status: 200, .. } => {
                truth.acknowledged.entry(table).or_default().insert(row);
                truth.done_at.insert(row, time::now());
            }
            Answer::Refused => {
                truth.refused.insert(row);
            }
            other => {
                drop(truth);
                self.cluster
                    .problem(format!("an insert ended with {other:?}"));
            }
        }
    }
    async fn drop_table(&mut self, table: Uuid) {
        self.cluster.truth.lock().unwrap().dropping.insert(table);
        let answer = self
            .send("table.drop", json!({ "table_id": table }), Duration::ZERO)
            .await;
        let mut truth = self.cluster.truth.lock().unwrap();
        match answer {
            Answer::Done { status: 200, .. } => {
                truth.dropped.insert(table);
            }
            // It stays, and nobody uses it any more.
            Answer::Refused => {}
            other => {
                drop(truth);
                self.cluster.problem(format!("a drop ended with {other:?}"));
            }
        }
    }
    /// What the database has said is in these tables.
    fn acknowledged(&self, tables: &[Uuid]) -> Vec<BTreeSet<u64>> {
        let truth = self.cluster.truth.lock().unwrap();
        tables
            .iter()
            .map(|table| truth.acknowledged.get(table).cloned().unwrap_or_default())
            .collect()
    }
    /// All the rows of some tables, which have at least the ones in `before`.
    async fn collect(&mut self, tables: &[Uuid], before: Vec<BTreeSet<u64>>, pace: Duration) {
        let payload = json!({"plan": all_rows(tables)});
        let answer = self.send("query.collect", payload, pace).await;
        let mut truth = self.cluster.truth.lock().unwrap();
        let wrong = match answer {
            Answer::Rows(seen) => wrong_rows(&truth, tables, &before, &seen),
            Answer::PinEnded => {
                truth.pins_ended += 1;
                None
            }
            Answer::Refused if tables.iter().any(|table| truth.dropping.contains(table)) => None,
            other => Some(format!("a query ended with {other:?}")),
        };
        drop(truth);
        if let Some(wrong) = wrong {
            self.cluster.problem(wrong);
        }
    }
    /// Puts the rows of some tables in the client's own one, and looks whether they are there.
    async fn save(&mut self, tables: &[Uuid], pace: Duration) {
        if self.saves.is_none() {
            self.saves = self.create().await;
        }
        let Some((name, into)) = self.saves.clone() else {
            return;
        };
        let before = self.acknowledged(tables).into_iter().flatten().collect();
        let payload =
            json!({"plan": all_rows(tables), "name": name, "mode": "replace", "job": null});
        match self.send("query.save", payload, pace).await {
            Answer::Done { status: 200, .. } => {
                let quick = ms(between(&mut self.random, 0, 100));
                self.collect(&[into], vec![before], quick).await;
            }
            // One of the tables was dropped.
            Answer::Refused => {}
            other => self.cluster.problem(format!("a save ended with {other:?}")),
        }
    }

    async fn run(mut self, stop: watch::Receiver<bool>) {
        while !*stop.borrow() {
            let tables = self.cluster.tables.lock().unwrap().clone();
            let roll = self.random.next_u64() % 100;
            if tables.is_empty() || (tables.len() < 6 && roll < 5) {
                if let Some(table) = self.create().await {
                    self.cluster.tables.lock().unwrap().push(table);
                }
                continue;
            }
            let at = self.pick(tables.len());
            let table = tables[at].1;
            match roll {
                5..12 if tables.len() > 2 => {
                    self.cluster
                        .tables
                        .lock()
                        .unwrap()
                        .retain(|(_, other)| *other != table);
                    self.drop_table(table).await;
                }
                12..55 => self.insert(table).await,
                // A query takes the pace for each partition: most a moment, some many minutes.
                _ => {
                    let pace = match self.random.next_u64() % 10 {
                        0 => ms(between(&mut self.random, 5_000, 120_000)),
                        1..4 => ms(between(&mut self.random, 200, 5_000)),
                        _ => ms(between(&mut self.random, 0, 100)),
                    };
                    let mut read = vec![table];
                    let other = tables[self.pick(tables.len())].1;
                    if other != table && self.random.next_u64() % 2 == 0 {
                        read.push(other);
                        // The answers come in this order.
                        read.sort_unstable();
                    }
                    if roll < 65 {
                        self.save(&read, pace).await;
                    } else {
                        let before = self.acknowledged(&read);
                        self.collect(&read, before, pace).await;
                    }
                }
            }
            time::sleep(ms(between(&mut self.random, 0, 1_500))).await;
        }
    }
}

/// A plan that gives all the rows of these tables.
fn all_rows(tables: &[Uuid]) -> Value {
    let from = |table: &Uuid| json!({"table": table, "columns": ["id"]});
    let more = tables[1..]
        .iter()
        .map(|table| json!({"do": "union", "with": {"from": from(table), "steps": []}}));
    json!({"version": nabedra_protocol::plan::PLAN_VERSION, "from": from(&tables[0]),
        "steps": more.collect::<Vec<_>>()})
}

/// What is wrong with an answer, if anything is.
fn wrong_rows(
    truth: &Truth,
    tables: &[Uuid],
    before: &[BTreeSet<u64>],
    seen: &[Seen],
) -> Option<String> {
    if seen.len() != tables.len() {
        return Some(format!(
            "{} tables gave {} answers",
            tables.len(),
            seen.len()
        ));
    }
    let has = |rows: &[u64], row: &u64| rows.binary_search(row).is_ok();
    for ((root, rows), before) in seen.iter().zip(before) {
        let version = truth.versions.get(root);
        if !version.is_some_and(|version| version.iter().eq(rows)) {
            return Some("(1) an answer equals no version of the table".into());
        }
        if let Some(row) = before.iter().find(|row| !has(rows, row)) {
            return Some(format!(
                "(2) an answer misses the insert {row}, acknowledged before"
            ));
        }
        if let Some(row) = rows.iter().find(|row| truth.refused.contains(row)) {
            return Some(format!("(2) an answer has the refused insert {row}"));
        }
    }
    // What was acknowledged before the newest row of the answer was sent belongs to its moment too.
    let all = seen.iter().flat_map(|(_, rows)| rows);
    let newest = all.filter_map(|row| truth.sent_at.get(row)).max()?;
    for (table, (_, rows)) in tables.iter().zip(seen) {
        let done = truth.acknowledged.get(table).into_iter().flatten();
        let older = done.filter(|row| truth.done_at.get(row).is_some_and(|done| done < newest));
        if let Some(row) = older.into_iter().find(|row| !has(rows, row)) {
            return Some(format!(
                "(1) the tables of an answer are of different moments: the insert {row} is missing"
            ));
        }
    }
    None
}

#[derive(Default, Debug)]
struct Report {
    machines: usize,
    reads: usize,
    writes: usize,
    saves: usize,
    longest_save: Duration,
    saves_again: u64,
    pages: u64,
    pins_ended: u64,
    missing: u64,
    dropped: usize,
    slowest_write: Duration,
    dead_ms: u64,
    agree_ms: u64,
    revived: u64,
    lost: u64,
    disks_lost: u64,
    copies_ms: u64,
    copies_by_next_ms: u64,
    requests_an_hour: u64,
    doubts: usize,
    unnamed: usize,
    problems: Vec<String>,
    trace: u64,
}

/// Machines fail for a while. Everything is whole again at the end.
async fn trouble(cluster: &Arc<Cluster>, random: &mut SplitMix64) {
    let count = cluster.count;
    match random.next_u64() % 8 {
        0 => {
            cluster.split(between(random, 2, 3));
            time::sleep(ms(between(random, 1_000, 120_000))).await;
            cluster.net.lock().unwrap().side.fill(0);
        }
        1 => {
            let long = ms(between(random, 1_000, 600_000));
            let mut frozen = BTreeSet::new();
            for _ in 0..between(random, 1, 1 + count as u64 / 3) {
                frozen.insert(between(random, 0, count as u64 - 1) as usize);
            }
            for n in &frozen {
                cluster.world.freeze(node(*n));
            }
            time::sleep(long).await;
            for n in &frozen {
                cluster.thaw(*n);
            }
        }
        3 => {
            // Somebody sets the clock of a machine wrong, and later right again.
            let n = node(between(random, 0, count as u64 - 1) as usize);
            let by = ms(between(random, 5_000, 60_000));
            let ahead = random.next_u64() % 2 == 0;
            let set = |ahead| match ahead {
                true => cluster.world.jump_wall_forward(n, by),
                false => cluster.world.jump_wall_backward(n, by),
            };
            set(ahead);
            time::sleep(ms(between(random, 1_000, 300_000))).await;
            set(!ahead);
        }
        2 => {
            // A short freeze and a split, one inside the other.
            let n = between(random, 0, count as u64 - 1) as usize;
            cluster.world.freeze(node(n));
            time::sleep(ms(between(random, 100, 20_000))).await;
            cluster.split(2);
            time::sleep(ms(between(random, 100, 30_000))).await;
            cluster.thaw(n);
            time::sleep(ms(between(random, 100, 30_000))).await;
            cluster.net.lock().unwrap().side.fill(0);
        }
        4 | 5 => cluster.lose_disks(random).await,
        6 if (0..count).any(|n| cluster.machine(n).is_none()) => cluster.join(),
        _ => {
            let mut down = BTreeSet::new();
            for _ in 0..between(random, 1, 2) {
                down.insert(between(random, 0, count as u64 - 1) as usize);
            }
            for n in &down {
                cluster.crash(*n);
                time::sleep(ms(between(random, 0, 3_000))).await;
            }
            time::sleep(ms(between(random, 1_000, 60_000))).await;
            for n in &down {
                cluster.start_again(*n, random);
            }
        }
    }
}

async fn history(world: Arc<World>, seed: u64, build: Build) -> Report {
    let mut random = SplitMix64::new(seed ^ 0xA5A5);
    let count = between(&mut random, 3, 50) as usize;
    let clients = between(&mut random, 3, 6) as usize;
    let store = SimObjectStore::new();
    let cluster = Arc::new(Cluster {
        world: world.clone(),
        began: time::now(),
        time: (time::now(), time::wall_now()),
        left_out: Arc::default(),
        build,
        count,
        store: store.clone(),
        net: Mutex::new(Net {
            random: SplitMix64::new(seed ^ 0x7E7),
            loss: LOSS,
            side: vec![0; count + clients],
        }),
        running: Mutex::default(),
        truth: Mutex::default(),
        tables: Mutex::default(),
        next: AtomicU64::new(1),
    });
    let direct = cluster.direct();
    direct
        .initialize_control(&first_root(), time::now() + secs(5))
        .await
        .unwrap();
    let first = CatalogFence {
        run_id: ids::uuid_v4(),
        scheduler_term: 1,
    };
    direct
        .initialize_table_namespace(first, Some(cluster_id()))
        .await
        .unwrap();
    for n in 0..count {
        let off = i128::from(between(&mut random, 0, 2 * CLOCK_MS)) - i128::from(CLOCK_MS);
        world.add_node(
            node(n),
            NodeClock {
                wall_offset_nanos: off * 1_000_000,
                ..NodeClock::default()
            },
        );
        world.mount(node(n), DISK);
    }
    // One or two of a larger cluster join later.
    let later = if count > 5 {
        between(&mut random, 0, 2) as usize
    } else {
        0
    };
    for n in 0..count - later {
        cluster.boot(n);
    }
    cluster.agrees("the start").await;
    store.random_faults(
        seed,
        between(&mut random, 0, 10),
        vec![
            Fault::LostResponse,
            Fault::Status(503),
            Fault::DelayApply { steps: 40 },
        ],
    );
    let (stop, stopped) = watch::channel(false);
    let work: Vec<_> = (0..clients)
        .map(|k| {
            let client = Client {
                cluster: cluster.clone(),
                saves: None,
                at: count + k,
                random: SplitMix64::new(seed.wrapping_mul(31) ^ k as u64),
            };
            tokio::spawn(client.run(stopped.clone()))
        })
        .collect();
    for _ in 0..4 {
        time::sleep(ms(between(&mut random, 5_000, 40_000))).await;
        trouble(&cluster, &mut random).await;
        cluster.agrees("the network was whole again").await;
    }
    while (0..count).any(|n| cluster.machine(n).is_none()) {
        cluster.join();
        cluster.agrees("a machine joined").await;
    }
    stop.send_replace(true);
    store.clear_faults();
    store.apply_delayed();
    let all = futures_util::future::join_all(work);
    match time::timeout(EVERYTHING_ANSWERED, all).await {
        Ok(ended) => {
            for client in ended {
                client.unwrap();
            }
        }
        Err(_) => cluster.problem("a request was never answered".into()),
    }
    settled(&cluster, &direct).await;
    let (requests_an_hour, doubts) = idle(&cluster).await;
    let unnamed = a_day_later(&cluster, &direct).await;
    let trace = store.applied().iter().fold(seed, |hash, put| {
        let bytes = put.key.bytes().chain(put.bytes.iter().copied());
        bytes.fold(hash.rotate_left(5) ^ put.step, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01B3)
        })
    });
    let truth = std::mem::take(&mut *cluster.truth.lock().unwrap());
    cluster.running.lock().unwrap().clear();
    Report {
        machines: count,
        reads: truth.reads,
        writes: truth.writes.len(),
        saves: truth.saves.len(),
        longest_save: truth.saves.iter().max().copied().unwrap_or_default(),
        saves_again: truth.saves_again,
        pages: truth.pages,
        pins_ended: truth.pins_ended,
        missing: truth.missing,
        dropped: truth.dropped.len(),
        slowest_write: truth.writes.iter().max().copied().unwrap_or_default(),
        dead_ms: truth.dead_ms,
        agree_ms: truth.agree_ms,
        revived: truth.revived,
        lost: truth.lost,
        disks_lost: truth.disks_lost,
        copies_ms: truth.copies_ms,
        copies_by_next_ms: truth.copies_by_next_ms,
        requests_an_hour,
        doubts,
        unnamed,
        problems: truth.problems,
        trace,
    }
}

/// Everything acknowledged is there once, what was dropped is gone, and nobody leads.
async fn settled(cluster: &Arc<Cluster>, direct: &Storage<Bucket>) {
    // A client that went to another machine left its query behind, and that one goes on for as long
    // as it takes.
    let runs = || {
        let running = cluster.running.lock().unwrap();
        let queries = running.values().map(|m| m.queries.load(Ordering::Relaxed));
        queries.sum::<u64>()
    };
    let end = time::now() + EVERYTHING_ANSWERED;
    while runs() > 0 {
        if time::now() > end {
            cluster.problem(format!("{} queries never ended", runs()));
            break;
        }
        time::sleep(secs(1)).await;
    }
    let end = time::now() + secs(600);
    let left = loop {
        let root = direct.load_control(time::now() + secs(5)).await.unwrap();
        let root = root.root();
        let ready = root
            .nodes
            .iter()
            .filter(|n| n.state == NodeState::Ready)
            .count();
        let dropped = cluster.truth.lock().unwrap().dropped.clone();
        let files: usize = dropped
            .iter()
            .map(|table| {
                let prefix = format!("{NAMESPACE}tables/{table}/");
                cluster.store.list(&prefix).len()
            })
            .sum();
        let left = if ready != cluster.count {
            let others = root.nodes.iter().filter(|n| n.state != NodeState::Ready);
            let others: Vec<_> = others
                .map(|n| {
                    let machine = (0..cluster.count).find(|at| id(*at) == n.node_id);
                    let machine = machine.and_then(|at| cluster.machine(at));
                    let runs = machine.map(|m| *m.incarnation.lock().unwrap() == n.incarnation);
                    format!("{:?}, the worker is this one: {runs:?}", n.state)
                })
                .collect();
            format!(
                "{ready} of {} machines take part: {others:?}",
                cluster.count
            )
        } else if files != 0 {
            format!("{files} files of dropped tables are left")
        } else if root.controller.lease_state == LeaseState::Held {
            "somebody still leads".into()
        } else if let Some(reason) = cluster.reasons().first() {
            // Every machine that answered a query cleans up after it, one after the other.
            format!("somebody still has to lead: {reason}")
        } else {
            break None;
        };
        if time::now() > end {
            break Some(left);
        }
        time::sleep(secs(1)).await;
    };
    if let Some(left) = left {
        cluster.problem(format!("10 min after the last request {left}"));
    }
    let truth = {
        let truth = cluster.truth.lock().unwrap();
        (truth.acknowledged.clone(), truth.dropping.clone())
    };
    for (table, acknowledged) in truth.0 {
        if truth.1.contains(&table) {
            continue;
        }
        let head = direct.load_table_head(table).await.unwrap();
        let index = direct
            .open_range_index(table, &head.snapshot().index, KeyType::Int64)
            .await
            .unwrap();
        let everything = KeyRange {
            lower: None,
            upper: None,
        };
        let mut cursor = index.cursor(&everything).unwrap();
        let mut rows = Vec::new();
        while let Some(found) = cursor.next().await.unwrap() {
            rows.extend(rows_of(direct, table, &found.shard).await.unwrap());
        }
        if !rows.iter().eq(acknowledged.iter()) {
            cluster.problem(format!(
                "(2) a table has {} rows, and {} inserts were acknowledged",
                rows.len(),
                acknowledged.len()
            ));
        }
    }
}

/// What was written, and who led and who was lost by then.
fn told(writes: &[Applied]) -> String {
    let each = writes.iter().map(|write| {
        let key = write.key.trim_start_matches(NAMESPACE);
        let Ok(root) = serde_json::from_slice::<Value>(&write.bytes) else {
            return key.to_owned();
        };
        let lead = &root["controller"];
        let nodes = root["nodes"].as_array().into_iter().flatten();
        let others = nodes.filter(|node| node["state"] != "ready");
        let others: Vec<_> = others.map(|node| node["state"].to_string()).collect();
        format!(
            "{key} {} by {} {others:?}",
            lead["lease_state"], lead["machine"]
        )
    });
    each.take(16).collect::<Vec<_>>().join(", ")
}

/// Nobody asks for anything. Returns how often the busiest machine asked the bucket in an hour, and
/// how often the cluster wrote while messages still got lost.
///
/// OLAP-041 (7) says "A cluster without work writes nothing to the bucket to say that it is alive".
/// With a fifth of the messages lost, SWIM now and then takes a living machine for dead, and then
/// somebody takes the lease to look into it and gives it back. That says nothing about who is alive
/// and is not on a timer, so it is counted and limited. With a whole network nothing may be written.
async fn idle(cluster: &Arc<Cluster>) -> (u64, usize) {
    // Whoever looked last may still be on it.
    time::sleep(secs(30)).await;
    let writes = cluster.store.applied().len();
    time::sleep(secs(600)).await;
    cluster.net.lock().unwrap().loss = 0;
    time::sleep(secs(30)).await;
    let doubts = cluster.store.applied().split_off(writes);
    if doubts.len() > cluster.count {
        cluster.problem(format!(
            "(7) {} machines without work wrote {} times in 10 min: {}",
            cluster.count,
            doubts.len(),
            told(&doubts)
        ));
    }
    let writes = writes + doubts.len();
    let count = |cluster: &Cluster| -> Vec<BTreeMap<String, u64>> {
        let running = cluster.running.lock().unwrap();
        let machines = running.values();
        machines
            .map(|machine| machine.requests.lock().unwrap().clone())
            .collect()
    };
    let before = count(cluster);
    time::sleep(IDLE).await;
    let written = cluster.store.applied().split_off(writes);
    if !written.is_empty() {
        cluster.problem(format!(
            "(7) an idle cluster wrote {} times, because {:?}: {}",
            written.len(),
            cluster.reasons(),
            told(&written)
        ));
    }
    let after = count(cluster);
    let busiest = after.into_iter().zip(before).map(|(mut asked, before)| {
        for (key, times) in &mut asked {
            *times -= before.get(key).copied().unwrap_or(0);
        }
        asked.retain(|_, times| *times > 0);
        (asked.values().sum::<u64>(), asked)
    });
    let (busiest, asked) = busiest.max().unwrap_or_default();
    let an_hour = busiest * 3_600 / IDLE.as_secs();
    if an_hour > REQUESTS_AN_HOUR {
        let asked: Vec<_> = asked.iter().take(8).collect();
        cluster.problem(format!(
            "an idle machine asks the bucket {an_hour} times an hour: {asked:?}"
        ));
    }
    (an_hour, doubts.len())
}

/// Nobody has asked for anything for a day. The files that no table names are gone, although nothing
/// happened that would have made somebody look. Returns how many there were.
async fn a_day_later(cluster: &Arc<Cluster>, direct: &Storage<Bucket>) -> usize {
    let before = unnamed_files(cluster, direct).await.len();
    // They are found when they are old enough, and removed an hour later.
    for hours in [19, 2, 2] {
        cluster.left_out.fetch_add(hours, Ordering::Relaxed);
        for n in 0..cluster.count {
            let by = secs(3_600 * hours);
            cluster.world.jump_wall_forward(node(n), by);
        }
        time::sleep(secs(300)).await;
    }
    let left = unnamed_files(cluster, direct).await;
    if let Some(first) = left.first() {
        cluster.problem(format!(
            "a day later {} of {before} files that no table names are left, first {first}, because {:?}",
            left.len(),
            cluster.reasons()
        ));
    }
    let root = direct.load_control(time::now() + secs(5)).await.unwrap();
    if root.root().controller.lease_state == LeaseState::Held {
        cluster.problem("a day later somebody still leads".into());
    }
    before
}

async fn unnamed_files(cluster: &Cluster, direct: &Storage<Bucket>) -> Vec<String> {
    let prefix = format!("{NAMESPACE}tables/");
    let mut files: BTreeMap<Uuid, BTreeSet<String>> = BTreeMap::new();
    for key in cluster.store.list(&prefix) {
        let table = key[prefix.len()..].split('/').next().unwrap();
        let file = &key[NAMESPACE.len()..];
        if let Ok(table) = Uuid::parse_str(table) {
            files.entry(table).or_default().insert(file.to_owned());
        }
    }
    for (table, files) in &mut files {
        let Ok(head) = direct.load_table_head(*table).await else {
            continue;
        };
        if head.state() != TableHeadState::Live {
            continue;
        }
        // All that the index needs is there.
        let index = &head.snapshot().index;
        let open = direct.open_range_index(*table, index, KeyType::Int64);
        open.await.unwrap().verify_metadata().await.unwrap();
        let mut names = std::collections::HashSet::new();
        let named = direct.name_index_objects(*table, index, &mut names);
        named.await.unwrap();
        files.retain(|file| !names.contains(file));
    }
    files.into_values().flatten().collect()
}

fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

fn simulate(seed: u64, build: Build) -> Report {
    let result = std::panic::catch_unwind(|| run(seed, |world| history(world, seed, build)));
    result.unwrap_or_else(|panic| {
        let text = panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()));
        Report {
            problems: vec![format!("panic: {}", text.unwrap_or_default())],
            ..Report::default()
        }
    })
}
fn sweep(first: u64, runs: u64, build: Build) -> BTreeMap<u64, Report> {
    // To run red seeds again.
    let only = std::env::var("NABEDRA_ONLY").unwrap_or_default();
    let only: Vec<u64> = only.split_whitespace().flat_map(str::parse).collect();
    let seeds: Vec<u64> = match (&*only, build) {
        (&[_, ..], Build::Real) => only,
        _ => (first..first + runs).collect(),
    };
    let seeds = &seeds;
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(8)) as u64;
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|thread| {
                scope.spawn(move || {
                    (seeds.iter().enumerate())
                        .filter(|(at, _)| *at as u64 % threads == thread)
                        .map(|(_, seed)| {
                            let start = std::time::Instant::now();
                            let report = simulate(*seed, build);
                            println!("seed {seed} took {:.1?}", start.elapsed());
                            (*seed, report)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap())
            .collect()
    })
}

#[test]
fn being_wrong_about_who_is_alive_costs_time_only() {
    let start = std::time::Instant::now();
    let (first, runs) = (setting("NABEDRA_SEED", 1), setting("NABEDRA_CASES", 20));
    let reports = sweep(first, runs, Build::Real);
    let most = |f: fn(&Report) -> u64| reports.values().map(f).max().unwrap_or(0);
    let sum = |f: fn(&Report) -> u64| reports.values().map(f).sum::<u64>();
    println!(
        "{runs} seeds from {first} in {:?}: {} queries, {} changes, {} saves of which {} began again, \
         the longest took {} ms, {} results read in pages, {} tables dropped, {} queries ended \
         with their pin, a dead machine got its last work after at most {} ms, agreed after \
         at most {} ms, the slowest change took {} ms, an idle machine asks at most {} times an hour, \
         {} idle clusters wrote because of a wrong suspicion, at most {} times, and {} files that no \
         table named were removed a day later. {} disks were lost, {} changes went on under another \
         coordinator, {} accepted changes were lost, and all copies were there again after at most \
         {} ms, or {} ms when the coordinator was lost too",
        start.elapsed(),
        sum(|r| r.reads as u64),
        sum(|r| r.writes as u64),
        sum(|r| r.saves as u64),
        sum(|r| r.saves_again),
        most(|r| r.longest_save.as_millis() as u64),
        sum(|r| r.pages),
        sum(|r| r.dropped as u64),
        sum(|r| r.pins_ended),
        most(|r| r.dead_ms),
        most(|r| r.agree_ms),
        most(|r| r.slowest_write.as_millis() as u64),
        most(|r| r.requests_an_hour),
        sum(|r| u64::from(r.doubts > 0)),
        most(|r| r.doubts as u64),
        sum(|r| r.unnamed as u64),
        sum(|r| r.disks_lost),
        sum(|r| r.revived),
        sum(|r| r.lost),
        most(|r| r.copies_ms),
        most(|r| r.copies_by_next_ms),
    );
    let mut red = 0;
    for (seed, report) in &reports {
        if !report.problems.is_empty() {
            red += 1;
            println!(
                "seed {seed} ({} machines): {}",
                report.machines,
                report.problems[..report.problems.len().min(4)].join("; ")
            );
        }
    }
    assert_eq!(red, 0, "{red} of {runs} seeds are red");
    // The same seed takes the same steps.
    if nabedra_rt::sim::TOKIO_RNG_SEEDED {
        for (seed, report) in reports.iter().take(3) {
            assert_eq!(simulate(*seed, Build::Real).trace, report.trace);
        }
    }
}

/// The check can fail: a build that takes a suspicion as proof deletes what a frozen machine reads.
#[test]
fn a_build_that_takes_a_suspicion_as_proof_is_caught() {
    let reports = sweep(
        1,
        setting("NABEDRA_CASES", 20).min(40),
        Build::SuspicionIsProof,
    );
    let caught = reports.values().filter(|report| report.missing > 0).count();
    println!("{caught} of {} seeds found a file missing", reports.len());
    assert!(caught > 0);
}

/// The check can fail here too: with one copy fewer than promised, two lost disks lose a change.
#[test]
fn a_build_that_accepts_with_one_copy_too_few_is_caught() {
    let cases = setting("NABEDRA_CASES", 20).min(40);
    let reports = sweep(1, cases, Build::OneCopyTooFew);
    let lost: u64 = reports.values().map(|report| report.lost).sum();
    println!("{lost} accepted changes were lost in {cases} seeds");
    assert!(lost > 0);
}
