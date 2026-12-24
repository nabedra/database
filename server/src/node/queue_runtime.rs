//! Worker memory owns accepted requests independently of API connections.
use super::{
    http::{self, Result, invalid, unavailable},
    queue_transport,
    runtime::Worker,
};
use crate::{
    cluster::{
        member::{Node, NodeState, Registration},
        state::Control,
    },
    request_queue::{
        QueueLimits, Receipt, RequestKey, RequestQueue, RequestRecord, RequestState,
        copies::{Copies, Found, Machine, NoCopy, Reach, TooFew, View},
        shelf::{Named, NoRoom, Work},
    },
    storage::{
        CatalogFence, LoadedTableNamespace, ObjectStore, ReaderPin, RuntimeStore, Storage,
        StorageError, TableHeadState,
    },
};
use axum::{
    body::Body,
    extract::State,
    http::{Request, Response},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, UNIX_EPOCH},
};
use uuid::Uuid;

/// How long a worker that starts waits for the leader to be the one that the bucket names.
const START_MAX: Duration = Duration::from_secs(40);

/// Copies that a machine takes at the same time. It refuses more.
const REPLICA_EXCHANGES: usize = 32;
/// Copies that the leader sends to one machine at the same time. The others wait here, because a
/// refusal would fail a request. Below the limit of the machine, which also takes the records of
/// streams and lets go of an exchange a moment after its answer has arrived.
const OUTGOING_COPIES: usize = 24;
/// How often a wait for a member looks whether it is still one.
const PRESENCE_INTERVAL: Duration = Duration::from_millis(500);

fn late_start() -> crate::protocol::ProtocolError {
    crate::protocol::ProtocolError::new(
        crate::protocol::ErrorCode::StorageUnavailable,
        "the bucket names no leader yet",
        crate::protocol::Outcome::NotApplied,
    )
}

/// Work that several exchanges send without a copy for each.
#[derive(Clone)]
pub(crate) struct Shared(Arc<Work>);
impl Serialize for Shared {
    fn serialize<S: serde::Serializer>(&self, to: S) -> std::result::Result<S::Ok, S::Error> {
        self.0.serialize(to)
    }
}
impl<'de> Deserialize<'de> for Shared {
    fn deserialize<D: serde::Deserializer<'de>>(from: D) -> std::result::Result<Self, D::Error> {
        Ok(Self(Arc::new(Work::deserialize(from)?)))
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Command {
    Submit {
        #[serde(with = "crate::request_queue::text")]
        body: Vec<u8>,
        #[serde(default)]
        context: Option<crate::storage::context::RequestContext>,
    },
    Stats,
    /// What this worker has to do and what it has free.
    Occupancy,
    Seal,
    Lookup {
        run_id: Uuid,
        request_id: Uuid,
        #[serde(default)]
        context: Option<crate::storage::context::RequestContext>,
    },
    /// Keep this work on the disk until it is let go of.
    Keep {
        fence: CatalogFence,
        work: Shared,
    },
    /// Which work this machine keeps, page by page.
    Kept {
        fence: CatalogFence,
        after: Option<RequestKey>,
    },
    Take {
        named: Named,
    },
    LetGo {
        which: Vec<Named>,
    },
    /// The run that this worker is in. It also makes the worker look at the control root.
    Run,
    Unseal {
        token: Uuid,
    },
}
impl Command {
    fn name(&self) -> &'static str {
        match self {
            Self::Submit { .. } => "submit",
            Self::Lookup { .. } => "lookup",
            Self::Keep { .. } => "keep",
            Self::Kept { .. } => "kept",
            Self::Take { .. } => "take",
            Self::LetGo { .. } => "let_go",
            Self::Run => "run",
            Self::Stats => "stats",
            Self::Occupancy => "occupancy",
            Self::Seal => "seal",
            Self::Unseal { .. } => "unseal",
        }
    }
}
fn decision_receipt(
    run_id: Uuid,
    request_id: Uuid,
    decision: &crate::cluster::olap::Ended,
) -> Result<Receipt> {
    Receipt::from_response(
        run_id,
        request_id,
        if decision.response_status == 200 {
            RequestState::Succeeded
        } else {
            RequestState::Failed
        },
        decision.response_body.as_bytes(),
    )
    .map_err(|_| invalid())
}
fn reconcile_attempt_error(
    mutation: bool,
    error: crate::protocol::ProtocolError,
) -> crate::protocol::ProtocolError {
    use crate::protocol::{ErrorCode, Outcome, ProtocolError};

    if mutation && error.outcome == Outcome::NotApplied {
        ProtocolError::new(
            ErrorCode::OutcomeUnknown,
            "accepted mutation requires durable reconciliation",
            Outcome::Unknown,
        )
    } else if !mutation && error.outcome == Outcome::Unknown {
        // A read can lose its result, but cannot leave a publication to
        // reconcile. Let the pump's bounded failure path settle the record.
        ProtocolError::new(
            ErrorCode::StorageUnavailable,
            "read could not retrieve stored data",
            Outcome::NotApplied,
        )
    } else {
        error
    }
}
/// Durable reconciliation may race terminal replication or another lookup.
/// Preserve an identical terminal version and its original completion time/ACKs.
fn settle_reconciled_decision(
    queue: &mut RequestQueue,
    observed: &RequestRecord,
    decision: &crate::cluster::olap::Ended,
    now: u64,
) -> std::result::Result<RequestRecord, crate::request_queue::QueueError> {
    use crate::request_queue::QueueError;
    let key = observed.identity();
    let current = queue.record(key.clone()).ok_or(QueueError::NotFound)?;
    if !observed.accepted
        || !current.accepted
        || current.identity() != key
        || current.run_id != observed.run_id
        || current.scheduler_term != observed.scheduler_term
        || current.membership_revision != observed.membership_revision
        || current.sequence != observed.sequence
        || current.body != observed.body
        || current.digest != observed.digest
        || current.context != observed.context
        || decision.request_id != current.request_id
        || decision.request_sha256 != current.digest
    {
        return Err(QueueError::Conflict);
    }
    if current.state.terminal() {
        if current.response_status != Some(decision.response_status)
            || current.response_body.as_deref() != Some(decision.response_body.as_bytes())
            || current.result_expired
        {
            return Err(QueueError::Conflict);
        }
        return Ok(current.clone());
    }
    queue.finish(
        key,
        decision.response_status,
        decision.response_body.as_bytes().to_vec(),
        now,
    )
}

fn validate_context_mode(
    root: &Control,
    context: Option<&crate::storage::context::RequestContext>,
    now: u64,
) -> Result<()> {
    crate::request_queue::admission::validate_context(&root.template, context, now)
}
fn validate_command_class(command: &Command, expected: &str, class: &str) -> Result<()> {
    if command.name() != expected || queue_transport::command_class(command.name())? != class {
        return Err(invalid());
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Occupancy {
    pub(crate) running_operations: u64,
    pub(crate) queued_operations: u64,
    pub(crate) running_partitions: u64,
    pub(crate) queued_partitions: u64,
    pub(crate) available_threads: u64,
    pub(crate) available_memory_bytes: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Reply {
    Record {
        record: RequestRecord,
    },
    #[serde(skip_deserializing)]
    Receipt {
        receipt: Receipt,
    },
    /// The machine has the work on its disk, or let go of it.
    Done,
    /// The machine has no copy of the work.
    Refused {
        /// It is full. Otherwise another leader asks, or other work has the same identity.
        full: bool,
    },
    Names {
        names: Vec<Named>,
        done: bool,
    },
    Work {
        work: Option<Box<Work>>,
    },
    Run {
        run_id: Uuid,
        scheduler_term: u64,
    },
    Stats {
        pending: u64,
        running: u64,
        oldest_wait_ms: u64,
        queue_bytes: u64,
        result_bytes: u64,
    },
    Occupancy {
        occupancy: Occupancy,
    },
    Joined {
        token: Uuid,
    },
    Error {
        error: crate::protocol::ProtocolError,
    },
}
impl Reply {
    pub(crate) fn decode(bytes: &[u8], lookup: bool) -> Result<Self> {
        // This is a large reply. Decode it directly, without Serde's enum buffer.
        #[derive(Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum RecordTag {
            Record,
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct WireRecord {
            #[serde(rename = "kind")]
            _kind: RecordTag,
            record: RequestRecord,
        }
        if bytes.starts_with(br#"{"kind":"record","#) {
            let wire: WireRecord = serde_json::from_slice(bytes).map_err(|_| invalid())?;
            return Ok(Self::Record {
                record: wire.record,
            });
        }
        if !lookup {
            return serde_json::from_slice(bytes).map_err(|_| invalid());
        }
        #[derive(Deserialize)]
        struct Tag {
            kind: String,
        }
        let tag: Tag = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        if tag.kind == "receipt" {
            // An internally tagged enum buffers its fields through Serde
            // content, which cannot retain the receipt's raw JSON result.
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct WireReceipt {
                #[serde(rename = "kind")]
                _kind: String,
                receipt: Receipt,
            }
            let wire: WireReceipt = serde_json::from_slice(bytes).map_err(|_| invalid())?;
            Ok(Self::Receipt {
                receipt: wire.receipt,
            })
        } else {
            serde_json::from_slice(bytes).map_err(|_| invalid())
        }
    }
}
pub(super) struct QueueRuntime {
    pub(super) streams: Arc<super::stream::Registry>,
    queue: Mutex<Option<RequestQueue>>,
    retained_data: Mutex<BTreeMap<RequestKey, super::runtime::DataGrant>>,
    pub(super) seen: Mutex<queue_transport::ReplayCache>,
    active: Mutex<BTreeSet<RequestKey>>,
    changes: Arc<tokio::sync::Mutex<()>>,
    stream_changes: Arc<tokio::sync::Mutex<()>>,
    seals: Mutex<BTreeMap<Uuid, QueueSeal>>,
    /// The accepted work of the cluster that this machine keeps, and, when it leads, who else does.
    pub(super) copies: Arc<Copies>,
    /// The control root that this worker read last.
    latest: Mutex<Option<Arc<Control>>>,
    /// The machines that took part when the leader looked last.
    workers: Mutex<BTreeSet<Uuid>>,
    /// The catalog fence this replica last read for the control root's term.
    /// A term's fence never changes while the root keeps that term.
    observed_fence: Mutex<Option<CatalogFence>>,
    changed: tokio::sync::Notify,
    retries: Mutex<BTreeMap<RequestKey, (u32, tokio::time::Instant)>>,
    first_seen: Mutex<BTreeMap<RequestKey, u64>>,
    ingress: Arc<tokio::sync::Semaphore>,
    receipts: Arc<tokio::sync::Semaphore>,
    replicas: Arc<tokio::sync::Semaphore>,
    bootstrap: Arc<tokio::sync::Semaphore>,
    progress: Arc<tokio::sync::Semaphore>,
    outgoing: Mutex<BTreeMap<Uuid, Arc<tokio::sync::Semaphore>>>,
    /// This worker runs the accepted requests, as far as it knows.
    owner: AtomicBool,
    /// When a request arrived last.
    stirred: Mutex<tokio::time::Instant>,
    /// The control root counts on this worker, and this worker is in its term.
    settled: AtomicBool,
}

struct QueueSeal {
    until: tokio::time::Instant,
    _changes: tokio::sync::OwnedMutexGuard<()>,
    _stream_changes: tokio::sync::OwnedMutexGuard<()>,
}

impl QueueRuntime {
    pub(super) fn new(copies: Arc<Copies>) -> Self {
        Self {
            streams: Arc::new(super::stream::Registry::new()),
            queue: Mutex::new(None),
            retained_data: Mutex::new(BTreeMap::new()),
            seen: Mutex::new(queue_transport::ReplayCache::new()),
            active: Mutex::new(BTreeSet::new()),
            changes: Arc::new(tokio::sync::Mutex::new(())),
            stream_changes: Arc::new(tokio::sync::Mutex::new(())),
            seals: Mutex::new(BTreeMap::new()),
            copies,
            latest: Mutex::new(None),
            workers: Mutex::default(),
            observed_fence: Mutex::new(None),
            changed: tokio::sync::Notify::new(),
            retries: Mutex::new(BTreeMap::new()),
            first_seen: Mutex::new(BTreeMap::new()),
            ingress: Arc::new(tokio::sync::Semaphore::new(8)),
            receipts: Arc::new(tokio::sync::Semaphore::new(8)),
            replicas: Arc::new(tokio::sync::Semaphore::new(REPLICA_EXCHANGES)),
            bootstrap: Arc::new(tokio::sync::Semaphore::new(4)),
            progress: Arc::new(tokio::sync::Semaphore::new(8)),
            outgoing: Mutex::new(BTreeMap::new()),
            owner: AtomicBool::new(false),
            stirred: Mutex::new(nabedra_rt::time::now()),
            settled: AtomicBool::new(false),
        }
    }
    #[cfg(test)]
    pub(super) fn fixture() -> Self {
        let name = format!("nabedra-fixture-{}", nabedra_rt::ids::uuid_v4());
        let shelf = crate::request_queue::shelf::Shelf::open(
            nabedra_rt::fs::real(),
            &std::env::temp_dir().join(name),
            1 << 30,
            b"fixture",
        );
        Self::new(Copies::new(shelf.unwrap(), Default::default()))
    }
    #[cfg(test)]
    pub(super) fn install_fixture_queue(&self, queue: RequestQueue) {
        *self.queue.lock().unwrap() = Some(queue);
    }
    pub(super) async fn lock_changes(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_unsealed(&self.changes).await
    }
    pub(super) async fn lock_stream_changes(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_unsealed(&self.stream_changes).await
    }
    async fn lock_unsealed(
        &self,
        changes: &Arc<tokio::sync::Mutex<()>>,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        loop {
            // Register before inspecting seals so that no notification is lost.
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let nearest = self.reap_timed_seals();
            let expiration = async {
                match nearest {
                    Some(until) => nabedra_rt::time::sleep_until(until).await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                guard = changes.clone().lock_owned() => return guard,
                _ = changed => {},
                _ = expiration => {},
            }
        }
    }
    fn retain_seal(
        &self,
        changes: tokio::sync::OwnedMutexGuard<()>,
        stream_changes: tokio::sync::OwnedMutexGuard<()>,
    ) -> Uuid {
        let token = nabedra_rt::ids::uuid_v4();
        self.seals.lock().unwrap().insert(
            token,
            QueueSeal {
                until: nabedra_rt::time::now() + Duration::from_secs(30),
                _changes: changes,
                _stream_changes: stream_changes,
            },
        );
        self.changed.notify_waiters();
        token
    }

    fn reap_timed_seals(&self) -> Option<tokio::time::Instant> {
        let mut seals = self.seals.lock().unwrap();
        let now = nabedra_rt::time::now();
        seals.retain(|_, seal| seal.until > now);
        seals.values().map(|seal| seal.until).min()
    }

    fn outgoing(&self, node: Uuid) -> Arc<tokio::sync::Semaphore> {
        self.outgoing
            .lock()
            .unwrap()
            .entry(node)
            .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(OUTGOING_COPIES)))
            .clone()
    }

    /// Drop the side state of a discarded, never-accepted proposal.
    fn forget_proposal(&self, key: &RequestKey) {
        self.retained_data.lock().unwrap().remove(key);
        self.first_seen.lock().unwrap().remove(key);
    }

    fn retire_expired_records(&self) {
        let mut lock = self.queue.lock().unwrap();
        let Some(q) = lock.as_mut() else {
            return;
        };
        let active = self.active.lock().unwrap();
        for key in q.retire_expired(now_ms(), |key| active.contains(key)) {
            self.forget_proposal(&key);
            self.retries.lock().unwrap().remove(key.as_ref());
        }
    }

    /// Notes a control root that was read, unless a later one was read before.
    fn follow(&self, root: &Control) {
        let mut latest = self.latest.lock().unwrap();
        if (latest.as_ref()).is_none_or(|known| known.revision < root.revision) {
            *latest = Some(Arc::new(root.clone()));
        }
    }

    /// The catalog fence already read for the fresh root's scheduler term.
    pub(in crate::node) fn current_fence(&self, root: &Control) -> Option<CatalogFence> {
        let fence = (*self.observed_fence.lock().unwrap())?;
        (fence.scheduler_term == root.scheduler.scheduler_term).then_some(fence)
    }

    pub(in crate::node) fn observe_fence(&self, fence: CatalogFence) {
        *self.observed_fence.lock().unwrap() = Some(fence);
    }

    pub(super) fn transport(&self, class: &str) -> Result<tokio::sync::OwnedSemaphorePermit> {
        match class {
            "ingress" => self.ingress.clone(),
            "receipt" => self.receipts.clone(),
            "replica" => self.replicas.clone(),
            "bootstrap" => self.bootstrap.clone(),
            "progress" => self.progress.clone(),
            _ => return Err(invalid()),
        }
        .try_acquire_owned()
        .map_err(|_| http::failure(crate::protocol::ErrorCode::Overloaded))
    }
    /// Whether one more failure settles the read.
    fn last_attempt(&self, key: &RequestKey) -> bool {
        self.retries
            .lock()
            .unwrap()
            .get(key)
            .is_some_and(|(failed, _)| failed + 1 >= READ_SETTLE_ATTEMPTS)
    }
    /// Takes back one failure, unless a change of the members took back all of them.
    fn grant_attempt(&self, key: &RequestKey) {
        if let Some((failed, _)) = self.retries.lock().unwrap().get_mut(key) {
            *failed = READ_SETTLE_ATTEMPTS - 2;
        }
    }
    pub(super) fn has_pending(&self) -> bool {
        self.queue
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|q| q.pending() > 0)
    }
    pub(super) fn checked_execution(
        &self,
        id: impl Into<RequestKey>,
        digest: &str,
    ) -> Result<CatalogFence> {
        let id = id.into();
        let lock = self.queue.lock().unwrap();
        let q = lock.as_ref().ok_or_else(unavailable)?;
        let record = q.record(id.clone()).ok_or_else(unavailable)?;
        if !record.accepted
            || record.state != RequestState::Running
            || record.digest != digest
            || !q.ready(id)
        {
            return Err(unavailable());
        }
        Ok(CatalogFence {
            run_id: record.run_id,
            scheduler_term: record.scheduler_term,
        })
    }
    pub(super) fn current_binding(
        &self,
        id: impl Into<RequestKey>,
    ) -> Result<super::job::QueueBinding> {
        let id = id.into();
        let lock = self.queue.lock().unwrap();
        let q = lock.as_ref().ok_or_else(unavailable)?;
        let record = q.record(id.clone()).ok_or_else(unavailable)?;
        if !record.accepted || record.state != RequestState::Running || !q.ready(id) {
            return Err(unavailable());
        }
        let (storage_digest, grant_digest) = record.binding_digests().map_err(|_| invalid())?;
        Ok(super::job::QueueBinding {
            storage_digest,
            grant_digest,
            run_id: record.run_id,
            scheduler_term: record.scheduler_term,
            membership_revision: record.membership_revision,
            sequence: record.sequence,
        })
    }
    pub(super) fn record(&self, id: impl Into<RequestKey>) -> Result<RequestRecord> {
        self.queue
            .lock()
            .unwrap()
            .as_ref()
            .ok_or_else(unavailable)?
            .record(id)
            .cloned()
            .ok_or_else(unavailable)
    }
    pub(super) fn request_sequence(&self, id: impl Into<RequestKey>) -> Option<u64> {
        let id = id.into();
        self.queue
            .lock()
            .unwrap()
            .as_ref()?
            .record(id)
            .map(|r| r.sequence)
    }
    pub(super) fn fence(&self) -> Result<CatalogFence> {
        let lock = self.queue.lock().unwrap();
        let queue = lock.as_ref().ok_or_else(unavailable)?;
        Ok(CatalogFence {
            run_id: queue.run_id(),
            scheduler_term: queue.scheduler_term(),
        })
    }
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum QueueCapture {
    NoSnapshot,
    /// Every table that is read, all as they were at one moment.
    Reader {
        tables: Vec<ReadCapture>,
    },
    Mutation {
        schema: crate::protocol::TableDescriptor,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReadCapture {
    pub table: Uuid,
    pub pin: Uuid,
    /// When the pin ends if nobody extends it, in Unix milliseconds.
    pub ends_at: u64,
    pub index: crate::storage::RangeIndexHead,
}
impl ReadCapture {
    pub(crate) fn held(&self) -> crate::storage::HeldPin {
        crate::storage::HeldPin {
            table: self.table,
            pin: self.pin,
            end: self.ends_at,
        }
    }
}

pub(crate) fn queue_capture(record: &RequestRecord) -> Result<Option<QueueCapture>> {
    record
        .pinned_catalog
        .as_deref()
        .map(|bytes| serde_json::from_slice(bytes).map_err(|_| invalid()))
        .transpose()
}

pub(super) fn request_mutation_schema(
    record: &RequestRecord,
) -> Result<Option<crate::protocol::TableDescriptor>> {
    Ok(match queue_capture(record)? {
        Some(QueueCapture::Mutation { schema }) => Some(schema),
        _ => None,
    })
}

/// The pins of the tables that a request reads, as `reader_tables` lists them.
pub(super) async fn request_reader_pins(
    record: &RequestRecord,
    storage: &Storage<RuntimeStore>,
) -> Result<Vec<ReaderPin>> {
    let Some(QueueCapture::Reader { tables }) = queue_capture(record)? else {
        return Ok(Vec::new());
    };
    let operation = crate::protocol::parse_request(&record.body)?.operation;
    if !reader_tables(&operation)
        .iter()
        .eq(tables.iter().map(|held| &held.table))
    {
        return Err(invalid());
    }
    let load = tables.into_iter().map(|held| async move {
        let active = storage
            .load_reader_pin(held.table, held.pin)
            .await
            .map_err(|_| unavailable())?;
        if active.fence().run_id != record.run_id
            || active.fence().scheduler_term > record.scheduler_term
            || active.snapshot().index != held.index
        {
            return Err(unavailable());
        }
        Ok(active)
    });
    futures_util::future::try_join_all(load).await
}

/// The tables that an operation only reads, each once.
pub(crate) fn reader_tables(operation: &crate::protocol::Operation) -> Vec<Uuid> {
    use crate::protocol::Operation;
    match operation {
        Operation::Get(payload) => vec![payload.table_id],
        Operation::Export(payload) => vec![payload.table_id],
        Operation::Collect(payload) | Operation::Count(payload) | Operation::Explain(payload) => {
            plan_tables(payload.plan.plan())
        }
        _ => Vec::new(),
    }
}

pub(crate) fn plan_tables(plan: &nabedra_protocol::plan::Plan) -> Vec<Uuid> {
    let mut tables = Vec::new();
    for table in plan.tables() {
        if !tables.contains(&table) {
            tables.push(table);
        }
    }
    tables
}

/// Tries to find a moment at which no table was being changed.
const MOMENT_ATTEMPTS: u32 = 20;

/// Pins tables as they were at one moment. `pin` pins one table as it is when it is called.
pub(crate) async fn pin_at_one_moment<B: ObjectStore, F>(
    storage: &Storage<B>,
    tables: &[Uuid],
    pin: impl Fn(Uuid) -> F,
) -> Result<Vec<ReaderPin>>
where
    F: Future<Output = std::result::Result<ReaderPin, StorageError>>,
{
    let missing = |error| match error {
        StorageError::NotFound => {
            http::operation_error(crate::protocol::ErrorCode::NotFound, "table not found")
        }
        StorageError::Conflict => http::failure(crate::protocol::ErrorCode::Conflict),
        StorageError::ClockWrong => crate::storage::clock_wrong(),
        _ => unavailable(),
    };
    let release = |pins: Vec<ReaderPin>| async move {
        for pin in pins {
            release_pin(storage, pin.snapshot().descriptor.id, pin.pin_id()).await;
        }
    };
    let found = futures_util::future::join_all(tables.iter().map(|table| pin(*table))).await;
    let mut pins = Vec::with_capacity(tables.len());
    let mut failed = None;
    for one in found {
        match one {
            Ok(one) => pins.push(one),
            Err(error) => failed = Some(missing(error)),
        }
    }
    let mut attempt = 0;
    while failed.is_none() && pins.len() > 1 {
        // Each table is looked at twice. One whose last change is the same both times didn't change
        // between them, and all the first looks came before all the second ones.
        let look = || async {
            let heads = tables.iter().map(|table| storage.load_table_head(*table));
            futures_util::future::try_join_all(heads).await
        };
        let (first, second) = match (look().await, look().await) {
            (Ok(first), Ok(second)) => (first, second),
            (Err(error), _) | (_, Err(error)) => {
                failed = Some(missing(error));
                break;
            }
        };
        let old: Vec<usize> = (0..pins.len())
            .filter(|at| {
                first[*at].decision_head() != second[*at].decision_head()
                    || first[*at].snapshot() != pins[*at].snapshot()
            })
            .collect();
        if old.is_empty() {
            break;
        }
        attempt += 1;
        if attempt == MOMENT_ATTEMPTS {
            failed = Some(http::operation_error(
                crate::protocol::ErrorCode::Overloaded,
                "the tables of the query change too often to read them at one moment. Try again",
            ));
            break;
        }
        for at in old {
            match pin(tables[at]).await {
                Ok(new) => {
                    let old = std::mem::replace(&mut pins[at], new);
                    release(vec![old]).await;
                }
                Err(error) => {
                    failed = Some(missing(error));
                    break;
                }
            }
        }
    }
    match failed {
        Some(error) => {
            release(pins).await;
            Err(error)
        }
        None => Ok(pins),
    }
}

pub(crate) async fn capture_request<B: ObjectStore>(
    storage: &Storage<B>,
    fence: CatalogFence,
    bytes: &[u8],
) -> Result<QueueCapture> {
    let request = crate::protocol::parse_request(bytes)?;
    let conflict = || http::failure(crate::protocol::ErrorCode::Conflict);
    // A durable mutation identity remains reserved even after all queue
    // copies expire. This check also rejects a read reusing that identity.
    let previous = match storage.load_table_request(request.request_id).await {
        Ok(binding) if !binding.matches_body(bytes) => return Err(conflict()),
        Ok(binding) => Some(binding),
        Err(StorageError::NotFound) => None,
        Err(_) => return Err(unavailable()),
    };
    if request.operation.is_mutation() {
        let map_binding = |error| {
            if error == StorageError::Conflict {
                conflict()
            } else {
                unavailable()
            }
        };
        let binding = if let Some(binding) = previous {
            if crate::cluster::olap::replay(storage, &binding)
                .await?
                .is_some()
            {
                return Ok(QueueCapture::NoSnapshot);
            }
            binding
        } else if matches!(request.operation, crate::protocol::Operation::Create(_)) {
            storage
                .bind_table_request(
                    request.request_id,
                    nabedra_rt::ids::uuid_v4(),
                    bytes,
                    fence,
                    None,
                )
                .await
                .map_err(map_binding)?
        } else if let crate::protocol::Operation::Save(payload) = &request.operation {
            let (table, head) = crate::engine::named_table(storage, &payload.name, fence)
                .await
                .map_err(|_| unavailable())?;
            storage
                .bind_table_request(request.request_id, table, bytes, fence, head.as_ref())
                .await
                .map_err(map_binding)?
        } else if let Some(table) = crate::engine::operation_table_id(&request.operation) {
            let head = match storage.load_table_head(table).await {
                Ok(head) => head,
                Err(StorageError::NotFound) => {
                    return Err(http::failure(crate::protocol::ErrorCode::NotFound));
                }
                Err(_) => return Err(unavailable()),
            };
            if head.state() != TableHeadState::Live {
                return Err(http::failure(crate::protocol::ErrorCode::NotFound));
            }
            if head.fence() != fence {
                return Err(unavailable());
            }
            storage
                .bind_table_request(request.request_id, table, bytes, fence, Some(&head))
                .await
                .map_err(map_binding)?
        } else {
            return Err(invalid());
        };
        let Ok(binding) = crate::cluster::olap::readmit(storage, binding, fence).await? else {
            return Ok(QueueCapture::NoSnapshot);
        };
        if let Some(schema) = binding.admitted_schema() {
            return Ok(QueueCapture::Mutation {
                schema: schema.clone(),
            });
        }
    } else {
        let tables = reader_tables(&request.operation);
        if tables.is_empty() {
            return Ok(QueueCapture::NoSnapshot);
        }
        let pins = pin_at_one_moment(storage, &tables, |table| {
            storage.pin_table_reader(table, fence, nabedra_rt::ids::uuid_v4())
        })
        .await?;
        let tables = pins.iter().map(|pin| {
            Ok(ReadCapture {
                table: pin.snapshot().descriptor.id,
                pin: pin.pin_id(),
                ends_at: pin.expires_at().ok_or_else(unavailable)?,
                index: pin.snapshot().index.clone(),
            })
        });
        return Ok(QueueCapture::Reader {
            tables: tables.collect::<Result<_>>()?,
        });
    }
    Ok(QueueCapture::NoSnapshot)
}

async fn authorize_retained_read(
    storage: &Storage<RuntimeStore>,
    pool: &crate::worker_pool::WorkerPool,
    record: &RequestRecord,
) -> Result<()> {
    use crate::storage::{KeyRange, ObjectAccessError, ObjectKey};
    let operation = crate::protocol::parse_request(&record.body)?.operation;
    if operation.is_mutation() {
        return Ok(());
    }
    let authorize = |key| async move {
        storage
            .authorize_object(&key)
            .await
            .map_err(|error| match error {
                ObjectAccessError::Denied => {
                    http::failure(crate::protocol::ErrorCode::Unauthorized)
                }
                ObjectAccessError::Storage(_) => unavailable(),
            })
    };
    let Some(QueueCapture::Reader { tables }) = queue_capture(record)? else {
        return Ok(());
    };
    for ReadCapture { table, index, .. } in tables {
        authorize(ObjectKey::table_head(table)).await?;
        let root_key = ObjectKey::range_index_page(table, index.root.as_bytes());
        authorize(root_key).await?;
        let root = crate::engine::open_accounted_index(storage, pool, table, &index, true).await?;
        let range = KeyRange {
            lower: None,
            upper: None,
        };
        let mut shards = root.cursor(&range).map_err(|_| unavailable())?;
        while let Some(object) = shards.next_object().await.map_err(|_| unavailable())? {
            authorize(object).await?;
        }
    }
    Ok(())
}

pub(crate) async fn release_pin<B: ObjectStore>(storage: &Storage<B>, table: Uuid, pin: Uuid) {
    if let Err(error) = storage.release_reader_pin(table, pin).await {
        eprintln!("nabedra-db: OLAP reader pin release for {table} will need recovery ({error})");
    }
}

pub(crate) async fn release_capture<B: ObjectStore>(
    storage: &Storage<B>,
    capture: Option<QueueCapture>,
) {
    if let Some(QueueCapture::Reader { tables }) = capture {
        for held in tables {
            release_pin(storage, held.table, held.pin).await;
        }
    }
}
/// A replay at a later term cannot drain a read begun under the pin's
/// original fence. That pin stays for old physical I/O until it ends.
pub(crate) async fn release_settled_capture<B: ObjectStore>(
    storage: &Storage<B>,
    capture: Option<QueueCapture>,
    attempt: CatalogFence,
) {
    if let Some(QueueCapture::Reader { tables }) = capture {
        for held in tables {
            if storage
                .load_reader_pin(held.table, held.pin)
                .await
                .is_ok_and(|active| active.fence() == attempt)
            {
                release_pin(storage, held.table, held.pin).await;
            }
        }
    }
}

/// Longest wait between attempts of one accepted record.
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(30);

/// Capped exponential backoff with full jitter in its upper half. An accepted
/// mutation whose outcome is unknown keeps retrying at this pace until an
/// attempt or a receipt settles it from durable history; the old permanent
/// skip after three failures wedged it until a takeover (SCHED-3).
fn retry_backoff(attempts: u32) -> Duration {
    let base = Duration::from_millis(100)
        .saturating_mul(1u32 << attempts.saturating_sub(1).min(16))
        .min(MAX_RETRY_BACKOFF);
    let half = base.as_millis() as u64 / 2;
    let jitter = (nabedra_rt::ids::uuid_v4().as_u128() % (u128::from(half) + 1)) as u64;
    Duration::from_millis(half + jitter)
}

/// Failed attempts before an accepted read settles with its definite error.
/// Each attempt already retries object GETs (`storage::common::READ_ATTEMPTS`).
/// The backoff before the last attempt totals 1.55-3.1 s, so a short object
/// store or network interruption does not fail a dashboard read, and a
/// persistent fault still settles well inside the 25 s synchronous deadline
/// (DR-3). Mutations never settle here: their failed attempts reconcile.
///
/// While a member does not answer, no read settles. Every attempt fails at once
/// until the control root stops counting on that member, and that says nothing
/// about the read.
const READ_SETTLE_ATTEMPTS: u32 = 6;
/// How long a member may take to show that it answers.
const MEMBER_ANSWER: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, PartialEq, Eq)]
struct AttemptScope {
    fence: CatalogFence,
    membership_revision: u64,
    sequence: u64,
}

impl AttemptScope {
    fn of(record: &RequestRecord) -> Self {
        Self {
            fence: CatalogFence {
                run_id: record.run_id,
                scheduler_term: record.scheduler_term,
            },
            membership_revision: record.membership_revision,
            sequence: record.sequence,
        }
    }

    fn from_binding(binding: super::job::QueueBinding) -> Self {
        Self {
            fence: CatalogFence {
                run_id: binding.run_id,
                scheduler_term: binding.scheduler_term,
            },
            membership_revision: binding.membership_revision,
            sequence: binding.sequence,
        }
    }
}

fn record_attempt_failure(
    queue: &mut RequestQueue,
    retries: &mut BTreeMap<RequestKey, (u32, tokio::time::Instant)>,
    id: &RequestKey,
    attempt: AttemptScope,
    error: crate::protocol::ProtocolError,
) -> Result<Option<RequestRecord>> {
    let Some(current) = queue
        .record(id.clone())
        .filter(|r| AttemptScope::of(r) == attempt)
    else {
        return Ok(None);
    };
    let terminal = current.state.terminal();
    let count = retries
        .get(id)
        .map_or(1, |(count, _)| count.saturating_add(1));
    retries.insert(
        id.clone(),
        (count, nabedra_rt::time::now() + retry_backoff(count)),
    );
    if terminal {
        return Ok(None);
    }
    let record =
        if error.outcome == crate::protocol::Outcome::NotApplied && count >= READ_SETTLE_ATTEMPTS {
            let encoded = crate::api::response::encode_error(Some(id.request_id), error);
            queue.finish_for_replication(id.clone(), encoded.status, encoded.body, now_ms())
        } else {
            queue.transition(id.clone(), RequestState::Reconciling)
        };
    record.map(Some).map_err(|error| error.protocol())
}

/// Records the pump may start now, in acceptance order. Records in backoff
/// are filtered before the slot budget is applied, so neither a failing
/// tenant nor a low storage key can occupy every slot (SCHED-3, SCHED-4).
fn dispatch_candidates<'a>(
    q: &'a RequestQueue,
    active: &BTreeSet<RequestKey>,
    retries: &BTreeMap<RequestKey, (u32, tokio::time::Instant)>,
    now: tokio::time::Instant,
) -> Vec<&'a RequestRecord> {
    let mut candidates = q
        .records()
        .filter(|r| {
            r.accepted
                && (!r.state.terminal() || !q.ready(r.identity()))
                && !active.contains(&r.identity())
                && retries
                    .get(&r.identity())
                    .is_none_or(|(_, until)| *until <= now)
        })
        .collect::<Vec<_>>();
    candidates.sort_unstable_by_key(|r| r.sequence);
    candidates
}

pub(crate) fn now_ms() -> u64 {
    nabedra_rt::time::wall_now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
pub(crate) fn members(root: &Control) -> BTreeSet<Uuid> {
    root.nodes
        .iter()
        .filter(|n| n.state == NodeState::Ready && n.registration == Registration::Verified)
        .map(|n| n.node_id)
        .collect()
}
pub(crate) fn scheduler(root: &Control) -> Result<&Node> {
    let id = root.scheduler.coordinator_node.ok_or_else(unavailable)?;
    root.nodes
        .iter()
        .find(|n| {
            n.node_id == id
                && n.state == NodeState::Ready
                && n.registration == Registration::Verified
        })
        .ok_or_else(unavailable)
}
/// Whether `node` is still the member of `then` that it was, under the same scheduler term.
fn still_member(then: &Control, now: &Control, node: &Node) -> bool {
    now.scheduler.scheduler_term == then.scheduler.scheduler_term
        && now.nodes.iter().any(|current| {
            current.node_id == node.node_id
                && current.incarnation == node.incarnation
                && !matches!(current.state, NodeState::Lost | NodeState::Stopped)
        })
}
/// Asks a worker for the run that it is in. The worker then looks at the control root, too.
pub(crate) async fn probe_queue_run(
    client: &http::HttpClient,
    signer: &http::Signer,
    root: &Control,
    member: &Node,
) -> Result<Uuid> {
    let bytes = serde_json::to_vec(&Command::Run).map_err(|_| invalid())?;
    let bytes =
        queue_transport::exchange_bounded(client, signer, root, member, bytes, 4096).await?;
    match Reply::decode(&bytes, false)? {
        Reply::Run {
            run_id,
            scheduler_term,
        } if scheduler_term <= root.scheduler.scheduler_term && !run_id.is_nil() => Ok(run_id),
        _ => Err(unavailable()),
    }
}

pub(crate) fn coordination_capacity(
    template: &crate::cluster::configuration::Template,
) -> Result<usize> {
    let budget = (template.worker_resources().control_memory_reserve_bytes / 4).min(16 << 20);
    let slots = template
        .execution
        .max_pending_requests
        .min(budget / (64 << 10))
        .min(256);
    if slots == 0 {
        return Err(invalid());
    }
    Ok(slots as usize)
}
pub(crate) fn job_coordination_capacity(
    template: &crate::cluster::configuration::Template,
) -> Result<usize> {
    let slots = coordination_capacity(template)?.max(
        usize::try_from(template.worker_resources().max_threads)
            .map_err(|_| invalid())?
            .checked_mul(2)
            .and_then(|n| n.checked_add(2))
            .ok_or_else(invalid)?,
    );
    if slots > 1024 {
        return Err(invalid());
    }
    Ok(slots)
}
pub(crate) fn outgoing_capacity(
    template: &crate::cluster::configuration::Template,
) -> Result<usize> {
    let slots = (template.worker_resources().control_memory_reserve_bytes / 8 / (32 << 10))
        .min(8192) as usize;
    if slots < 16 {
        return Err(invalid());
    }
    Ok(slots)
}
pub(crate) fn coordination_bytes(
    template: &crate::cluster::configuration::Template,
) -> Result<u64> {
    let bytes = (coordination_capacity(template)? as u64
        + job_coordination_capacity(template)? as u64)
        * (64 << 10)
        + outgoing_capacity(template)? as u64 * (32 << 10);
    if bytes > template.worker_resources().control_memory_reserve_bytes / 2 {
        return Err(invalid());
    }
    Ok(bytes)
}
/// The parts of one write that other machines calculate at the same time: two for each processor of the
/// cluster, as far as this machine has streams for them. A machine that joins never makes a request
/// fail, however many processors the others have.
pub(crate) fn write_width(
    root: &Control,
    own: &crate::cluster::configuration::Template,
) -> Result<usize> {
    let ready = root.nodes.iter().filter(|n| n.state == NodeState::Ready);
    let threads = ready
        .map(|n| n.resources.map_or(n.partition_slots, |r| r.max_threads))
        .fold(0, u64::saturating_add);
    let streams = outgoing_capacity(own)?.saturating_sub(2) / 3;
    Ok(usize::try_from(threads.saturating_mul(2)).map_or(streams, |width| width.min(streams)))
}
pub(crate) fn progress_bytes(template: &crate::cluster::configuration::Template) -> u64 {
    (template.worker_resources().control_memory_reserve_bytes / 8).min(16 << 20)
}
fn limits(worker: &Worker) -> QueueLimits {
    let c = &worker.ready.prepared.input.value.template.execution;
    QueueLimits {
        max_pending_requests: c.max_pending_requests as usize,
        max_queue_bytes_per_replica: c.max_queue_bytes_per_replica as usize,
        max_retained_result_bytes_per_worker: c.max_retained_result_bytes_per_worker as usize,
        result_retention_ms: c.result_retention_ms,
    }
}
impl Worker {
    /// Preserve the original accepted grant until actual terminal settlement.
    /// Polling credentials never enter this map. Expiry is checked even when a
    /// client was retained, so a fresh receipt cannot renew queued work.
    pub(super) async fn queue_data_for_record(
        &self,
        record: &RequestRecord,
    ) -> Result<super::runtime::DataGrant> {
        if let Some(context) = &record.context {
            context
                .validate(now_ms() / 1000)
                .map_err(|_| http::failure(crate::protocol::ErrorCode::Unauthorized))?;
        }
        if let Some(grant) = self
            .queue
            .retained_data
            .lock()
            .unwrap()
            .get(&record.identity())
            .cloned()
        {
            return Ok(grant);
        }
        let grant = self.data_for(record.context.as_ref()).await?;
        if record.state.terminal() {
            return Ok(grant);
        }
        let mut grants = self.queue.retained_data.lock().unwrap();
        Ok(grants.entry(record.identity()).or_insert(grant).clone())
    }
    pub(super) async fn owned_namespace(
        &self,
        root: &Control,
        grant: &super::runtime::DataGrant,
    ) -> Result<LoadedTableNamespace> {
        let storage = grant.storage();
        let fence = self.queue.fence()?;
        if fence.scheduler_term != root.scheduler.scheduler_term {
            return Err(unavailable());
        }
        let loaded = if root.template.mode.is_fixed() {
            storage.load_table_namespace().await
        } else {
            storage
                .initialize_table_namespace(fence, Some(root.cluster_id))
                .await
        }
        .map_err(|_| unavailable())?;
        if loaded.owner_cluster() != Some(root.cluster_id) {
            return Err(http::failure(crate::protocol::ErrorCode::Unauthorized));
        }
        if loaded.fence() != fence {
            if root.template.mode.is_fixed()
                || loaded.fence().scheduler_term >= fence.scheduler_term
            {
                return Err(unavailable());
            }
            let transition = if loaded.fence().run_id == fence.run_id {
                crate::storage::FenceTransition::Takeover
            } else if self.initialization_authorized(fence).await? {
                crate::storage::FenceTransition::ColdStart
            } else {
                return Err(unavailable());
            };
            storage
                .freeze_table_namespace(loaded.fence(), fence, transition)
                .await
                .map_err(|_| unavailable())?;
        } else if !loaded.is_frozen() {
            return Ok(loaded);
        }
        storage
            .recover_table_namespace(fence)
            .await
            .map_err(|_| unavailable())
    }
    /// Begins with an empty queue. What waits in the cluster is on the disks of the machines that
    /// accepted it, and the leader knows it.
    pub(super) async fn initialize_queue(&self) -> Result<()> {
        let end = nabedra_rt::time::now() + START_MAX;
        while nabedra_rt::time::now() < end {
            let started = self.try_initialize_queue();
            if nabedra_rt::time::timeout_at(end, started)
                .await
                .map_err(|_| late_start())??
            {
                return Ok(());
            }
            nabedra_rt::time::sleep(Duration::from_millis(250)).await;
        }
        Err(late_start())
    }

    async fn try_initialize_queue(&self) -> Result<bool> {
        let root = self.root().await?;
        let loaded = self
            .storage
            .load_table_namespace()
            .await
            .map_err(|_| unavailable())?;
        let fence = loaded.fence();
        if loaded.owner_cluster() != Some(root.cluster_id) {
            return Err(unavailable());
        }
        if loaded.is_frozen() || fence.scheduler_term != root.scheduler.scheduler_term {
            return Ok(false);
        }
        self.queue.streams.set_run(fence.run_id, true)?;
        let queue = self.empty_queue(&root, fence)?;
        *self.queue.queue.lock().unwrap() = Some(queue);
        Ok(true)
    }

    fn empty_queue(&self, root: &Control, fence: CatalogFence) -> Result<RequestQueue> {
        let own = self.signer.sender().node_id().ok_or_else(invalid)?;
        RequestQueue::new_olap(
            fence.run_id,
            fence.scheduler_term,
            root.revision,
            limits(self),
            [own].into(),
        )
        .map_err(|error| error.protocol())
    }
    async fn initialization_authorized(&self, fence: CatalogFence) -> Result<bool> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Authorization {
            fence: Option<CatalogFence>,
            initialization_allowed: bool,
        }
        for endpoint in self.api_urls() {
            let request = Request::builder()
                .method("GET")
                .uri(format!(
                    "{}/internal/v1/queue/run",
                    endpoint.trim_end_matches('/')
                ))
                .header("connection", "close")
                .header(
                    "authorization",
                    format!(
                        "Bearer {}",
                        self.ready.prepared.input.value.enrollment_token
                    ),
                )
                .body(Body::empty())
                .map_err(|_| invalid())?;
            if let Ok(response) = self
                .api_client
                .request(request, nabedra_rt::time::now() + Duration::from_secs(5))
                .await
            {
                if response.status() != 200 {
                    continue;
                }
                let length = http::framing(response.headers(), 4096, false)?.ok_or_else(invalid)?;
                let body = http::read_small(
                    response.into_body(),
                    length,
                    nabedra_rt::time::now() + Duration::from_secs(5),
                )
                .await?;
                let value: Authorization = serde_json::from_slice(&body).map_err(|_| invalid())?;
                if value.fence == Some(fence) && value.initialization_allowed {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
    pub(super) async fn mark_reconciling(
        &self,
        id: RequestKey,
        binding: super::job::QueueBinding,
    ) -> Result<()> {
        let attempt = AttemptScope::from_binding(binding);
        let _change = self.queue.lock_changes().await;
        let root = self.root().await?;
        if root.scheduler.scheduler_term != attempt.fence.scheduler_term
            || !self.owns_queue_scheduler(&root)
        {
            return Ok(());
        }
        let record = {
            let mut lock = self.queue.queue.lock().unwrap();
            let q = lock.as_mut().ok_or_else(unavailable)?;
            match q
                .record(id.clone())
                .filter(|record| AttemptScope::of(record) == attempt)
            {
                Some(record) if record.state.terminal() => return Ok(()),
                Some(record) if record.state == RequestState::Reconciling => record.clone(),
                Some(_) => q
                    .transition(id, RequestState::Reconciling)
                    .map_err(|e| e.protocol())?,
                None => return Err(unavailable()),
            }
        };
        self.confirm(record)?;
        self.queue.changed.notify_waiters();
        Ok(())
    }
    async fn queue_exchange(
        &self,
        root: &Control,
        node: &Node,
        command: &Command,
    ) -> Result<Reply> {
        // A machine that is gone may never close its connections. Whoever waits for its answer
        // holds up the queue, so the wait ends when the control root no longer counts on it.
        let gone = async {
            loop {
                nabedra_rt::time::sleep(PRESENCE_INTERVAL).await;
                if let Ok(current) = self.root().await
                    && !still_member(root, &current, node)
                {
                    return;
                }
            }
        };
        tokio::select! {
            biased;
            reply = self.queue_exchange_unwatched(root, node, command) => reply,
            _ = gone => Err(unavailable()),
        }
    }
    /// Whether a machine that the control root counts on does not answer.
    async fn member_is_silent(&self, root: &Control) -> bool {
        let own = self.signer.sender().node_id();
        let ready = members(root);
        let answers = root
            .nodes
            .iter()
            .filter(|n| ready.contains(&n.node_id) && Some(n.node_id) != own)
            .map(|node| async move {
                let asked = self.queue_exchange(root, node, &Command::Run);
                match nabedra_rt::time::timeout(MEMBER_ANSWER, asked).await {
                    Ok(Ok(Reply::Error { error }) | Err(error)) => {
                        error.code != crate::protocol::ErrorCode::StorageUnavailable
                    }
                    Ok(Ok(_)) => true,
                    Err(_) => false,
                }
            })
            .collect::<Vec<_>>();
        futures_util::future::join_all(answers)
            .await
            .contains(&false)
    }
    async fn queue_exchange_unwatched(
        &self,
        root: &Control,
        node: &Node,
        command: &Command,
    ) -> Result<Reply> {
        let class = queue_transport::command_class(command.name())?;
        let encoded = queue_transport::encoded_len(command, queue_transport::MAX_BYTES)?;
        // How long these answers are is known only when they arrive.
        let is_read = matches!(command, Command::Kept { .. } | Command::Take { .. });
        let response_cap = if is_read {
            queue_transport::MAX_BYTES
        } else {
            64 << 10
        };
        let eager_reply_bytes = if is_read { 0 } else { response_cap as u64 };
        let budget = encoded as u64 + eager_reply_bytes + 128 * 1024;
        let _staging = if class == "bootstrap" {
            self.control_budget.charge_memory(0, budget)?
        } else if class == "progress" || class == "receipt" && budget <= 256 << 10 {
            self.progress_budget.charge_memory(0, budget)?
        } else {
            self.cpu.scheduler().charge_memory(0, budget)?
        };
        let body = queue_transport::encode_exact(command, encoded)?;
        let (bytes, _reply_charge) = queue_transport::exchange_accounted(
            &self.client,
            &self.signer,
            root,
            node,
            body,
            response_cap,
            Some(class),
            |length| {
                if is_read {
                    // Reserve both the wire buffer and the decoded answer before reading the body.
                    self.control_budget
                        .charge_memory(0, 2 * length as u64)
                        .map(Some)
                } else {
                    Ok(None)
                }
            },
        )
        .await?;
        Reply::decode(&bytes, matches!(command, Command::Lookup { .. }))
    }
    /// Brings this worker into the term of the control root. The leader keeps its reads, and finds the
    /// accepted work of the cluster on the disks of the machines. The others have an empty queue.
    async fn refresh_queue(&self, root: &Control) -> Result<()> {
        let fence = match self.queue.current_fence(root) {
            Some(fence) => fence,
            None => {
                let catalog = self
                    .storage
                    .load_table_namespace()
                    .await
                    .map_err(|_| unavailable())?;
                if catalog.is_frozen()
                    || catalog.owner_cluster() != Some(root.cluster_id)
                    || catalog.fence().scheduler_term != root.scheduler.scheduler_term
                {
                    return Err(unavailable());
                }
                self.queue.observe_fence(catalog.fence());
                catalog.fence()
            }
        };
        if (self.queue.latest.lock().unwrap().as_ref())
            .is_some_and(|known| known.revision > root.revision)
        {
            // Somebody else already followed a later one.
            return match self.queue.fence()? == fence {
                true => Ok(()),
                false => Err(unavailable()),
            };
        }
        let own = self.signer.sender().node_id().ok_or_else(invalid)?;
        let leads = self.owns_queue_scheduler(root);
        let now = members(root);
        {
            let mut lock = self.queue.queue.lock().unwrap();
            let q = lock.as_mut().ok_or_else(unavailable)?;
            if q.run_id() != fence.run_id || q.scheduler_term() > fence.scheduler_term {
                return Err(unavailable());
            }
            let mut workers = self.queue.workers.lock().unwrap();
            let new_term = q.scheduler_term() != fence.scheduler_term;
            if new_term && !leads {
                *q = self.empty_queue(root, fence)?;
                self.queue.retained_data.lock().unwrap().clear();
                self.queue.first_seen.lock().unwrap().clear();
                self.queue.retries.lock().unwrap().clear();
            } else if new_term
                || !now.is_superset(&workers) && root.revision > q.membership_revision()
            {
                if new_term {
                    let dropped = q.forget(|record| {
                        !record.accepted || !record.state.terminal() && is_change(record)
                    });
                    for key in dropped {
                        self.queue.forget_proposal(&key);
                    }
                }
                q.takeover_in_place(fence.scheduler_term, root.revision, [own].into())
                    .map_err(|error| error.protocol())?;
                let again: Vec<_> = (q.records())
                    .filter(|record| record.accepted)
                    .map(|record| (record.identity(), record.version))
                    .collect();
                for (key, version) in again {
                    q.acknowledge_version(key, version, own)
                        .map_err(|error| error.protocol())?;
                }
                // A part that ran on a machine that left begins again, and at once.
                self.queue.retries.lock().unwrap().clear();
            }
            *workers = now;
        }
        self.queue.copies.lead(leads.then_some(fence));
        self.queue.follow(root);
        Ok(())
    }

    /// The machines as the leader sees them now. Nothing when this one doesn't lead.
    fn view(&self) -> Option<View> {
        let root = self.queue.latest.lock().unwrap().clone()?;
        let fence = self.queue.fence().ok()?;
        if !self.owns_queue_scheduler(&root)
            || fence.scheduler_term != root.scheduler.scheduler_term
        {
            return None;
        }
        let ready = members(&root);
        let machines = root
            .nodes
            .iter()
            .filter(|node| ready.contains(&node.node_id))
            .map(|node| {
                Some(Machine {
                    node: node.node_id,
                    incarnation: node.incarnation?,
                    zone: node.zone.clone(),
                    answers: (self.seat.as_ref())
                        .is_none_or(|seat| seat.directory.answers(node.node_id)),
                })
            });
        Some(View {
            fence,
            own: self.signer.sender().node_id()?,
            machines: machines.collect::<Option<_>>()?,
        })
    }

    /// Notes a step of a request that this worker leads. Nobody else has to know it: how a change
    /// ended is in the bucket, and a read can be asked again.
    fn confirm(&self, record: RequestRecord) -> Result<RequestRecord> {
        let own = self.signer.sender().node_id().ok_or_else(invalid)?;
        let key = record.identity();
        let record = {
            let mut lock = self.queue.queue.lock().unwrap();
            let q = lock.as_mut().ok_or_else(unavailable)?;
            let record = q
                .acknowledge_version(key.clone(), record.version, own)
                .map_err(|error| error.protocol())?;
            if record.state.terminal() {
                q.release_terminal_reservation(&key, record.version);
            }
            record
        };
        if record.state.terminal() {
            self.queue.retained_data.lock().unwrap().remove(&key);
            self.queue.copies.end(&key);
        }
        Ok(record)
    }

    /// Makes a proposal accepted work: a change once its copies are on disks, a read at once.
    async fn accept(
        self: &Arc<Self>,
        record: RequestRecord,
    ) -> std::result::Result<RequestRecord, TooFew> {
        if record.accepted {
            return Ok(record);
        }
        if is_change(&record) {
            let view = self.view().ok_or(TooFew::Stale)?;
            let work = Arc::new(Work {
                key: record.identity(),
                digest: record.digest.clone(),
                context: record.context.clone(),
                body: record.body.clone(),
            });
            let reach = Arc::new(Others(self.clone()));
            self.queue.copies.place(&reach, &view, &work).await?;
        }
        let key = record.identity();
        let record = match self.confirm(record) {
            Ok(record) => record,
            // Somebody else who waited for the same copies was faster.
            Err(_) => (self.queue.record(key).ok())
                .filter(|record| record.accepted)
                .ok_or(TooFew::Stale)?,
        };
        self.queue.changed.notify_waiters();
        Ok(record)
    }

    /// Goes on with work that another leader accepted, or that this one did before it started again.
    async fn revive(self: &Arc<Self>, work: Arc<Work>) -> Found {
        self.try_revive(&work).await.unwrap_or(Found::Later)
    }

    async fn try_revive(self: &Arc<Self>, work: &Work) -> Result<Found> {
        let is_whole = crate::protocol::parse_request(&work.body).is_ok_and(|request| {
            request.operation.is_mutation()
                && RequestKey::new(request.request_id, work.context.as_ref()).as_ref()
                    == Ok(&work.key)
        });
        if !is_whole || http::digest(&work.body) != work.digest {
            return Ok(Found::Over);
        }
        let known = |record: &RequestRecord| {
            if record.digest != work.digest || record.accepted {
                Found::Taken
            } else {
                Found::Later
            }
        };
        if let Ok(record) = self.queue.record(work.key.clone()) {
            return Ok(known(&record));
        }
        let fence = self.queue.fence()?;
        let grant = match &work.context {
            Some(context) => match self.open_database(context.clone()).await {
                Ok(grant) => Some(grant),
                // The right to do it has ended. Whoever asks for the outcome brings a new one.
                Err(error) if error.code == crate::protocol::ErrorCode::Unauthorized => None,
                Err(error) => return Err(error),
            },
            None => None,
        };
        let capture = if work.context.is_some() && grant.is_none() {
            QueueCapture::NoSnapshot
        } else {
            let storage = (grant.as_ref()).map_or_else(|| self.storage.clone(), |g| g.storage());
            if let Some(grant) = &grant {
                let root = self.root().await?;
                self.owned_namespace(&root, grant).await?;
            }
            if !still_wanted(&storage, work, fence).await? {
                return Ok(Found::Over);
            }
            capture_request(&storage, fence, &work.body).await?
        };
        let record = {
            let _serial = self.queue.lock_changes().await;
            if self.queue.fence()? != fence {
                return Err(unavailable());
            }
            if let Ok(record) = self.queue.record(work.key.clone()) {
                return Ok(known(&record));
            }
            self.propose(
                &work.key,
                work.body.clone(),
                work.context.clone(),
                Some(&capture),
            )?
        };
        if let Some(grant) = grant {
            let mut grants = self.queue.retained_data.lock().unwrap();
            grants.entry(record.identity()).or_insert(grant);
        }
        // From here on it is looked after like any other work, also when a copy is missing.
        let _ = self.accept(record).await;
        Ok(Found::Taken)
    }

    fn propose(
        &self,
        key: &RequestKey,
        body: Vec<u8>,
        context: Option<crate::storage::context::RequestContext>,
        capture: Option<&QueueCapture>,
    ) -> Result<RequestRecord> {
        let metadata = capture
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|_| invalid())?;
        let record = {
            let mut queue = self.queue.queue.lock().unwrap();
            let q = queue.as_mut().ok_or_else(unavailable)?;
            let mut record = q
                .propose_with_context(body, context, now_ms())
                .map_err(|error| error.protocol())?;
            if let Some(metadata) = metadata {
                // This successor is still unaccepted. Every later step carries the capture.
                let initial = record.version;
                record.version += 1;
                record.pinned_catalog = Some(metadata);
                if let Err(error) = q.install(record.clone()) {
                    let _ = q.discard_unaccepted(key.clone(), initial);
                    return Err(error.protocol());
                }
            }
            record
        };
        (self.queue.first_seen.lock().unwrap())
            .entry(key.clone())
            .or_insert(now_ms());
        Ok(record)
    }

    /// Looks after the copies of accepted work while this worker leads.
    async fn tend_copies(self: Arc<Self>, mut stop: tokio::sync::watch::Receiver<bool>) {
        use futures_util::StreamExt;
        const TICK: Duration = Duration::from_millis(100);
        let reach = Arc::new(Others(self.clone()));
        let copies = &self.queue.copies;
        let looking = async {
            loop {
                match self.view().filter(|view| !copies.knows_all(view)) {
                    Some(view) => {
                        let decide = |work| self.revive(work);
                        copies.look(&reach, &view, decide).await;
                        if !copies.knows_all(&view) {
                            nabedra_rt::time::sleep(5 * TICK).await;
                        }
                    }
                    None => nabedra_rt::time::sleep(TICK).await,
                }
            }
        };
        let repairing = async {
            loop {
                nabedra_rt::time::sleep(TICK).await;
                let Some(view) = self.view() else { continue };
                let short = copies.short(&view);
                let repaired: Vec<bool> = futures_util::stream::iter(short)
                    .map(|key| self.repair(&reach, &view, key))
                    .buffer_unordered(REPLICA_EXCHANGES)
                    .collect()
                    .await;
                if repaired.contains(&false) {
                    nabedra_rt::time::sleep(10 * TICK).await;
                }
            }
        };
        tokio::select! {
            _ = stop.changed() => {}
            _ = looking => {}
            _ = repairing => {}
            _ = copies.let_go_of_ended(&reach, || self.view()) => {}
        }
    }

    /// Whether the work has all its copies again, or ended.
    async fn repair(self: &Arc<Self>, reach: &Arc<Others>, view: &View, key: RequestKey) -> bool {
        let Ok(record) = self.queue.record(key.clone()) else {
            self.queue.copies.end(&key);
            return true;
        };
        if record.state.terminal() {
            return true;
        }
        if !record.accepted {
            return self.accept(record).await.is_ok();
        }
        let work = Arc::new(Work {
            key,
            digest: record.digest,
            context: record.context,
            body: record.body,
        });
        self.queue.copies.place(reach, view, &work).await.is_ok()
    }

    fn reply_working_bytes(&self, command: &Command) -> u64 {
        let bytes = match command {
            // The disk gets it in one piece.
            Command::Keep { work, .. } => work.0.body.len().saturating_mul(2),
            Command::Take { .. } => 1 << 20,
            Command::Submit { body, context } => body
                .len()
                .saturating_add(
                    context
                        .as_ref()
                        .and_then(|c| serde_json::to_vec(c).ok())
                        .map_or(0, |v| v.len()),
                )
                .saturating_mul(32),
            Command::Lookup {
                request_id,
                context,
                ..
            } => self
                .queue
                .queue
                .lock()
                .unwrap()
                .as_ref()
                .and_then(|q| {
                    RequestKey::new(*request_id, context.as_ref())
                        .ok()
                        .and_then(|key| q.record(key))
                })
                .and_then(|r| r.response_body.as_ref())
                .map_or(0, |body| body.len().saturating_mul(32)),
            _ => 0,
        };
        (bytes as u64).saturating_add(64 << 10)
    }
    pub(super) async fn queue_command(
        self: &Arc<Self>,
        root: &Control,
        sender: Option<Uuid>,
        command: Command,
    ) -> Result<Reply> {
        match command {
            Command::Stats => {
                let q = self.queue.queue.lock().unwrap();
                let q = q.as_ref().ok_or_else(unavailable)?;
                let now = now_ms();
                let mut first = self.queue.first_seen.lock().unwrap();
                let mut oldest = 0;
                for record in q.records().filter(|r| r.accepted && !r.state.terminal()) {
                    let seen = first.entry(record.identity()).or_insert(now);
                    oldest = oldest.max(now.saturating_sub(*seen));
                }
                first.retain(|id, _| q.record(id.clone()).is_some_and(|r| !r.state.terminal()));
                let (queue_bytes, result_bytes) = q.charged_bytes();
                Ok(Reply::Stats {
                    pending: q.pending() as u64,
                    running: self.queue.active.lock().unwrap().len() as u64,
                    oldest_wait_ms: oldest,
                    queue_bytes: queue_bytes as u64,
                    result_bytes: result_bytes as u64,
                })
            }
            Command::Occupancy => Ok(Reply::Occupancy {
                occupancy: self.occupancy()?,
            }),
            Command::Seal => {
                if sender.is_some()
                    || Some(scheduler(root)?.node_id) != self.signer.sender().node_id()
                {
                    return Err(unavailable());
                }
                let stream_view = self.recover_streams_before_handoff(root).await?;
                // Handoffs lock streams before the ordinary queue so a
                // pending replica ACK leaves ordinary operations free to run.
                let stream_seal = self.queue.lock_stream_changes().await;
                let seal = self.queue.lock_changes().await;
                self.verify_stream_handoff(stream_view).await?;
                let token = self.queue.retain_seal(seal, stream_seal);
                Ok(Reply::Joined { token })
            }
            Command::Unseal { token } => {
                if sender.is_some() {
                    return Err(http::failure(crate::protocol::ErrorCode::Unauthorized));
                }
                self.refresh_queue(root).await?;
                self.queue
                    .seals
                    .lock()
                    .unwrap()
                    .remove(&token)
                    .ok_or_else(invalid)?;
                self.queue.changed.notify_waiters();
                Ok(Reply::Joined { token })
            }
            Command::Run => {
                let fence = self.queue.fence()?;
                Ok(Reply::Run {
                    run_id: fence.run_id,
                    scheduler_term: fence.scheduler_term,
                })
            }
            Command::Keep { fence, work } => {
                validate_context_mode(root, work.0.context.as_ref(), 0)?;
                self.check_leader(root, sender, fence).await?;
                Ok(match self.queue.copies.shelf().keep(fence, &work.0).await {
                    Ok(()) => Reply::Done,
                    Err(NoRoom::Broken) => return Err(unavailable()),
                    Err(why) => Reply::Refused {
                        full: why == NoRoom::Full,
                    },
                })
            }
            Command::Kept { fence, after } => {
                self.check_leader(root, sender, fence).await?;
                let shelf = self.queue.copies.shelf();
                let (names, done) =
                    (shelf.kept(fence, after.as_ref()).await).map_err(|_| unavailable())?;
                Ok(Reply::Names { names, done })
            }
            Command::Take { named } => {
                self.check_leader(root, sender, self.queue.fence()?).await?;
                let work = self.queue.copies.shelf().take(&named).await;
                Ok(Reply::Work {
                    work: work.map(Box::new),
                })
            }
            Command::LetGo { which } => {
                self.check_leader(root, sender, self.queue.fence()?).await?;
                (self.queue.copies.shelf().let_go(&which).await).map_err(|_| unavailable())?;
                Ok(Reply::Done)
            }
            Command::Submit { body, context } => {
                // Validate the exact original operation before touching customer
                // storage, including on a forged trusted-peer submission.
                crate::protocol::parse_request(&body)?;
                validate_context_mode(root, context.as_ref(), now_ms() / 1000)?;
                if sender.is_some()
                    || Some(scheduler(root)?.node_id) != self.signer.sender().node_id()
                {
                    return Err(unavailable());
                }
                let _ = self.queue.reap_timed_seals();
                let fresh_grant = if let Some(context) = context.as_ref() {
                    let grant = self.open_database(context.clone()).await?;
                    self.owned_namespace(root, &grant).await?;
                    Some(grant)
                } else {
                    None
                };
                let fresh_context = context.clone();
                let parsed = crate::protocol::parse_request(&body)?;
                let key =
                    RequestKey::new(parsed.request_id, context.as_ref()).map_err(|_| invalid())?;
                let data = fresh_grant
                    .as_ref()
                    .map(|grant| grant.storage())
                    .unwrap_or_else(|| self.storage.clone());
                if self.queue.fence()?.scheduler_term != root.scheduler.scheduler_term {
                    // The cluster changed while this worker had nothing to do.
                    let _serial = self.queue.lock_changes().await;
                    self.refresh_queue(root).await?;
                }
                let fence = self.queue.fence()?;
                let ready = data
                    .load_table_namespace()
                    .await
                    .map_err(|_| unavailable())?;
                if ready.is_frozen()
                    || ready.owner_cluster() != Some(root.cluster_id)
                    || ready.fence() != fence
                    || fence.scheduler_term != root.scheduler.scheduler_term
                {
                    return Err(unavailable());
                }
                let existed = self.queue.record(key.clone()).ok();
                let mut capture = if existed.is_none() {
                    Some(capture_request(&data, fence, &body).await?)
                } else {
                    None
                };
                // Capture may wait on customer storage. Enter the global seal
                // only to verify authority and install the prepared record.
                let _serial = self.queue.lock_changes().await;
                if let Err(error) = self.refresh_queue(root).await {
                    release_capture(&data, capture).await;
                    return Err(error);
                }
                if self.queue.fence()? != fence {
                    release_capture(&data, capture).await;
                    return Err(unavailable());
                }
                if self.queue.record(key.clone()).is_ok() {
                    release_capture(&data, capture.take()).await;
                } else if capture.is_none() {
                    // A read receipt expired between capture and install. A
                    // fresh submission will allocate a new snapshot lifetime.
                    return Err(unavailable());
                }
                let proposal = self.propose(&key, body, context, capture.as_ref());
                let record = match proposal {
                    Ok(record) => record,
                    Err(error) => {
                        release_capture(&data, capture).await;
                        return Err(error);
                    }
                };
                if !record.state.terminal() {
                    if let Some(grant) = fresh_grant {
                        let existing = self
                            .queue
                            .retained_data
                            .lock()
                            .unwrap()
                            .contains_key(&record.identity());
                        if !existing && record.context == fresh_context {
                            self.queue
                                .retained_data
                                .lock()
                                .unwrap()
                                .insert(record.identity(), grant);
                        } else {
                            // Free the transient fresh authorization client
                            // before recreating an original accepted snapshot.
                            drop(grant);
                            if !existing {
                                self.queue_data_for_record(&record).await?;
                            }
                        }
                    }
                }
                drop(_serial);
                // Everybody else goes on while the copies of this one are made.
                let version = record.version;
                match self.accept(record).await {
                    Ok(record) => Ok(Reply::Record { record }),
                    Err(TooFew::Full) => {
                        let mut lock = self.queue.queue.lock().unwrap();
                        let q = lock.as_mut().ok_or_else(unavailable)?;
                        if q.discard_unaccepted(key.clone(), version).is_ok() {
                            self.queue.forget_proposal(&key);
                        }
                        Err(crate::request_queue::QueueError::Overloaded.protocol())
                    }
                    Err(TooFew::Stale | TooFew::Unknown) => {
                        Err(crate::protocol::ProtocolError::new(
                            crate::protocol::ErrorCode::OutcomeUnknown,
                            "it isn't known yet whether the request was accepted; send it again with the same identity and body",
                            crate::protocol::Outcome::Unknown,
                        ))
                    }
                }
            }
            Command::Lookup {
                run_id,
                request_id,
                context,
            } => {
                validate_context_mode(root, context.as_ref(), now_ms() / 1000)?;
                let key = RequestKey::new(request_id, context.as_ref()).map_err(|_| invalid())?;
                let fresh_grant = match context {
                    Some(context) => Some(self.open_database(context).await?),
                    None => None,
                };
                let storage = fresh_grant
                    .as_ref()
                    .map(|g| g.storage())
                    .unwrap_or_else(|| self.storage.clone());
                let loaded = storage
                    .load_table_namespace()
                    .await
                    .map_err(|_| unavailable())?;
                if loaded.owner_cluster() != Some(root.cluster_id) {
                    return Err(http::failure(crate::protocol::ErrorCode::Unauthorized));
                }
                if loaded.is_frozen() {
                    return Err(unavailable());
                }
                let current = self.queue.fence()?;
                if current.scheduler_term != root.scheduler.scheduler_term
                    || !self.owns_queue_scheduler(root)
                {
                    return Err(unavailable());
                }
                let result = {
                    let q = self.queue.queue.lock().unwrap();
                    let q = q.as_ref().ok_or_else(unavailable)?;
                    if run_id == q.run_id()
                        && q.record(key.clone())
                            .is_some_and(|r| r.state.terminal() && !r.result_expired)
                        && !q.ready(key.clone())
                    {
                        Ok(Receipt {
                            run_id,
                            request_id,
                            state: RequestState::Reconciling,
                            result: None,
                            error: None,
                        })
                    } else {
                        q.lookup(run_id, key.clone(), now_ms())
                    }
                };
                // Fresh receipt grants can reconcile a commit even when the
                // immutable accepted snapshot expired and attempts have paused.
                if result.as_ref().is_ok_and(|receipt| {
                    matches!(
                        receipt.state,
                        RequestState::Reconciling | RequestState::Committing
                    )
                }) {
                    let observed = self.queue.record(key.clone())?;
                    if let Some(decision) =
                        crate::cluster::olap::decision(&storage, request_id, Some(&observed.body))
                            .await?
                    {
                        let receipt = decision_receipt(run_id, request_id, &decision)?;
                        let finished = {
                            let mut lock = self.queue.queue.lock().unwrap();
                            settle_reconciled_decision(
                                lock.as_mut().ok_or_else(unavailable)?,
                                &observed,
                                &decision,
                                now_ms(),
                            )
                            .map_err(|e| e.protocol())?
                        };
                        self.confirm(finished)?;
                        return Ok(Reply::Receipt { receipt });
                    }
                }
                match result {
                    Ok(receipt) => {
                        if fresh_grant.is_some() && receipt.state == RequestState::Succeeded {
                            let record = self.queue.record(key.clone())?;
                            nabedra_rt::time::timeout(
                                Duration::from_secs(30),
                                authorize_retained_read(&storage, &self.cpu, &record),
                            )
                            .await
                            .map_err(|_| unavailable())??;
                        }
                        Ok(Reply::Receipt { receipt })
                    }
                    Err(error)
                        if matches!(
                            error,
                            crate::request_queue::QueueError::Abandoned
                                | crate::request_queue::QueueError::NotFound
                        ) =>
                    {
                        // OLAP-2: `abandoned` needs a root fenced by the current
                        // run, so that no PUT of the request's run can still
                        // apply. Fence it first, as dispatch does; without that
                        // proof the receipt stays retryable.
                        if error == crate::request_queue::QueueError::Abandoned {
                            let current = self.queue.fence()?;
                            if loaded.fence() != current {
                                let grant = fresh_grant.as_ref().ok_or_else(unavailable)?;
                                if self.owned_namespace(root, grant).await?.fence() != current {
                                    return Err(unavailable());
                                }
                            }
                        }
                        let observed = (run_id == current.run_id)
                            .then(|| self.queue.record(key.clone()).ok())
                            .flatten();
                        let body = observed
                            .as_ref()
                            .filter(|record| !record.body.is_empty())
                            .map(|r| r.body.as_slice());
                        if let Some(d) =
                            crate::cluster::olap::decision(&storage, request_id, body).await?
                        {
                            if run_id == self.queue.fence()?.run_id
                                && observed
                                    .as_ref()
                                    .is_some_and(|r| d.request_sha256 != r.digest)
                            {
                                return Err(http::failure(crate::protocol::ErrorCode::Conflict));
                            }
                            return Ok(Reply::Receipt {
                                receipt: decision_receipt(run_id, request_id, &d)?,
                            });
                        }
                        if error == crate::request_queue::QueueError::Abandoned {
                            return Ok(Reply::Receipt {
                                receipt: Receipt {
                                    run_id,
                                    request_id,
                                    state: RequestState::Abandoned,
                                    result: None,
                                    error: None,
                                },
                            });
                        }
                        // A change that was sent, and this leader has nothing about it.
                        match storage.load_table_request(request_id).await {
                            Ok(_) => {}
                            Err(StorageError::NotFound) => return Err(error.protocol()),
                            Err(_) => return Err(unavailable()),
                        }
                        if self
                            .view()
                            .is_none_or(|view| !self.queue.copies.knows_all(&view))
                        {
                            return Ok(Reply::Receipt {
                                receipt: Receipt {
                                    run_id,
                                    request_id,
                                    state: RequestState::Reconciling,
                                    result: None,
                                    error: None,
                                },
                            });
                        }
                        Err(crate::protocol::ProtocolError::new(
                            crate::protocol::ErrorCode::OutcomeUnknown,
                            "the machines that had this request are gone; ask again later, or send it again with the same identity and body",
                            crate::protocol::Outcome::Unknown,
                        ))
                    }
                    Err(error) => Err(error.protocol()),
                }
            }
        }
    }
    /// Whether the one who asks is the leader that the control root and the bucket name.
    async fn check_leader(
        &self,
        root: &Control,
        sender: Option<Uuid>,
        fence: CatalogFence,
    ) -> Result<()> {
        if sender != Some(scheduler(root)?.node_id) {
            return Err(http::failure(crate::protocol::ErrorCode::Unauthorized));
        }
        if fence.scheduler_term != root.scheduler.scheduler_term {
            return Err(unavailable());
        }
        // The fence of a term is written once, after the control root moved to that term, and only a
        // later term replaces it. So one read of the bucket is enough for each term.
        if self.queue.current_fence(root) != Some(fence) {
            self.refresh_queue(root).await?;
            if self.queue.fence()? != fence {
                return Err(unavailable());
            }
        }
        Ok(())
    }

    pub(super) fn owns_queue_scheduler(&self, root: &Control) -> bool {
        let sender = self.signer.sender();
        scheduler(root).is_ok_and(|node| {
            Some(node.node_id) == sender.node_id()
                && node.incarnation == sender.incarnation()
                && node.session.as_ref().map(|session| session.id) == sender.session_id()
        })
    }

    async fn scoped_maintenance(
        self: Arc<Self>,
        mut stop: tokio::sync::watch::Receiver<bool>,
        mut cursor: crate::cluster::olap::MaintenanceCursor,
    ) {
        let mut scope = None;
        while !*stop.borrow() {
            tokio::select! {
                _ = stop.changed() => break,
                _ = nabedra_rt::time::sleep(Duration::from_secs(2)) => {}
            }
            let root = tokio::select! {
                _ = stop.changed() => break,
                root = self.root() => root,
            };
            let Ok(root) = root else { continue };
            if !self.owns_queue_scheduler(&root) {
                continue;
            }
            let context = {
                let queue = self.queue.queue.lock().unwrap();
                queue.as_ref().and_then(|q| {
                    q.records()
                        .filter_map(|record| {
                            let context = record.context.as_ref()?;
                            let identity = context.storage_key().ok()?;
                            if context.validate(now_ms() / 1000).is_err()
                                || scope.as_ref().is_some_and(|last| {
                                    &identity < last || (&identity == last && cursor.complete())
                                })
                            {
                                return None;
                            }
                            Some((identity, context))
                        })
                        .min_by(|(a, _), (b, _)| a.cmp(b))
                        .map(|(key, context)| (key, context.clone()))
                })
            };
            let Some((key, context)) = context else {
                scope = None;
                cursor.reset();
                continue;
            };
            if scope.as_ref() != Some(&key) {
                cursor.reset();
            }
            scope = Some(key);
            let page = async {
                let grant = self
                    .open_database(context)
                    .await
                    .map_err(|_| StorageError::Unavailable)?;
                let namespace = self
                    .owned_namespace(&root, &grant)
                    .await
                    .map_err(|_| StorageError::Unavailable)?;
                let store = grant.storage();
                crate::cluster::olap::sweep_page(
                    &store,
                    Some(root.cluster_id),
                    namespace.fence(),
                    &mut cursor,
                )
                .await
            };
            let swept = tokio::select! {
                _ = stop.changed() => break,
                swept = page => swept,
            };
            match swept {
                Ok(_) => {}
                Err(StorageError::Conflict) => cursor.reset(),
                Err(error) => eprintln!("nabedra-db: OLAP scoped maintenance will retry ({error})"),
            }
        }
    }

    /// Follows the control root for a while. What makes a worker look is a request, whoever sends
    /// it, so a cluster without requests does not ask the bucket.
    pub(super) fn stir(&self) {
        *self.queue.stirred.lock().unwrap() = nabedra_rt::time::now();
        self.queue.changed.notify_waiters();
    }

    /// Whether this worker can wait for the next request before it reads the control root again.
    fn rests(&self, looked: tokio::time::Instant) -> bool {
        let stirred = *self.queue.stirred.lock().unwrap();
        self.queue.settled.load(Ordering::Acquire)
            && nabedra_rt::time::elapsed(stirred) >= STIRRED
            && nabedra_rt::time::elapsed(looked) < crate::cluster::leading::LOOK_ANYWAY
            && self.queue.streams.is_idle()
            && self.queue.seals.lock().unwrap().is_empty()
            && self.queue.active.lock().unwrap().is_empty()
            && self.queue.queue.lock().unwrap().as_ref().is_some_and(|q| {
                q.pending() == 0
                    && q.records()
                        .all(|record| record.state.terminal() && q.ready(record.identity()))
            })
            && self.queue.copies.is_idle()
            && self
                .view()
                .is_none_or(|view| self.queue.copies.knows_all(&view))
    }

    /// Whether the root counts on this worker, and its queue is in the term of the root.
    fn is_settled(&self, root: &Control) -> bool {
        let own = self.signer.sender().node_id();
        own.is_some_and(|own| members(root).contains(&own))
            && scheduler(root).is_ok()
            && self
                .queue
                .fence()
                .is_ok_and(|fence| fence.scheduler_term == root.scheduler.scheduler_term)
    }

    /// Waits until this worker is in the term of the root, if the cluster changed while it had
    /// nothing to do.
    pub(super) async fn caught_up(&self, root: &Control) {
        let end = nabedra_rt::time::now() + Duration::from_secs(3);
        while !self.is_settled(root) && nabedra_rt::time::now() < end {
            nabedra_rt::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Extends the pins of the reads that this worker accepted and has not finished, those that
    /// wait included. Without unfinished reads it asks the bucket for nothing.
    async fn extend_pins(self: Arc<Self>, mut stop: tokio::sync::watch::Receiver<bool>) {
        use crate::storage::{EXTEND_BELOW_MS, StorageError};
        use futures_util::StreamExt;
        let mut ends = BTreeMap::new();
        loop {
            tokio::select! {
                _ = stop.changed() => return,
                _ = nabedra_rt::time::sleep(Duration::from_secs(5)) => {}
            }
            if !self.queue.owner.load(Ordering::Acquire) {
                ends.clear();
                continue;
            }
            let unfinished: Vec<_> = {
                let queue = self.queue.queue.lock().unwrap();
                queue
                    .iter()
                    .flat_map(|q| q.records())
                    .filter(|record| record.accepted && !record.state.terminal())
                    .filter_map(|record| match queue_capture(record) {
                        Ok(Some(QueueCapture::Reader { tables })) => {
                            Some((tables, record.identity()))
                        }
                        _ => None,
                    })
                    .flat_map(|(tables, id)| {
                        tables
                            .into_iter()
                            .map(move |table| (table.held(), id.clone()))
                    })
                    .map(|(mut held, id)| {
                        held.end = ends.get(&held.pin).copied().unwrap_or(held.end);
                        (held, id)
                    })
                    .collect()
            };
            ends = unfinished
                .iter()
                .map(|(held, _)| (held.pin, held.end))
                .collect();
            let late = now_ms().saturating_add(EXTEND_BELOW_MS);
            let extended: Vec<_> = futures_util::stream::iter(
                unfinished
                    .into_iter()
                    .filter(|(held, _)| held.end < late)
                    .map(|(held, id)| {
                        let worker = &self;
                        async move {
                            let record = worker.queue.record(id).ok()?;
                            let data = worker.queue_data_for_record(&record).await.ok()?;
                            match data.storage().extend_reader_pin(held.table, held.pin).await {
                                Ok(end) => Some((held.pin, end)),
                                // Nothing brings it back. Its query fails at its next read.
                                Err(StorageError::PinEnded) => Some((held.pin, u64::MAX)),
                                Err(_) => None,
                            }
                        }
                    }),
            )
            .buffer_unordered(16)
            .collect()
            .await;
            ends.extend(extended.into_iter().flatten());
        }
    }

    pub(super) async fn queue_pump(
        self: Arc<Self>,
        mut stop: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        let sweeper = (!self.ready.prepared.input.value.template.mode.is_fixed()).then(|| {
            let [tables, metadata] = crate::cluster::olap::MaintenanceCursor::lanes();
            let state = self.clone();
            let stop = stop.clone();
            nabedra_rt::task::spawn(async move {
                tokio::join!(
                    state.clone().scoped_maintenance(stop.clone(), tables),
                    state.scoped_maintenance(stop, metadata),
                );
            })
        });
        let stream_reaper = super::stream::start_pin_reaper(&self, stop.clone());
        let pins = nabedra_rt::task::spawn(self.clone().extend_pins(stop.clone()));
        let copies = nabedra_rt::task::spawn(self.clone().tend_copies(stop.clone()));
        let mut tasks = tokio::task::JoinSet::new();
        let mut looked = nabedra_rt::time::now();
        loop {
            if *stop.borrow() {
                break;
            }
            self.queue.streams.reap(now_ms());
            self.queue.retire_expired_records();
            if self.queue.has_pending() && super::stream::memory_pressure(&self.cpu) {
                self.queue.streams.evict_speculation();
            }
            let _ = self.queue.reap_timed_seals();
            if self.rests(looked) {
                tokio::select! {_=stop.changed()=>{},_=self.queue.changed.notified()=>{},_=nabedra_rt::time::sleep(Duration::from_millis(100))=>{}}
                continue;
            }
            looked = nabedra_rt::time::now();
            let root = self.root().await;
            let settled = root.as_ref().is_ok_and(|root| self.is_settled(root));
            self.queue.settled.store(settled, Ordering::Release);
            if let Ok(root) = root
                && self.refresh_queue(&root).await.is_ok()
                && self.owns_queue_scheduler(&root)
            {
                self.queue.streams.scheduler_owner(true);
                self.queue.owner.store(true, Ordering::Release);
                let records = {
                    let q = self.queue.queue.lock().unwrap();
                    let active = self.queue.active.lock().unwrap();
                    let retries = self.queue.retries.lock().unwrap();
                    let now = nabedra_rt::time::now();
                    q.as_ref()
                        .map(|q| {
                            dispatch_candidates(q, &active, &retries, now)
                                .into_iter()
                                .filter_map(|record| {
                                    let bytes = record
                                        .body
                                        .len()
                                        .checked_mul(2)?
                                        .checked_add(record.context_bytes().ok()?.checked_mul(2)?)?
                                        .checked_add(
                                            record.pinned_catalog.as_ref().map_or(0, Vec::len),
                                        )?
                                        .checked_add(
                                            record.response_body.as_ref().map_or(0, Vec::len),
                                        )?;
                                    let charge = self
                                        .cpu
                                        .scheduler()
                                        .charge_memory(0, (bytes as u64).max(1))
                                        .ok()?;
                                    Some((record.clone(), charge))
                                })
                                .take(self.coordination_slots.saturating_sub(active.len()))
                                .collect::<Vec<_>>()
                        })
                        .unwrap_or_default()
                };
                for (record, charge) in records {
                    let mut active = self.queue.active.lock().unwrap();
                    if active.len() >= self.coordination_slots {
                        break;
                    }
                    if !active.insert(record.identity()) {
                        continue;
                    }
                    drop(active);
                    let owner = self.clone();
                    let root = root.clone();
                    let id = record.identity();
                    let attempt = AttemptScope::of(&record);
                    nabedra_rt::task::spawn_in(&mut tasks, async move {
                        let _active = ActiveRequest {
                            owner: owner.clone(),
                            id: id.clone(),
                            _charge: charge,
                        };
                        // Once admitted, any failed mutation attempt may have
                        // reached publication before its error was delivered.
                        let parsed = crate::protocol::parse_request(&record.body);
                        let mutation = parsed
                            .as_ref()
                            .map_or(true, |request| request.operation.is_mutation());
                        let count = parsed.is_ok_and(|request| {
                            matches!(request.operation, crate::protocol::Operation::Count(_))
                        });
                        // Keep dispatch state out of the pump's retry task.
                        if let Err(mut error) =
                            Box::pin(owner.run_queued(root.clone(), record)).await
                        {
                            if count {
                                super::count_failure(
                                    id.request_id,
                                    None,
                                    "queue_attempt",
                                    error.code,
                                );
                            }
                            let fresh = owner.root().await?;
                            if fresh.scheduler.scheduler_term != attempt.fence.scheduler_term
                                || !owner.owns_queue_scheduler(&fresh)
                            {
                                return Ok(());
                            }
                            error = reconcile_attempt_error(mutation, error);
                            if !mutation
                                && owner.queue.last_attempt(&id)
                                && owner.member_is_silent(&fresh).await
                            {
                                owner.queue.grant_attempt(&id);
                            }
                            let record = {
                                let mut lock = owner.queue.queue.lock().unwrap();
                                let q = lock.as_mut().ok_or_else(unavailable)?;
                                record_attempt_failure(
                                    q,
                                    &mut owner.queue.retries.lock().unwrap(),
                                    &id,
                                    attempt,
                                    error,
                                )?
                            };
                            if let Some(record) = record {
                                let _ = owner.confirm(record);
                            }
                        } else {
                            let queue = owner.queue.queue.lock().unwrap();
                            if queue
                                .as_ref()
                                .and_then(|q| q.record(id.clone()))
                                .is_some_and(|record| AttemptScope::of(record) == attempt)
                            {
                                owner.queue.retries.lock().unwrap().remove(&id);
                            }
                        }
                        Ok::<(), crate::protocol::ProtocolError>(())
                    });
                }
            } else {
                self.queue.streams.scheduler_owner(false);
                self.queue.owner.store(false, Ordering::Release);
            }
            tokio::select! {_=stop.changed()=>{},_=self.queue.changed.notified()=>{},_=tasks.join_next(),if !tasks.is_empty()=>{},_=nabedra_rt::time::sleep(Duration::from_millis(100))=>{}}
        }
        while tasks.join_next().await.is_some() {}
        let _ = stream_reaper.await;
        let _ = pins.await;
        let _ = copies.await;
        if let Some(sweeper) = sweeper {
            let _ = sweeper.await;
        }
        Ok(())
    }
    pub(super) async fn run_queued(
        self: &Arc<Self>,
        root: Control,
        record: RequestRecord,
    ) -> Result<()> {
        let id = record.identity();
        let attempt = AttemptScope::of(&record);
        if record.state.terminal() {
            return Ok(());
        }
        // Authorize/fence this database before taking the global queue seal.
        // An inaccessible target must not block unrelated database admission.
        let grant = self.queue_data_for_record(&record).await?;
        let storage = grant.storage();
        self.owned_namespace(&root, &grant).await?;
        // A join seal must cover the first recoverable read snapshot as well as
        // new identities. No compute permit exists while this handshake waits.
        let starting = self.queue.lock_changes().await;
        let root = self.root().await?;
        if root.scheduler.scheduler_term != attempt.fence.scheduler_term
            || !self.owns_queue_scheduler(&root)
        {
            return Err(unavailable());
        }
        self.refresh_queue(&root).await?;
        let record = self
            .queue
            .queue
            .lock()
            .unwrap()
            .as_ref()
            .ok_or_else(unavailable)?
            .record(id.clone())
            .ok_or_else(unavailable)?
            .clone();
        if AttemptScope::of(&record) != attempt {
            return Err(unavailable());
        }
        let record = if matches!(
            record.state,
            RequestState::Queued | RequestState::Reconciling
        ) {
            if record.pinned_catalog.is_none()
                && !crate::protocol::parse_request(&record.body)?
                    .operation
                    .is_mutation()
            {
                // Recovered reads need the original pin. Mutations can
                // reconcile from the binding without recapturing admission.
                return Err(unavailable());
            }
            let started = self
                .queue
                .queue
                .lock()
                .unwrap()
                .as_mut()
                .ok_or_else(unavailable)?
                .start(id.clone(), None)
                .map_err(|e| e.protocol())?;
            self.confirm(started)?
        } else {
            return Err(unavailable());
        };
        drop(starting);
        let node = root
            .nodes
            .iter()
            .find(|n| Some(n.node_id) == self.signer.sender().node_id())
            .ok_or_else(unavailable)?;
        let attempt_fence = CatalogFence {
            run_id: record.run_id,
            scheduler_term: record.scheduler_term,
        };
        let parsed = crate::protocol::parse_request(&record.body)?;
        let read = !parsed.operation.is_mutation();
        let mut version = record.version;
        let transport = self
            .operation_transport
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| unavailable())?;
        let (status, body) = self
            .ask_itself(&root, node, record.body, id.clone(), transport)
            .await?;
        // Retry a refused job with its original diagnostic. A 503 after
        // acceptance still has unknown outcome until settlement.
        if matches!(status, 429 | 503) {
            let mut error = http::decode_operation_error(id.request_id, status, &body)?;
            if !(read && crate::storage::is_final(&error)) {
                if status == 503 {
                    error.outcome = crate::protocol::Outcome::Unknown;
                }
                return Err(error);
            }
        }
        let current = storage
            .load_table_namespace()
            .await
            .map_err(|_| unavailable())?;
        if self.queue.fence()? != attempt_fence
            || current.is_frozen()
            || current.fence() != attempt_fence
        {
            return Err(unavailable());
        }
        let (status, body) = if read || status == 200 {
            (status, body)
        } else {
            let body = String::from_utf8(body).map_err(|_| invalid())?;
            settled_refusal(&storage, id.request_id, attempt_fence, status, body).await?
        };
        if read && status == 200 {
            let growth = {
                let mut queue = self.queue.queue.lock().unwrap();
                let q = queue.as_mut().ok_or_else(unavailable)?;
                if q.record(id.clone()).is_none_or(|r| r.version != version) {
                    return Err(unavailable());
                }
                q.grow_read_reservation(&id, body.len(), now_ms())
            };
            match growth {
                Ok(Some(reservation)) => version = self.confirm(reservation)?.version,
                Ok(None) | Err(crate::request_queue::QueueError::Overloaded) => {}
                Err(error) => return Err(error.protocol()),
            }
        }
        let finished = {
            let mut queue = self.queue.queue.lock().unwrap();
            let q = queue.as_mut().ok_or_else(unavailable)?;
            if q.record(id.clone()).is_none_or(|current| {
                AttemptScope::of(current) != attempt || (read && current.version != version)
            }) {
                return Err(unavailable());
            }
            q.finish_for_replication(id.clone(), status, body, now_ms())
                .map_err(|e| e.protocol())?
        };
        let capture = queue_capture(&finished)?;
        self.confirm(finished)?;
        release_settled_capture(&storage, capture, attempt_fence).await;
        Ok(())
    }
}
/// Whether work that turned up on a disk has to be done. The bucket knows it, because work is bound
/// there before anybody keeps a copy of it.
pub(crate) async fn still_wanted<B: ObjectStore>(
    storage: &Storage<B>,
    work: &Work,
    fence: CatalogFence,
) -> Result<bool> {
    match storage.load_table_request(work.key.request_id).await {
        Ok(binding) if binding.matches_body(&work.body) => {
            // After a full stop, what waited was given up.
            let run = binding.admitted_fence().map(|admitted| admitted.run_id);
            Ok(run == Some(fence.run_id)
                && crate::cluster::olap::replay(storage, &binding)
                    .await?
                    .is_none())
        }
        Ok(_) | Err(StorageError::NotFound) => Ok(false),
        Err(_) => Err(unavailable()),
    }
}

/// How a change ended that was refused. The bucket has to know it before anybody hears it, or the
/// change could still be made by a machine that has a copy of it.
pub(crate) async fn settled_refusal<B: ObjectStore>(
    storage: &Storage<B>,
    request_id: Uuid,
    fence: CatalogFence,
    status: u16,
    body: String,
) -> Result<(u16, Vec<u8>)> {
    if let Some(ended) = crate::cluster::olap::decision(storage, request_id, None).await? {
        return Ok((ended.response_status, ended.response_body.into_bytes()));
    }
    let refusal = storage
        .refuse_table_request(request_id, fence, status, &body)
        .await
        .map_err(|_| unavailable())?;
    Ok((refusal.status, refusal.body.into_bytes()))
}

fn is_change(record: &RequestRecord) -> bool {
    crate::protocol::parse_request(&record.body)
        .is_ok_and(|request| request.operation.is_mutation())
}

/// The other machines, over the network.
struct Others(Arc<Worker>);

impl Others {
    async fn ask(&self, who: &Machine, command: &Command) -> Result<Reply> {
        let root = self.0.queue.latest.lock().unwrap().clone();
        let root = root.ok_or_else(unavailable)?;
        let node = root
            .nodes
            .iter()
            .find(|node| node.node_id == who.node && node.incarnation == Some(who.incarnation))
            .ok_or_else(unavailable)?;
        match self.0.queue_exchange(&root, node, command).await? {
            Reply::Error { error } => Err(error),
            reply => Ok(reply),
        }
    }
}

impl Reach for Others {
    async fn keep(
        &self,
        to: &Machine,
        fence: CatalogFence,
        work: Arc<Work>,
    ) -> std::result::Result<(), NoCopy> {
        let slot = self.0.queue.outgoing(to.node).acquire_owned().await;
        let _slot = slot.map_err(|_| NoCopy::Unknown)?;
        let work = Shared(work);
        match self.ask(to, &Command::Keep { fence, work }).await {
            Ok(Reply::Done) => Ok(()),
            Ok(Reply::Refused { full: true }) => Err(NoCopy::Refused(NoRoom::Full)),
            Ok(Reply::Refused { full: false }) => Err(NoCopy::Refused(NoRoom::Stale)),
            Err(error) if error.code == crate::protocol::ErrorCode::Overloaded => {
                Err(NoCopy::Refused(NoRoom::Full))
            }
            _ => Err(NoCopy::Unknown),
        }
    }

    async fn kept(
        &self,
        from: &Machine,
        fence: CatalogFence,
        after: Option<RequestKey>,
    ) -> Option<(Vec<Named>, bool)> {
        match self.ask(from, &Command::Kept { fence, after }).await {
            Ok(Reply::Names { names, done }) => Some((names, done)),
            _ => None,
        }
    }

    async fn take(&self, from: &Machine, named: Named) -> Option<Work> {
        match self.ask(from, &Command::Take { named }).await {
            Ok(Reply::Work { work }) => work.map(|work| *work),
            _ => None,
        }
    }

    async fn let_go(&self, to: &Machine, which: Vec<Named>) -> bool {
        matches!(
            self.ask(to, &Command::LetGo { which }).await,
            Ok(Reply::Done)
        )
    }
}

struct ActiveRequest {
    owner: Arc<Worker>,
    id: RequestKey,
    _charge: crate::scheduling::MemoryCharge,
}
impl Drop for ActiveRequest {
    fn drop(&mut self) {
        self.owner.queue.active.lock().unwrap().remove(&self.id);
        self.owner.queue.changed.notify_waiters();
    }
}

struct ChargedResponse {
    body: Body,
    _charges: Vec<crate::scheduling::MemoryCharge>,
    _transport: tokio::sync::OwnedSemaphorePermit,
}
impl hyper::body::Body for ChargedResponse {
    type Data = bytes::Bytes;
    type Error = axum::Error;
    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<std::result::Result<hyper::body::Frame<Self::Data>, Self::Error>>>
    {
        std::pin::Pin::new(&mut self.body).poll_frame(cx)
    }
    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

pub(super) async fn handler(
    State(worker): State<Arc<Worker>>,
    request: Request<Body>,
) -> Response<Body> {
    let mut submit_started = false;
    worker.stir();
    let result = async {
        let headers = request.headers().clone();
        let root = worker.root().await?;
        let (nonce, sender, digest, expected_command, class) = queue_transport::preauthenticate(
            &headers,
            &root,
            worker.signer.sender(),
            &worker.pin,
            &mut worker.queue.seen.lock().unwrap(),
        )?;
        let transport = worker.queue.transport(&class)?;
        let length =
            http::framing(&headers, queue_transport::MAX_BYTES, false)?.ok_or_else(invalid)?;
        let staging = (length as u64).checked_mul(2).ok_or_else(invalid)?;
        let incoming_charge = if class == "bootstrap" {
            worker.control_budget.charge_memory(0, staging)?
        } else if class == "progress" || class == "receipt" && staging <= 128 << 10 {
            worker.progress_budget.charge_memory(0, staging)?
        } else {
            worker.cpu.scheduler().charge_memory(0, staging)?
        };
        let bytes = http::read_small(
            request.into_body(),
            length,
            nabedra_rt::time::now() + Duration::from_secs(30),
        )
        .await?;
        if http::digest(&bytes) != digest {
            return Err(invalid());
        }
        let command = http::cpu(&worker.control_cpu, move |_| {
            serde_json::from_slice::<Command>(&bytes).map_err(|_| invalid())
        })
        .await;
        drop(incoming_charge);
        if let Ok(command) = command.as_ref() {
            validate_command_class(command, &expected_command, &class)?;
        }
        let native_bytes = command
            .as_ref()
            .map_or(64 << 10, |command| worker.reply_working_bytes(command));
        let native_charge = Some(if class == "bootstrap" {
            worker.control_budget.charge_memory(0, native_bytes)?
        } else if class == "progress" || class == "receipt" && native_bytes <= 128 << 10 {
            worker.progress_budget.charge_memory(0, native_bytes)?
        } else {
            worker.cpu.scheduler().charge_memory(0, native_bytes)?
        });
        let reply = match command {
            Ok(command) => {
                submit_started = matches!(command, Command::Submit { .. } | Command::Keep { .. });
                Box::pin(worker.queue_command(&root, sender, command))
                    .await
                    .unwrap_or_else(|error| Reply::Error { error })
            }
            Err(error) => Reply::Error { error },
        };
        let (reply, len) = http::cpu(&worker.control_cpu, move |_| {
            let len = queue_transport::encoded_len(&reply, queue_transport::MAX_BYTES)?;
            Ok((reply, len))
        })
        .await?;
        let encoded_bytes = len as u64 + 4096;
        let reply_charge = if class == "bootstrap" {
            worker.control_budget.charge_memory(0, encoded_bytes)?
        } else if class == "progress" || class == "receipt" && encoded_bytes <= 128 << 10 {
            worker.progress_budget.charge_memory(0, encoded_bytes)?
        } else {
            worker.cpu.scheduler().charge_memory(0, encoded_bytes)?
        };
        let bytes = http::cpu(&worker.control_cpu, move |_| {
            queue_transport::encode_exact(&reply, len)
        })
        .await?;
        let response = queue_transport::reply(&worker.signer, &root, &headers, nonce, bytes)?;
        Ok(response.map(|body| {
            Body::new(ChargedResponse {
                body,
                _transport: transport,
                _charges: native_charge
                    .into_iter()
                    .chain(std::iter::once(reply_charge))
                    .collect(),
            })
        }))
    }
    .await;
    result.unwrap_or_else(|error| {
        // An unsigned 429 means the receiver refused the exchange before
        // running Submit. Exhausting the reply budget can happen after acceptance.
        let error = if submit_started && error.code == crate::protocol::ErrorCode::Overloaded {
            crate::protocol::ProtocolError::new(
                crate::protocol::ErrorCode::OutcomeUnknown,
                "submission acknowledgement unavailable",
                crate::protocol::Outcome::Unknown,
            )
        } else {
            error
        };
        let e = crate::api::response::encode_error(None, error);
        Response::builder()
            .status(e.status)
            .header("content-type", "application/json")
            .body(Body::from(e.body))
            .unwrap()
    })
}

/// How long a worker follows the control root after a request.
const STIRRED: Duration = Duration::from_secs(10);

/// A control root with Ready, Verified workers `Uuid::from_u128(10 + i)`,
/// coordinator 10, cluster 1, revision 1 and scheduler term 1.
#[cfg(test)]
pub(crate) fn fixture_root(ready: usize) -> Control {
    use serde_json::json;
    let id = |n| Uuid::from_u128(n);
    let template = json!({"api_urls":["http://api/"],"listen":"127.0.0.1:0","operation_slots":1,"partition_slots":1,"queue_size":16,"partition_size":"4 KiB","storage":{"driver":"http","options":{"base_url":"http://store/","namespace":"fixture/","token_file":"/token","ca_file":null}},"tls":null});
    let typed =
        crate::cluster::configuration::Template::decode(&serde_json::to_vec(&template).unwrap())
            .unwrap();
    let nodes = (0..ready).map(|index| {
        let node = id(index as u128 + 10);
        json!({"node_id":node,"launch_id":null,"resource_id":format!("external:{node}"),"ownership":"external","state":"ready","incarnation":id(index as u128 + 100),"retired_incarnations":[],"endpoint":"http://worker/","operation_slots":256,"partition_slots":256,"resources":crate::config::WorkerResources::default(),"queue_size":16,"registration":"verified","session":{"id":id(index as u128 + 200),"verifier":"a".repeat(64)},"drain":null})
    }).collect::<Vec<_>>();
    let wire = json!({"version":2,"cluster_id":id(1),"name":"Fixture","config":{"generation":2,"storage_fingerprint":"a".repeat(64),"auth_fingerprint":"b".repeat(64),"template_fingerprint":typed.fingerprint().unwrap(),"lifecycle_fingerprint":"c".repeat(64),"worker_semantic_fingerprint":"d".repeat(64),"adapter_contract":null},"provisioning":"external","template":template,"timing":crate::cluster::configuration::Timing::default(),"revision":1,"change_id":id(2),"policy":{"revision":1,"mode":"fixed","desired":ready.max(1),"min_nodes":ready.max(1),"max_nodes":ready.max(1)},"controller":{"owner_id":null,"epoch":0,"lease_state":"released","lease_until_ms":null},"scheduler":{"coordinator_node":if ready > 0 {Some(id(10))} else {None},"scheduler_term":1,"cooldown_until_ms":0,"backoff_until_ms":0,"failures":0,"low_since_ms":null},"admin_seq":0,"admin_head":null,"nodes":nodes,"intents":[]});
    Control::decode(&serde_json::to_vec(&wire).unwrap()).unwrap()
}

#[cfg(test)]
mod queue_tests {
    use super::*;
    use crate::request_queue::QueueLimits;

    fn id(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }
    fn limits() -> QueueLimits {
        QueueLimits {
            max_pending_requests: 64,
            max_queue_bytes_per_replica: 16 << 20,
            max_retained_result_bytes_per_worker: 16 << 20,
            result_retention_ms: 300_000,
        }
    }
    fn body(request: u128) -> Vec<u8> {
        serde_json::to_vec(
            &serde_json::json!({"request_id":id(request),"operation":"table.list","payload":{}}),
        )
        .unwrap()
    }
    #[test]
    fn old_read_error_cannot_settle_the_rebased_receipt_at_retry_limit() {
        let local = id(2);
        let run = id(50);
        let mut queue = RequestQueue::new_olap(run, 1, 1, limits(), [local].into()).unwrap();
        let queued = queue.propose(body(51), 0).unwrap();
        let key = queued.identity();
        queue.acknowledge(key.clone(), local).unwrap();
        let pin = serde_json::to_vec(&QueueCapture::NoSnapshot).unwrap();
        let running = queue.start(key.clone(), Some(pin.clone())).unwrap();
        queue.takeover(2, 2, [local].into()).unwrap();
        let successor = queue.record(key.clone()).unwrap().clone();
        assert_eq!(successor.state, RequestState::Reconciling);
        assert_eq!(successor.pinned_catalog.as_deref(), Some(pin.as_slice()));

        let retry = (READ_SETTLE_ATTEMPTS - 1, nabedra_rt::time::now());
        let mut retries = BTreeMap::from([(key.clone(), retry)]);
        let no_stale_settlement = record_attempt_failure(
            &mut queue,
            &mut retries,
            &key,
            AttemptScope::of(&running),
            unavailable(),
        )
        .unwrap();
        assert!(no_stale_settlement.is_none());
        assert_eq!(retries[&key], retry);
        assert_eq!(queue.record(key.clone()), Some(&successor));

        let current_settlement = record_attempt_failure(
            &mut queue,
            &mut retries,
            &key,
            AttemptScope::of(&successor),
            unavailable(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(retries[&key].0, READ_SETTLE_ATTEMPTS);
        assert_eq!(current_settlement.scheduler_term, 2);
        assert_eq!(current_settlement.state, RequestState::Failed);
    }

    /// An owner and a replica of one run: `peer` holds what the owner lost.
    fn queues() -> (RequestQueue, RequestQueue) {
        let members: BTreeSet<Uuid> = [id(10), id(11)].into();
        let run = id(50);
        (
            RequestQueue::new(run, 1, 1, limits(), members.clone()).unwrap(),
            RequestQueue::new(run, 1, 1, limits(), members).unwrap(),
        )
    }
    fn accept(q: &mut RequestQueue, request: u128) -> RequestRecord {
        let record = q.propose(body(request), 0).unwrap();
        q.acknowledge(record.identity(), id(10)).unwrap();
        q.acknowledge(record.identity(), id(11)).unwrap()
    }

    fn tenant(bucket: &str) -> crate::storage::context::RequestContext {
        serde_json::from_value(serde_json::json!({"version":1,"bucket":bucket,"region":"eu-west-1","prefix":"db/","credentials":{"access_key_id":"key","secret_access_key":"secret","session_token":null,"expires_at":null}})).unwrap()
    }

    #[test]
    fn f2_reconciling_mutation_retries_after_three_failures_and_backoff_uses_no_slot() {
        let (mut q, _) = queues();
        for request in 1..=3 {
            accept(&mut q, request);
        }
        let now = nabedra_rt::time::now();
        let mut retries = BTreeMap::new();
        // r1 failed three times and its backoff has elapsed: it must run
        // again, or an unknown mutation wedges until a takeover.
        retries.insert(RequestKey::from(id(1)), (3, now));
        // r2 is backing off: it must not take a slot from r3.
        retries.insert(RequestKey::from(id(2)), (1, now + Duration::from_secs(1)));
        let picked = dispatch_candidates(&q, &BTreeSet::new(), &retries, now)
            .into_iter()
            .map(|r| r.request_id)
            .collect::<Vec<_>>();
        assert_eq!(picked, vec![id(1), id(3)]);
        for attempts in 1..40 {
            let wait = retry_backoff(attempts);
            assert!(wait <= MAX_RETRY_BACKOFF && wait >= Duration::from_millis(50));
        }
        assert!(retry_backoff(30) >= MAX_RETRY_BACKOFF / 2);
    }

    #[test]
    fn f02_failing_read_backs_off_for_seconds_before_settling() {
        // A backoff follows every failed attempt except the settling one.
        let (mut shortest, mut longest) = (Duration::ZERO, Duration::ZERO);
        for attempts in 1..READ_SETTLE_ATTEMPTS {
            let base = Duration::from_millis(100) * (1 << (attempts - 1));
            for _ in 0..64 {
                let wait = retry_backoff(attempts);
                assert!(wait >= base / 2 && wait <= base, "{attempts}: {wait:?}");
            }
            shortest += base / 2;
            longest += base;
        }
        assert!(shortest >= Duration::from_millis(1_500), "{shortest:?}");
        assert!(longest <= Duration::from_secs(5), "{longest:?}");
    }

    #[test]
    fn c05_pump_dispatches_in_acceptance_order_across_databases() {
        let members: BTreeSet<Uuid> = [id(10)].into();
        let mut q = RequestQueue::new(id(50), 1, 1, limits(), members).unwrap();
        let (one, two) = (tenant("tenant-one"), tenant("tenant-two"));
        let one_key = one.storage_key().unwrap();
        let two_key = two.storage_key().unwrap();
        // The database with the higher storage key submits first.
        let (first, later) = if one_key > two_key {
            (one, two)
        } else {
            (two, one)
        };
        let mut submit = |request: u128, context: &crate::storage::context::RequestContext| {
            let record = q
                .propose_with_context(body(request), Some(context.clone()), 0)
                .unwrap();
            q.acknowledge(record.identity(), id(10)).unwrap();
        };
        submit(1, &first);
        for request in 2..=6 {
            submit(request, &later);
        }
        let picked = dispatch_candidates(
            &q,
            &BTreeSet::new(),
            &BTreeMap::new(),
            nabedra_rt::time::now(),
        );
        assert_eq!(picked.first().map(|r| r.request_id), Some(id(1)));
        assert!(picked.windows(2).all(|w| w[0].sequence < w[1].sequence));
    }

    #[test]
    fn q01_long_run_beyond_queue_bytes_keeps_admitting() {
        let members: BTreeSet<Uuid> = [id(10)].into();
        let mut limits = limits();
        limits.max_queue_bytes_per_replica = 64 << 10;
        limits.result_retention_ms = 1_000;
        let mut q = RequestQueue::new(id(50), 1, 1, limits, members).unwrap();
        let drop_body = |request: u128| {
            serde_json::to_vec(&serde_json::json!({"request_id":id(request),"operation":"table.drop","payload":{"table_id":id(request + 1_000_000)}})).unwrap()
        };
        let finish = |q: &mut RequestQueue,
                      request: u128,
                      mutation: bool,
                      status: u16,
                      now: u64| {
            let record = q
                .propose(
                    if mutation {
                        drop_body(request)
                    } else {
                        body(request)
                    },
                    now,
                )
                .unwrap();
            q.acknowledge(record.identity(), id(10)).unwrap();
            let response = if status == 200 {
                serde_json::json!({"request_id":id(request),"data":null})
            } else {
                serde_json::json!({"request_id":id(request),"error":crate::protocol::ProtocolError::new(crate::protocol::ErrorCode::Unauthorized,"expired",crate::protocol::Outcome::NotApplied)})
            };
            q.finish(
                id(request),
                status,
                serde_json::to_vec(&response).unwrap(),
                now,
            )
            .unwrap();
        };
        // A long run: each second a read and a decided mutation finish, then
        // their results expire. Without retirement the expired tombstones
        // still fill the replica's queue bytes and every proposal is
        // rejected as overloaded.
        let mut now = 0;
        let mut request = 1;
        for _ in 0..200 {
            finish(&mut q, request, false, 200, now);
            finish(&mut q, request + 1, true, 200, now);
            request += 2;
            now += 1_000;
            q.retire_expired(now, |_| false);
        }
        assert!(
            q.records().count() <= 2,
            "{} records left",
            q.records().count()
        );
        // A mutation that ended without a durable decision stays a tombstone,
        // so a delayed retry of it cannot execute again.
        finish(&mut q, request, true, 401, now);
        now += 1_000;
        q.expire(now);
        assert_eq!(q.retire_expired(now + 1, |_| false).len(), 0);
        assert!(q.record(id(request)).is_some_and(|r| r.result_expired));
        // An active record is never retired under its runner.
        let active: BTreeSet<RequestKey> = [RequestKey::from(id(request))].into();
        assert_eq!(
            q.retire_expired(u64::MAX, |key| active.contains(key)).len(),
            0
        );
    }

    fn default_queue_limits() -> QueueLimits {
        let config = crate::config::ExecutionConfig::default();
        QueueLimits {
            max_pending_requests: config.max_pending_requests as usize,
            max_queue_bytes_per_replica: config.max_queue_bytes_per_replica as usize,
            max_retained_result_bytes_per_worker: config.max_retained_result_bytes_per_worker
                as usize,
            result_retention_ms: config.result_retention_ms,
        }
    }

    #[test]
    fn q02_result_cap_never_drops_an_accepted_read() {
        let run = id(50);
        let member = id(10);
        let limits = QueueLimits {
            max_retained_result_bytes_per_worker: 64 << 20,
            ..default_queue_limits()
        };
        let mut q = RequestQueue::new_olap(run, 1, 1, limits, [member].into()).unwrap();
        for request in 100..120 {
            q.propose(body(request), 0).unwrap();
            q.acknowledge(id(request), member).unwrap();
            let started = q.start(id(request), Some(b"pin".to_vec())).unwrap();
            q.acknowledge_version(id(request), started.version, member)
                .unwrap();
        }
        assert_eq!(q.pending(), 20);
        let data = "x".repeat((4 << 20) - 63);
        let mut succeeded = 0;
        let mut refused = 0;
        for request in 100..120 {
            let response = crate::api::response::encode_success(id(request), &data, false);
            assert_eq!(response.body.len(), 4 << 20);
            let finished = q
                .finish(id(request), response.status, response.body, 1)
                .unwrap();
            q.acknowledge_version(id(request), finished.version, member)
                .unwrap();
            let receipt = q
                .lookup(run, id(request), 1)
                .expect("accepted read must have a definite receipt");
            match receipt.state {
                RequestState::Succeeded => {
                    assert_eq!(
                        receipt
                            .result
                            .as_ref()
                            .and_then(|v| serde_json::from_str::<String>(v.get()).ok())
                            .as_deref(),
                        Some(data.as_str())
                    );
                    succeeded += 1;
                }
                RequestState::Failed => {
                    let error = receipt.error.unwrap();
                    assert_eq!(error.status_code(), 429);
                    assert_eq!(error.outcome, crate::protocol::Outcome::NotApplied);
                    refused += 1;
                }
                state => panic!("read did not settle: {state:?}"),
            }
        }
        assert!(succeeded >= 15);
        assert!(refused > 0);
        assert_eq!(q.pending(), 0);
    }

    #[test]
    fn q02_default_result_cap_admits_forty_eight_small_dashboard_charts_per_refresh() {
        let limits = default_queue_limits();
        let member = id(10);
        let mut q = RequestQueue::new_olap(id(50), 1, 1, limits, [member].into()).unwrap();
        let rows = (0..20)
            .map(|index| {
                serde_json::json!({
                    "day": "2026-11-30",
                    "workspace": format!("team-{index:03}"),
                    "requests": index * 26,
                })
            })
            .collect::<Vec<_>>();
        let point = rows[0].clone();
        let rows = serde_json::to_value(rows).unwrap();
        let query = serde_json::json!({
            "plan": {"version": 2, "from": {"table": id(51), "columns": ["day", "workspace", "requests"]}, "steps": [{"do": "limit", "rows": 20}]},
        });
        let get = serde_json::json!({"table_id": id(51), "key": 0});
        let count = serde_json::json!(100000);
        for refresh in 0..60 {
            let now = (refresh * 1_000) as u64;
            let mut results = Vec::new();
            for chart in 0..48 {
                let request = id(1000 + refresh * 48 + chart);
                let (operation, payload, data) = match chart % 4 {
                    0 => ("query.count", &query, &count),
                    1 => ("table.get", &get, &point),
                    _ => ("query.collect", &query, &rows),
                };
                let body = serde_json::to_vec(&serde_json::json!({
                    "request_id": request,
                    "operation": operation,
                    "payload": payload,
                }))
                .unwrap();
                q.propose(body, now).unwrap();
                q.acknowledge(request, member).unwrap();
                results.push(crate::api::response::encode_success(request, data, false));
            }
            assert_eq!(q.pending(), 48, "all charts overlap at admission");
            assert!(q.charged_bytes().1 <= limits.max_retained_result_bytes_per_worker);
            for (chart, result) in results.into_iter().enumerate() {
                assert_eq!(result.status, 200);
                let request = id(1000 + refresh * 48 + chart as u128);
                let terminal = q.finish(request, result.status, result.body, now).unwrap();
                assert_eq!(terminal.response_status, Some(200));
            }
        }
        let (_, retained) = q.charged_bytes();
        assert_eq!(q.records().count(), 2880);
        assert!(
            retained < (8 << 20),
            "dashboard fixture retained {retained} bytes"
        );
        eprintln!("sixty seconds of chart refreshes retained {retained} encoded bytes");
    }

    #[test]
    fn q01_expired_failed_read_releases_its_retry_state() {
        let runtime = QueueRuntime::fixture();
        let (mut q, _) = queues();
        let key = accept(&mut q, 1).identity();
        let response = crate::api::response::encode_error(
            Some(id(1)),
            http::failure(crate::protocol::ErrorCode::Overloaded),
        );
        q.finish(key.clone(), response.status, response.body, 0)
            .unwrap();
        // Another admission or settlement can expire the result before this
        // worker's pump wakes. Its failure still belongs to a read.
        q.expire(1_000_000);
        runtime.install_fixture_queue(q);
        runtime
            .retries
            .lock()
            .unwrap()
            .insert(key.clone(), (3, nabedra_rt::time::now()));
        runtime.retire_expired_records();
        assert!(
            runtime
                .queue
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .record(key.clone())
                .is_none()
        );
        assert!(!runtime.retries.lock().unwrap().contains_key(&key));
    }
}

#[cfg(test)]
mod class_capacity_tests {
    use super::*;
    #[test]
    fn c07_r03_ingress_and_replica_saturation_preserves_bootstrap_and_progress_capacity() {
        let queue = QueueRuntime::fixture();
        let ingress = (0..8)
            .map(|_| queue.transport("ingress").unwrap())
            .collect::<Vec<_>>();
        let replicas = (0..REPLICA_EXCHANGES)
            .map(|_| queue.transport("replica").unwrap())
            .collect::<Vec<_>>();
        let receipts = (0..8)
            .map(|_| queue.transport("receipt").unwrap())
            .collect::<Vec<_>>();
        assert!(queue.transport("ingress").is_err());
        assert!(queue.transport("replica").is_err());
        assert!(queue.transport("receipt").is_err());
        let bootstrap = (0..4)
            .map(|_| queue.transport("bootstrap").unwrap())
            .collect::<Vec<_>>();
        let progress = (0..8)
            .map(|_| queue.transport("progress").unwrap())
            .collect::<Vec<_>>();
        assert!(validate_command_class(&Command::Run, "run", "progress").is_ok());
        assert!(
            validate_command_class(
                &Command::Submit {
                    body: Vec::new(),
                    context: None
                },
                "run",
                "progress"
            )
            .is_err()
        );
        assert!(
            validate_command_class(
                &Command::Submit {
                    body: Vec::new(),
                    context: None
                },
                "submit",
                "bootstrap"
            )
            .is_err()
        );
        drop((ingress, replicas, receipts, bootstrap, progress));
        assert!(queue.transport("ingress").is_ok());
        assert!(queue.transport("bootstrap").is_ok());
    }
    #[tokio::test(start_paused = true)]
    async fn f03_r03_expired_join_seal_releases_waiter_without_pump_or_later_commands() {
        let queue = Arc::new(QueueRuntime::fixture());
        let stream_copying = queue.lock_stream_changes().await;
        let copying = queue.lock_changes().await;
        let waiter_queue = queue.clone();
        let waiter = nabedra_rt::task::spawn(async move { waiter_queue.lock_changes().await });
        let waiter_queue = queue.clone();
        let stream_waiter =
            nabedra_rt::task::spawn(async move { waiter_queue.lock_stream_changes().await });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        assert!(!stream_waiter.is_finished());
        // The waiting actor started while a join was still copying, before its
        // seal/deadline existed. No pump or second admission runs in this test.
        queue.retain_seal(copying, stream_copying);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(29)).await;
        tokio::task::yield_now().await;
        assert!(
            !waiter.is_finished(),
            "join remains sealed before its deadline"
        );
        assert!(!stream_waiter.is_finished());
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        let admitted = nabedra_rt::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("expired seal must wake the owned actor without a pump")
            .unwrap();
        let stream_admitted = nabedra_rt::time::timeout(Duration::from_secs(1), stream_waiter)
            .await
            .expect("expired seal must wake the stream actor without a pump")
            .unwrap();
        assert!(queue.seals.lock().unwrap().is_empty());
        assert!(queue.changes.try_lock().is_err());
        assert!(queue.stream_changes.try_lock().is_err());
        drop((admitted, stream_admitted));
        assert!(queue.changes.try_lock().is_ok());
        assert!(queue.stream_changes.try_lock().is_ok());
    }
    #[test]
    fn m02_r03_working_memory_pressure_does_not_consume_bootstrap_or_small_control_bytes() {
        let data = crate::scheduling::ResourceScheduler::new(vec![(
            0,
            crate::config::WorkerResources {
                max_threads: 1,
                memory_limit_bytes: 4096,
                task_memory_limit_bytes: 2048,
                control_memory_reserve_bytes: 1024,
            },
        )])
        .unwrap();
        let full = data.charge_memory(0, 3072).unwrap();
        assert!(data.charge_memory(0, 1).is_err());
        let controls = crate::scheduling::ResourceScheduler::new(vec![(
            0,
            crate::config::WorkerResources {
                max_threads: 2,
                memory_limit_bytes: 256 << 20,
                task_memory_limit_bytes: (256 << 20) - 1,
                control_memory_reserve_bytes: 1,
            },
        )])
        .unwrap();
        let actors = controls.charge_memory(0, 64 << 20).unwrap();
        let progress = controls.charge_memory(0, 16 << 20).unwrap();
        let bootstrap = controls.charge_memory(0, 128 << 20).unwrap();
        assert!(controls.usage()[0].2 <= 256 << 20);
        drop((full, actors, progress, bootstrap));
        assert_eq!(data.usage()[0].2, 0);
        assert_eq!(controls.usage()[0].2, 0);
    }
}

#[cfg(test)]
mod expiry_tests {
    use super::*;
    use crate::storage::context::RequestContext;
    #[test]
    fn t04_q05_terminal_reconciliation_reuses_original_version_and_rejects_mismatches() {
        let member = nabedra_rt::ids::uuid_v4();
        let id = nabedra_rt::ids::uuid_v4();
        let context:RequestContext=serde_json::from_value(serde_json::json!({"version":1,"bucket":"tenant-data","region":"eu-west-1","prefix":"db/","credentials":{"access_key_id":"original","secret_access_key":"original-secret","session_token":null,"expires_at":null}})).unwrap();
        let body=serde_json::to_vec(&serde_json::json!({"request_id":id,"operation":"table.drop","payload":{"table_id":nabedra_rt::ids::uuid_v4()}})).unwrap();
        let response =
            serde_json::to_vec(&serde_json::json!({"request_id":id,"data":null})).unwrap();
        let mut queue = RequestQueue::new(
            nabedra_rt::ids::uuid_v4(),
            1,
            1,
            QueueLimits {
                max_pending_requests: 4,
                max_queue_bytes_per_replica: 1 << 20,
                max_retained_result_bytes_per_worker: 1 << 20,
                result_retention_ms: 1000,
            },
            [member].into(),
        )
        .unwrap();
        let proposed = queue
            .propose_with_context(body, Some(context.clone()), 0)
            .unwrap();
        let key = proposed.identity();
        let observed = queue.acknowledge(key.clone(), member).unwrap();
        let decision = crate::cluster::olap::Ended {
            request_id: id,
            request_sha256: observed.digest.clone(),
            response_status: 200,
            response_body: String::from_utf8(response.clone()).unwrap(),
        };
        let terminal = queue.finish(key.clone(), 200, response, 10).unwrap();
        assert!(!queue.ready(key.clone()));
        let reused = settle_reconciled_decision(&mut queue, &observed, &decision, 20).unwrap();
        assert_eq!(reused, terminal);
        assert_eq!(reused.completed_at_ms, Some(10));
        assert_eq!(reused.context, Some(context));
        for field in 0..9 {
            let mut changed = observed.clone();
            let mut d = decision.clone();
            match field {
                0 => d.request_id = nabedra_rt::ids::uuid_v4(),
                1 => d.request_sha256.push(' '),
                2 => d.response_status = 409,
                3 => d.response_body.push(' '),
                4 => changed.scheduler_term += 1,
                5 => changed.membership_revision += 1,
                6 => changed.sequence += 1,
                7 => {
                    let mut c = serde_json::to_value(changed.context.as_ref().unwrap()).unwrap();
                    c["credentials"]["secret_access_key"] = serde_json::json!("rotated");
                    changed.context = Some(serde_json::from_value(c).unwrap());
                }
                8 => {
                    let mut c = serde_json::to_value(changed.context.as_ref().unwrap()).unwrap();
                    c["bucket"] = serde_json::json!("foreign-data");
                    changed.context = Some(serde_json::from_value(c).unwrap());
                }
                _ => unreachable!(),
            }
            assert!(
                settle_reconciled_decision(&mut queue, &changed, &d, 30).is_err(),
                "mismatched accepted record or decision field {field}"
            );
            assert_eq!(queue.record(key.clone()), Some(&terminal));
        }
        queue.acknowledge(key.clone(), member).unwrap();
        assert!(queue.ready(key));
    }

    #[test]
    fn sl03_t04_expired_reconciling_mutation_keeps_unknown_and_original_snapshot() {
        let member = nabedra_rt::ids::uuid_v4();
        let run = nabedra_rt::ids::uuid_v4();
        let request_id = nabedra_rt::ids::uuid_v4();
        let context: RequestContext = serde_json::from_value(serde_json::json!({"version":1,"bucket":"tenant-data","region":"eu-west-1","prefix":"db/","credentials":{"access_key_id":"original-access","secret_access_key":"original-secret","session_token":null,"expires_at":"2026-11-16T20:00:00Z"}})).unwrap();
        let body = serde_json::to_vec(&serde_json::json!({"request_id":request_id,"operation":"table.drop","payload":{"table_id":nabedra_rt::ids::uuid_v4()}})).unwrap();
        let mut queue = RequestQueue::new(
            run,
            1,
            1,
            QueueLimits {
                max_pending_requests: 4,
                max_queue_bytes_per_replica: 1 << 20,
                max_retained_result_bytes_per_worker: 1 << 20,
                result_retention_ms: 1000,
            },
            [member].into(),
        )
        .unwrap();
        let record = queue
            .propose_with_context(body.clone(), Some(context.clone()), 0)
            .unwrap();
        let key = record.identity();
        queue.acknowledge(key.clone(), member).unwrap();
        queue
            .transition(key.clone(), RequestState::Reconciling)
            .unwrap();
        queue.acknowledge(key.clone(), member).unwrap();
        assert!(context.validate(u64::MAX).is_err());
        let record = queue.record(key.clone()).unwrap();
        let mutation = crate::protocol::parse_request(&record.body)
            .unwrap()
            .operation
            .is_mutation();
        let expired = http::failure(crate::protocol::ErrorCode::Unauthorized);
        let error =
            reconcile_attempt_error(record.state != RequestState::Queued && mutation, expired);
        assert_eq!(error.code, crate::protocol::ErrorCode::OutcomeUnknown);
        assert_eq!(error.outcome, crate::protocol::Outcome::Unknown);
        assert_eq!(
            queue.lookup(run, key.clone(), 1).unwrap().state,
            RequestState::Reconciling
        );
        // Fresh credentials attach to the existing identity and cannot renew it.
        let mut fresh = serde_json::to_value(&context).unwrap();
        fresh["credentials"]["expires_at"] = serde_json::Value::Null;
        fresh["credentials"]["secret_access_key"] = serde_json::json!("fresh-secret");
        let replay = queue
            .propose_with_context(body, Some(serde_json::from_value(fresh).unwrap()), 1)
            .unwrap();
        assert_eq!(replay.context, Some(context));
        assert_eq!(replay.state, RequestState::Reconciling);
        assert_eq!(queue.pending(), 1);
    }
}
