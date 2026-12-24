//! OLAP stream leases and deterministic batch replay. Only workers own lookahead.
mod distributed;
pub(in crate::node) use distributed::start_pin_reaper;
#[cfg(test)]
mod sim_tests;
mod state;
#[cfg(test)]
mod tests;
pub(crate) mod wire;

pub(super) use distributed::{PATH, answer as answer_on_worker, handler};
pub(crate) use distributed::{release, remote, renew};
pub(super) use state::Registry;

use self::{
    state::{
        Activity, Ahead, Checkpoint, Delivery, Entry, Frame, Key, Kind, Output, Scope, Snapshot,
        Stored, Stream, Version, retryable,
    },
    wire::{
        Batch, Capabilities, Error, Open, OpenSnapshot, Opened, Reply, Request, SnapshotOpened,
    },
};
use super::{
    queue_runtime::{now_ms, pin_at_one_moment, plan_tables},
    queue_transport::{encode_exact, encoded_len},
    runtime::DataGrant,
};
use crate::{
    api::response::{EncodedResponse, encode_success},
    engine::{
        Engine, ExecuteResult, KeptFiles,
        plan::{self, Asked, Others, Part, Parts, PinnedPlan, Place, Reader, Store},
    },
    protocol::{ErrorCode, MAX_CATALOG_BYTES, Operation, PlanText, ProtocolError},
    storage::{
        CatalogFence, LoadedTableNamespace, ObjectStore, ReaderPin, Storage, StorageError,
        context::RequestContext,
    },
    worker_pool::WorkerPool,
};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::{
    future::Future,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::sync::{Mutex, OwnedSemaphorePermit};
use uuid::Uuid;

const FENCE_READ_BYTES: u64 = 8 * MAX_CATALOG_BYTES as u64;
const LIFETIME_MS: u64 = 30 * 60_000;

fn stream_lifetime_ms() -> u64 {
    #[cfg(feature = "test-hooks")]
    if let Some(ms) = std::env::var("NABEDRA_TEST_OLAP_STREAM_LIFETIME_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|ms| (1..=LIFETIME_MS).contains(ms))
    {
        return ms;
    }
    LIFETIME_MS
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Authority {
    run: Uuid,
    term: u64,
}
enum Source<B: ObjectStore> {
    Local(Engine<B>),
    Worker {
        storage: Arc<Storage<B>>,
        database: Option<DataGrant>,
    },
}
impl<B: ObjectStore> Clone for Source<B> {
    fn clone(&self) -> Self {
        match self {
            Self::Local(engine) => Self::Local(engine.clone()),
            Self::Worker { storage, database } => Self::Worker {
                storage: storage.clone(),
                database: database.clone(),
            },
        }
    }
}
impl<B: ObjectStore> Source<B> {
    fn storage(&self) -> &Storage<B> {
        match self {
            Self::Local(engine) => engine.storage(),
            Self::Worker { storage, .. } => storage,
        }
    }
}
impl<B: ObjectStore + 'static> Store<B> for Source<B> {
    fn storage(&self) -> &Storage<B> {
        Source::storage(self)
    }
    fn following(&self, pins: &[ReaderPin]) -> Self {
        match self {
            Self::Local(engine) => Self::Local(Store::following(engine, pins)),
            Self::Worker { storage, database } => Self::Worker {
                storage: Store::following(storage, pins),
                database: database.clone(),
            },
        }
    }
    fn kept(&self) -> Option<&Arc<KeptFiles>> {
        match self {
            Self::Local(engine) => engine.kept(),
            Self::Worker { .. } => None,
        }
    }
}
#[derive(Clone)]
struct Dependency {
    key: Key,
    version: Version,
    handle: Uuid,
}
impl Dependency {
    fn active(&self, entry: &Entry, now: u64) -> bool {
        entry.version == self.version && entry.handle_id() == self.handle && entry.active(now)
    }
}
trait Driver: Clone + Send + Sync + 'static {
    type Store: ObjectStore + 'static;
    fn registry(&self) -> &Arc<Registry>;
    fn pool(&self) -> &WorkerPool;
    fn now(&self) -> u64 {
        now_ms()
    }
    fn configured_idle_ms(&self, _now: u64) -> Result<Option<std::num::NonZeroU64>, ProtocolError> {
        // An older replica cannot decode a newly configured checkpoint.
        // Supervised admission keeps legacy bytes until cohort negotiation.
        Ok(None)
    }
    fn protection_owner(
        &self,
        authority: Authority,
    ) -> Result<crate::storage::StreamProtectionOwner, ProtocolError> {
        // Standalone authority is a single serving process for each run.
        Ok(crate::storage::StreamProtectionOwner {
            run: authority.run,
            term: authority.term,
            incarnation: authority.run,
            session: authority.run,
        })
    }
    fn authority(&self) -> impl Future<Output = Result<Authority, ProtocolError>> + Send;
    fn source(
        &self,
        context: Option<RequestContext>,
    ) -> impl Future<Output = Result<Source<Self::Store>, ProtocolError>> + Send;
    fn namespace(
        &self,
        source: &Source<Self::Store>,
    ) -> impl Future<Output = Result<LoadedTableNamespace, ProtocolError>> + Send;
    fn commit(
        &self,
        authority: Authority,
        entry: Entry,
        previous: Option<Version>,
        dependency: Option<Dependency>,
    ) -> impl Future<Output = Result<Arc<Stored>, Error>> + Send;
    /// Under which coordinator a query is read that came to this process.
    fn reading(&self) -> impl Future<Output = Result<Authority, ProtocolError>> + Send {
        self.authority()
    }
    /// Keeps the rest of a result. `None` when another process keeps it.
    fn keep(
        &self,
        authority: Authority,
        entry: Entry,
    ) -> impl Future<Output = Result<Option<Arc<Stored>>, Error>> + Send {
        async move { keep_here(self, authority, entry).await.map(Some) }
    }
    fn may_speculate(&self) -> bool {
        let (_, occupied, bytes) = self.pool().scheduler().usage()[0];
        occupied < self.pool().resources().max_threads
            && bytes < self.pool().resources().working_bytes() / 2
    }
}

pub(crate) struct Local {
    registry: Arc<Registry>,
    changes: Arc<Mutex<()>>,
}
impl Local {
    pub(crate) fn new() -> Self {
        Self {
            registry: Arc::new(Registry::new()),
            changes: Arc::new(Mutex::new(())),
        }
    }

    pub(crate) async fn call<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
        run_id: Uuid,
        request: Request,
    ) -> Result<Reply, Error> {
        self.start(engine, run_id)?;
        call_fenced(self.driver(engine, run_id), request, None)
            .await
            .map(|(reply, _)| reply)
    }

    fn driver<B: ObjectStore>(&self, engine: &Engine<B>, run: Uuid) -> LocalDriver<B> {
        LocalDriver {
            registry: self.registry.clone(),
            changes: self.changes.clone(),
            engine: engine.clone(),
            run,
        }
    }

    fn start<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
        run_id: Uuid,
    ) -> Result<(), Error> {
        self.registry.set_run(run_id, false)?;
        if !self.registry.reaper_started.swap(true, Ordering::AcqRel) {
            let registry = Arc::downgrade(&self.registry);
            let engine = engine.clone();
            let changes = self.changes.clone();
            nabedra_rt::task::spawn(async move {
                let mut after = None;
                loop {
                    nabedra_rt::time::sleep(Duration::from_secs(1)).await;
                    let Some(registry) = registry.upgrade() else {
                        break;
                    };
                    if registry.stopped.load(Ordering::Acquire) {
                        break;
                    }
                    if let Some(record) = registry.expired_pin(after.as_ref(), now_ms()) {
                        after = Some(record.entry.key.clone());
                        let driver = LocalDriver {
                            registry: registry.clone(),
                            changes: changes.clone(),
                            engine: engine.clone(),
                            run: run_id,
                        };
                        let _ = nabedra_rt::time::timeout(
                            Duration::from_secs(5),
                            reclaim_expired(&driver, record),
                        )
                        .await;
                    } else {
                        after = None;
                    }
                    registry.reap(now_ms());
                    registry.stop_left();
                    if memory_pressure(engine.worker_pool()) {
                        registry.evict_speculation();
                    }
                }
            });
        }
        Ok(())
    }
}
impl Local {
    pub(crate) async fn answer<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
        run: Uuid,
        id: Uuid,
        operation: Operation,
        pins: &[ReaderPin],
    ) -> Result<EncodedResponse, ProtocolError> {
        self.start(engine, run).map_err(|error| match error {
            Error::Protocol(error) => error,
            Error::Stream(_) => wire::unavailable(),
        })?;
        answer(&self.driver(engine, run), None, id, operation, pins, None).await
    }
}
impl Drop for Local {
    fn drop(&mut self) {
        self.registry.stop();
    }
}
struct LocalDriver<B: ObjectStore> {
    registry: Arc<Registry>,
    changes: Arc<Mutex<()>>,
    engine: Engine<B>,
    run: Uuid,
}
impl<B: ObjectStore> Clone for LocalDriver<B> {
    fn clone(&self) -> Self {
        Self {
            registry: self.registry.clone(),
            changes: self.changes.clone(),
            engine: self.engine.clone(),
            run: self.run,
        }
    }
}
impl<B: ObjectStore + 'static> Driver for LocalDriver<B> {
    type Store = B;

    fn registry(&self) -> &Arc<Registry> {
        &self.registry
    }
    fn pool(&self) -> &WorkerPool {
        self.engine.worker_pool()
    }

    fn configured_idle_ms(&self, now: u64) -> Result<Option<std::num::NonZeroU64>, ProtocolError> {
        if std::env::var_os("NABEDRA_OLAP_STREAM_IDLE_MS").is_none() {
            return Ok(None);
        }
        let duration = crate::config::OlapStreamIdle::from_env().map_err(|_| {
            wire::fail(
                ErrorCode::ValidationError,
                "NABEDRA_OLAP_STREAM_IDLE_MS must be a positive millisecond duration",
            )
        })?;
        now.checked_add(duration.as_millis())
            .ok_or_else(wire::unavailable)?;
        Ok(std::num::NonZeroU64::new(duration.as_millis()))
    }

    async fn authority(&self) -> Result<Authority, ProtocolError> {
        if self.registry.stopped.load(Ordering::Acquire) {
            return Err(wire::unavailable());
        }
        let _catalog = self
            .pool()
            .scheduler()
            .charge_memory(0, FENCE_READ_BYTES)
            .map_err(|_| wire::overloaded())?;
        let catalog = self
            .engine
            .storage()
            .load_table_namespace()
            .await
            .map_err(|_| wire::unavailable())?;
        let fence = catalog.fence();
        if catalog.is_frozen() || catalog.owner_cluster().is_some() || fence.run_id != self.run {
            return Err(wire::unavailable());
        }
        Ok(Authority {
            run: fence.run_id,
            term: fence.scheduler_term,
        })
    }

    async fn source(&self, context: Option<RequestContext>) -> Result<Source<B>, ProtocolError> {
        if context.is_some() {
            return Err(wire::unauthorized());
        }
        Ok(Source::Local(self.engine.clone()))
    }

    async fn namespace(&self, source: &Source<B>) -> Result<LoadedTableNamespace, ProtocolError> {
        source
            .storage()
            .load_table_namespace()
            .await
            .map_err(|_| wire::unavailable())
    }

    async fn commit(
        &self,
        authority: Authority,
        entry: Entry,
        previous: Option<Version>,
        dependency: Option<Dependency>,
    ) -> Result<Arc<Stored>, Error> {
        let _change = self.changes.lock().await;
        check_authority(self, authority).await?;
        check_commit(
            self.registry(),
            &entry,
            previous,
            dependency.as_ref(),
            self.now(),
        )?;
        install(self, entry, previous)
    }
}

type Served = (Reply, Option<ReadFence>);

#[cfg(test)]
async fn call<D: Driver>(
    driver: D,
    request: Request,
    context: Option<RequestContext>,
) -> Result<Reply, Error> {
    call_fenced(driver, request, context)
        .await
        .map(|(reply, _)| reply)
}

async fn call_fenced<D: Driver>(
    driver: D,
    request: Request,
    context: Option<RequestContext>,
) -> Result<Served, Error> {
    let authority = driver.authority().await?;
    let now = driver.now();
    let scope = Scope::from_context(context.as_ref())?;
    driver.registry().reap(now);
    match request {
        Request::Capabilities => Ok((
            Reply::Capabilities(Capabilities {
                version: 1,
                run_id: authority.run,
                max_batch_rows: wire::MAX_BATCH_ROWS,
                max_batch_bytes: wire::MAX_BATCH_BYTES,
                max_prefetch_batches: prefetch_ceiling(driver.pool()),
            }),
            None,
        )),
        Request::Open(open) => open_stream(driver, authority, scope, context, open, now).await,
        Request::OpenSnapshot(open) => open_snapshot(driver, authority, scope, context, open).await,
        Request::Batch {
            run_id,
            stream_id,
            sequence,
        } => {
            check_run(authority, run_id)?;
            demand(
                driver,
                authority,
                Key {
                    scope,
                    id: stream_id,
                },
                context,
                sequence,
                now,
            )
            .await
        }
        Request::Close { run_id, stream_id } => {
            check_run(authority, run_id)?;
            close(
                &driver,
                authority,
                Key {
                    scope,
                    id: stream_id,
                },
                false,
                now,
            )
            .await
            .map(|reply| (reply, None))
        }
        Request::CloseSnapshot {
            run_id,
            snapshot_id,
        } => {
            let (snapshot_run, id) = wire::parse_snapshot_id(&snapshot_id)?;
            check_run(authority, run_id)?;
            check_run(authority, snapshot_run)?;
            close(&driver, authority, Key { scope, id }, true, now)
                .await
                .map(|reply| (reply, None))
        }
    }
}

fn check_run(authority: Authority, requested: Uuid) -> Result<(), Error> {
    if requested.is_nil() {
        return Err(wire::invalid().into());
    }
    if requested != authority.run {
        return Err(Error::abandoned());
    }
    Ok(())
}

async fn check_authority<D: Driver>(driver: &D, expected: Authority) -> Result<(), Error> {
    let observed = driver.authority().await?;
    if observed.run != expected.run {
        return Err(Error::abandoned());
    }
    if observed.term != expected.term {
        return Err(wire::unavailable().into());
    }
    Ok(())
}

fn check_dependency(
    registry: &Registry,
    dependency: Option<&Dependency>,
    now: u64,
) -> Result<(), Error> {
    if let Some(dependency) = dependency
        && registry
            .get(&dependency.key)
            .is_none_or(|record| !dependency.active(&record.entry, now))
    {
        return Err(Error::expired());
    }
    Ok(())
}

fn check_commit(
    registry: &Registry,
    entry: &Entry,
    previous: Option<Version>,
    dependency: Option<&Dependency>,
    now: u64,
) -> Result<(), Error> {
    check_dependency(registry, dependency, now)?;
    if entry.closed_at.is_none() {
        if !entry.active(now) {
            return Err(Error::expired());
        }
        if let Some(previous) = previous
            && let Some(current) = registry.get(&entry.key)
            && current.entry.version == previous
            && !current.entry.active(now)
        {
            return Err(Error::expired());
        }
    }
    Ok(())
}

#[derive(Clone)]
struct ReadFence {
    expires_at: u64,
    dependency: Option<Dependency>,
    renewable: Vec<(Uuid, Uuid)>,
}

impl ReadFence {
    fn for_entry(entry: &Entry) -> Self {
        Self {
            expires_at: entry.active_until(),
            dependency: Some(Dependency {
                key: entry.key.clone(),
                version: entry.version,
                handle: entry.handle_id(),
            }),
            renewable: entry
                .pins()
                .iter()
                .filter(|pin| pin.renewable())
                .map(|pin| (pin.snapshot().descriptor.id, pin.pin_id()))
                .collect(),
        }
    }

    fn check(&self, registry: &Registry, now: u64) -> Result<(), Error> {
        if now >= self.expires_at {
            return Err(Error::expired());
        }
        check_dependency(registry, self.dependency.as_ref(), now)
    }

    async fn verify<D: Driver>(&self, driver: &D, authority: Authority) -> Result<(), Error> {
        self.check(driver.registry(), driver.now())?;
        check_authority(driver, authority).await?;
        self.check(driver.registry(), driver.now())
    }

    async fn verify_protection<D: Driver>(
        &self,
        driver: &D,
        source: &Source<D::Store>,
        authority: Authority,
    ) -> Result<(), Error> {
        for &(table, pin) in &self.renewable {
            source
                .storage()
                .current_renewable_stream_pin(table, pin, driver.protection_owner(authority)?)
                .await
                .map_err(pin_read_error)?;
        }
        Ok(())
    }
}

fn install<D: Driver>(
    driver: &D,
    entry: Entry,
    previous: Option<Version>,
) -> Result<Arc<Stored>, Error> {
    let bytes = record_bytes(&entry)?;
    driver
        .registry()
        .install(
            entry,
            Some(previous),
            bytes,
            driver.pool().scheduler(),
            now_ms(),
        )?
        .ok_or_else(Error::expired)
}

fn record_bytes(entry: &Entry) -> Result<u64, ProtocolError> {
    let bytes = encoded_len(entry, state::MAX_RECORD_BYTES)?;
    // The validated manifest carries owned maps, vectors and scalar keys in RAM.
    Ok(bytes as u64 * 4 + 4096)
}

fn prefetch_ceiling(pool: &WorkerPool) -> u8 {
    let slots = pool.resources().working_bytes() / (16 * wire::MAX_BATCH_BYTES as u64);
    slots.min(u64::from(wire::MAX_PREFETCH)) as u8
}

pub(in crate::node) fn memory_pressure(pool: &WorkerPool) -> bool {
    let (_, _, bytes) = pool.scheduler().usage()[0];
    let resources = pool.resources();
    bytes.saturating_add(resources.task_memory_limit_bytes) > resources.working_bytes()
}

fn accepted_body(value: &impl serde::Serialize) -> Result<([u8; 32], Arc<str>), ProtocolError> {
    let length = encoded_len(value, wire::MAX_REQUEST_BYTES)?;
    let bytes = encode_exact(value, length)?;
    let identity = Sha256::digest(&bytes).into();
    let text = String::from_utf8(bytes).map_err(|_| wire::invalid())?;
    Ok((identity, Arc::from(text)))
}

async fn check_namespace<D: Driver>(
    driver: &D,
    source: &Source<D::Store>,
    authority: Authority,
) -> Result<CatalogFence, ProtocolError> {
    let namespace = driver.namespace(source).await?;
    let fence = CatalogFence {
        run_id: authority.run,
        scheduler_term: authority.term,
    };
    if namespace.is_frozen() || namespace.fence() != fence {
        return Err(wire::unavailable());
    }
    Ok(fence)
}

/// Pins the tables of a plan at one moment and checks it. The pins are released when it is refused.
async fn capture<D: Driver>(
    driver: &D,
    authority: Authority,
    context: Option<RequestContext>,
    plan: PlanText,
) -> Result<(Arc<PinnedPlan>, u64, bool), Error> {
    let source = driver.source(context).await?;
    let _working = driver
        .pool()
        .scheduler()
        .charge_memory(0, FENCE_READ_BYTES)?;
    let fence = check_namespace(driver, &source, authority).await?;
    check_authority(driver, authority).await?;
    let expires_at = driver
        .now()
        .checked_add(stream_lifetime_ms())
        .ok_or_else(wire::unavailable)?;
    let storage = source.storage();
    let pins = pin_at_one_moment(storage, &plan_tables(plan.plan()), |table| {
        storage.pin_table_stream(table, fence, nabedra_rt::ids::uuid_v4(), expires_at)
    })
    .await?;
    let pinned = PinnedPlan { plan, pins };
    let soon = async {
        let soon = pinned.check(storage, driver.pool()).await?;
        check_authority(driver, authority).await?;
        Ok::<_, Error>(soon)
    }
    .await;
    match soon {
        Ok(soon) => Ok((Arc::new(pinned), expires_at, soon)),
        Err(error) => {
            release_unused(storage, &pinned.pins).await;
            Err(error)
        }
    }
}

/// Releases pins that no stream has yet.
async fn release_unused<B: ObjectStore>(storage: &Storage<B>, pins: &[ReaderPin]) {
    for pin in pins {
        let _ = storage
            .release_reader_pin(pin.snapshot().descriptor.id, pin.pin_id())
            .await;
    }
}

async fn sync<D: Driver>(
    driver: &D,
    authority: Authority,
    stored: Arc<Stored>,
) -> Result<Arc<Stored>, Error> {
    let mut entry = stored.entry.clone();
    if entry.version.term != authority.term {
        entry.version = Version::advance(Some(entry.version), authority.term)?;
    }
    driver
        .commit(authority, entry, Some(stored.entry.version), None)
        .await
}

async fn open_snapshot<D: Driver>(
    driver: D,
    authority: Authority,
    scope: Scope,
    context: Option<RequestContext>,
    open: OpenSnapshot,
) -> Result<Served, Error> {
    check_run(authority, open.expected_run_id)?;
    if open.request_id.is_nil() || !(1..=wire::MAX_SHARDS).contains(&open.shards) {
        return Err(wire::invalid().into());
    }
    let _body_charge = driver
        .pool()
        .scheduler()
        .charge_memory(0, 2 * wire::MAX_REQUEST_BYTES as u64)?;
    let (digest, body) = accepted_body(&open)?;
    let key = Key {
        scope,
        id: open.request_id,
    };
    if let Some(previous) = driver.registry().get(&key) {
        return reopen(&driver, authority, previous, digest, true).await;
    }
    let (scan, expires_at, _) = capture(&driver, authority, context.clone(), open.plan).await?;
    let handle_id = nabedra_rt::ids::uuid_v4();
    let opened = SnapshotOpened {
        snapshot_id: wire::snapshot_id(authority.run, handle_id),
        run_id: authority.run,
        expires_at,
    };
    let entry = Entry {
        key,
        run: authority.run,
        version: Version::advance(None, authority.term)?,
        identity: digest,
        accepted_request: Some(body),
        context,
        scan: Some(scan),
        kind: Kind::Snapshot(Snapshot {
            opened: opened.clone(),
            handle_id,
            shards: open.shards,
        }),
        idle_at: opened.expires_at,
        closed_at: None,
    };
    commit_open(driver, authority, entry, None).await
}

async fn open_stream<D: Driver>(
    driver: D,
    authority: Authority,
    scope: Scope,
    context: Option<RequestContext>,
    open: Open,
    now: u64,
) -> Result<Served, Error> {
    check_run(authority, open.expected_run_id)?;
    if open.request_id.is_nil()
        || !(1..=wire::MAX_BATCH_ROWS).contains(&open.batch_rows)
        || open.prefetch_batches > wire::MAX_PREFETCH
        || (open.snapshot_id.is_none() && open.shard != 0)
    {
        return Err(wire::invalid().into());
    }
    let _body_charge = driver
        .pool()
        .scheduler()
        .charge_memory(0, 2 * wire::MAX_REQUEST_BYTES as u64)?;
    let (digest, body) = accepted_body(&open)?;
    let key = Key {
        scope,
        id: open.request_id,
    };
    if let Some(previous) = driver.registry().get(&key) {
        return reopen(&driver, authority, previous, digest, false).await;
    }
    let configured_idle_ms = driver.configured_idle_ms(now)?;

    let (scan, first, expires_at, soon, dependency, _shared, _pin_gate) = match &open.snapshot_id {
        Some(snapshot_id) => {
            let (run, id) = wire::parse_snapshot_id(snapshot_id)?;
            check_run(authority, run)?;
            let snapshot_key = Key {
                scope: key.scope.clone(),
                id,
            };
            let record = driver
                .registry()
                .handle(&snapshot_key)?
                .ok_or_else(Error::expired)?;
            let Kind::Snapshot(snapshot) = &record.entry.kind else {
                return Err(wire::conflict().into());
            };
            if !record.entry.active(now) {
                return Err(Error::expired());
            }
            if open.shard >= snapshot.shards {
                return Err(wire::invalid().into());
            }
            let scan = record.entry.scan.clone().ok_or_else(Error::expired)?;
            if scan.plan != open.plan {
                return Err(wire::fail(
                    ErrorCode::Conflict,
                    "the snapshot was made for another query",
                )
                .into());
            }
            let gate = lock_scan_pins(driver.registry(), &scan, &key.scope).await;
            let fence = ReadFence::for_entry(&record.entry);
            let source = driver.source(context.clone()).await?;
            check_namespace(&driver, &source, authority).await?;
            fence.verify(&driver, authority).await?;
            let mut borrow = StreamPinRead::begin(&driver, &source, &scan, authority).await?;
            let soon = async {
                scan.prove(source.storage()).await?;
                scan.check(source.storage(), driver.pool()).await
            }
            .await;
            borrow.finish().await?;
            fence.verify(&driver, authority).await?;
            let first = Place::start(open.shard, snapshot.shards);
            let expires_at = snapshot.opened.expires_at;
            // Hold the shared reservation during construction, until the
            // new rank takes its own replication and pin reservation.
            (
                scan,
                first,
                expires_at,
                soon?,
                fence.dependency,
                Some(record),
                gate,
            )
        }
        None => {
            let (scan, expires_at, soon) =
                capture(&driver, authority, context.clone(), open.plan.clone()).await?;
            (
                scan,
                Place::start(0, 1),
                expires_at,
                soon,
                None,
                None,
                Vec::new(),
            )
        }
    };
    let opened = Opened {
        stream_id: nabedra_rt::ids::uuid_v4(),
        run_id: authority.run,
        prefetch_batches: open.prefetch_batches.min(prefetch_ceiling(driver.pool())),
        expires_at,
    };
    let stream = Stream {
        opened,
        batch_rows: open.batch_rows,
        format: open.format,
        drop_last: open.drop_last,
        first,
        checkpoint: None,
        configured_idle_ms,
        continued: false,
    };
    // A query that runs to its end before it gives a row can take longer than a client may be silent.
    let idle_at = if soon {
        stream.idle_deadline(driver.now())?
    } else {
        expires_at
    };
    let entry = Entry {
        key,
        run: authority.run,
        version: Version::advance(None, authority.term)?,
        identity: digest,
        accepted_request: Some(body),
        context,
        scan: Some(scan),
        kind: Kind::Stream(stream),
        idle_at,
        closed_at: None,
    };
    commit_open(driver, authority, entry, dependency).await
}

async fn commit_open<D: Driver>(
    driver: D,
    authority: Authority,
    entry: Entry,
    dependency: Option<Dependency>,
) -> Result<Served, Error> {
    let key = entry.key.clone();
    let digest = entry.identity;
    let snapshot = matches!(entry.kind, Kind::Snapshot(_));
    let record = match driver.commit(authority, entry, None, dependency).await {
        Ok(record) => record,
        Err(Error::Protocol(error)) if error.code == ErrorCode::Conflict => {
            let previous = driver.registry().get(&key).ok_or(error)?;
            return reopen(&driver, authority, previous, digest, snapshot).await;
        }
        Err(error) => return Err(error),
    };
    opened_reply(&driver, authority, record).await
}

async fn opened_reply<D: Driver>(
    driver: &D,
    authority: Authority,
    record: Arc<Stored>,
) -> Result<Served, Error> {
    let fence = ReadFence::for_entry(&record.entry);
    fence.verify(driver, authority).await?;
    if !fence.renewable.is_empty() {
        let source = driver.source(record.entry.context.clone()).await?;
        fence.verify_protection(driver, &source, authority).await?;
    }
    let reply = match &record.entry.kind {
        Kind::Snapshot(snapshot) => Reply::SnapshotOpened(snapshot.opened.clone()),
        Kind::Stream(stream) => {
            let opened = stream.opened.clone();
            start_prefetch(driver.clone(), authority, record);
            Reply::Opened(opened)
        }
    };
    Ok((reply, Some(fence)))
}

async fn reopen<D: Driver>(
    driver: &D,
    authority: Authority,
    stored: Arc<Stored>,
    digest: [u8; 32],
    snapshot: bool,
) -> Result<Served, Error> {
    if stored.entry.identity != digest {
        return Err(wire::conflict().into());
    }
    if matches!(stored.entry.kind, Kind::Snapshot(_)) != snapshot {
        return Err(wire::conflict().into());
    }
    let fence = ReadFence::for_entry(&stored.entry);
    fence.check(driver.registry(), driver.now())?;
    let scan = stored.entry.scan.as_ref().ok_or_else(Error::expired)?;
    let source = driver.source(stored.entry.context.clone()).await?;
    check_namespace(driver, &source, authority).await?;
    fence.verify(driver, authority).await?;
    let mut borrow = StreamPinRead::begin(driver, &source, scan, authority).await?;
    let proof = scan.prove(source.storage()).await;
    borrow.finish().await?;
    fence.verify(driver, authority).await?;
    proof?;
    let record = sync(driver, authority, stored).await?;
    opened_reply(driver, authority, record).await
}

async fn close<D: Driver>(
    driver: &D,
    authority: Authority,
    key: Key,
    snapshot: bool,
    now: u64,
) -> Result<Reply, Error> {
    if key.id.is_nil() {
        return Err(wire::invalid().into());
    }
    let Some(previous) = driver.registry().handle(&key)? else {
        return Ok(Reply::Closed);
    };
    if snapshot != matches!(previous.entry.kind, Kind::Snapshot(_)) {
        return Err(wire::conflict().into());
    }
    let _pin_gate = write_scan_pins(driver.registry(), &previous).await;
    let previous = driver
        .registry()
        .get(&previous.entry.key)
        .ok_or_else(Error::expired)?;
    if previous.entry.scan.is_none() {
        if previous.entry.retained(now) {
            sync(driver, authority, previous).await?;
        }
    } else {
        let mut closed = previous.entry.clone();
        closed.version = Version::advance(Some(closed.version), authority.term)?;
        closed.closed_at = Some(now.min(closed.active_until()));
        closed.compact(now);
        let sealed =
            release_stream_pins(driver, authority, &previous, Some(&previous.entry.key)).await?;
        if let Err(error) = driver
            .commit(authority, closed, Some(previous.entry.version), None)
            .await
        {
            // The durable seal can already have made this stream unreadable.
            return Err(if sealed {
                close_outcome_unknown().into()
            } else {
                error
            });
        }
    }
    Ok(Reply::Closed)
}

/// The gates of all the pins, in one order for everybody.
fn pin_gates(
    registry: &Registry,
    scan: &PinnedPlan,
    scope: &Scope,
) -> Vec<Arc<tokio::sync::RwLock<()>>> {
    let mut pins: Vec<_> = scan.pins.iter().collect();
    pins.sort_by_key(|pin| pin.pin_id());
    pins.into_iter()
        .map(|pin| registry.pin_gate(scope, pin))
        .collect()
}

async fn lock_scan_pins(
    registry: &Registry,
    scan: &PinnedPlan,
    scope: &Scope,
) -> Vec<tokio::sync::OwnedRwLockReadGuard<()>> {
    let mut held = Vec::new();
    for gate in pin_gates(registry, scan, scope) {
        held.push(gate.read_owned().await);
    }
    held
}

async fn write_scan_pins(
    registry: &Registry,
    record: &Stored,
) -> Vec<tokio::sync::OwnedRwLockWriteGuard<()>> {
    let mut held = Vec::new();
    if let Some(scan) = &record.entry.scan {
        for gate in pin_gates(registry, scan, &record.entry.key.scope) {
            held.push(gate.write_owned().await);
        }
    }
    held
}

async fn reclaim_expired<D: Driver>(driver: &D, record: Arc<Stored>) -> Result<(), Error> {
    let authority = driver.authority().await?;
    let now = driver.now();
    if awaiting_stream_sweep_cutoff(&record.entry, now) {
        return Ok(());
    }
    let _pin_gate = write_scan_pins(driver.registry(), &record).await;
    let Some(record) = driver.registry().get(&record.entry.key) else {
        return Ok(());
    };
    let now = driver.now();
    if record.entry.active(now) || awaiting_stream_sweep_cutoff(&record.entry, now) {
        return Ok(());
    }
    if release_stream_pins(driver, authority, &record, None).await? {
        for pin in record.entry.pins() {
            driver
                .registry()
                .forget_expired_pin(&record.entry.key.scope, pin, now_ms());
        }
    }
    Ok(())
}

fn awaiting_stream_sweep_cutoff(entry: &Entry, now: u64) -> bool {
    entry.pins().iter().any(|pin| {
        pin.expires_at().is_some_and(|expiry| now >= expiry) && !pin.past_stream_sweep_cutoff(now)
    })
}

async fn observe_expired_release<D: Driver>(driver: &D, record: &Stored) -> Result<(), Error> {
    if record.entry.pins().is_empty() {
        return Ok(());
    }
    let source = driver.source(record.entry.context.clone()).await?;
    for pin in record.entry.pins() {
        if !source
            .storage()
            .stream_pin_is_sealed(pin.snapshot().descriptor.id, pin.pin_id())
            .await
            .map_err(|_| wire::unavailable())?
        {
            return Ok(());
        }
    }
    for pin in record.entry.pins() {
        driver
            .registry()
            .forget_expired_pin(&record.entry.key.scope, pin, now_ms());
    }
    Ok(())
}

/// Releases the pins that no other stream uses. Says whether all of them were released.
async fn release_stream_pins<D: Driver>(
    driver: &D,
    authority: Authority,
    record: &Stored,
    closing: Option<&Key>,
) -> Result<bool, Error> {
    let pins = record.entry.pins();
    if pins.is_empty() {
        return Ok(false);
    }
    let mut all = true;
    for pin in pins {
        all &= release_stream_pin(driver, authority, record, pin, closing).await?;
    }
    Ok(all)
}

async fn release_stream_pin<D: Driver>(
    driver: &D,
    authority: Authority,
    record: &Stored,
    pin: &ReaderPin,
    closing: Option<&Key>,
) -> Result<bool, Error> {
    if pin.fence().run_id != authority.run {
        return Err(Error::abandoned());
    }
    let scope = &record.entry.key.scope;
    if driver.registry().uses_pin(scope, pin, closing, now_ms()) {
        return Ok(false);
    }
    check_authority(driver, authority).await?;
    let source = driver.source(record.entry.context.clone()).await?;
    check_namespace(driver, &source, authority).await?;
    // A sibling handle can still replay on a slower peer during this window.
    if awaiting_stream_sweep_cutoff(&record.entry, driver.now()) {
        return Ok(false);
    }
    let store = source.storage();
    let table = pin.snapshot().descriptor.id;
    if pin.renewable() {
        match store
            .current_renewable_stream_pin(table, pin.pin_id(), driver.protection_owner(authority)?)
            .await
        {
            Ok(epoch) => store
                .seal_renewable_stream_pin(table, pin.pin_id(), epoch)
                .await
                .map_err(|_| close_outcome_unknown())?,
            Err(StorageError::Conflict | StorageError::NotFound) => {
                return store
                    .resume_reader_pin_release(table, pin.pin_id())
                    .await
                    .map_err(|_| close_outcome_unknown().into());
            }
            Err(_) => return Err(close_outcome_unknown().into()),
        }
    } else {
        store
            .seal_stream_pin(table, pin.pin_id(), authority.term)
            .await
            .map_err(|_| close_outcome_unknown())?;
    }
    Ok(true)
}

fn close_outcome_unknown() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "stream close outcome is unknown; retry closing the same handle",
        crate::protocol::Outcome::Unknown,
    )
}

/// Keeps the pins of a stream from being released while it reads.
struct StreamPinRead<B: ObjectStore + 'static> {
    source: Source<B>,
    reader: Uuid,
    /// Tables and pins where the reader is written down.
    held: Vec<(Uuid, Uuid)>,
}

impl<B: ObjectStore + 'static> StreamPinRead<B> {
    async fn begin<D: Driver<Store = B>>(
        driver: &D,
        source: &Source<B>,
        scan: &PinnedPlan,
        authority: Authority,
    ) -> Result<Self, Error> {
        let mut hold = Self {
            source: source.clone(),
            reader: nabedra_rt::ids::uuid_v4(),
            held: Vec::new(),
        };
        for pin in &scan.pins {
            if pin.fence().run_id != authority.run || pin.fence().scheduler_term > authority.term {
                return Err(wire::unavailable().into());
            }
            let (table, id) = (pin.snapshot().descriptor.id, pin.pin_id());
            // Written before the answer comes: one that is lost can have been accepted.
            hold.held.push((table, id));
            let store = source.storage();
            if pin.renewable() {
                let epoch = store
                    .current_renewable_stream_pin(table, id, driver.protection_owner(authority)?)
                    .await
                    .map_err(pin_read_error)?;
                store
                    .begin_renewable_stream_pin_read(table, id, epoch, hold.reader)
                    .await
                    .map_err(pin_read_error)?;
            } else {
                store
                    .begin_stream_pin_read(table, id, authority.term, hold.reader)
                    .await
                    .map_err(pin_read_error)?;
            }
        }
        Ok(hold)
    }

    async fn finish(&mut self) -> Result<(), Error> {
        while let Some(&(table, pin)) = self.held.last() {
            self.source
                .storage()
                .finish_stream_pin_read(table, pin, self.reader)
                .await
                .map_err(|_| wire::unavailable())?;
            self.held.pop();
        }
        Ok(())
    }
}

fn pin_read_error(error: StorageError) -> Error {
    match error {
        StorageError::NotFound => Error::expired(),
        _ => wire::unavailable().into(),
    }
}
impl<B: ObjectStore + 'static> Drop for StreamPinRead<B> {
    fn drop(&mut self) {
        if self.held.is_empty() {
            return;
        }
        let (source, reader) = (self.source.clone(), self.reader);
        let held = std::mem::take(&mut self.held);
        nabedra_rt::task::spawn(async move {
            for (table, pin) in held {
                if let Err(error) = source
                    .storage()
                    .finish_stream_pin_read(table, pin, reader)
                    .await
                {
                    eprintln!("nabedra-db: OLAP stream pin read settlement failed ({error})");
                }
            }
        });
    }
}

struct BatchOwner {
    output: Arc<Output>,
    _delivery: Delivery,
}
impl AsRef<[u8]> for BatchOwner {
    fn as_ref(&self) -> &[u8] {
        self.output.bytes.as_deref().unwrap_or_default()
    }
}

fn demand_position(
    record: &Stored,
    sequence: u64,
    now: u64,
) -> Result<(&Stream, Place, Option<&Checkpoint>), Error> {
    let Kind::Stream(stream) = &record.entry.kind else {
        return Err(wire::conflict().into());
    };
    if !record.entry.active(now) {
        return Err(Error::expired());
    }
    match &stream.checkpoint {
        Some(checkpoint) if sequence == checkpoint.sequence => {
            Ok((stream, checkpoint.first.clone(), Some(checkpoint)))
        }
        Some(checkpoint)
            if checkpoint.sequence.checked_add(1) == Some(sequence)
                && matches!(checkpoint.outcome, Frame::Bytes(_)) =>
        {
            Ok((stream, checkpoint.next.clone(), None))
        }
        None if sequence == 0 => Ok((stream, stream.first.clone(), None)),
        _ => Err(wire::conflict().into()),
    }
}

async fn demand<D: Driver>(
    driver: D,
    authority: Authority,
    key: Key,
    context: Option<RequestContext>,
    sequence: u64,
    now: u64,
) -> Result<Served, Error> {
    if key.id.is_nil() {
        return Err(wire::invalid().into());
    }
    let registry = driver.registry();
    let mut record = registry.handle(&key)?.ok_or_else(Error::expired)?;
    demand_position(&record, sequence, now)?;
    record.activity.is_asked();
    let scan = record.entry.scan.as_ref().ok_or_else(Error::expired)?;
    let _pin_gate = lock_scan_pins(registry, scan, &record.entry.key.scope).await;
    let delivery = record.activity.delivery()?;
    // A batch or close may have committed between lookup and permit acquisition.
    record = registry
        .get(&record.entry.key)
        .filter(|current| Arc::ptr_eq(&current.activity, &record.activity))
        .ok_or_else(Error::expired)?;
    let (stream, first, replay) = demand_position(&record, sequence, driver.now())?;
    let fence = ReadFence::for_entry(&record.entry);
    let source = driver.source(context.clone()).await?;
    check_namespace(&driver, &source, authority).await?;
    let scan = record.entry.scan.as_ref().ok_or_else(Error::expired)?;
    fence.verify(&driver, authority).await?;
    let mut borrow = StreamPinRead::begin(&driver, &source, scan, authority).await?;
    let result = async {
        scan.prove(source.storage()).await?;
        if context.is_some() {
            scan.authorize(source.storage()).await?;
        }
        fence.verify(&driver, authority).await?;
        let output = if let Some(checkpoint) = replay
            && !matches!(checkpoint.outcome, Frame::Bytes(_))
        {
            Arc::new(Output::new(checkpoint.clone(), None, None))
        } else if let Some(output) = take_cached(&record, authority.term, sequence, &first) {
            output
        } else {
            let _scanning = record.activity.scanning.lock().await;
            fence.verify(&driver, authority).await?;
            match take_cached(&record, authority.term, sequence, &first) {
                Some(output) => output,
                None => {
                    let slot = output_slot(driver.registry())?;
                    let output =
                        scan_one(&driver, &source, &record, stream, sequence, first, slot).await;
                    if matches!(&output, Err(Error::Protocol(error)) if retryable(error)) {
                        driver.registry().evict_speculation();
                    }
                    let output = output?;
                    let mut cache = record.activity.cache.lock().unwrap();
                    cache.check_term(authority.term);
                    cache.last = Some((sequence, output.clone()));
                    output
                }
            }
        };
        Ok::<_, Error>(output)
    }
    .await;
    borrow.finish().await?;
    fence.verify(&driver, authority).await?;
    let output = result?;
    let updated = if let Some(checkpoint) = replay {
        if output.checkpoint != *checkpoint {
            return Err(wire::fail(
                ErrorCode::InternalError,
                "stream replay failed verification",
            )
            .into());
        }
        sync(&driver, authority, record.clone()).await?
    } else {
        let mut entry = record.entry.clone();
        let Kind::Stream(stream) = &mut entry.kind else {
            return Err(wire::conflict().into());
        };
        stream.checkpoint = Some(output.checkpoint.clone());
        entry.version = Version::advance(Some(entry.version), authority.term)?;
        entry.idle_at = stream.idle_deadline(driver.now())?;
        entry.context = context;
        driver
            .commit(authority, entry, Some(record.entry.version), None)
            .await?
    };
    let published = ReadFence::for_entry(&updated.entry);
    published.verify(&driver, authority).await?;
    published
        .verify_protection(&driver, &source, authority)
        .await?;
    let reply = match &output.checkpoint.outcome {
        Frame::Bytes(_) => {
            let expires_at = updated.entry.hard_expires_at();
            let last = output.checkpoint.next.end;
            {
                let mut cache = updated.activity.cache.lock().unwrap();
                cache.check_term(authority.term);
                cache.last = Some((sequence, output.clone()));
            }
            start_prefetch(driver, authority, updated);
            Reply::Batch(Batch {
                bytes: Bytes::from_owner(BatchOwner {
                    output,
                    _delivery: delivery,
                }),
                format: stream.format,
                release: None,
                expires_at,
                last,
            })
        }
        Frame::Eof => Reply::Eof,
        Frame::Error(error) => return Err(error.clone().into()),
    };
    Ok((reply, Some(published)))
}

fn take_cached(record: &Stored, term: u64, sequence: u64, first: &Place) -> Option<Arc<Output>> {
    record
        .activity
        .cache
        .lock()
        .unwrap()
        .take(term, sequence, first)
}

fn output_slot(registry: &Registry) -> Result<OwnedSemaphorePermit, ProtocolError> {
    match registry.outputs.clone().try_acquire_owned() {
        Ok(slot) => Ok(slot),
        Err(_) => {
            registry.evict_speculation();
            registry
                .outputs
                .clone()
                .try_acquire_owned()
                .map_err(|_| wire::overloaded())
        }
    }
}

/// Makes the batch at `first`, with the reader that made the one before it when it is still here.
async fn scan_one<D: Driver>(
    driver: &D,
    source: &Source<D::Store>,
    record: &Arc<Stored>,
    stream: &Stream,
    sequence: u64,
    first: Place,
    slot: OwnedSemaphorePermit,
) -> Result<Arc<Output>, Error> {
    let Some(scan) = record.entry.scan.clone() else {
        return Err(Error::expired());
    };
    let pool = driver.pool();
    let eviction = driver.registry().eviction.load(Ordering::Acquire);
    let parts = stream.parts();
    let reader = record.activity.reader.lock().unwrap().take();
    let mut unused = None;
    let result = async {
        if first.end {
            let part = Part {
                bytes: None,
                next: first.clone(),
            };
            Ok((part, None))
        } else if let Some(reader) = reader.filter(|reader| reader.at(&first)) {
            plan::go_on(pool, &scan.plan, reader, parts, &mut unused).await
        } else {
            let asked = Asked::new(source.clone(), pool, scan.plan.clone(), &scan.pins, None);
            asked.await?.read(first.clone(), parts).await
        }
    };
    let result = tokio::select! {
        biased;
        result = result => result,
        () = record.activity.leave() => return Err(wire::overloaded().into()),
    };
    let (next, outcome, bytes) = match result {
        Ok((part, rest)) => {
            keep_reader(driver, record, rest, eviction);
            match part.bytes {
                Some(bytes) => {
                    let charge = pool.scheduler().charge_memory(0, bytes.len() as u64)?;
                    let bytes = Bytes::from_owner(ChargedPart(bytes, charge));
                    let digest = Sha256::digest(&bytes).into();
                    (part.next, Frame::Bytes(digest), Some(bytes))
                }
                None => (part.next, Frame::Eof, None),
            }
        }
        Err(error) if retryable(&error) => {
            keep_reader(driver, record, unused, eviction);
            return Err(error.into());
        }
        Err(error) => (first.clone(), Frame::Error(error), None),
    };
    let slot = bytes.is_some().then_some(slot);
    Ok(Arc::new(Output::new(
        Checkpoint {
            sequence,
            first,
            next,
            outcome,
        },
        bytes,
        slot,
    )))
}

/// Keeps what makes the next batch, unless the stream is over or memory is needed for others.
fn keep_reader<D: Driver>(driver: &D, record: &Arc<Stored>, reader: Option<Reader>, eviction: u64) {
    let Some(reader) = reader else { return };
    if !reader.cheap() {
        record.activity.costly.store(true, Ordering::Release);
    }
    let wanted = !reader.cheap() || driver.registry().eviction.load(Ordering::Acquire) == eviction;
    let current = driver.registry().get(&record.entry.key).is_some_and(|now| {
        Arc::ptr_eq(&now.activity, &record.activity) && now.entry.active(driver.now())
    });
    if wanted && current {
        *record.activity.reader.lock().unwrap() = Some(reader);
    }
}

struct ChargedPart(Vec<u8>, #[allow(dead_code)] crate::scheduling::MemoryCharge);
impl AsRef<[u8]> for ChargedPart {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

/// Answers a query of a plan from the tables it has pinned.
async fn answer<D: Driver>(
    driver: &D,
    context: Option<RequestContext>,
    id: Uuid,
    operation: Operation,
    pins: &[ReaderPin],
    others: Option<&dyn Others>,
) -> Result<EncodedResponse, ProtocolError> {
    let (plan, format) = match operation {
        Operation::Collect(payload) => (payload.plan, Some(payload.format)),
        Operation::Count(payload) => {
            let asked = ask(driver, context, payload.plan, pins, others).await?;
            let count = asked.count().await?;
            return Ok(encode_success(id, &count, false));
        }
        Operation::Explain(payload) => {
            let asked = ask(driver, context, payload.plan, pins, None).await?;
            let text = asked.explain()?;
            return Ok(encode_success(id, &ExecuteResult::Explain(text), false));
        }
        _ => return Err(plan::expected_plan()),
    };
    let format = format.unwrap_or_default();
    let parts = plan::collected(format);
    let asked = ask(driver, context.clone(), plan, pins, others).await?;
    let (part, rest) = asked.read(Place::start(0, 1), parts).await?;
    let next = if part.next.end {
        None
    } else {
        let next = continue_result(driver, context, &asked, pins, parts, &part, rest).await;
        Some(next.map_err(|error| match error {
            Error::Protocol(error) => error,
            Error::Stream(_) => wire::unavailable(),
        })?)
    };
    let bytes = part.bytes.unwrap_or_default();
    Ok(crate::api::result::first_part(
        id,
        format,
        bytes,
        next.as_deref(),
    ))
}

async fn ask<'a, D: Driver>(
    driver: &D,
    context: Option<RequestContext>,
    plan: PlanText,
    pins: &[ReaderPin],
    others: Option<&'a dyn Others>,
) -> Result<Asked<'a, Source<D::Store>>, ProtocolError> {
    let source = driver.source(context).await?;
    Asked::new(source, driver.pool(), plan, pins, others).await
}

/// Keeps the rest of a collected result as a stream, and gives what asks for its next part.
async fn continue_result<D: Driver>(
    driver: &D,
    context: Option<RequestContext>,
    asked: &Asked<'_, Source<D::Store>>,
    held: &[ReaderPin],
    parts: Parts,
    part: &Part,
    reader: Option<Reader>,
) -> Result<String, Error> {
    let authority = driver.reading().await?;
    let scope = Scope::from_context(context.as_ref())?;
    driver.registry().reap(driver.now());
    let source = driver.source(context.clone()).await?;
    let fence = check_namespace(driver, &source, authority).await?;
    let expires_at = driver
        .now()
        .checked_add(stream_lifetime_ms())
        .ok_or_else(wire::unavailable)?;
    let mut pins = Vec::with_capacity(held.len());
    for pin in held {
        match source.storage().pin_stream_of(pin, fence, expires_at).await {
            Ok(pin) => pins.push(pin),
            Err(_) => {
                release_unused(source.storage(), &pins).await;
                return Err(wire::unavailable().into());
            }
        }
    }
    let first = Place::start(0, 1);
    let bytes = part.bytes.as_deref().unwrap_or_default();
    let stream = Stream {
        opened: Opened {
            stream_id: nabedra_rt::ids::uuid_v4(),
            run_id: authority.run,
            prefetch_batches: 1.min(prefetch_ceiling(driver.pool())),
            expires_at,
        },
        batch_rows: parts.rows,
        format: parts.format.into(),
        drop_last: false,
        first: first.clone(),
        checkpoint: Some(Checkpoint {
            sequence: 0,
            first,
            next: part.next.clone(),
            outcome: Frame::Bytes(Sha256::digest(bytes).into()),
        }),
        configured_idle_ms: None,
        continued: true,
    };
    let next = wire::next_token(authority.run, stream.opened.stream_id, 1);
    let entry = Entry {
        key: Key {
            scope,
            id: nabedra_rt::ids::uuid_v4(),
        },
        run: authority.run,
        version: Version::advance(None, authority.term)?,
        identity: *stream
            .opened
            .stream_id
            .as_bytes()
            .repeat(2)
            .first_chunk()
            .expect("32 bytes"),
        accepted_request: None,
        context,
        scan: Some(Arc::new(PinnedPlan {
            plan: asked.plan.clone(),
            pins,
        })),
        idle_at: stream.idle_deadline(driver.now())?,
        kind: Kind::Stream(stream),
        closed_at: None,
    };
    if let Some(stored) = driver.keep(authority, entry).await? {
        // The pins of the request go with it.
        asked.store.storage().follow(stored.entry.pins());
        stored.activity.is_asked();
        *stored.activity.reader.lock().unwrap() = reader;
        start_prefetch(driver.clone(), authority, stored);
    }
    Ok(next)
}

/// Keeps a new stream in this process and on the machines that would take over from it.
async fn keep_here<D: Driver>(
    driver: &D,
    authority: Authority,
    entry: Entry,
) -> Result<Arc<Stored>, Error> {
    let scope = entry.key.scope.clone();
    let mut attempts = 0;
    loop {
        match driver.commit(authority, entry.clone(), None, None).await {
            Ok(stored) => return Ok(stored),
            Err(Error::Protocol(error)) if error.code == ErrorCode::Overloaded && attempts < 4 => {
                attempts += 1;
                let now = driver.now();
                if let Some(oldest) = driver.registry().oldest_continued(&scope, now) {
                    let _ = close(driver, authority, oldest, false, now).await;
                    driver.registry().reap(driver.now());
                    continue;
                }
                let source = driver.source(entry.context.clone()).await?;
                release_unused(source.storage(), entry.pins()).await;
                return Err(error.into());
            }
            // Another worker can have it already, so its pins stay until they expire.
            Err(error) => return Err(error),
        }
    }
}

struct Speculation {
    activity: Arc<Activity>,
    released: bool,
}
impl Speculation {
    fn settled(&mut self) -> bool {
        if self
            .activity
            .speculative
            .compare_exchange(1, 0, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.released = true;
            true
        } else {
            self.activity.speculative.store(1, Ordering::Release);
            false
        }
    }
}
impl Drop for Speculation {
    fn drop(&mut self) {
        if !self.released {
            self.activity.speculative.store(0, Ordering::Release);
        }
    }
}
fn start_prefetch<D: Driver>(driver: D, authority: Authority, record: Arc<Stored>) {
    let Kind::Stream(stream) = &record.entry.kind else {
        return;
    };
    if !record.entry.active(driver.now())
        || stream.opened.prefetch_batches == 0
        || stream
            .checkpoint
            .as_ref()
            .is_some_and(|checkpoint| !matches!(checkpoint.outcome, Frame::Bytes(_)))
    {
        return;
    }
    let state = &record.activity.speculative;
    let mut previous = state.load(Ordering::Acquire);
    loop {
        let next = if previous == 0 { 1 } else { 2 };
        match state.compare_exchange_weak(previous, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(0) => break,
            Ok(_) => return,
            Err(observed) => previous = observed,
        }
    }
    let mut running = Speculation {
        activity: record.activity.clone(),
        released: false,
    };
    nabedra_rt::task::spawn(async move {
        loop {
            let _ = prefetch(&driver, authority, &record).await;
            if running.settled() {
                break;
            }
        }
    });
}

async fn prefetch<D: Driver>(
    driver: &D,
    authority: Authority,
    record: &Arc<Stored>,
) -> Result<(), Error> {
    let registry = driver.registry();
    let Ok(Ok(_worker)) = nabedra_rt::time::timeout(
        Duration::from_millis(250),
        registry.speculation.clone().acquire_owned(),
    )
    .await
    else {
        return Ok(());
    };
    if !driver.may_speculate() {
        return Ok(());
    }
    // The active scanner retains its descriptor and source independently of
    // close/expiry. Late speculative output can be dropped without replication.
    for _ in 0..wire::MAX_PREFETCH {
        if registry.stopped.load(Ordering::Acquire) || !driver.may_speculate() {
            break;
        }
        check_authority(driver, authority).await?;
        let Some(scan) = &record.entry.scan else {
            break;
        };
        let _pin_gate = lock_scan_pins(registry, scan, &record.entry.key.scope).await;
        let _scanning = record.activity.scanning.lock().await;
        let Some(current) = registry.get(&record.entry.key) else {
            break;
        };
        let Kind::Stream(stream) = &current.entry.kind else {
            break;
        };
        if !Arc::ptr_eq(&current.activity, &record.activity)
            || !current.entry.active(driver.now())
            || stream.opened.prefetch_batches == 0
        {
            break;
        }
        let source = driver.source(current.entry.context.clone()).await?;
        check_namespace(driver, &source, authority).await?;
        let next = if let Some(checkpoint) = &stream.checkpoint {
            if !matches!(checkpoint.outcome, Frame::Bytes(_)) {
                break;
            }
            let Some(next) = checkpoint.sequence.checked_add(1) else {
                break;
            };
            (next, checkpoint.next.clone())
        } else {
            (0, stream.first.clone())
        };
        let (sequence, first) = {
            let mut cache = current.activity.cache.lock().unwrap();
            cache.check_term(authority.term);
            if cache.ahead.len() >= stream.opened.prefetch_batches as usize {
                break;
            }
            // A demand can have the next frame already, and be writing its checkpoint.
            let next = match &cache.last {
                Some((sequence, output)) if *sequence >= next.0 => {
                    if !matches!(output.checkpoint.outcome, Frame::Bytes(_)) {
                        break;
                    }
                    let Some(after) = sequence.checked_add(1) else {
                        break;
                    };
                    (after, output.checkpoint.next.clone())
                }
                _ => next,
            };
            if let Some((sequence, ahead)) = cache.ahead.last_key_value() {
                if !matches!(ahead.output.checkpoint.outcome, Frame::Bytes(_)) {
                    break;
                }
                let Some(sequence) = sequence.checked_add(1) else {
                    break;
                };
                (sequence, ahead.output.checkpoint.next.clone())
            } else {
                next
            }
        };
        let Ok(speculative_slot) = registry.speculative_outputs.clone().try_acquire_owned() else {
            break;
        };
        let Ok(output_slot) = registry.outputs.clone().try_acquire_owned() else {
            break;
        };
        let eviction = registry.eviction.load(Ordering::Acquire);
        let scan = current.entry.scan.as_ref().ok_or_else(Error::expired)?;
        let fence = ReadFence::for_entry(&current.entry);
        fence.verify(driver, authority).await?;
        let mut borrow = StreamPinRead::begin(driver, &source, scan, authority).await?;
        let output = scan_one(
            driver,
            &source,
            &current,
            stream,
            sequence,
            first,
            output_slot,
        )
        .await;
        borrow.finish().await?;
        // A demand can write its checkpoint meanwhile, so the record may have another version by now.
        check_authority(driver, authority).await?;
        let output = output?;
        let evicted = registry.eviction.load(Ordering::Acquire) != eviction;
        if evicted && !current.activity.costly.load(Ordering::Acquire) {
            break;
        }
        let Some(present) = registry.get(&record.entry.key) else {
            break;
        };
        let Kind::Stream(now) = &present.entry.kind else {
            break;
        };
        // The frame before this one may have been taken meanwhile, but not this one.
        let demanded = now
            .checkpoint
            .as_ref()
            .is_some_and(|one| one.sequence >= sequence);
        if demanded
            || !Arc::ptr_eq(&present.activity, &current.activity)
            || !present.entry.active(driver.now())
        {
            break;
        }
        let terminal = !matches!(output.checkpoint.outcome, Frame::Bytes(_));
        let mut cache = present.activity.cache.lock().unwrap();
        cache.check_term(authority.term);
        cache.ahead.insert(
            sequence,
            Ahead {
                output,
                _slot: speculative_slot,
            },
        );
        drop(cache);
        if terminal {
            break;
        }
    }
    Ok(())
}
