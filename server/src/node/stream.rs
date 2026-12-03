//! OLAP stream leases and deterministic batch replay. Only workers own lookahead.
mod distributed;
#[cfg(any(test, feature = "olap-join-preview"))]
pub(in crate::node) use distributed::recover_join_intents;
pub(in crate::node) use distributed::start_pin_reaper;
#[cfg(any(test, feature = "olap-join-preview"))]
pub(in crate::node) mod join_retry;
#[cfg(test)]
mod sim_tests;
mod state;
#[cfg(test)]
mod tests;
pub(crate) mod wire;

#[cfg(any(test, feature = "olap-join-preview"))]
pub(crate) use distributed::remote_join;
pub(super) use distributed::{PATH, handler};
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
    queue_runtime::now_ms,
    queue_transport::{encode_exact, encoded_len},
    runtime::DataGrant,
};
use crate::{
    engine::{
        Engine,
        stream::{Cursor, PinnedScan, ScanReader},
    },
    protocol::{ErrorCode, MAX_CATALOG_BYTES, ProtocolError, Query},
    storage::{
        CatalogFence, LoadedTableNamespace, ObjectStore, Storage, StorageError,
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
                    if memory_pressure(engine.worker_pool()) {
                        registry.evict_speculation();
                    }
                }
            });
        }
        let driver = LocalDriver {
            registry: self.registry.clone(),
            changes: self.changes.clone(),
            engine: engine.clone(),
            run: run_id,
        };
        call_fenced(driver, request, None)
            .await
            .map(|(reply, _)| reply)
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
        #[cfg(any(test, feature = "olap-join-preview"))]
        Request::CollectJoin { .. } => Err(wire::invalid().into()),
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
    renewable: Option<(Uuid, Uuid)>,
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
            renewable: entry.scan.as_ref().and_then(|scan| {
                let pin = scan.durable_pin()?;
                pin.renewable()
                    .then_some((pin.snapshot().descriptor.id, pin.pin_id()))
            }),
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
        if let Some((table, pin)) = self.renewable {
            source
                .storage()
                .current_renewable_stream_pin(table, pin, driver.protection_owner(authority)?)
                .await
                .map_err(pin_read_error)?;
        }
        Ok(())
    }

    fn checked_storage<'a, D: Driver>(
        &'a self,
        driver: &'a D,
        source: &'a Source<D::Store>,
        authority: Authority,
    ) -> Storage<impl ObjectStore + 'a> {
        // A single scan step can open several index pages and shards.
        source.storage().checked_reads(move || async move {
            self.verify(driver, authority)
                .await
                .map_err(|_| StorageError::Unavailable)?;
            self.verify_protection(driver, source, authority)
                .await
                .map_err(|_| StorageError::Unavailable)
        })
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

async fn capture<D: Driver>(
    driver: &D,
    authority: Authority,
    context: Option<RequestContext>,
    table_id: Uuid,
    query: Query,
) -> Result<
    (
        Arc<PinnedScan>,
        ReadFence,
        Source<D::Store>,
        crate::scheduling::MemoryCharge,
    ),
    Error,
> {
    let source = driver.source(context).await?;
    let charge = driver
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
    let pin = storage
        .pin_table_stream(table_id, fence, nabedra_rt::ids::uuid_v4(), expires_at)
        .await
        .map_err(|error| match error {
            StorageError::NotFound => wire::fail(ErrorCode::NotFound, "table not found"),
            StorageError::Conflict => wire::conflict(),
            _ => wire::unavailable(),
        })?;
    let pin_id = pin.pin_id();
    let expires_at = pin.hard_expires_at().ok_or_else(wire::unavailable)?;
    let scan = match PinnedScan::from_reader_pin(pin, query) {
        Ok(scan) => scan,
        Err(error) => {
            let _ = storage.release_reader_pin(table_id, pin_id).await;
            return Err(error.into());
        }
    };
    Ok((
        Arc::new(scan),
        ReadFence {
            expires_at,
            dependency: None,
            renewable: None,
        },
        source,
        charge,
    ))
}

async fn initial_cursor<D: Driver>(
    driver: &D,
    authority: Authority,
    source: &Source<D::Store>,
    scan: &PinnedScan,
    fence: &ReadFence,
    shard: u32,
    shards: u32,
) -> Result<Cursor, Error> {
    fence.verify(driver, authority).await?;
    // A fresh pin has no registered handle that could initiate early release.
    let mut borrow = if fence.dependency.is_some() || fence.renewable.is_some() {
        StreamPinRead::begin(driver, source, scan, authority).await?
    } else {
        None
    };
    let storage = fence.checked_storage(driver, source, authority);
    let cursor = scan.cursor_at(&storage, driver.pool(), shard, shards).await;
    if let Some(hold) = &mut borrow {
        hold.finish().await?;
    }
    fence.verify(driver, authority).await?;
    if cursor.is_err()
        && fence.dependency.is_none()
        && let Some(pin) = scan.durable_pin()
    {
        let _ = source
            .storage()
            .release_reader_pin(pin.snapshot().descriptor.id, pin.pin_id())
            .await;
    }
    Ok(cursor?)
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
    let (scan, fence, source, _working) = capture(
        &driver,
        authority,
        context.clone(),
        open.table_id,
        open.query,
    )
    .await?;
    initial_cursor(&driver, authority, &source, &scan, &fence, 0, open.shards).await?;
    let handle_id = nabedra_rt::ids::uuid_v4();
    let opened = SnapshotOpened {
        snapshot_id: wire::snapshot_id(authority.run, handle_id),
        run_id: authority.run,
        expires_at: fence.expires_at,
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

    let (scan, first, expires_at, dependency, _working, _pin_gate) = match &open.snapshot_id {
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
            let scan = record.entry.scan.clone().ok_or_else(Error::expired)?;
            scan.check_query(open.table_id, &open.query)?;
            let gate = lock_scan_pin(driver.registry(), &scan, &key.scope).await;
            let fence = ReadFence::for_entry(&record.entry);
            let source = driver.source(context.clone()).await?;
            check_namespace(&driver, &source, authority).await?;
            let first = initial_cursor(
                &driver,
                authority,
                &source,
                &scan,
                &fence,
                open.shard,
                snapshot.shards,
            )
            .await?;
            // Hold the shared reservation during construction, until the
            // new rank takes its own replication and pin reservation.
            (
                scan,
                first,
                snapshot.opened.expires_at,
                fence.dependency,
                Some(record),
                gate,
            )
        }
        None => {
            let (scan, fence, source, working) = capture(
                &driver,
                authority,
                context.clone(),
                open.table_id,
                open.query.clone(),
            )
            .await?;
            let first = initial_cursor(&driver, authority, &source, &scan, &fence, 0, 1).await?;
            let opened = Opened {
                stream_id: nabedra_rt::ids::uuid_v4(),
                run_id: authority.run,
                prefetch_batches: open.prefetch_batches.min(prefetch_ceiling(driver.pool())),
                expires_at: fence.expires_at,
            };
            let entry = stream_entry(
                authority,
                context,
                digest,
                body,
                key,
                &open,
                opened,
                scan,
                first,
                driver.now(),
                configured_idle_ms,
            )?;
            let reply = commit_open(driver, authority, entry, None).await;
            drop(working);
            return reply;
        }
    };
    let opened = Opened {
        stream_id: nabedra_rt::ids::uuid_v4(),
        run_id: authority.run,
        prefetch_batches: open.prefetch_batches.min(prefetch_ceiling(driver.pool())),
        expires_at,
    };
    let entry = stream_entry(
        authority,
        context,
        digest,
        body,
        key,
        &open,
        opened,
        scan,
        first,
        driver.now(),
        configured_idle_ms,
    )?;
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
    if fence.renewable.is_some() {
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

#[allow(clippy::too_many_arguments)]
fn stream_entry(
    authority: Authority,
    context: Option<RequestContext>,
    identity: [u8; 32],
    accepted_request: Arc<str>,
    key: Key,
    open: &Open,
    opened: Opened,
    scan: Arc<PinnedScan>,
    first: Cursor,
    now: u64,
    configured_idle_ms: Option<std::num::NonZeroU64>,
) -> Result<Entry, ProtocolError> {
    let stream = Stream {
        opened,
        batch_rows: open.batch_rows,
        format: open.format,
        drop_last: open.drop_last,
        first,
        checkpoint: None,
        configured_idle_ms,
    };
    let idle_at = stream.idle_deadline(now)?;
    Ok(Entry {
        key,
        run: authority.run,
        version: Version::advance(None, authority.term)?,
        identity,
        accepted_request: Some(accepted_request),
        context,
        scan: Some(scan),
        kind: Kind::Stream(stream),
        idle_at,
        closed_at: None,
    })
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
    let proof = scan
        .prove(&fence.checked_storage(driver, &source, authority))
        .await;
    if let Some(hold) = &mut borrow {
        hold.finish().await?;
    }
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
    let _pin_gate = write_scan_pin(driver.registry(), &previous).await;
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
            release_stream_pin(driver, authority, &previous, Some(&previous.entry.key)).await?;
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

fn pin_gate(
    registry: &Registry,
    scan: &PinnedScan,
    scope: &Scope,
) -> Option<Arc<tokio::sync::RwLock<()>>> {
    scan.durable_pin().map(|pin| registry.pin_gate(scope, pin))
}

async fn lock_scan_pin(
    registry: &Registry,
    scan: &PinnedScan,
    scope: &Scope,
) -> Option<tokio::sync::OwnedRwLockReadGuard<()>> {
    match pin_gate(registry, scan, scope) {
        Some(gate) => Some(gate.read_owned().await),
        None => None,
    }
}

async fn write_scan_pin(
    registry: &Registry,
    record: &Stored,
) -> Option<tokio::sync::OwnedRwLockWriteGuard<()>> {
    match record
        .entry
        .scan
        .as_ref()
        .and_then(|scan| pin_gate(registry, scan, &record.entry.key.scope))
    {
        Some(gate) => Some(gate.write_owned().await),
        None => None,
    }
}

async fn reclaim_expired<D: Driver>(driver: &D, record: Arc<Stored>) -> Result<(), Error> {
    let authority = driver.authority().await?;
    let now = driver.now();
    if awaiting_stream_sweep_cutoff(&record.entry, now) {
        return Ok(());
    }
    let _pin_gate = write_scan_pin(driver.registry(), &record).await;
    let Some(record) = driver.registry().get(&record.entry.key) else {
        return Ok(());
    };
    let now = driver.now();
    if record.entry.active(now) || awaiting_stream_sweep_cutoff(&record.entry, now) {
        return Ok(());
    }
    if release_stream_pin(driver, authority, &record, None).await?
        && let Some(pin) = record
            .entry
            .scan
            .as_ref()
            .and_then(|scan| scan.durable_pin())
    {
        driver
            .registry()
            .forget_expired_pin(&record.entry.key.scope, pin, now_ms());
    }
    Ok(())
}

fn awaiting_stream_sweep_cutoff(entry: &Entry, now: u64) -> bool {
    entry
        .scan
        .as_ref()
        .and_then(|scan| scan.durable_pin())
        .is_some_and(|pin| {
            pin.hard_expires_at().is_some_and(|expiry| now >= expiry)
                && !pin.past_stream_sweep_cutoff(now)
        })
}

async fn observe_expired_release<D: Driver>(driver: &D, record: &Stored) -> Result<(), Error> {
    let Some(pin) = record
        .entry
        .scan
        .as_ref()
        .and_then(|scan| scan.durable_pin())
    else {
        return Ok(());
    };
    let source = driver.source(record.entry.context.clone()).await?;
    if source
        .storage()
        .stream_pin_is_sealed(pin.snapshot().descriptor.id, pin.pin_id())
        .await
        .map_err(|_| wire::unavailable())?
    {
        driver
            .registry()
            .forget_expired_pin(&record.entry.key.scope, pin, now_ms());
    }
    Ok(())
}

async fn release_stream_pin<D: Driver>(
    driver: &D,
    authority: Authority,
    record: &Stored,
    closing: Option<&Key>,
) -> Result<bool, Error> {
    let Some(pin) = record
        .entry
        .scan
        .as_ref()
        .and_then(|scan| scan.durable_pin())
    else {
        return Ok(false);
    };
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

struct StreamPinRead<B: ObjectStore + 'static> {
    source: Source<B>,
    table: Uuid,
    pin: Uuid,
    reader: Option<Uuid>,
}

impl<B: ObjectStore + 'static> StreamPinRead<B> {
    async fn begin<D: Driver<Store = B>>(
        driver: &D,
        source: &Source<B>,
        scan: &PinnedScan,
        authority: Authority,
    ) -> Result<Option<Self>, Error> {
        let Some(pin) = scan.durable_pin() else {
            return Ok(None);
        };
        if pin.fence().run_id != authority.run || pin.fence().scheduler_term > authority.term {
            return Err(wire::unavailable().into());
        }
        let reader = nabedra_rt::ids::uuid_v4();
        let hold = Self {
            source: source.clone(),
            table: pin.snapshot().descriptor.id,
            pin: pin.pin_id(),
            reader: Some(reader),
        };
        let store = hold.source.storage();
        if pin.renewable() {
            let epoch = store
                .current_renewable_stream_pin(
                    hold.table,
                    hold.pin,
                    driver.protection_owner(authority)?,
                )
                .await
                .map_err(pin_read_error)?;
            store
                .begin_renewable_stream_pin_read(hold.table, hold.pin, epoch, reader)
                .await
                .map_err(pin_read_error)?;
        } else {
            store
                .begin_stream_pin_read(hold.table, hold.pin, authority.term, reader)
                .await
                .map_err(pin_read_error)?;
        }
        Ok(Some(hold))
    }

    async fn finish(&mut self) -> Result<(), Error> {
        let reader = self.reader.expect("active stream pin read");
        self.source
            .storage()
            .finish_stream_pin_read(self.table, self.pin, reader)
            .await
            .map_err(|_| wire::unavailable())?;
        self.reader = None;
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
        let Some(reader) = self.reader.take() else {
            return;
        };
        let (source, table, pin) = (self.source.clone(), self.table, self.pin);
        nabedra_rt::task::spawn(async move {
            if let Err(error) = source
                .storage()
                .finish_stream_pin_read(table, pin, reader)
                .await
            {
                eprintln!("nabedra-db: OLAP stream pin read settlement failed ({error})");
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
) -> Result<(&Stream, Cursor, Option<&Checkpoint>), Error> {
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
    let scan = record.entry.scan.as_ref().ok_or_else(Error::expired)?;
    let _pin_gate = lock_scan_pin(registry, scan, &record.entry.key.scope).await;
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
    let storage = fence.checked_storage(&driver, &source, authority);
    let result = async {
        scan.prove(&storage).await?;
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
                        scan_one(&driver, &storage, &record, stream, sequence, first, slot).await;
                    if matches!(&output, Err(Error::Protocol(error)) if retryable(error)) {
                        driver.registry().evict_speculation();
                    }
                    output?
                }
            }
        };
        if context.is_some() && !matches!(&output.checkpoint.outcome, Frame::Error(_)) {
            scan.authorize_examined(
                &storage,
                driver.pool(),
                &output.checkpoint.first,
                &output.checkpoint.next,
            )
            .await?;
        }
        Ok::<_, Error>(output)
    }
    .await;
    drop(storage);
    if let Some(hold) = &mut borrow {
        hold.finish().await?;
    }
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
            })
        }
        Frame::Eof => Reply::Eof,
        Frame::Error(error) => return Err(error.clone().into()),
    };
    Ok((reply, Some(published)))
}

fn take_cached(record: &Stored, term: u64, sequence: u64, first: &Cursor) -> Option<Arc<Output>> {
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

async fn scan_one<D: Driver>(
    driver: &D,
    storage: &Storage<impl ObjectStore>,
    record: &Arc<Stored>,
    stream: &Stream,
    sequence: u64,
    first: Cursor,
    slot: OwnedSemaphorePermit,
) -> Result<Arc<Output>, Error> {
    let Some(scan) = record.entry.scan.clone() else {
        return Err(Error::expired());
    };
    let mut reader: ScanReader = record
        .activity
        .reader
        .lock()
        .unwrap()
        .take()
        .unwrap_or_default();
    let eviction = driver.registry().eviction.load(Ordering::Acquire);
    if record.entry.context.is_some() {
        reader
            .authorize_retained_file(storage, driver.pool(), &scan, &first)
            .await?;
    }
    let result = reader
        .next_batch(
            storage,
            driver.pool(),
            scan,
            first.clone(),
            stream.options(),
        )
        .await;
    if result.as_ref().is_ok_and(|batch| batch.data.is_some())
        && driver.registry().eviction.load(Ordering::Acquire) == eviction
        && driver
            .registry()
            .get(&record.entry.key)
            .is_some_and(|current| {
                current.entry.version == record.entry.version && current.entry.active(driver.now())
            })
    {
        *record.activity.reader.lock().unwrap() = Some(reader);
    }
    let (next, outcome, bytes) = match result {
        Ok(batch) => match batch.data {
            Some(data) => {
                let bytes = data.bytes().clone();
                (
                    batch.cursor,
                    Frame::Bytes(Sha256::digest(&bytes).into()),
                    Some(bytes),
                )
            }
            None => (batch.cursor, Frame::Eof, None),
        },
        Err(error) if retryable(&error) => return Err(error.into()),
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
        let _pin_gate = lock_scan_pin(registry, scan, &record.entry.key.scope).await;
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
        let storage = fence.checked_storage(driver, &source, authority);
        let output = scan_one(
            driver,
            &storage,
            &current,
            stream,
            sequence,
            first,
            output_slot,
        )
        .await;
        if let Some(hold) = &mut borrow {
            hold.finish().await?;
        }
        fence.verify(driver, authority).await?;
        let output = output?;
        if registry.eviction.load(Ordering::Acquire) != eviction {
            break;
        }
        let Some(present) = registry.get(&record.entry.key) else {
            break;
        };
        if present.entry.version != current.entry.version || !present.entry.active(driver.now()) {
            break;
        }
        let terminal = !matches!(output.checkpoint.outcome, Frame::Bytes(_));
        present.activity.cache.lock().unwrap().ahead.insert(
            sequence,
            Ahead {
                output,
                _slot: speculative_slot,
            },
        );
        if terminal {
            break;
        }
    }
    Ok(())
}
