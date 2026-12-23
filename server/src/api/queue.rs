//! Single-worker composition of the same replicated request state machine.
use super::response::EncodedResponse;
use crate::{
    config::{STANDALONE_EXECUTION_WORKING_BYTES, StandaloneQueueBudget},
    engine::Engine,
    executor::Executor,
    node::queue_runtime::{QueueCapture, capture_request, queue_capture, release_capture},
    protocol::{ErrorCode, Outcome, ProtocolError},
    request_queue::{QueueError, QueueLimits, Receipt, RequestQueue, RequestRecord, RequestState},
    storage::{CatalogFence, ObjectStore, StorageError},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, Notify, Semaphore};
use uuid::Uuid;

pub(crate) struct LocalQueue {
    state: Mutex<Option<RequestQueue>>,
    initialization: AsyncMutex<()>,
    submissions: AsyncMutex<()>,
    proposed: CatalogFence,
    maintenance_stop: tokio::sync::watch::Sender<bool>,
    clean_up: Arc<crate::cluster::olap::CleanUp>,
    changed: Notify,
    member: Uuid,
    fence: Mutex<Option<CatalogFence>>,
    active: Mutex<std::collections::BTreeSet<Uuid>>,
    tasks: Executor,
    read_slots: Semaphore,
    #[cfg(any(test, feature = "olap-join-preview"))]
    join_cleanup: Arc<super::join::JoinCleanup>,
    config: crate::config::ExecutionConfig,
    cold_start: bool,
    execution_headroom: u64,
    _charge: crate::scheduling::MemoryCharge,
}
impl LocalQueue {
    pub(super) fn new<B: ObjectStore>(
        engine: &Engine<B>,
        config: crate::config::ExecutionConfig,
        cold_start: bool,
    ) -> Result<Arc<Self>, ProtocolError> {
        let resources = engine.worker_pool().resources();
        let budget = StandaloneQueueBudget::new(&config, resources)?;
        let read_slots = budget
            .read_slots(resources, engine.partition_cache_reserved_bytes())
            .ok_or_else(|| {
                ProtocolError::new(
                    ErrorCode::ValidationError,
                    "partition cache reservation exceeds queue startup headroom",
                    Outcome::NotApplied,
                )
            })?;
        let charge = engine
            .worker_pool()
            .scheduler()
            .charge_memory(0, budget.queue_bytes)?;
        Ok(Arc::new(Self {
            state: Mutex::new(None),
            initialization: AsyncMutex::new(()),
            submissions: AsyncMutex::new(()),
            proposed: CatalogFence {
                run_id: nabedra_rt::ids::uuid_v4(),
                scheduler_term: 1,
            },
            maintenance_stop: tokio::sync::watch::channel(false).0,
            clean_up: Arc::default(),
            changed: Notify::new(),
            member: nabedra_rt::ids::uuid_v4(),
            fence: Mutex::new(None),
            active: Mutex::new(std::collections::BTreeSet::new()),
            tasks: Executor::new(config.max_pending_requests as usize, 0)?,
            read_slots: Semaphore::new(read_slots),
            #[cfg(any(test, feature = "olap-join-preview"))]
            join_cleanup: super::join::JoinCleanup::new(),
            config,
            cold_start,
            execution_headroom: budget.execution_headroom,
            _charge: charge,
        }))
    }
    pub(crate) async fn initialize<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
    ) -> Result<CatalogFence, ProtocolError> {
        let _guard = self.initialization.lock().await;
        if let Some(fence) = *self.fence.lock().unwrap() {
            return Ok(fence);
        }
        let fence = engine
            .initialize_standalone_namespace(self.proposed, self.cold_start)
            .await?;
        let term = fence.scheduler_term;
        let limits = QueueLimits {
            max_pending_requests: self.config.max_pending_requests as usize,
            max_queue_bytes_per_replica: self.config.max_queue_bytes_per_replica as usize,
            max_retained_result_bytes_per_worker: self.config.max_retained_result_bytes_per_worker
                as usize,
            result_retention_ms: self.config.result_retention_ms,
        };
        let queue = RequestQueue::new_standalone_olap(fence.run_id, term, limits, self.member)
            .map_err(|e| e.protocol())?;
        *self.state.lock().unwrap() = Some(queue);
        *self.fence.lock().unwrap() = Some(fence);
        #[cfg(any(test, feature = "olap-join-preview"))]
        let cold_start = self.cold_start;
        // What a process that stopped left behind.
        self.clean_up.owe();
        let lanes = crate::cluster::olap::MaintenanceCursor::lanes();
        for (lane, mut cursor) in lanes.into_iter().enumerate() {
            let engine = engine.clone();
            let clean_up = self.clean_up.clone();
            let mut stop = self.maintenance_stop.subscribe();
            nabedra_rt::task::spawn(async move {
                loop {
                    tokio::select! {
                        _ = stop.changed() => break,
                        _ = nabedra_rt::time::sleep(Duration::from_secs(2)) => {}
                    }
                    if !clean_up.is_owed() {
                        continue;
                    }
                    let result = tokio::select! {
                        _ = stop.changed() => break,
                        result = crate::cluster::olap::sweep_page(
                            engine.storage(),
                            None,
                            fence,
                            &mut cursor,
                        ) => result,
                    };
                    match result {
                        Ok(None) => {}
                        Ok(Some(began)) => clean_up.passed(lane, began),
                        Err(StorageError::Conflict) => break,
                        Err(error) => {
                            eprintln!("nabedra-db: OLAP maintenance will retry ({error})")
                        }
                    }
                }
            });
        }
        #[cfg(any(test, feature = "olap-join-preview"))]
        super::join::spawn_recovery(
            engine.clone(),
            self.maintenance_stop.subscribe(),
            fence,
            cold_start,
            self.member,
            self.join_cleanup.clone(),
        );
        Ok(fence)
    }
    #[cfg(any(test, feature = "olap-join-preview"))]
    pub(super) fn join_cleanup(&self) -> &super::join::JoinCleanup {
        &self.join_cleanup
    }
    #[cfg(any(test, feature = "olap-join-preview"))]
    pub(super) fn join_incarnation(&self) -> Uuid {
        self.member
    }

    #[cfg(any(test, feature = "olap-join-preview"))]
    pub(super) async fn join_read_slot(
        &self,
    ) -> Result<tokio::sync::SemaphorePermit<'_>, ProtocolError> {
        self.read_slots.acquire().await.map_err(|_| unavailable())
    }
    pub(super) async fn submit<B: ObjectStore + 'static>(
        self: &Arc<Self>,
        engine: Engine<B>,
        body: Vec<u8>,
    ) -> Result<RequestRecord, ProtocolError> {
        let fence = self.initialize(&engine).await?;
        // The queue owns its configured byte reserve. This extra owner retains
        // only the detached actor's actual request clone and bounded metadata.
        // Maximum decode/catalog/response stages wait inside the accepted task.
        let bytes_reserved = pending_working_bytes(body.len())?;
        let charge = engine
            .worker_pool()
            .scheduler()
            .charge_memory(0, bytes_reserved)
            .map_err(|_| {
                ProtocolError::new(
                    ErrorCode::Overloaded,
                    "request actor memory capacity exhausted",
                    Outcome::NotApplied,
                )
            })?;
        let parsed = crate::protocol::parse_request(&body)?;
        let id = parsed.request_id;
        let mutation = parsed.operation.is_mutation();
        drop(parsed);
        let _submission = self.submissions.lock().await;
        let namespace = engine
            .storage()
            .load_table_namespace()
            .await
            .map_err(|_| unavailable())?;
        if namespace.is_frozen()
            || namespace.owner_cluster().is_some()
            || namespace.fence() != fence
        {
            return Err(unavailable());
        }
        {
            let mut state = self.state.lock().unwrap();
            let q = state.as_mut().ok_or_else(unavailable)?;
            let active = self.active.lock().unwrap();
            q.retire_expired(now(), |key| active.contains(&key.request_id));
            if q.record(id).is_some_and(|record| {
                record.accepted && (record.state.terminal() || active.contains(&id))
            }) {
                drop(active);
                drop(state);
                return self
                    .state
                    .lock()
                    .unwrap()
                    .as_mut()
                    .ok_or_else(unavailable)?
                    .propose(body, now())
                    .map_err(|error| error.protocol());
            }
        }
        // A finished request may have released its queue count before Executor
        // releases its admission guard. Reject here, before installing or ACKing
        // a new identity, rather than accepting a request without an owner.
        let admitted = self.tasks.try_admit()?;
        let existing = self
            .state
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|q| q.record(id))
            .is_some();
        let capture = if existing {
            None
        } else {
            Some(capture_request(engine.storage(), fence, &body).await?)
        };
        let metadata = capture
            .as_ref()
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|_| unavailable())?;
        let proposal = {
            let mut state = self.state.lock().unwrap();
            let q = state.as_mut().ok_or_else(unavailable)?;
            match metadata {
                Some(metadata) => q.propose_pinned(body, metadata, now()),
                None => q.propose(body, now()),
            }
        };
        let proposal = match proposal {
            Ok(proposal) => proposal,
            Err(error) => {
                release_capture(engine.storage(), capture).await;
                return Err(error.protocol());
            }
        };
        let capture = queue_capture(&proposal)?;
        let cleanup_engine = engine.clone();
        let bytes = proposal.body.clone();
        self.active.lock().unwrap().insert(id);
        let actor = ActiveLocalRequest {
            owner: self.clone(),
            id,
            sequence: proposal.sequence,
            _charge: charge,
        };
        let (start, start_rx) = tokio::sync::oneshot::channel();
        let owner = self.clone();
        let task = admitted.spawn(move || async move {
            let _actor = actor;
            let bytes = start_rx.await.map_err(|_| unavailable())?;
            let done = owner
                .execute_record(engine, bytes, fence, id, mutation, capture)
                .await;
            if mutation {
                owner.clean_up.owe();
            }
            done
        });
        if let Err(error) = task {
            let _ = self
                .state
                .lock()
                .unwrap()
                .as_mut()
                .ok_or_else(unavailable)?
                .discard_unaccepted(id, proposal.version);
            release_capture(cleanup_engine.storage(), queue_capture(&proposal)?).await;
            return Err(error);
        }
        // The detached task and all its resource ownership exist before this ACK.
        let record = {
            let mut state = self.state.lock().unwrap();
            let q = state.as_mut().ok_or_else(unavailable)?;
            match q.acknowledge_version(id, proposal.version, self.member) {
                Ok(record) => record,
                Err(error) => {
                    let _ = q.discard_unaccepted(id, proposal.version);
                    return Err(error.protocol());
                }
            }
        };
        if start.send(bytes).is_err() {
            self.fail_unsettled(id, proposal.sequence, false);
            return Err(unavailable());
        }
        Ok(record)
    }
    async fn execute_record<B: ObjectStore + 'static>(
        self: &Arc<Self>,
        engine: Engine<B>,
        bytes: Vec<u8>,
        fence: CatalogFence,
        id: Uuid,
        mutation: bool,
        capture: Option<QueueCapture>,
    ) -> Result<(), ProtocolError> {
        let held = match &capture {
            Some(QueueCapture::Reader {
                table,
                pin,
                ends_at,
                ..
            }) => Some(crate::storage::HeldPin {
                table: *table,
                pin: *pin,
                end: *ends_at,
            }),
            _ => None,
        };
        let execute = async {
            let _read_slot = if mutation {
                None
            } else {
                Some(self.read_slots.acquire().await.map_err(|_| unavailable())?)
            };
            let _execution = engine
                .worker_pool()
                .scheduler()
                .reserve_coordinator_memory(
                    engine.worker_pool().request_id(),
                    0,
                    STANDALONE_EXECUTION_WORKING_BYTES,
                    self.execution_headroom,
                )
                .await?;
            Ok::<_, ProtocolError>(
                async {
                    let pinned = if let Some(QueueCapture::Reader { table, pin, .. }) = &capture {
                        Some(
                            engine
                                .storage()
                                .load_reader_pin(*table, *pin)
                                .await
                                .map_err(|_| unavailable())?,
                        )
                    } else {
                        None
                    };
                    {
                        let mut state = self.state.lock().unwrap();
                        let q = state.as_mut().ok_or_else(unavailable)?;
                        let record = q.start(id, None).map_err(|error| error.protocol())?;
                        q.acknowledge_version(id, record.version, self.member)
                            .map_err(|error| error.protocol())?;
                    }
                    let encoded = if mutation {
                        let schema = match &capture {
                            Some(QueueCapture::Mutation { schema }) => Some(schema),
                            _ => None,
                        };
                        self.settle_mutation(&engine, bytes, fence, id, schema)
                            .await?
                    } else {
                        retry_read(|| engine.execute_table_request(&bytes, fence, pinned.as_ref()))
                            .await?
                    };
                    if !mutation {
                        let current = engine
                            .storage()
                            .load_table_namespace()
                            .await
                            .map_err(|_| unavailable())?;
                        if current.is_frozen() || current.fence() != fence {
                            return Err(ProtocolError::new(
                                ErrorCode::OutcomeUnknown,
                                "request run was fenced before result settlement",
                                Outcome::Unknown,
                            ));
                        }
                    }
                    Ok(encoded)
                }
                .await,
            )
        };
        // A read that waits for its slot counts on its pin as well.
        let result = match engine.storage().while_pinned(held, execute).await {
            Ok(result) => result?,
            Err(_) => Err(crate::storage::pin_ended()),
        };
        let encoded = match result {
            Ok(encoded) => encoded,
            // An unknown mutation outcome is never settled as terminal
            // `failed`: the publication may have landed, and its receipt would
            // later read `succeeded` (SCHED-12). The record stays reconciling.
            Err(error) if error.outcome == Outcome::Unknown && self.record_is_mutation(id) => {
                return Err(error);
            }
            Err(error) => super::response::encode_error(Some(id), error),
        };
        {
            let mut state = self.state.lock().unwrap();
            let q = state.as_mut().ok_or_else(unavailable)?;
            let record = q
                .finish(id, encoded.status, encoded.body, now())
                .map_err(|error| error.protocol())?;
            q.acknowledge_version(id, record.version, self.member)
                .map_err(|error| error.protocol())?;
        }
        release_capture(engine.storage(), capture).await;
        Ok(())
    }
    /// Execute a mutation until its outcome is definite. Each retry carries
    /// the same identity and body, so publication finds an earlier attempt's
    /// durable decision instead of applying twice. While the outcome is
    /// unknown the record is `reconciling`, as in the distributed runtime.
    async fn settle_mutation<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
        bytes: Vec<u8>,
        fence: CatalogFence,
        id: Uuid,
        schema: Option<&crate::protocol::TableDescriptor>,
    ) -> Result<EncodedResponse, ProtocolError> {
        let mut attempts = 0u32;
        loop {
            match engine.execute_table_mutation(&bytes, fence, schema).await {
                Err(error) if error.outcome == Outcome::Unknown => {
                    attempts = attempts.saturating_add(1);
                    self.mark_reconciling(id);
                    // A fenced run cannot settle here: keep the record
                    // reconciling and let a receipt settle it from history.
                    if attempts >= MAX_LOCAL_SETTLE_ATTEMPTS
                        || engine
                            .storage()
                            .load_table_namespace()
                            .await
                            .is_ok_and(|loaded| loaded.is_frozen() || loaded.fence() != fence)
                    {
                        return Err(error);
                    }
                    let delay = Duration::from_millis(100)
                        .saturating_mul(1u32 << attempts.saturating_sub(1).min(16))
                        .min(Duration::from_secs(30));
                    nabedra_rt::time::sleep(delay).await;
                }
                other => return other,
            }
        }
    }
    fn mark_reconciling(&self, id: Uuid) {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(q) = state.as_mut()
            && q.record(id).is_some_and(|record| {
                record.accepted
                    && !record.state.terminal()
                    && record.state != crate::request_queue::RequestState::Reconciling
            })
            && let Ok(record) = q.transition(id, crate::request_queue::RequestState::Reconciling)
        {
            let _ = q.acknowledge_version(id, record.version, self.member);
        }
        drop(state);
        self.changed.notify_waiters();
    }
    fn record_is_mutation(&self, id: Uuid) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .as_ref()
            .and_then(|q| q.record(id))
            .is_some_and(|record| {
                crate::protocol::parse_request(&record.body)
                    .is_ok_and(|request| request.operation.is_mutation())
            })
    }
    fn fail_unsettled(&self, id: Uuid, sequence: u64, retire: bool) {
        if self.record_is_mutation(id) {
            // The actor ended before a definite outcome. A mutation may have
            // published: it stays reconciling until history settles it.
            let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            if let Some(q) = state.as_mut()
                && q.record(id).is_some_and(|record| {
                    record.sequence == sequence
                        && record.accepted
                        && !record.state.terminal()
                        && record.state != crate::request_queue::RequestState::Reconciling
                })
                && let Ok(record) =
                    q.transition(id, crate::request_queue::RequestState::Reconciling)
            {
                let _ = q.acknowledge_version(id, record.version, self.member);
            }
        }
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(q) = state.as_mut() {
            if q.record(id).is_some_and(|record| {
                record.sequence == sequence
                    && record.accepted
                    && !record.state.terminal()
                    && record.state != crate::request_queue::RequestState::Reconciling
            }) {
                let encoded = super::response::encode_error(
                    Some(id),
                    ProtocolError::new(
                        ErrorCode::OutcomeUnknown,
                        "request actor ended before terminal settlement; reconcile its outcome",
                        Outcome::Unknown,
                    ),
                );
                if let Ok(record) = q.finish(id, encoded.status, encoded.body, now()) {
                    let _ = q.acknowledge_version(id, record.version, self.member);
                }
            }
            // An unaccepted proposal can be rolled back and retried before its
            // old task polls the closed start gate. That task must not settle or
            // retire the newer owner of the same logical request ID.
            if retire
                && q.record(id)
                    .is_none_or(|record| record.sequence == sequence)
            {
                self.active
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .remove(&id);
            }
        }
    }
    pub(super) async fn receipt<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
        run: Uuid,
        id: Uuid,
    ) -> Result<Receipt, ProtocolError> {
        let current = self.initialize(engine).await?;
        let loaded = engine
            .storage()
            .load_table_namespace()
            .await
            .map_err(|_| unavailable())?;
        if loaded.is_frozen() || loaded.owner_cluster().is_some() {
            return Err(unavailable());
        }

        let result = self
            .state
            .lock()
            .unwrap()
            .as_ref()
            .ok_or_else(unavailable)?
            .lookup(run, id, now());
        let result = if loaded.fence() == current {
            result
        } else {
            match result {
                // Unknown mutations stay reconciling. A terminal unknown read
                // reports only the failure of this run's own request.
                Ok(receipt)
                    if receipt.state == RequestState::Failed
                        && receipt.result.is_none()
                        && receipt.error.as_ref().is_some_and(|error| {
                            error.code == ErrorCode::OutcomeUnknown
                                && error.outcome == Outcome::Unknown
                        }) =>
                {
                    Ok(receipt)
                }
                // All other stale observations require an exact durable decision.
                _ => Err(QueueError::NotFound),
            }
        };
        match result {
            Ok(receipt) if receipt.state == crate::request_queue::RequestState::Reconciling => {
                self.settle_receipt(engine, receipt).await
            }
            Ok(receipt) => Ok(receipt),
            Err(error) if run != current.run_id || error == QueueError::NotFound => {
                let observed = self
                    .state
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(|q| q.record(id))
                    .map(|r| (r.body.clone(), r.digest.clone()));
                let body = observed
                    .as_ref()
                    .filter(|(body, _)| !body.is_empty())
                    .filter(|_| run == current.run_id)
                    .map(|(body, _)| body.as_slice());
                if let Some(d) = engine.table_decision(id, body).await? {
                    if run == current.run_id
                        && observed.as_ref().is_some_and(|(_, digest)| {
                            &crate::node::http::digest(d.request_body.as_bytes()) != digest
                        })
                    {
                        return Err(crate::request_queue::QueueError::Conflict.protocol());
                    }
                    return Receipt::from_response(
                        run,
                        id,
                        if d.response_status == 200 {
                            crate::request_queue::RequestState::Succeeded
                        } else {
                            crate::request_queue::RequestState::Failed
                        },
                        d.response_body.as_bytes(),
                    )
                    .map_err(|_| unavailable());
                }
                if loaded.fence() != current {
                    return Err(ProtocolError::new(
                        ErrorCode::StorageUnavailable,
                        "this serve process was fenced by a newer run",
                        Outcome::Unknown,
                    ));
                }
                if run != current.run_id {
                    return Ok(Receipt {
                        run_id: run,
                        request_id: id,
                        state: crate::request_queue::RequestState::Abandoned,
                        result: None,
                        error: None,
                    });
                }
                Err(error.protocol())
            }
            Err(error) => Err(error.protocol()),
        }
    }
    /// A reconciling mutation settles from its durable decision, if any.
    async fn settle_receipt<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
        receipt: Receipt,
    ) -> Result<Receipt, ProtocolError> {
        let body = self
            .state
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|q| q.record(receipt.request_id))
            .ok_or_else(unavailable)?
            .body
            .clone();
        let Some(decision) = engine
            .table_decision(receipt.request_id, Some(&body))
            .await?
        else {
            return Ok(receipt);
        };
        {
            let mut state = self.state.lock().unwrap();
            let q = state.as_mut().ok_or_else(unavailable)?;
            let record = q.record(receipt.request_id).ok_or_else(unavailable)?;
            if crate::node::http::digest(decision.request_body.as_bytes()) != record.digest {
                return Err(crate::request_queue::QueueError::Conflict.protocol());
            }
            if record.state == crate::request_queue::RequestState::Reconciling {
                let record = q
                    .finish(
                        receipt.request_id,
                        decision.response_status,
                        decision.response_body.as_bytes().to_vec(),
                        now(),
                    )
                    .map_err(|error| error.protocol())?;
                q.acknowledge_version(receipt.request_id, record.version, self.member)
                    .map_err(|error| error.protocol())?;
            }
        }
        self.changed.notify_waiters();
        Receipt::from_response(
            receipt.run_id,
            receipt.request_id,
            if decision.response_status == 200 {
                crate::request_queue::RequestState::Succeeded
            } else {
                crate::request_queue::RequestState::Failed
            },
            decision.response_body.as_bytes(),
        )
        .map_err(|_| unavailable())
    }
    pub(super) async fn wait<B: ObjectStore + 'static>(
        &self,
        engine: &Engine<B>,
        record: &RequestRecord,
    ) -> Result<EncodedResponse, ProtocolError> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let receipt = self
                .receipt(engine, record.run_id, record.request_id)
                .await?;
            if receipt.state == crate::request_queue::RequestState::Abandoned {
                return Err(ProtocolError::new(
                    ErrorCode::OutcomeUnknown,
                    "request was abandoned after the worker run ended",
                    Outcome::Unknown,
                ));
            }
            // A reconciling mutation whose actor ended cannot settle while
            // this caller waits: answer with the unknown outcome.
            if receipt.state == crate::request_queue::RequestState::Reconciling
                && !self.active.lock().unwrap().contains(&record.request_id)
            {
                return Err(ProtocolError::new(
                    ErrorCode::OutcomeUnknown,
                    "mutation outcome is reconciling; retry the same identity and body",
                    Outcome::Unknown,
                ));
            }
            if receipt.state.terminal() {
                return Ok(super::response::encode_synchronous_receipt(receipt));
            }
            changed.await;
        }
    }
    pub(crate) fn executor(&self) -> Executor {
        self.tasks.clone()
    }
}
/// Attempts of one local mutation before its actor leaves it reconciling.
/// About five minutes at the capped backoff.
const MAX_LOCAL_SETTLE_ATTEMPTS: u32 = 16;

/// Retrying a read reuses its accepted identity and pinned catalog. The previous
/// attempt has released its buffers before the delay, so peers can keep making progress.
async fn retry_read<F, Fut>(mut execute: F) -> Result<EncodedResponse, ProtocolError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<EncodedResponse, ProtocolError>>,
{
    let overload = ErrorCode::Overloaded.status_code();
    let deadline = nabedra_rt::time::now() + Duration::from_secs(5);
    let mut delays = [25, 50, 100, 200, 400, 800]
        .map(Duration::from_millis)
        .into_iter();
    loop {
        let result = execute().await;
        let busy = match &result {
            Ok(encoded) => encoded.status == overload,
            Err(error) => error.code == ErrorCode::Overloaded,
        };
        if busy
            && let Some(delay) = delays.next()
            && nabedra_rt::time::now() + delay < deadline
        {
            drop(result);
            nabedra_rt::time::sleep(delay).await;
        } else {
            return result;
        }
    }
}

fn unavailable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "request queue unavailable",
        Outcome::Unknown,
    )
}
fn now() -> u64 {
    crate::node::queue_runtime::now_ms()
}

// The guard is captured before spawning, so even cancellation before its first
// poll retains and then settles the original resources exactly once.
struct ActiveLocalRequest {
    owner: Arc<LocalQueue>,
    id: Uuid,
    sequence: u64,
    _charge: crate::scheduling::MemoryCharge,
}
impl Drop for ActiveLocalRequest {
    fn drop(&mut self) {
        self.owner.fail_unsettled(self.id, self.sequence, true);
        self.owner.changed.notify_waiters();
    }
}
fn pending_working_bytes(body: usize) -> Result<u64, ProtocolError> {
    (body as u64)
        .checked_mul(2)
        .and_then(|bytes| bytes.checked_add(64 << 10))
        .ok_or_else(unavailable)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{Download, Namespace, Storage, StorageError, WriteCondition};
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn q02_default_standalone_admits_32_dashboard_collects() {
        use serde_json::json;

        let config = crate::config::Config::from_lookup(Default::default(), |name| match name {
            "NABEDRA_S3_BUCKET" => Ok("dashboard".into()),
            "NABEDRA_TOKEN" => Ok("test-token".into()),
            _ => Err(std::env::VarError::NotPresent),
        })
        .unwrap();
        let (pool, threads) = crate::worker_pool::WorkerPool::start_with_resources(
            config.resources(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let engine = Engine::new(
            Storage::new(
                crate::test_storage::Fake::default(),
                Namespace::new("dashboard/").unwrap(),
            ),
            pool,
            config.execution().partition_size,
        );
        let queue = LocalQueue::new(&engine, config.execution(), false).unwrap();
        let fence = queue.initialize(&engine).await.unwrap();
        let request = |operation, payload| {
            serde_json::to_vec(&json!({
                "request_id": nabedra_rt::ids::uuid_v4(),
                "operation": operation,
                "payload": payload
            }))
            .unwrap()
        };
        let created = engine
            .execute_table_request(
                &request(
                    "table.create",
                    json!({
                        "name": "events", "key": "id", "format": "parquet",
                        "schema": {"id": "int64", "country": "utf8"}
                    }),
                ),
                fence,
                None,
            )
            .await
            .unwrap();
        assert_eq!(created.status, 200);
        let table_id = serde_json::from_slice::<serde_json::Value>(&created.body).unwrap()["data"]
            ["id"]
            .clone();
        let inserted = engine
            .execute_table_request(
                &request(
                    "table.insert_many",
                    json!({
                        "table_id": table_id,
                        "rows": [{"id": 1, "country": "ES"}, {"id": 2, "country": "ES"}]
                    }),
                ),
                fence,
                None,
            )
            .await
            .unwrap();
        assert_eq!(inserted.status, 200);

        let projection = json!({
            "select": ["id"], "filter": null, "limit": null,
            "group_by": null, "aggregates": null,
            "order_by": {"column": "id", "desc": false}
        });
        let grouped = json!({
            "select": null, "filter": null, "limit": null, "order_by": null,
            "group_by": ["country"],
            "aggregates": [{"name": "events", "fn": "count", "column": null}]
        });
        // All admissions complete on this runtime turn, before the queued
        // actors can start and release their initial receipt reservations.
        let admitted = futures_util::future::join_all((0..32).map(|client| {
            let query = if client % 2 == 0 {
                &grouped
            } else {
                &projection
            };
            let body = request(
                "query.collect",
                json!({"table_id": table_id, "query": query}),
            );
            queue.submit(engine.clone(), body)
        }))
        .await;
        let rejections: Vec<_> = admitted
            .iter()
            .filter_map(|result| result.as_ref().err())
            .collect();
        assert!(
            rejections.is_empty(),
            "{} admissions failed: {:?}",
            rejections.len(),
            rejections.first()
        );
        {
            let state = queue.state.lock().unwrap();
            let records = state.as_ref().unwrap();
            assert_eq!(records.pending(), 32);
            assert!(records.charged_bytes().1 <= 2 << 20);
        }

        for (client, record) in admitted.into_iter().enumerate() {
            let response = queue.wait(&engine, &record.unwrap()).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(response.status, 200, "{body}");
            let expected = if client % 2 == 0 {
                json!([{"country": "ES", "events": "2"}])
            } else {
                json!([{"id": 1}, {"id": 2}])
            };
            assert_eq!(body["data"], expected);
        }
        threads.shutdown().await.unwrap();
    }
    #[tokio::test(start_paused = true)]
    async fn m03_local_read_retries_overload_and_keeps_definite_exhaustion() {
        for (available_on, expected_attempts, expected_status) in [(2, 2, 200), (8, 7, 429)] {
            let mut attempts = 0;
            let encoded = retry_read(|| {
                attempts += 1;
                std::future::ready(Ok(if attempts >= available_on {
                    EncodedResponse {
                        status: 200,
                        body: Vec::new(),
                    }
                } else {
                    super::super::response::encode_error(
                        None,
                        ProtocolError::new(
                            ErrorCode::Overloaded,
                            "worker memory is temporarily unavailable",
                            Outcome::NotApplied,
                        ),
                    )
                }))
            })
            .await
            .unwrap();
            assert_eq!(attempts, expected_attempts);
            assert_eq!(encoded.status, expected_status);
            if encoded.status == 429 {
                let error: crate::protocol::ErrorResponse =
                    serde_json::from_slice(&encoded.body).unwrap();
                assert_eq!(error.error.code, ErrorCode::Overloaded);
                assert_eq!(error.error.outcome, Outcome::NotApplied);
            }
        }
    }

    #[derive(Default)]
    struct PanicOnce {
        store: crate::test_storage::Fake,
        panic: AtomicBool,
    }
    impl ObjectStore for PanicOnce {
        async fn get(&self, key: &str) -> Result<Download, StorageError> {
            assert!(
                !self.panic.swap(false, Ordering::SeqCst),
                "injected request actor unwind"
            );
            self.store.get(key).await
        }
        async fn put(
            &self,
            key: &str,
            bytes: Vec<u8>,
            condition: WriteCondition<'_>,
        ) -> Result<String, StorageError> {
            self.store.put(key, bytes, condition).await
        }
    }
    #[test]
    fn q02_rollback_cannot_discard_an_accepted_or_different_version() {
        let member = nabedra_rt::ids::uuid_v4();
        let mut queue = RequestQueue::new(
            nabedra_rt::ids::uuid_v4(),
            1,
            1,
            QueueLimits {
                max_pending_requests: 2,
                max_queue_bytes_per_replica: 1 << 20,
                max_retained_result_bytes_per_worker: 1 << 20,
                result_retention_ms: 1000,
            },
            [member].into_iter().collect(),
        )
        .unwrap();
        let id = nabedra_rt::ids::uuid_v4();
        let body = serde_json::to_vec(
            &serde_json::json!({"request_id":id,"operation":"table.list","payload":{}}),
        )
        .unwrap();
        let proposal = queue.propose(body.clone(), 0).unwrap();
        assert!(queue.discard_unaccepted(id, proposal.version + 1).is_err());
        assert!(queue.record(id).is_some());
        queue.discard_unaccepted(id, proposal.version).unwrap();
        assert!(queue.record(id).is_none());
        let proposal = queue.propose(body, 0).unwrap();
        let accepted = queue
            .acknowledge_version(id, proposal.version, member)
            .unwrap();
        assert!(queue.discard_unaccepted(id, accepted.version).is_err());
        assert!(queue.record(id).unwrap().accepted);
    }
    #[tokio::test]
    async fn q02_f03_stale_unaccepted_actor_cannot_retire_same_id_retry() {
        let (pool, threads) = crate::worker_pool::WorkerPool::start(
            std::num::NonZeroUsize::new(1).unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let engine = Engine::new(
            Storage::new(
                PanicOnce::default(),
                Namespace::new("actor-retry/").unwrap(),
            ),
            pool.clone(),
            Default::default(),
        );
        let queue = LocalQueue::new(&engine, Default::default(), false).unwrap();
        queue.initialize(&engine).await.unwrap();
        let id = nabedra_rt::ids::uuid_v4();
        let body = serde_json::to_vec(
            &serde_json::json!({"request_id":id,"operation":"table.list","payload":{}}),
        )
        .unwrap();
        let (old, current) = {
            let mut state = queue.state.lock().unwrap();
            let q = state.as_mut().unwrap();
            let old = q.propose(body.clone(), 0).unwrap();
            q.discard_unaccepted(id, old.version).unwrap();
            let retry = q.propose(body, 0).unwrap();
            let current = q
                .acknowledge_version(id, retry.version, queue.member)
                .unwrap();
            (old.sequence, current.sequence)
        };
        queue.active.lock().unwrap().insert(id);
        drop(ActiveLocalRequest {
            owner: queue.clone(),
            id,
            sequence: old,
            _charge: pool.scheduler().charge_memory(0, 1).unwrap(),
        });
        assert!(queue.active.lock().unwrap().contains(&id));
        assert!(
            !queue
                .state
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .record(id)
                .unwrap()
                .state
                .terminal()
        );
        drop(ActiveLocalRequest {
            owner: queue.clone(),
            id,
            sequence: current,
            _charge: pool.scheduler().charge_memory(0, 1).unwrap(),
        });
        assert!(queue.active.lock().unwrap().is_empty());
        assert!(
            queue
                .state
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .record(id)
                .unwrap()
                .state
                .terminal()
        );
        threads.shutdown().await.unwrap();
    }
    async fn local_fixture(
        name: &str,
    ) -> (
        Engine<PanicOnce>,
        Arc<LocalQueue>,
        CatalogFence,
        crate::worker_pool::WorkerThreads,
    ) {
        let (pool, threads) = crate::worker_pool::WorkerPool::start(
            std::num::NonZeroUsize::new(1).unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let engine = Engine::new(
            Storage::new(PanicOnce::default(), Namespace::new(name).unwrap()),
            pool,
            Default::default(),
        );
        let queue = LocalQueue::new(&engine, Default::default(), false).unwrap();
        let fence = queue.initialize(&engine).await.unwrap();
        (engine, queue, fence, threads)
    }
    #[tokio::test]
    async fn r04_stale_serve_receipt_for_newer_run_is_not_abandoned() {
        let (engine, queue, fence, threads) = local_fixture("stale-serve/").await;
        // An old run's request, while this serve still holds the current fence.
        let old_run = nabedra_rt::ids::uuid_v4();
        let receipt = queue
            .receipt(&engine, old_run, nabedra_rt::ids::uuid_v4())
            .await
            .unwrap();
        assert_eq!(receipt.state, crate::request_queue::RequestState::Abandoned);
        // A newer serve cold-starts and fences the catalog. A client asks this
        // stale process about a live request of the newer run.
        let loaded = engine.storage().load_table_namespace().await.unwrap();
        let newer = CatalogFence {
            run_id: nabedra_rt::ids::uuid_v4(),
            scheduler_term: fence.scheduler_term + 1,
        };
        engine
            .storage()
            .freeze_table_namespace(
                loaded.fence(),
                newer,
                crate::storage::FenceTransition::ColdStart,
            )
            .await
            .unwrap();
        let answer = queue
            .receipt(&engine, newer.run_id, nabedra_rt::ids::uuid_v4())
            .await;
        assert!(
            matches!(&answer, Err(error) if error.outcome == Outcome::Unknown),
            "a fenced serve must not answer abandoned: {answer:?}"
        );
        threads.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn t04_u01_local_unknown_mutation_stays_reconciling() {
        let (engine, queue, fence, threads) = local_fixture("local-unknown/").await;
        let id = nabedra_rt::ids::uuid_v4();
        let body = serde_json::to_vec(&serde_json::json!({"request_id":id,"operation":"table.drop","payload":{"table_id":nabedra_rt::ids::uuid_v4()}})).unwrap();
        // The mutation started and its actor ended before a definite outcome,
        // as after a lost catalog CAS reply.
        let sequence = {
            let mut state = queue.state.lock().unwrap();
            let q = state.as_mut().unwrap();
            let proposal = q.propose(body, 0).unwrap();
            let accepted = q
                .acknowledge_version(id, proposal.version, queue.member)
                .unwrap();
            let running = q.start(id, None).unwrap();
            q.acknowledge_version(id, running.version, queue.member)
                .unwrap();
            accepted.sequence
        };
        queue.active.lock().unwrap().insert(id);
        drop(ActiveLocalRequest {
            owner: queue.clone(),
            id,
            sequence,
            _charge: engine
                .worker_pool()
                .scheduler()
                .charge_memory(0, 1)
                .unwrap(),
        });
        let receipt = queue.receipt(&engine, fence.run_id, id).await.unwrap();
        assert_eq!(
            receipt.state,
            crate::request_queue::RequestState::Reconciling,
            "an unknown mutation must not settle as terminal failed"
        );
        assert!(queue.active.lock().unwrap().is_empty());
        threads.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn q05_local_receipt_refuses_decision_for_conflicting_body() {
        let (engine, queue, fence, threads) = local_fixture("receipt-conflict/").await;
        let id = nabedra_rt::ids::uuid_v4();
        let create = |request_id, name| {
            serde_json::to_vec(&serde_json::json!({
                "request_id": request_id, "operation": "table.create",
                "payload": {"name": name, "schema": {"id": "int64"}, "key": "id", "format": "parquet"}
            }))
            .unwrap()
        };
        assert_eq!(
            engine
                .execute_table_request(&create(nabedra_rt::ids::uuid_v4(), "taken"), fence, None)
                .await
                .unwrap()
                .status,
            200
        );
        // A rejected CREATE has a durable decision in the paged namespace.
        let original = create(id, "taken");
        assert_eq!(
            engine
                .execute_table_request(&original, fence, None)
                .await
                .unwrap()
                .status,
            409
        );
        let decision = engine
            .table_decision(id, Some(&original))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(decision.response_status, 409);
        assert_eq!(decision.request_body.as_bytes(), original);
        {
            let mut state = queue.state.lock().unwrap();
            let q = state.as_mut().unwrap();
            let proposal = q.propose(create(id, "other"), 0).unwrap();
            q.acknowledge_version(id, proposal.version, queue.member)
                .unwrap();
            q.transition(id, RequestState::Reconciling).unwrap();
        }
        let receipt = queue.receipt(&engine, fence.run_id, id).await;
        assert!(matches!(receipt, Err(error) if error.code == ErrorCode::Conflict));
        threads.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn q01_local_admission_retires_an_expired_read() {
        let (engine, queue, _fence, threads) = local_fixture("local-retirement/").await;
        let id = nabedra_rt::ids::uuid_v4();
        let body = serde_json::to_vec(&serde_json::json!({
            "request_id": id, "operation": "table.list", "payload": {}
        }))
        .unwrap();
        let first = {
            let mut state = queue.state.lock().unwrap();
            let q = state.as_mut().unwrap();
            let proposal = q.propose(body.clone(), 0).unwrap();
            q.acknowledge_version(id, proposal.version, queue.member)
                .unwrap();
            let response = crate::api::response::encode_success(id, &serde_json::json!([]), false);
            q.finish(id, response.status, response.body, 0).unwrap();
            proposal.sequence
        };
        let record = queue.submit(engine.clone(), body).await.unwrap();
        assert!(record.sequence > first);
        assert_eq!(queue.wait(&engine, &record).await.unwrap().status, 200);
        threads.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn q01_local_retirement_survives_a_long_run_of_expired_failures() {
        let (engine, _, _, threads) = local_fixture("long-retirement/").await;
        let queue = LocalQueue::new(
            &engine,
            crate::config::ExecutionConfig {
                max_queue_bytes_per_replica: 8 << 10,
                result_retention_ms: 500,
                ..Default::default()
            },
            true,
        )
        .unwrap();
        let fence = queue.initialize(&engine).await.unwrap();
        let request = |id, operation, payload| {
            serde_json::to_vec(&serde_json::json!({
                "request_id": id, "operation": operation, "payload": payload
            }))
            .unwrap()
        };
        let create = engine.execute_table_request(
            &request(
                nabedra_rt::ids::uuid_v4(), "table.create",
                serde_json::json!({"name":"retired", "key":"id", "format":"parquet", "schema":{"id":"int64"}}),
            ), fence, None,
        ).await.unwrap();
        assert_eq!(create.status, 200);
        let create: serde_json::Value = serde_json::from_slice(&create.body).unwrap();
        let table_id: uuid::Uuid = serde_json::from_value(create["data"]["id"].clone()).unwrap();
        let mutation = nabedra_rt::ids::uuid_v4();
        let mutation_body = request(
            mutation,
            "table.drop",
            serde_json::json!({"table_id":table_id}),
        );
        let first = queue
            .submit(engine.clone(), mutation_body.clone())
            .await
            .unwrap();
        assert_eq!(queue.wait(&engine, &first).await.unwrap().status, 200);
        let durable_revision = engine
            .storage()
            .load_table_head(table_id)
            .await
            .unwrap()
            .revision();

        let id = nabedra_rt::ids::uuid_v4();
        for round in 0..256 {
            {
                let mut state = queue.state.lock().unwrap();
                let q = state.as_mut().unwrap();
                let id = nabedra_rt::ids::uuid_v4();
                let proposal = q
                    .propose(request(id, "table.list", serde_json::json!({})), 0)
                    .unwrap();
                q.acknowledge_version(id, proposal.version, queue.member)
                    .unwrap();
                let failure = crate::api::response::encode_error(
                    Some(id),
                    ProtocolError::new(
                        ErrorCode::StorageUnavailable,
                        "fixture failure",
                        Outcome::NotApplied,
                    ),
                );
                q.finish(id, failure.status, failure.body, 0).unwrap();
                // A concurrent completion may expire results before the next
                // admission wakes up. Use an explicit time instead of sleep.
                q.expire(500);
            }
            let record = queue
                .submit(
                    engine.clone(),
                    request(id, "table.list", serde_json::json!({})),
                )
                .await
                .unwrap_or_else(|error| panic!("round {round}: {error:?}"));
            assert_eq!(queue.wait(&engine, &record).await.unwrap().status, 200);
            let retained = queue
                .state
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .records()
                .count();
            assert!(retained <= 2, "round {round}: retained {retained} records");
        }
        nabedra_rt::time::sleep(Duration::from_millis(500)).await;
        let receipt = queue
            .receipt(&engine, fence.run_id, mutation)
            .await
            .unwrap();
        assert_eq!(receipt.state, crate::request_queue::RequestState::Succeeded);
        let replay = queue.submit(engine.clone(), mutation_body).await.unwrap();
        assert!(
            replay.sequence > first.sequence,
            "replay must reach durable history"
        );
        assert_eq!(queue.wait(&engine, &replay).await.unwrap().status, 200);
        assert_eq!(
            engine
                .storage()
                .load_table_head(table_id)
                .await
                .unwrap()
                .revision(),
            durable_revision,
            "replay must not publish another decision"
        );
        threads.shutdown().await.unwrap();
    }
    #[tokio::test]
    async fn q01_f02_f03_actor_unwind_settles_unknown_and_releases_original_memory() {
        nabedra_rt::time::timeout(Duration::from_secs(10), async {
            let (pool, threads) = crate::worker_pool::WorkerPool::start(
                std::num::NonZeroUsize::new(1).unwrap(),
                tokio::runtime::Handle::current(),
            )
            .unwrap();
            let engine = Engine::new(
                Storage::new(
                    PanicOnce::default(),
                    Namespace::new("actor-unwind/").unwrap(),
                ),
                pool.clone(),
                Default::default(),
            );
            let queue = LocalQueue::new(&engine, Default::default(), false).unwrap();
            let fence = queue.initialize(&engine).await.unwrap();
            let baseline = pool.scheduler().usage();
            let id = nabedra_rt::ids::uuid_v4();
            let body = serde_json::to_vec(
                &serde_json::json!({"request_id":id,"operation":"table.list","payload":{}}),
            )
            .unwrap();
            let record = queue.submit(engine.clone(), body).await.unwrap();
            assert!(record.accepted);
            // On this current-thread test the actor first polls after submission
            // yields. Arm the fault after the admission reads have completed.
            engine
                .storage()
                .backend()
                .panic
                .store(true, Ordering::SeqCst);
            queue.executor().drain().await;
            assert!(queue.active.lock().unwrap().is_empty());
            let receipt = queue.receipt(&engine, fence.run_id, id).await.unwrap();
            assert_eq!(receipt.state, crate::request_queue::RequestState::Failed);
            let error = receipt.error.unwrap();
            assert_eq!(error.code, ErrorCode::OutcomeUnknown);
            assert_eq!(error.outcome, Outcome::Unknown);
            assert_eq!(pool.scheduler().usage(), baseline);
            threads.shutdown().await.unwrap();
        })
        .await
        .unwrap();
    }
}
