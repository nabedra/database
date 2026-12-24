//! Manual worker process and authenticated HTTP dispatch over the retained receiver.
use super::{
    admission::{
        self, AcceptedRoute, ControlResult, DurableRequestView, LocalAdmission, PreparedRoute,
        ReceiverState,
    },
    auth::{self, Route},
    http::{self, Result, cpu, invalid, unavailable},
    payload_owner::{Command, DeliveryHold, PayloadLease, PayloadOwners, Reply, Role},
    spool::SpoolLimits,
};
use crate::{
    cluster::{
        machine::{door::Streams, serve::Seat, tls::Service},
        startup_material::composition::{self, BootstrapReady, StartupError, prepare_bootstrap},
    },
    executor::Executor,
    protocol::ErrorCode,
    request_queue::{
        copies::{Copies, Promise},
        shelf::Shelf,
    },
    storage::{Namespace, RuntimeStore, Storage},
    worker_pool::WorkerPool,
};
use axum::{
    Router,
    body::Body,
    extract::State,
    http::{Request, Response},
    routing::{get, post},
};
use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Semaphore, time::Instant};
use uuid::Uuid;

/// Work ends by itself after this. Until then only what doesn't answer any more is given up.
pub(super) const LONGEST_WORK: Duration = Duration::from_millis(crate::storage::KEPT_MS / 3 * 2);

pub(super) struct Worker {
    #[cfg(test)]
    test_job_barrier: Mutex<Option<(Arc<Semaphore>, Arc<Semaphore>)>>,
    initialization: Uuid,
    pub(super) ready: Arc<BootstrapReady>,
    pub(super) storage: Arc<Storage<RuntimeStore>>,
    pub(super) registry: crate::storage::registry::DatabaseRegistry,
    pub(super) cpu: WorkerPool,
    pub(super) control_cpu: WorkerPool,
    pub(super) control_budget: crate::scheduling::ResourceScheduler,
    pub(super) progress_budget: crate::scheduling::ResourceScheduler,
    pub(super) coordination_slots: usize,
    pub(super) signer: Arc<http::Signer>,
    /// To the other workers.
    pub(super) client: http::HttpClient,
    /// To the APIs.
    pub(super) api_client: http::HttpClient,
    /// Set when the worker runs on a machine that joined the database by itself.
    pub(super) seat: Option<Seat>,
    pub(super) owners: Arc<PayloadOwners>,
    pub(super) receiver: Arc<Mutex<ReceiverState>>,
    pub(super) pin: [u8; 32],
    process: Arc<PayloadLease>,
    pub(super) operations: Executor,
    partitions: Executor,
    controls: Executor,
    sending: Executor,
    pub(super) operation_transport: Arc<Semaphore>,
    pub(super) queue: super::queue_runtime::QueueRuntime,
    pub(super) remote_scheduler: super::coordinator::RemoteScheduler,
    partition_transport: Arc<Semaphore>,
    pub(super) control_transport: Arc<Semaphore>,
    accepting: AtomicBool,
}
/// A grant owns its registry and physical scheduler reservation through storage clones.
#[derive(Clone)]
pub(super) struct DataGrant {
    storage: Arc<Storage<RuntimeStore>>,
    _handle: Option<crate::storage::registry::DatabaseHandle>,
}
impl DataGrant {
    pub(super) fn storage(&self) -> Arc<Storage<RuntimeStore>> {
        self.storage.clone()
    }
}
struct ResponseRetention {
    body: Body,
    _hold: DeliveryHold,
    _owner: RetainedOwner,
}
enum RetainedOwner {
    Operation {
        _account: PayloadLease,
        _stream: PayloadLease,
    },
    Control {
        _owner: super::payload_owner::ControlLease,
    },
    Drain {
        _owner: super::payload_owner::ControlLease,
        _proof: admission::DrainObservation,
    },
}
impl hyper::body::Body for ResponseRetention {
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
impl Worker {
    pub(super) async fn open_database(
        &self,
        context: crate::storage::context::RequestContext,
    ) -> Result<DataGrant> {
        if self.ready.prepared.input.value.template.mode.is_fixed() {
            return Err(http::failure(ErrorCode::Unauthorized));
        }
        let now = nabedra_rt::time::wall_now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| unavailable())?
            .as_secs();
        context
            .validate(now)
            .map_err(|_| http::failure(ErrorCode::Unauthorized))?;
        let handle = self
            .registry
            .open_accounted(context, now, Some(&self.cpu.scheduler()))
            .await
            .map_err(|e| match e {
                crate::storage::StorageError::LimitExceeded => http::failure(ErrorCode::Overloaded),
                _ => http::failure(ErrorCode::Unauthorized),
            })?;
        Ok(DataGrant {
            storage: handle.storage().clone(),
            _handle: Some(handle),
        })
    }
    /// The storage of a request, by the context that came with it.
    pub(super) async fn data_for(
        &self,
        context: Option<&crate::storage::context::RequestContext>,
    ) -> Result<DataGrant> {
        match (
            context,
            self.ready.prepared.input.value.template.mode.is_fixed(),
        ) {
            (Some(context), false) => self.open_database(context.clone()).await,
            (None, true) => Ok(DataGrant {
                storage: self.storage.clone(),
                _handle: None,
            }),
            _ => Err(http::failure(ErrorCode::Unauthorized)),
        }
    }
    /// Whether the coordinator still runs this accepted request, and on this machine.
    async fn check_accepted(
        &self,
        key: &crate::request_queue::RequestKey,
        digest: &str,
    ) -> Result<(crate::request_queue::RequestRecord, DataGrant)> {
        let record = self.queue.record(key.clone())?;
        let data = self.queue_data_for_record(&record).await?;
        let expected = self.queue.checked_execution(key.clone(), digest)?;
        let root = self.root().await?;
        let catalog = data
            .storage()
            .load_table_namespace()
            .await
            .map_err(|_| unavailable())?;
        if catalog.is_frozen()
            || (!root.template.mode.is_fixed() && catalog.owner_cluster() != Some(root.cluster_id))
            || root.scheduler.coordinator_node != self.signer.sender().node_id()
            || root.scheduler.scheduler_term != expected.scheduler_term
            || catalog.fence() != expected
        {
            return Err(unavailable());
        }
        Ok((record, data))
    }
    pub(super) async fn root(&self) -> Result<crate::cluster::state::Control> {
        http::load_root(&self.storage, &self.control_cpu).await
    }
    pub(super) fn occupancy(&self) -> Result<super::queue_runtime::Occupancy> {
        let (_, used_threads, used_bytes) = self.cpu.scheduler().usage()[0];
        let resources = self.cpu.resources();
        let state = self.receiver.lock().unwrap();
        let local = state.snapshot_locked().local.ok_or_else(unavailable)?;
        let (running_operations, queued_operations, running_partitions, queued_partitions) =
            local.occupancy();
        Ok(super::queue_runtime::Occupancy {
            running_operations: running_operations as u64,
            queued_operations: queued_operations as u64,
            running_partitions: running_partitions as u64,
            queued_partitions: queued_partitions as u64,
            available_threads: resources.max_threads.saturating_sub(used_threads),
            available_memory_bytes: resources.working_bytes().saturating_sub(used_bytes),
        })
    }
    pub(super) fn api_urls(&self) -> Vec<String> {
        api_urls(self.seat.as_ref(), &self.ready)
    }
    async fn start(&self, subject: admission::StartSubject) -> Result<admission::Binding> {
        let binding = subject.binding().map_err(|_| unavailable())?;
        self.start_until(
            subject,
            binding,
            nabedra_rt::time::now() + Duration::from_secs(30),
        )
        .await
    }
    async fn start_until(
        &self,
        mut subject: admission::StartSubject,
        binding: admission::Binding,
        deadline: Instant,
    ) -> Result<admission::Binding> {
        loop {
            self.owners.reap();
            let root = self.root().await?;
            let pin = self.pin;
            let (returned, checked) = cpu(&self.control_cpu, move |_| {
                let checked = subject.check(&root, &pin).map_err(|_| unavailable())?;
                Ok((subject, checked))
            })
            .await?;
            subject = returned;
            match self.receiver.lock().unwrap().start_locked(checked) {
                Ok(_ticket) => return Ok(binding),
                Err(admission::AcceptError::Admission(admission::Refusal::Full))
                    if nabedra_rt::time::now() < deadline => {}
                Err(_) => return Err(unavailable()),
            }
            nabedra_rt::time::sleep(Duration::from_millis(10)).await;
        }
    }
    pub(super) async fn dispatch(
        self: Arc<Self>,
        mut request: Request<Body>,
        transport: tokio::sync::OwnedSemaphorePermit,
    ) -> Result<Response<Body>> {
        let request_key = request
            .extensions_mut()
            .remove::<crate::request_queue::RequestKey>();
        let here = request
            .extensions_mut()
            .remove::<Arc<super::reading::Here>>();
        let deadline = nabedra_rt::time::now() + Duration::from_secs(30);
        let work_end = nabedra_rt::time::now() + LONGEST_WORK;
        let path = request.uri().path().to_owned();
        if request.uri().query().is_some() {
            return Err(invalid());
        }
        let job = path == "/internal/v1/jobs";
        let length = http::framing(
            request.headers(),
            if path == "/internal/v1/operations" {
                crate::protocol::MAX_BODY_BYTES
            } else {
                16 * 1024
            },
            job,
        )?;
        if http::one(request.headers(), "content-type")?
            != if job {
                "application/octet-stream"
            } else {
                "application/json"
            }
        {
            return Err(invalid());
        }
        let a = http::one(request.headers(), "x-nabedra-auth")?.to_owned();
        let signature = http::one(request.headers(), "x-nabedra-signature")?.to_owned();
        let dependency = if request.headers().contains_key("x-nabedra-dependency") {
            Some(http::one(request.headers(), "x-nabedra-dependency")?.to_owned())
        } else {
            None
        };
        let signed = cpu(&self.control_cpu, move |_| {
            let actual = auth::ActualRoute::new("POST", &path, dependency.as_deref())
                .map_err(|_| invalid())?;
            auth::verify_request(&a, &signature, &actual)
                .map_err(|_| http::failure(ErrorCode::Unauthorized))
        })
        .await?;
        let response_auth = signed.auth().clone();
        let mut reader = None;
        let bytes = if job {
            let mut framed = http::framed_reader(request.into_body());
            let first = nabedra_rt::time::timeout_at(deadline, framed.next_frame())
                .await
                .map_err(|_| unavailable())?
                .map_err(|_| invalid())?
                .ok_or_else(invalid)?;
            if first.kind != super::frame::FrameKind::Control {
                return Err(invalid());
            }
            reader = Some(framed);
            first.payload
        } else {
            http::read_small(request.into_body(), length.ok_or_else(invalid)?, deadline).await?
        };
        let root = self.root().await?;
        let boot = self
            .receiver
            .lock()
            .unwrap()
            .local()
            .ok_or_else(unavailable)?
            .boot();
        let pin = self.pin;
        let (view, content) = cpu(&self.control_cpu, move |_| {
            let content = auth::check_request_content(&signed, bytes).map_err(|_| invalid())?;
            let eligible = auth::check_request_authority(&signed, &root, &boot, &pin)
                .map_err(|_| http::failure(ErrorCode::Unauthorized))?;
            let view =
                DurableRequestView::prepare(&root, eligible, boot).map_err(|_| unavailable())?;
            Ok((view, content))
        })
        .await?;
        let permit = content.dependency().map(|d| d.permit_id());
        let mut prepared = match response_auth.route() {
            Route::Operations => PreparedRoute::Operation(
                self.owners
                    .prepare_pair(Role::Operation, transport, Some(work_end))
                    .map_err(|_| http::failure(ErrorCode::Overloaded))?,
                admission::OperationCandidates::new(),
            ),
            Route::Jobs => PreparedRoute::Job(
                self.owners
                    .prepare_pair(Role::Dependency, transport, Some(work_end))
                    .map_err(|_| http::failure(ErrorCode::Overloaded))?,
            ),
            _ => PreparedRoute::Control(
                self.owners
                    .prepare_control(transport)
                    .map_err(|_| http::failure(ErrorCode::Overloaded))?,
            ),
        };
        let accepted = self
            .owners
            .accept(view, content, &mut prepared, &self.process)
            .map_err(|_| http::failure(ErrorCode::Overloaded))?;
        drop(prepared);
        match accepted {
            AcceptedRoute::Operation(work) => {
                if response_auth.sender().role() != auth::Role::Worker
                    || response_auth.sender().node_id() != self.signer.sender().node_id()
                {
                    return Err(http::failure(ErrorCode::Unauthorized));
                }
                let request_id = response_auth.operation_id().ok_or_else(invalid)?;
                let (origin, record, data) = match here {
                    Some(here) if here.record.request_id == request_id => {
                        let record = here.record.clone();
                        let data = self.data_for(record.context.as_ref()).await?;
                        (super::coordinator::Origin::Here(here), record, data)
                    }
                    Some(_) => return Err(invalid()),
                    None => {
                        let key = request_key.ok_or_else(invalid)?;
                        if key.request_id != request_id {
                            return Err(invalid());
                        }
                        let digest = response_auth.request_digest().ok_or_else(invalid)?;
                        let (record, data) = self.check_accepted(&key, digest).await?;
                        (super::coordinator::Origin::Queue(key), record, data)
                    }
                };
                let authority = work.start.clone();
                let binding = self.start(work.start).await?;
                let mut account = work.owners.account.ok_or_else(unavailable)?;
                account.ready().await.map_err(|_| unavailable())?;
                let payload = account.take_request().map_err(|_| unavailable())?;
                let auth::RequestBody::Operation(operation) = payload.body else {
                    return Err(invalid());
                };
                let id = operation.request_id;
                let mut stream = work.owners.stream;
                stream.ready().await.map_err(|_| unavailable())?;
                // Keep the coordinator's state out of dispatch and the
                // queue attempt that awaits it.
                let result = Box::pin(super::coordinator::execute(
                    &self,
                    origin,
                    data,
                    binding,
                    authority,
                    &record,
                    *operation,
                    payload.bytes,
                    &mut stream,
                ))
                .await;
                let encoded = match result {
                    Ok(v) => v,
                    Err(e) => crate::api::response::encode_error(Some(id), e),
                };
                let body = Body::new(ResponseRetention {
                    body: Body::from(encoded.body.clone()),
                    _hold: payload.delivery,
                    _owner: RetainedOwner::Operation {
                        _account: account,
                        _stream: stream,
                    },
                });
                self.signer
                    .response(&response_auth, encoded.status, &encoded.body, body, false)
            }
            AcceptedRoute::Job(work) => {
                let authority = work.start.clone();
                let _binding = self.start(work.start).await?;
                let mut account = work.owners.account;
                if let Some(account) = &mut account {
                    account.ready().await.map_err(|_| unavailable())?;
                }
                let request = super::payload_stream::receive_checked_request(
                    reader.ok_or_else(invalid)?,
                    work.owners.stream,
                );
                let accepted = nabedra_rt::time::timeout_at(deadline, request)
                    .await
                    .map_err(|_| unavailable())?
                    .map_err(|_| invalid())?;
                let job = accepted.envelope;
                let mut lease = accepted.lease;
                let root = self.root().await?;
                let accepted = job.queue_binding.is_some();
                // A read that no queue knows. The pin it names says what it may read.
                if !accepted
                    && (!root.template.mode.is_fixed()
                        || matches!(job.task, super::job::Task::Prepare { .. }))
                {
                    return Err(invalid());
                }
                let data = self
                    .data_for(job.context.as_ref())
                    .await
                    .inspect_err(|error| {
                        job.count_failure("worker_data_grant", error.code);
                    })?;
                let catalog = data
                    .storage()
                    .load_table_namespace()
                    .await
                    .map_err(|_| unavailable())?;
                if catalog.is_frozen()
                    || (!root.template.mode.is_fixed()
                        && catalog.owner_cluster() != Some(root.cluster_id))
                {
                    return Err(unavailable());
                }
                let fence = catalog.fence();
                if root.scheduler.scheduler_term != fence.scheduler_term
                    || accepted
                        && root.scheduler.coordinator_node != response_auth.sender().node_id()
                {
                    return Err(unavailable());
                }
                if accepted {
                    super::job::validate_queue_binding(&job, fence).map_err(|_| {
                        job.count_failure("worker_queue_fence", ErrorCode::StorageUnavailable);
                        unavailable()
                    })?;
                    let is_pinned = (job.snapshot.table_capture.as_ref())
                        .is_some_and(|capture| capture.pin_id.is_some());
                    if !is_pinned && !matches!(job.task, super::job::Task::Prepare { .. }) {
                        job.count_failure("worker_queue_pin", ErrorCode::StorageUnavailable);
                        return Err(unavailable());
                    }
                }
                let reads = job
                    .validate_table_capture(data.storage(), &self.cpu, fence)
                    .await?;
                let pin = self.pin;
                cpu(&self.control_cpu, move |_| {
                    authority
                        .check(&root, &pin)
                        .map(|_| ())
                        .map_err(|_| unavailable())
                })
                .await?;
                #[cfg(test)]
                {
                    let barrier = self.test_job_barrier.lock().unwrap().clone();
                    if let Some((arrived, release)) = barrier {
                        arrived.add_permits(1);
                        release.acquire().await.map_err(|_| unavailable())?.forget();
                    }
                }
                let Reply::Accepted(result) = lease
                    .command(Command::ExecuteCaptured(reads))
                    .await
                    .inspect_err(|error| job.count_failure("worker_execute", error))
                    .map_err(job_command_error)?
                else {
                    return Err(invalid());
                };
                let control = super::job::encode_result(&result, &job).map_err(|_| invalid())?;
                let (writer, reader) = tokio::io::duplex(64 * 1024);
                let sending = self.sending.try_admit()?;
                let task = sending.spawn(move || async move {
                    let sent = super::payload_stream::send_result(
                        super::frame::FrameWriter::new(Box::new(writer)),
                        lease,
                        job,
                    )
                    .await;
                    drop(account);
                    sent.map(|_| ()).map_err(|_| unavailable())
                })?;
                // The executor and payload registry retain the actual task through settlement.
                drop(task);
                let body = Body::from_stream(tokio_util::io::ReaderStream::new(reader));
                self.signer
                    .response(&response_auth, 200, &control, body, true)
            }
            AcceptedRoute::Readiness(mut accepted)
            | AcceptedRoute::Open(mut accepted)
            | AcceptedRoute::Close(mut accepted)
            | AcceptedRoute::Drain(mut accepted) => {
                accepted.owner.ready().await.map_err(|_| unavailable())?;
                let value = match accepted.result {
                    ControlResult::Readiness(challenge) => {
                        serde_json::json!({"version":1,"challenge":challenge,"initialized":true})
                    }
                    ControlResult::Open(_) => {
                        serde_json::json!({"version":1,"permit_id":permit.ok_or_else(invalid)?})
                    }
                    ControlResult::Close(closed) => {
                        serde_json::json!({"version":1,"permit_id":permit.ok_or_else(invalid)?,"closed":closed==admission::Close::Closed})
                    }
                    ControlResult::Drain(_) => {
                        self.owners.reap();
                        let root = self.root().await?;
                        let boot = self
                            .receiver
                            .lock()
                            .unwrap()
                            .local()
                            .ok_or_else(unavailable)?
                            .boot();
                        let prepared = admission::BarrierPreparation::prepare(&root, boot)
                            .map_err(|_| unavailable())?;
                        let sample = self
                            .receiver
                            .lock()
                            .unwrap()
                            .sample_barrier(prepared, self.initialization, accepted.owner.key())
                            .map_err(|_| unavailable())?;
                        let observation = self
                            .owners
                            .finish_drain(sample)
                            .map_err(|_| unavailable())?;
                        let bytes = auth::DrainReply::from_observation(&observation)
                            .encode()
                            .map_err(|_| invalid())?;
                        let body = Body::new(ResponseRetention {
                            body: Body::from(bytes.clone()),
                            _hold: accepted.response,
                            _owner: RetainedOwner::Drain {
                                _owner: accepted.owner,
                                _proof: observation,
                            },
                        });
                        return self
                            .signer
                            .response(&response_auth, 200, &bytes, body, false);
                    }
                };
                let bytes = serde_json::to_vec(&value).map_err(|_| invalid())?;
                let body = Body::new(ResponseRetention {
                    body: Body::from(bytes.clone()),
                    _hold: accepted.response,
                    _owner: RetainedOwner::Control {
                        _owner: accepted.owner,
                    },
                });
                self.signer
                    .response(&response_auth, 200, &bytes, body, false)
            }
        }
    }
}
/// A job refused for memory was not executed: answer `overloaded` (429,
/// not applied), so the coordinator retries it instead of reporting the
/// whole operation's outcome as unknown.
pub(in crate::node) fn job_command_error(
    error: super::payload_owner::OwnerError,
) -> crate::protocol::ProtocolError {
    match error {
        super::payload_owner::OwnerError::Overloaded => http::failure(ErrorCode::Overloaded),
        _ => unavailable(),
    }
}

async fn internal(State(worker): State<Arc<Worker>>, request: Request<Body>) -> Response<Body> {
    let response = async {
        if !worker.accepting.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        let (executor, transport) = match request.uri().path() {
            "/internal/v1/operations" => (&worker.operations, &worker.operation_transport),
            "/internal/v1/jobs" => (&worker.partitions, &worker.partition_transport),
            _ => (&worker.controls, &worker.control_transport),
        };
        let admission = executor.try_admit()?;
        let transport = transport
            .clone()
            .try_acquire_owned()
            .map_err(|_| http::failure(ErrorCode::Overloaded))?;
        admission
            .spawn(move || worker.dispatch(request, transport))?
            .receive()
            .await
    }
    .await;
    response.unwrap_or_else(|error| {
        let encoded = crate::api::response::encode_error(None, error);
        Response::builder()
            .status(encoded.status)
            .header("content-type", "application/json")
            .header("connection", "close")
            .body(Body::from(encoded.body))
            .unwrap()
    })
}
struct WorkerStartup {
    started: Instant,
    stage: &'static str,
    stage_started: Instant,
    enrollment_statuses: BTreeMap<u16, u32>,
    enrollment_request_failures: u32,
    enrollment_reply_failures: u32,
    enrollment_max_request_ms: u128,
}

impl WorkerStartup {
    fn new(started: Instant) -> Self {
        Self {
            started,
            stage: "bootstrap",
            stage_started: started,
            enrollment_statuses: BTreeMap::new(),
            enrollment_request_failures: 0,
            enrollment_reply_failures: 0,
            enrollment_max_request_ms: 0,
        }
    }

    fn set_stage(&mut self, stage: &'static str) {
        self.stage = stage;
        self.stage_started = nabedra_rt::time::now();
    }

    fn log_failure(&self, code: ErrorCode) {
        let now = nabedra_rt::time::now();
        eprintln!(
            "nabedra-db: worker failed stage={} code={code:?} elapsed_ms={} stage_ms={} enrollment_statuses={:?} enrollment_request_failures={} enrollment_reply_failures={} enrollment_max_request_ms={}",
            self.stage,
            now.saturating_duration_since(self.started).as_millis(),
            now.saturating_duration_since(self.stage_started)
                .as_millis(),
            self.enrollment_statuses,
            self.enrollment_request_failures,
            self.enrollment_reply_failures,
            self.enrollment_max_request_ms,
        );
    }
}

fn api_urls(seat: Option<&Seat>, ready: &BootstrapReady) -> Vec<String> {
    match seat {
        Some(seat) => seat.directory.api_urls(),
        None => ready.prepared.input.value.template.api_urls.clone(),
    }
}

pub async fn run_worker(path: PathBuf) -> std::result::Result<(), &'static str> {
    run_worker_on(path, None).await
}
/// The worker of a machine. `path` is the configuration of the machine.
pub(crate) async fn run_machine_worker(
    path: PathBuf,
    seat: Seat,
) -> std::result::Result<(), &'static str> {
    run_worker_on(path, Some(seat)).await
}
async fn run_worker_on(path: PathBuf, seat: Option<Seat>) -> std::result::Result<(), &'static str> {
    let (cpu, threads) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .map_err(|_| "worker initialization failed")?;
    let mut startup = WorkerStartup::new(nabedra_rt::time::now());
    let result = worker_process(path, cpu, &mut startup, seat)
        .await
        .map_err(|error| {
            startup.log_failure(error.code);
            "worker runtime failed"
        });
    let joined = threads
        .shutdown()
        .await
        .map_err(|_| "worker shutdown failed");
    result.and(joined)
}
async fn worker_process(
    path: PathBuf,
    cpu_pool: WorkerPool,
    startup: &mut WorkerStartup,
    seat: Option<Seat>,
) -> Result<()> {
    let deadline = startup.started + Duration::from_secs(30);
    let config = seat.is_some().then(|| path.clone());
    let on_machine = seat.clone();
    let ready = Arc::new(
        cpu(&cpu_pool, move |runtime| {
            let prepared = match on_machine {
                Some(seat) => std::fs::read(&path)
                    .map_err(|_| StartupError::InvalidConfig)
                    .and_then(|bytes| composition::machine(&path, &bytes, deadline.into_std()))
                    .map(|(machine, _)| {
                        machine.worker(seat.id(), seat.endpoint.clone(), seat.resources)
                    }),
                None => prepare_bootstrap(&path, deadline.into_std()),
            };
            prepared
                .and_then(|p| runtime.block_on(p.connect_async()))
                .map_err(|_| invalid())
        })
        .await?,
    );
    startup.set_stage("bind");
    let input = &ready.prepared.input.value;
    let namespace = match &input.template.storage {
        crate::cluster::configuration::Storage::Http(s) => &s.namespace,
        crate::cluster::configuration::Storage::S3(s) => &s.namespace,
    };
    let control_key: Option<crate::storage::context::StorageKey> = match &input.template.storage {
        crate::cluster::configuration::Storage::S3(options) => {
            #[cfg(feature = "s3")]
            {
                let RuntimeStore::S3(client) = &ready.backend.client else {
                    return Err(invalid());
                };
                Some(
                    crate::storage::context::StorageKey::new(
                        &options.bucket,
                        client.region(),
                        &options.namespace,
                    )
                    .map_err(|_| invalid())?,
                )
            }
            #[cfg(not(feature = "s3"))]
            {
                let _ = options;
                return Err(invalid());
            }
        }
        _ => None,
    };
    startup.set_stage("data_directory");
    let directory = super::data_dir::open(config.as_deref(), input.cluster_id, input.node_id)
        .map_err(|error| {
            eprintln!("nabedra-db: the data directory can't be used: {error}");
            unavailable()
        })?;
    let work = directory.join("work");
    let shelf = loop {
        let room = input.template.execution.max_queue_bytes_per_replica;
        let secret = input.enrollment_token.as_bytes();
        match Shelf::open(nabedra_rt::fs::real(), &work, room, secret) {
            Ok(shelf) => break shelf,
            // The process before this one can need a moment to let go of it.
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    && nabedra_rt::time::now() < deadline =>
            {
                nabedra_rt::time::sleep(Duration::from_millis(250)).await;
            }
            Err(error) => {
                eprintln!(
                    "nabedra-db: the directory for accepted work can't be used: {}: {error}",
                    work.display()
                );
                return Err(unavailable());
            }
        }
    };
    // The disk is only there to save requests, so the machine works without it. A setting that can't be
    // read is another matter.
    let disk = match crate::storage::disk_cache::DiskCache::open(&directory.join("files")) {
        Ok(disk) => disk,
        Err(error) => {
            eprintln!("nabedra-db: no copies of files are kept on this disk: {error}");
            if error.kind() == std::io::ErrorKind::InvalidInput {
                return Err(invalid());
            }
            None
        }
    };
    let own = Storage::new(
        ready.backend.client.clone(),
        Namespace::new(namespace).map_err(|_| invalid())?,
    );
    let bucket = (control_key.as_ref()).map_or_else(|| namespace.clone(), |key| key.digest());
    let storage = Arc::new(own.with_disk(disk.clone(), &bucket));
    let registry = crate::storage::registry::DatabaseRegistry::new(
        (input.template.execution.max_pending_requests as usize)
            .checked_add(super::queue_runtime::coordination_capacity(
                &input.template,
            )?)
            .and_then(|n| n.checked_add(16))
            .ok_or_else(invalid)?,
        input.template.worker_resources().working_bytes() as usize,
        control_key,
    )
    .map_err(|_| invalid())?
    .with_disk(disk);
    let (client, api_client) = match &seat {
        Some(seat) => (seat.client(Service::Worker), seat.client(Service::Api)),
        None => {
            let client = http::HttpClient::new(ready.prepared.tls.as_ref())?;
            (client.clone(), client)
        }
    };
    let key = Arc::new(auth::WorkerSigningKey::new().map_err(|_| invalid())?);
    let incarnation = nabedra_rt::ids::uuid_v4();
    let session = nabedra_rt::ids::uuid_v4();
    let initialization = nabedra_rt::ids::uuid_v4();
    let sender = Arc::new(
        auth::Sender::worker(
            input.node_id,
            incarnation,
            session,
            http::hex(&key.public_key()),
        )
        .map_err(|_| invalid())?,
    );
    let signer = Arc::new(http::Signer::worker(
        input.cluster_id,
        (*sender).clone(),
        key.clone(),
    )?);
    enum Ingress {
        Own(tokio::net::TcpListener),
        Door(Streams),
    }
    let listener = match &seat {
        Some(seat) => {
            *seat.worker.lock().unwrap() = Some(incarnation);
            Ingress::Door(seat.rooms.open(Service::Worker))
        }
        None => {
            let listener = tokio::net::TcpListener::bind(&input.template.listen)
                .await
                .map_err(|_| unavailable())?;
            println!(
                "{}",
                serde_json::json!({"bound_url":format!("{}://{}",if ready.prepared.tls.is_some(){"https"}else{"http"},listener.local_addr().map_err(|_|unavailable())?),"resources":input.template.worker_resources(),"coordination_slots":super::queue_runtime::coordination_capacity(&input.template)?,"job_coordination_slots":super::queue_runtime::job_coordination_capacity(&input.template)?,"data_connection_slots":super::queue_runtime::job_coordination_capacity(&input.template)?,"queue_ingress_connection_slots":16,"queue_receipt_connection_slots":8,"queue_replica_connection_slots":8,"queue_bootstrap_connection_slots":4,"control_connection_slots":8,"header_connection_slots":24,"outgoing_stream_slots":super::queue_runtime::outgoing_capacity(&input.template)?,"control_threads":2,"network_threads":2,"blocking_threads":4,"control_transport_slots":8})
            );
            Ingress::Own(listener)
        }
    };
    startup.set_stage("enrollment");
    let coordination_slots = super::queue_runtime::coordination_capacity(&input.template)?;
    let enrollment=serde_json::to_vec(&serde_json::json!({"version":1,"cluster_id":input.cluster_id,"node_id":input.node_id,"request_id":input.request_id,"incarnation":incarnation,"session_id":session,"public_key":http::hex(&key.public_key()),"endpoint":input.advertise_url,"operation_slots":coordination_slots,"partition_slots":super::queue_runtime::job_coordination_capacity(&input.template)?,"queue_size":input.template.queue_size,"resources":input.template.worker_resources(),"zone":super::data_dir::zone()})).map_err(|_|invalid())?;
    let unsigned = auth::EnrollmentUnsigned::decode(&enrollment).map_err(|_| invalid())?;
    let signature = key.sign_enrollment(&unsigned).map_err(|_| invalid())?;
    let enrollment = auth::Enrollment::signed(unsigned, http::hex(&signature))
        .map_err(|_| invalid())?
        .encode()
        .map_err(|_| invalid())?;
    let mut pin = None;
    while nabedra_rt::time::now() < deadline && pin.is_none() {
        for endpoint in api_urls(seat.as_ref(), &ready) {
            let request = Request::builder()
                .method("POST")
                .uri(format!(
                    "{}/internal/v1/enroll",
                    endpoint.trim_end_matches('/')
                ))
                .header("connection", "close")
                .header("content-type", "application/json")
                .header("content-length", enrollment.len())
                .header(
                    "authorization",
                    format!("Bearer {}", input.enrollment_token),
                )
                .body(Body::from(enrollment.clone()))
                .map_err(|_| invalid())?;
            let request_started = nabedra_rt::time::now();
            let response = api_client.request(request, deadline).await;
            startup.enrollment_max_request_ms = startup.enrollment_max_request_ms.max(
                nabedra_rt::time::now()
                    .saturating_duration_since(request_started)
                    .as_millis(),
            );
            let Ok(response) = response else {
                startup.enrollment_request_failures += 1;
                continue;
            };
            let status = response.status().as_u16();
            *startup.enrollment_statuses.entry(status).or_default() += 1;
            if status != 200 {
                continue;
            }
            let attempt = async {
                let length =
                    http::framing(response.headers(), 16 * 1024, false)?.ok_or_else(invalid)?;
                let bytes = http::read_small(response.into_body(), length, deadline).await?;
                let reply = auth::EnrollmentReply::decode(&bytes).map_err(|_| invalid())?;
                if reply.cluster_id() != input.cluster_id
                    || reply.node_id() != input.node_id
                    || reply.incarnation() != incarnation
                    || reply.session_id() != session
                {
                    return Err(invalid());
                }
                reply.api_public_key().map_err(|_| invalid())
            }
            .await;
            if let Ok(value) = attempt {
                pin = Some(value);
                break;
            }
            startup.enrollment_reply_failures += 1;
        }
        if pin.is_none() {
            nabedra_rt::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let pin = pin.ok_or_else(unavailable)?;
    startup.set_stage("initialize");
    let partition_slots = super::queue_runtime::job_coordination_capacity(&input.template)?;
    let local = LocalAdmission::new_with_job_slots(
        input.cluster_id,
        &key,
        sender,
        initialization,
        coordination_slots,
        partition_slots,
        input.template.queue_size as usize,
    )
    .map_err(|_| invalid())?;
    let receiver = Arc::new(Mutex::new(ReceiverState::distributed(local)));
    let boot = receiver.lock().unwrap().local().unwrap().boot();
    let (partition_pool, partition_threads) = WorkerPool::start_with_resources(
        input.template.worker_resources(),
        tokio::runtime::Handle::current(),
    )
    .map_err(|_| unavailable())?;
    let control_limit = input
        .template
        .worker_resources()
        .control_memory_reserve_bytes;
    if control_limit < 64 * 1024 {
        return Err(invalid());
    }
    let control_budget = crate::scheduling::ResourceScheduler::new(vec![(
        0,
        crate::config::WorkerResources {
            max_threads: 2,
            memory_limit_bytes: control_limit,
            task_memory_limit_bytes: control_limit - 1,
            control_memory_reserve_bytes: 1,
        },
    )])?;
    let progress_bytes = super::queue_runtime::progress_bytes(&input.template);
    let _progress_charge = control_budget.charge_memory(0, progress_bytes)?;
    let progress_budget = crate::scheduling::ResourceScheduler::new(vec![(
        0,
        crate::config::WorkerResources {
            max_threads: 2,
            memory_limit_bytes: progress_bytes,
            task_memory_limit_bytes: progress_bytes - 1,
            control_memory_reserve_bytes: 1,
        },
    )])?;
    let _coordination_charge = control_budget.charge_memory(
        0,
        super::queue_runtime::coordination_bytes(&input.template)?,
    )?;
    let queue_charge_bytes = input
        .template
        .execution
        .max_queue_bytes_per_replica
        .checked_add(
            input
                .template
                .execution
                .max_retained_result_bytes_per_worker,
        )
        .ok_or_else(invalid)?;
    let _queue_charge = partition_pool
        .scheduler()
        .charge_memory(0, queue_charge_bytes)?;
    let owners = Arc::new(PayloadOwners::from_receiver_with_streams(
        partition_pool.clone(),
        receiver.clone(),
        super::queue_runtime::outgoing_capacity(&input.template)?,
    ));
    let scratch = std::env::temp_dir().join(format!("nabedra-worker-{incarnation}"));
    let work = async {
        let path = scratch.clone();
        cpu(&cpu_pool, move |_| {
            std::fs::create_dir(&path).map_err(|_| unavailable())
        })
        .await?;
        let mut process = owners
            .start_boot(
                &boot,
                initialization,
                scratch.clone(),
                SpoolLimits::new(2 * 1024 * 1024 * 1024, 220_000).map_err(|_| invalid())?,
            )
            .map_err(|_| unavailable())?;
        let process_ready = process.process_ready().await.map_err(|_| unavailable())?;
        let configured = super::initialization::InitializedWorker::validate(
            boot,
            initialization,
            ready.clone(),
            storage.clone(),
            &cpu_pool,
        )
        .await?;
        receiver
            .lock()
            .unwrap()
            .complete_initialization(process_ready, configured)
            .map_err(|_| invalid())?;
        let tls = crate::runtime::retained_tls(ready.prepared.tls.as_ref())?;
        crate::engine::plan::prepare()?;
        let worker = Arc::new(Worker {
            #[cfg(test)]
            test_job_barrier: Mutex::new(None),
            ready,
            storage,
            registry,
            cpu: partition_pool.clone(),
            control_cpu: cpu_pool.clone(),
            control_budget,
            progress_budget,
            coordination_slots,
            signer,
            client,
            api_client,
            seat: seat.clone(),
            initialization,
            owners: owners.clone(),
            receiver,
            pin,
            process: Arc::new(process),
            operations: Executor::new(coordination_slots, 0)?,
            partitions: Executor::new(partition_slots, 0)?,
            controls: Executor::new(8, 0)?,
            sending: Executor::new(partition_slots, 0)?,
            operation_transport: Arc::new(Semaphore::new(coordination_slots)),
            partition_transport: Arc::new(Semaphore::new(partition_slots)),
            control_transport: Arc::new(Semaphore::new(8)),
            accepting: AtomicBool::new(true),
            queue: super::queue_runtime::QueueRuntime::new(Copies::new(shelf, Promise::default())),
            remote_scheduler: super::coordinator::RemoteScheduler::new(),
        });
        startup.set_stage("initialize_queue");
        worker.initialize_queue().await.inspect_err(|error| {
            eprintln!("nabedra-db: worker queue initialization failed: {error}");
        })?;
        let (stop, _) = tokio::sync::watch::channel(false);
        let queue_owner = worker.clone();
        let queue_task = nabedra_rt::task::spawn(queue_owner.queue_pump(stop.subscribe()));
        let mut app = Router::new();
        for path in [
            "operations",
            "jobs",
            "readiness",
            "dependencies/open",
            "dependencies/close",
            "drain",
        ] {
            app = app.route(&format!("/internal/v1/{path}"), post(internal));
        }
        let alive = [(http::INCARNATION, incarnation.to_string())];
        let app = app
            .route(
                super::queue_transport::PATH,
                post(super::queue_runtime::handler),
            )
            .route(super::stream::PATH, post(super::stream::handler))
            .route("/health/live", get(|| async { (alive, "true") }))
            .with_state(worker.clone());
        startup.set_stage("serve");
        if let Some(seat) = &seat {
            *seat.reader.lock().unwrap() = Some(Arc::new(super::reading::Reader::of(&worker)));
        }
        let stop_serving = async {
            match &seat {
                Some(seat) => seat.stopped().await,
                None => crate::runtime::shutdown_signal().await,
            }
            worker.accepting.store(false, Ordering::Release);
            worker.operations.stop_accepting();
            worker.partitions.stop_accepting();
            worker.controls.stop_accepting();
        };
        let served = match listener {
            Ingress::Own(listener) => {
                crate::runtime::serve_router_with_budget(
                    listener,
                    app,
                    tls,
                    partition_slots,
                    stop_serving,
                )
                .await
            }
            Ingress::Door(streams) => {
                crate::network::serve_streams(streams, app, partition_slots, stop_serving).await
            }
        }
        .map_err(|_| unavailable());
        worker.operations.drain().await;
        worker.partitions.drain().await;
        worker.controls.drain().await;
        worker.sending.drain().await;
        worker.queue.streams.stop();
        stop.send_replace(true);
        queue_task.await.map_err(|_| unavailable())??;
        drop(worker);
        served
    }
    .await;
    let drained = owners.close_and_drain().await.map_err(|_| {
        eprintln!("nabedra-db: payload shutdown failed");
        unavailable()
    });
    let joined = partition_threads.shutdown().await.map_err(|_| {
        eprintln!("nabedra-db: partition shutdown failed");
        unavailable()
    });
    let removed = cpu(&cpu_pool, move |_| {
        std::fs::remove_dir(scratch)
            .or_else(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    Ok(())
                } else {
                    Err(e)
                }
            })
            .map_err(|_| {
                eprintln!("nabedra-db: scratch cleanup failed");
                unavailable()
            })
    })
    .await;
    if work.is_err() {
        eprintln!("nabedra-db: worker service failed");
    }
    work.and(drained).and(joined).and(removed)
}

#[cfg(test)]
mod shared_tests;
