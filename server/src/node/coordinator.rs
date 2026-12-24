//! Captured remote shards and one table-head publication per logical mutation.
use super::{
    admission::{Binding, StartSubject},
    auth::{self, RequestIds, Route},
    http::{self, Result, cpu, invalid, unavailable},
    job::{self, FileInput, JobEnvelope, JobResult, RowMutation, Task},
    payload_owner::{Command, OwnerError, PayloadLease, Reply},
    runtime::{LONGEST_WORK, Worker},
};
use crate::{
    api::response::{self, EncodedResponse},
    engine::{
        self, ExecuteResult,
        plan::{Arrived, Away, Leaf, Others},
    },
    protocol::{self, ErrorCode, Operation, Outcome, ProtocolError, Request, TableDescriptor},
    snapshot,
    storage::{
        Decision, HistoryBudget, IndexedShard, KeyRange, LoadedTableHead, LoadedTableNamespace,
        LocatedShard, PreparedTablePublication, PublicationOutcome, RangeIndex, RangeIndexHead,
        RangeIndexPosition, ReaderPin, RuntimeStore, Storage, StorageError, TableHeadState,
        TableRequestBinding, TableSnapshot,
    },
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
mod resources;
mod settlement;
pub(super) use resources::RemoteScheduler;
use uuid::Uuid;

fn error(code: ErrorCode) -> ProtocolError {
    http::failure(code)
}
fn terminal(d: Decision) -> EncodedResponse {
    EncodedResponse {
        status: d.response_status,
        body: d.response_body.into_bytes(),
    }
}
/// Where an operation comes from that this machine runs.
pub(super) enum Origin {
    /// Accepted by the queue. Only the coordinator runs it.
    Queue(crate::request_queue::RequestKey),
    /// A read that came to this machine.
    Here(Arc<super::reading::Here>),
}
struct Peers<'a> {
    worker: &'a Arc<Worker>,
    origin: Origin,
    data: super::runtime::DataGrant,
    binding: Binding,
    authority: StartSubject,
    digest: String,
    opened: tokio::sync::Mutex<BTreeMap<Uuid, crate::cluster::member::Node>>,
    fence: crate::storage::CatalogFence,
    queue_binding: Option<job::QueueBinding>,
    context: Option<crate::storage::context::RequestContext>,
    sequence: u64,
    cap: usize,
    mutation: bool,
}
/// How long a read of this machine waits for another one to take a part of it.
const OPEN_LIMIT: Duration = Duration::from_secs(2);
impl Peers<'_> {
    async fn frontier(&self) -> Result<usize> {
        let root = self.worker.root().await?;
        let own = &self.worker.ready.prepared.input.value.template;
        Ok(super::queue_runtime::write_width(&root, own)?.clamp(1, SCAN_WINDOW))
    }
    async fn current(&self) -> Result<()> {
        let root = self.worker.root().await?;
        // A read of this machine goes on under another coordinator. Its pins hold what it reads.
        if let Origin::Queue(key) = &self.origin
            && (Some(self.worker.queue.current_binding(key.clone())?) != self.queue_binding
                || root.scheduler.scheduler_term != self.fence.scheduler_term
                || root.scheduler.coordinator_node != self.worker.signer.sender().node_id())
        {
            return Err(unavailable());
        }
        let pin = self.worker.pin;
        let authority = self.authority.clone();
        cpu(&self.worker.control_cpu, move |_| {
            authority
                .check(&root, &pin)
                .map(|_| ())
                .map_err(|_| unavailable())
        })
        .await
    }

    async fn control(
        &self,
        target: &crate::cluster::member::Node,
        permit: Uuid,
        route: Route,
    ) -> Result<bool> {
        http::control_backpressure(|| self.control_once(target, permit, route)).await
    }
    async fn control_once(
        &self,
        target: &crate::cluster::member::Node,
        permit: Uuid,
        route: Route,
    ) -> Result<bool> {
        let ids = RequestIds {
            operation: Some(self.binding.operation_id()),
            admission: Some(self.binding.admission_id()),
            digest: Some(self.digest.clone()),
            ..Default::default()
        };
        control(self.worker, ids, target, permit, route).await
    }
    /// Has a part of a read of this machine closed where it ran. The read doesn't wait for that: its
    /// pins keep the files, and nothing depends on whether the part has ended. `held` is what this
    /// machine counts as used there until it is over.
    fn close_later(
        &self,
        target: crate::cluster::member::Node,
        permit: Uuid,
        held: impl Send + 'static,
    ) {
        let worker = Arc::downgrade(self.worker);
        let ids = RequestIds {
            operation: Some(self.binding.operation_id()),
            admission: Some(self.binding.admission_id()),
            digest: Some(self.digest.clone()),
            ..Default::default()
        };
        nabedra_rt::task::spawn(async move {
            let _held = held;
            let mut pause = Duration::from_millis(50);
            while let Some(worker) = worker.upgrade() {
                let close = control(
                    &worker,
                    ids.clone(),
                    &target,
                    permit,
                    Route::DependencyClose,
                );
                if matches!(close.await, Ok(true)) {
                    return;
                }
                let over = |root: crate::cluster::state::Control| {
                    root.nodes
                        .iter()
                        .find(|node| node.node_id == target.node_id)
                        .is_none_or(|node| {
                            use crate::cluster::member::NodeState;
                            node.incarnation != target.incarnation
                                || matches!(node.state, NodeState::Lost | NodeState::Stopped)
                        })
                };
                if worker.root().await.is_ok_and(over) {
                    return;
                }
                drop(worker);
                nabedra_rt::time::sleep(pause).await;
                pause = (pause * 2).min(Duration::from_secs(5));
            }
        });
    }
    /// Returns when the others no longer hear from a machine.
    async fn falls_silent(&self, target: Uuid) {
        let Some(seat) = &self.worker.seat else {
            return std::future::pending().await;
        };
        let mut news = seat.directory.news();
        while seat.directory.answers(target) {
            if news.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }
    async fn settlement_evidence(
        &self,
        target: &crate::cluster::member::Node,
        permit: Uuid,
        drained: bool,
    ) -> settlement::Evidence {
        use crate::cluster::member::NodeState;
        if let Ok(root) = self.worker.root().await
            && let Some(node) = root
                .nodes
                .iter()
                .find(|node| node.node_id == target.node_id)
        {
            if (node.incarnation == target.incarnation && node.state == NodeState::Stopped)
                || ((drained || self.mutation)
                    && (node.incarnation != target.incarnation
                        || matches!(node.state, NodeState::Lost | NodeState::Stopped)))
            {
                return settlement::Evidence::Fenced;
            }
            if !drained
                && !self.mutation
                && root.scheduler.scheduler_term > self.fence.scheduler_term
                && settlement::retired_read_target(node, target)
                && self
                    .data
                    .storage()
                    .load_table_namespace()
                    .await
                    .is_ok_and(|catalog| {
                        settlement::superseding_read_fence(self.fence, &root, &catalog)
                    })
            {
                return settlement::Evidence::RetiredReadAttempt;
            }
        }
        match self.control(target, permit, Route::DependencyClose).await {
            Ok(true) => settlement::Evidence::Closed,
            Ok(false) | Err(_) => settlement::Evidence::Pending,
        }
    }
    async fn settle_dependency<G, C>(
        &self,
        target: &crate::cluster::member::Node,
        permit: Uuid,
        grant: G,
        child: C,
        drained: bool,
    ) -> C {
        let child = settlement::retain_until_settled(
            grant,
            child,
            || self.settlement_evidence(target, permit, drained),
            nabedra_rt::time::sleep,
        )
        .await;
        self.opened.lock().await.remove(&permit);
        child
    }
    async fn finish(&self) {
        let opened = self.opened.lock().await.clone();
        for (permit, target) in opened {
            self.settle_dependency(&target, permit, (), (), false).await;
        }
    }
    async fn job(
        &self,
        member: crate::cluster::member::Node,
        permit: Uuid,
        job: JobEnvelope,
        lease: &mut PayloadLease,
        may_exist: &mut bool,
        verified_settled: &mut bool,
    ) -> Result<job::ResultEnvelope> {
        // Dedicated child dependencies include self-targeted work. Closing the
        // operation's primary permit would wait for this coordinator itself.
        *may_exist = true;
        let open = self.control(&member, permit, Route::DependencyOpen);
        let opened = if let Origin::Here(_) = self.origin {
            // It is read here when the other machine takes nothing.
            nabedra_rt::time::timeout(OPEN_LIMIT, open)
                .await
                .unwrap_or_else(|_| Err(unavailable()))
        } else {
            self.opened.lock().await.insert(permit, member.clone());
            open.await
        };
        if !opened.inspect_err(|error| {
            job.count_failure("coordinator_dependency_open", error.code);
        })? {
            job.count_failure("coordinator_dependency_open", ErrorCode::StorageUnavailable);
            return Err(unavailable());
        }
        let root = self.worker.root().await?;
        let member = root
            .nodes
            .iter()
            .find(|n| {
                n.node_id == member.node_id
                    && n.incarnation == member.incarnation
                    && n.session == member.session
            })
            .ok_or_else(unavailable)?
            .clone();
        let endpoint = member.endpoint.clone().ok_or_else(unavailable)?;
        let signer = self.worker.signer.clone();
        let count = matches!(&job.task, Task::Scan { .. });
        let expected = job.clone();
        let ids = RequestIds {
            operation: Some(job.operation_id),
            admission: Some(self.binding.admission_id()),
            job: Some(job.job_id),
            attempt: Some(job.attempt_id),
            dependency: Some(permit),
            digest: Some(self.digest.clone()),
        };
        let (context, framed) = cpu(&self.worker.control_cpu, move |_| {
            let bytes = job::encode_job(&job).map_err(|_| invalid())?;
            let context = signer.context(&root, &member, Route::Jobs, ids, bytes)?;
            let mut framed = Vec::with_capacity(context.initial_bytes().len() + 10);
            framed.push(super::frame::FrameKind::Control as u8);
            framed.extend_from_slice(&(context.initial_bytes().len() as u32).to_be_bytes());
            framed.extend_from_slice(context.initial_bytes());
            framed.extend_from_slice(&[5, 0, 0, 0, 0]);
            Ok((context, framed))
        })
        .await?;
        // The answer begins when the part is done, however long that takes. The connection fails when
        // the other machine does, and `falls_silent` ends the wait for one that nobody hears.
        let deadline = nabedra_rt::time::now() + LONGEST_WORK;
        let request = self.worker.signer.request(
            &endpoint,
            &context,
            axum::body::Body::from(framed),
            true,
        )?;
        let response = self.worker.client.request(request, deadline).await?;
        if response.status() != 200 {
            return Err(job_status_error(response.status().as_u16()));
        }
        http::framing(response.headers(), 0, true)?;
        if http::one(response.headers(), "content-type")? != "application/octet-stream" {
            return Err(invalid());
        }
        let a = http::one(response.headers(), "x-nabedra-auth")?.to_owned();
        let sig = http::one(response.headers(), "x-nabedra-signature")?.to_owned();
        let mut reader = http::framed_reader(response.into_body());
        let first = nabedra_rt::time::timeout_at(deadline, reader.next_frame())
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| invalid())?
            .ok_or_else(invalid)?;
        if first.kind != super::frame::FrameKind::Control {
            return Err(invalid());
        }
        let root = self.worker.root().await?;
        let handoff = cpu(&self.worker.control_cpu, move |_| {
            let signed = auth::verify_reply(&a, &sig, 200, &context).map_err(|_| invalid())?;
            let content =
                auth::check_reply_content(&signed, first.payload).map_err(|_| invalid())?;
            let eligible =
                auth::check_reply_authority(&signed, &root, &context).map_err(|_| invalid())?;
            let observation = crate::cluster::controller::OwnershipObservation::new(&root)
                .map_err(|_| unavailable())?;
            context
                .into_reply_handoff(eligible, content, &observation)
                .map_err(|_| invalid())
        })
        .await?;
        let Reply::Accepted(result) = lease
            .receive_checked_reply(reader, handoff, Box::new(expected))
            .await
            .map_err(|err| match err {
                OwnerError::LimitExceeded => error(ErrorCode::LimitExceeded),
                _ => unavailable(),
            })?
        else {
            return Err(invalid());
        };
        *verified_settled = true;
        if let JobResult::Error { code, message } = result.result {
            if count {
                super::count_failure(
                    result.operation_id,
                    Some(result.job_id),
                    "worker_result",
                    code,
                );
            }
            lease
                .command(Command::ClearReceived)
                .await
                .map_err(|_| unavailable())?;
            return Err(http::operation_error(code, message));
        }
        self.current().await?;
        Ok(*result)
    }
}
/// Opens or closes a permit for a part on another machine.
async fn control(
    worker: &Worker,
    ids: RequestIds,
    target: &crate::cluster::member::Node,
    permit: Uuid,
    route: Route,
) -> Result<bool> {
    let root = worker.root().await?;
    let member = root
        .nodes
        .iter()
        .find(|n| {
            n.node_id == target.node_id
                && n.incarnation == target.incarnation
                && n.session == target.session
        })
        .ok_or_else(unavailable)?
        .clone();
    let signer = worker.signer.clone();
    let endpoint = member.endpoint.clone().ok_or_else(unavailable)?;
    let context = cpu(&worker.control_cpu, move |_| {
        signer.context(
            &root,
            &member,
            route,
            ids,
            serde_json::to_vec(&serde_json::json!({"version":1,"permit_id":permit}))
                .map_err(|_| invalid())?,
        )
    })
    .await?;
    let reply = http::small_exchange(
        &worker.client,
        &worker.signer,
        context,
        &endpoint,
        &worker.storage,
        &worker.control_cpu,
    )
    .await?;
    match route {
        Route::DependencyOpen => reply
            .dependency()
            .filter(|d| d.permit_id() == permit)
            .map(|_| true)
            .ok_or_else(unavailable),
        Route::DependencyClose => reply
            .close()
            .filter(|d| d.permit_id() == permit)
            .map(|d| d.closed())
            .ok_or_else(unavailable),
        _ => Err(invalid()),
    }
}
/// A worker answers 429 only for a job it did not execute (its memory was
/// short): a definite, retryable overload. Any other failure stays unknown.
fn job_status_error(status: u16) -> ProtocolError {
    if status == 429 {
        http::failure(ErrorCode::Overloaded)
    } else {
        unavailable()
    }
}

impl Peers<'_> {
    async fn dispatch_job(
        &self,
        job: JobEnvelope,
        homes: &[Uuid],
        source: &super::payload_owner::ForkSource,
    ) -> Result<(job::ResultEnvelope, PayloadLease)> {
        let deadline = nabedra_rt::time::now() + LONGEST_WORK;
        self.current().await.inspect_err(|error| {
            job.count_failure("coordinator_authority", error.code);
        })?;
        let root = self.worker.root().await?;
        let view = self
            .worker
            .remote_scheduler
            .view(&root, self.worker.seat.as_ref())
            .inspect_err(|error| {
                job.count_failure("coordinator_placement_view", error.code);
            })?;
        let estimate = resources::task_bytes(&job)?;
        let memory = if matches!(job.task, Task::Scan { .. }) {
            // A worker with less memory does the same work with its disk.
            let max_budget = view
                .nodes
                .values()
                .map(|node| {
                    node.resources
                        .unwrap_or_else(|| root.template.worker_resources())
                        .task_memory_limit_bytes
                })
                .max()
                .ok_or_else(unavailable)?;
            estimate.min(max_budget)
        } else {
            estimate
        };
        let of_file = match job.file_name() {
            Some(name) if homes.is_empty() => view.homes(name),
            _ => Vec::new(),
        };
        let homes = if homes.is_empty() { &of_file } else { homes };
        let grant = view
            .reserve(self.sequence, self.cap, memory, homes)
            .await
            .inspect_err(|error| job.count_failure("coordinator_placement_reserve", error.code))?;
        let member = view
            .nodes
            .get(&grant.node_id())
            .ok_or_else(|| {
                job.count_failure(
                    "coordinator_placement_member",
                    ErrorCode::StorageUnavailable,
                );
                unavailable()
            })?
            .clone();
        let mut child = self
            .worker
            .owners
            .fork_stream(source, deadline)
            .await
            .map_err(|_| unavailable())?;
        let permit = nabedra_rt::ids::uuid_v4();
        let mut may_exist = false;
        let mut verified_settled = false;
        let request_id = job.operation_id;
        let job_id = job.job_id;
        let count = matches!(&job.task, Task::Scan { .. });
        let part = async {
            child.ready().await.map_err(|_| unavailable())?;
            self.job(
                member.clone(),
                permit,
                job,
                &mut child,
                &mut may_exist,
                &mut verified_settled,
            )
            .await
        };
        let here = matches!(self.origin, Origin::Here(_));
        let result = tokio::select! {
            result = part => result,
            () = self.falls_silent(member.node_id) => Err(unavailable()),
        };
        if count && let Err(error) = &result {
            super::count_failure(request_id, Some(job_id), "coordinator_dispatch", error.code);
        }
        let child = if here {
            if may_exist {
                self.close_later(member, permit, (!verified_settled).then_some(grant));
            }
            child
        } else if may_exist {
            if verified_settled {
                // A checked result through EOF proves the remote task settled.
                // Dependency cleanup still remains owned through its close reply.
                drop(grant);
                self.settle_dependency(&member, permit, (), child, true)
                    .await
            } else {
                // The queue actor remains the single owner while uncertain
                // children settle; stop dependent dispatch without inventing a
                // terminal result or changing this attempt's captured identity.
                if let (Origin::Queue(key), Some(binding)) = (&self.origin, self.queue_binding) {
                    let _ = self.worker.mark_reconciling(key.clone(), binding).await;
                }
                self.settle_dependency(&member, permit, grant, child, false)
                    .await
            }
        } else {
            drop(grant);
            child
        };
        match result {
            Ok(result) => Ok((result, child)),
            Err(error) => {
                let _ = child.dispose().await;
                Err(error)
            }
        }
    }
}

type DataStorage = Storage<RuntimeStore>;
const SCAN_WINDOW: usize = 16;
const CAS_ATTEMPTS: u32 = 8;
const FULL_RANGE: KeyRange = KeyRange {
    lower: None,
    upper: None,
};

fn not_found() -> ProtocolError {
    http::operation_error(ErrorCode::NotFound, "table not found")
}

fn identity_conflict() -> ProtocolError {
    http::operation_error(ErrorCode::Conflict, "request identity has a different body")
}

/// The answer of a change whose machine stopped before anything of it was there. Doing it again can't do it
/// twice, so the ORMs do that by themselves.
pub(crate) fn interrupted() -> ProtocolError {
    http::operation_error(
        ErrorCode::Interrupted,
        "the machine that did this stopped before it was done. Nothing was changed, so do it again",
    )
}

fn unknown() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::OutcomeUnknown,
        "mutation outcome is unknown",
        Outcome::Unknown,
    )
}

fn storage_error(err: StorageError) -> ProtocolError {
    match err {
        StorageError::LimitExceeded => error(ErrorCode::LimitExceeded),
        StorageError::PinEnded => crate::storage::pin_ended(),
        StorageError::ClockWrong => crate::storage::clock_wrong(),
        _ => unavailable(),
    }
}

fn table_error(err: StorageError) -> ProtocolError {
    if err == StorageError::NotFound {
        not_found()
    } else {
        storage_error(err)
    }
}

impl Peers<'_> {
    async fn pins(
        &self,
        record: &crate::request_queue::RequestRecord,
        storage: &DataStorage,
    ) -> Result<Vec<ReaderPin>> {
        match &self.origin {
            Origin::Here(here) => Ok(here.pins.clone()),
            Origin::Queue(_) => super::queue_runtime::request_reader_pins(record, storage).await,
        }
    }
    async fn namespace(&self, storage: &DataStorage) -> Result<LoadedTableNamespace> {
        let ns = storage
            .load_table_namespace()
            .await
            .map_err(storage_error)?;
        let cluster = &self.worker.ready.prepared.input.value;
        if ns.is_frozen()
            || ns.fence() != self.fence
            || (!cluster.template.mode.is_fixed() && ns.owner_cluster() != Some(cluster.cluster_id))
        {
            return Err(unavailable());
        }
        Ok(ns)
    }
}

pub(super) async fn execute(
    worker: &Arc<Worker>,
    origin: Origin,
    data: super::runtime::DataGrant,
    binding: Binding,
    authority: StartSubject,
    record: &crate::request_queue::RequestRecord,
    request: Request,
    bytes: Box<[u8]>,
    lease: &mut PayloadLease,
) -> Result<EncodedResponse> {
    let (queue_binding, sequence) = match &origin {
        Origin::Queue(key) => (
            Some(worker.queue.current_binding(key.clone())?),
            worker
                .queue
                .request_sequence(key.clone())
                .ok_or_else(unavailable)?,
        ),
        Origin::Here(here) => (None, here.record.sequence),
    };
    let mutation = request.operation.is_mutation();
    let peers = Peers {
        worker,
        origin,
        data,
        binding,
        authority,
        digest: http::digest(&bytes),
        opened: tokio::sync::Mutex::new(BTreeMap::new()),
        fence: crate::storage::CatalogFence {
            run_id: record.run_id,
            scheduler_term: record.scheduler_term,
        },
        queue_binding,
        context: record.context.clone(),
        sequence,
        cap: worker
            .ready
            .prepared
            .input
            .value
            .template
            .execution
            .max_workers_per_request as usize,
        mutation,
    };
    let count = matches!(&request.operation, Operation::Count(_));
    let mut result = execute_inner(&peers, record, request, &bytes, lease).await;
    if matches!(&result, Err(error) if error.code == ErrorCode::StorageUnavailable) {
        let held: Vec<_> = match (&peers.origin, super::queue_runtime::queue_capture(record)) {
            (Origin::Here(here), _) => here.pins.iter().filter_map(ReaderPin::held).collect(),
            (_, Ok(Some(super::queue_runtime::QueueCapture::Reader { tables }))) => tables
                .iter()
                .map(super::queue_runtime::ReadCapture::held)
                .collect(),
            _ => Vec::new(),
        };
        if peers.data.storage().any_ended(held).await {
            result = Err(crate::storage::pin_ended());
        }
    }
    if count && let Err(error) = &result {
        super::count_failure(record.request_id, None, "coordinator_execute", error.code);
    }
    peers.finish().await;
    result.map_err(|err| {
        if mutation
            && matches!(
                err.code,
                ErrorCode::StorageUnavailable | ErrorCode::InternalError
            )
        {
            unknown()
        } else {
            err
        }
    })
}

async fn execute_inner(
    peers: &Peers<'_>,
    record: &crate::request_queue::RequestRecord,
    request: Request,
    bytes: &[u8],
    lease: &mut PayloadLease,
) -> Result<EncodedResponse> {
    peers.current().await?;
    let storage = peers.data.storage();
    if request.operation.is_mutation() {
        let captured = super::queue_runtime::request_mutation_schema(record)?;
        return mutate(peers, &storage, request, bytes, lease, captured.as_ref()).await;
    }
    let ns = peers.namespace(&storage).await?;
    let id = request.request_id;
    let value = match request.operation {
        Operation::Describe(p) => {
            let table_id = engine::resolve_live_name(&storage, &ns, &p.name)
                .await?
                .ok_or_else(not_found)?;
            let head = live_head(&storage, table_id, peers.fence).await?;
            ExecuteResult::Descriptor(head.snapshot().descriptor.clone())
        }
        Operation::DescribeId(p) => ExecuteResult::Descriptor(
            engine::describe_exact(&storage, &ns, p.table_id, Some(peers.fence)).await?,
        ),
        Operation::List(_) => ExecuteResult::Descriptors(
            engine::list_descriptors(&storage, &ns, Some(peers.fence)).await?,
        ),
        Operation::ListPage(p) => {
            ExecuteResult::TableListPage(engine::membership_page(&storage, &ns, p).await?)
        }
        Operation::DescribeFiles(p) => ExecuteResult::files(p).await?,
        Operation::Export(p) => {
            let pins = peers.pins(record, &storage).await?;
            let source = peers.worker.owners.fork_source(lease);
            let scans = Scans {
                peers,
                pins: &pins,
                source: source.map_err(owner_error)?,
            };
            let (pin, target) = (
                pins.first().ok_or_else(unavailable)?,
                partition_size(peers)?,
            );
            let pool = &peers.worker.cpu;
            let store = peers.data.storage();
            let exported = engine::export(store, pool, &p, pin, target, Some(&scans));
            ExecuteResult::Exported(Box::pin(exported).await?)
        }
        op @ (Operation::Collect(_) | Operation::Count(_) | Operation::Explain(_)) => {
            let pins = peers.pins(record, &storage).await?;
            let scans = Scans {
                peers,
                pins: &pins,
                source: peers
                    .worker
                    .owners
                    .fork_source(lease)
                    .map_err(owner_error)?,
            };
            return super::stream::answer_on_worker(
                peers.worker,
                peers.fence.scheduler_term,
                record.context.clone(),
                id,
                op,
                &pins,
                &scans,
            )
            .await;
        }
        Operation::Get(payload) => {
            let pin = peers
                .pins(record, &storage)
                .await?
                .pop()
                .ok_or_else(unavailable)?;
            // The queue owns this replicated pin across attempts and extends it.
            let pinned = Arc::new(storage.following(std::slice::from_ref(&pin)));
            return get(peers, &pinned, &pin, id, payload, lease).await;
        }
        _ => return Err(invalid()),
    };
    Ok(response::encode_success(id, &value, false))
}

async fn live_head(
    storage: &DataStorage,
    table: Uuid,
    fence: crate::storage::CatalogFence,
) -> Result<LoadedTableHead> {
    let head = storage.load_table_head(table).await.map_err(table_error)?;
    if head.state() != TableHeadState::Live {
        return Err(not_found());
    }
    if head.fence() != fence {
        return Err(unavailable());
    }
    Ok(head)
}

async fn request_binding(
    storage: &DataStorage,
    request: &Request,
    bytes: &[u8],
) -> Result<TableRequestBinding> {
    let id = request.request_id;
    match storage.load_table_request(id).await {
        Ok(binding) if binding.matches_body(bytes) => Ok(binding),
        Ok(_) => Err(identity_conflict()),
        // Only first admission may bind a request. A recovered record with
        // no durable binding cannot acquire a new fence or schema here.
        Err(StorageError::NotFound) => Err(unknown()),
        Err(err) => Err(storage_error(err)),
    }
}

fn decision(
    commit: Uuid,
    base: Option<&LoadedTableHead>,
    id: Uuid,
    bytes: &[u8],
    encoded: EncodedResponse,
) -> Result<Decision> {
    let base_revision = base.map_or(0, LoadedTableHead::revision);
    Ok(Decision {
        version: Decision::TABLE_FORMAT,
        id: commit,
        parent: base.and_then(LoadedTableHead::decision_head),
        base_revision,
        revision: base_revision.saturating_add(1),
        request_id: id,
        request_body: std::str::from_utf8(bytes)
            .map_err(|_| invalid())?
            .to_owned(),
        response_status: encoded.status,
        response_body: String::from_utf8(encoded.body).map_err(|_| invalid())?,
    })
}

async fn replay(
    storage: &DataStorage,
    binding: &TableRequestBinding,
    budget: HistoryBudget,
) -> Result<Option<Decision>> {
    storage
        .replay_table_request(binding, budget)
        .await
        .map_err(|_| unknown())
}

async fn create(
    peers: &Peers<'_>,
    storage: &DataStorage,
    request: &Request,
    bytes: &[u8],
    binding: &TableRequestBinding,
    budget: HistoryBudget,
    payload: &protocol::CreatePayload,
) -> Result<EncodedResponse> {
    let id = binding.table_id();
    for attempt in 1..=CAS_ATTEMPTS {
        if attempt > 1 {
            if let Some(found) = replay(storage, binding, budget).await? {
                return Ok(terminal(found));
            }
            peers.namespace(storage).await?;
        }
        peers.current().await?;
        let descriptor = engine::create_descriptor(id, payload)?;
        let encoded = response::encode_success(
            request.request_id,
            &ExecuteResult::Descriptor(descriptor.clone()),
            false,
        );
        if encoded.status != 200 {
            return Ok(encoded);
        }
        let index = storage
            .build_range_index(id, descriptor.key_type(), &[])
            .await
            .map_err(storage_error)?;
        let snapshot = TableSnapshot {
            loaded: Vec::new(),
            last_column_id: descriptor.schema.len() as u64,
            descriptor,
            index,
        };
        let candidate = decision(
            nabedra_rt::ids::uuid_v4(),
            None,
            request.request_id,
            bytes,
            encoded,
        )?;
        peers.current().await?;
        match storage
            .publish_table_create(peers.fence, binding, &payload.name, snapshot, candidate)
            .await
        {
            Ok(Some(found)) => return Ok(terminal(found)),
            Ok(None) | Err(StorageError::Conflict | StorageError::Ambiguous) => {}
            Err(StorageError::LimitExceeded) => return Err(unknown()),
            Err(err) => return Err(storage_error(err)),
        }
        if let Some(found) = replay(storage, binding, budget).await? {
            return Ok(terminal(found));
        }
        nabedra_rt::time::sleep(crate::storage::cas_retry_delay(attempt)).await;
    }
    replay(storage, binding, budget)
        .await?
        .map(terminal)
        .ok_or_else(unknown)
}

async fn mutate(
    peers: &Peers<'_>,
    storage: &DataStorage,
    request: Request,
    bytes: &[u8],
    lease: &mut PayloadLease,
    bound: Option<&TableDescriptor>,
) -> Result<EncodedResponse> {
    let deadline = nabedra_rt::time::now() + Duration::from_secs(60);
    let budget = HistoryBudget::new(4096, 64 * 1024 * 1024, deadline).map_err(storage_error)?;
    let binding = request_binding(storage, &request, bytes).await?;
    if let Some(refusal) = binding.refusal() {
        return Ok(EncodedResponse {
            status: refusal.status,
            body: refusal.body.clone().into_bytes(),
        });
    }
    if let Some(found) = replay(storage, &binding, budget).await? {
        return Ok(terminal(found));
    }
    peers.namespace(storage).await?;
    let binding = match crate::cluster::olap::readmit(storage, binding, peers.fence)
        .await
        .map_err(|error| match error.code {
            ErrorCode::StorageUnavailable => unknown(),
            _ => error,
        })? {
        Ok(binding) => binding,
        Err(ended) => {
            return Ok(EncodedResponse {
                status: ended.response_status,
                body: ended.response_body.into_bytes(),
            });
        }
    };
    if bound.is_some_and(|schema| binding.admitted_schema() != Some(schema)) {
        return Err(unknown());
    }
    if let Operation::Create(payload) = &request.operation {
        return create(peers, storage, &request, bytes, &binding, budget, payload).await;
    }
    let work = match &request.operation {
        Operation::Save(payload) => Some(engine::Work::Save(payload)),
        Operation::Load(payload) => Some(engine::Work::Load(payload)),
        _ => None,
    };
    if let Some(work) = work {
        return save(peers, storage, &request, bytes, lease, &binding, work).await;
    }
    let id = binding.table_id();
    let operation = &request.operation;
    for attempt in 1..=CAS_ATTEMPTS {
        let base = storage.load_table_head(id).await.map_err(table_error)?;
        if attempt > 1 || base.state() != TableHeadState::Live || base.fence() != peers.fence {
            if let Some(found) = replay(storage, &binding, budget).await? {
                return Ok(terminal(found));
            }
        }
        if base.state() != TableHeadState::Live {
            return Err(not_found());
        }
        if base.fence() != peers.fence {
            return Err(unknown());
        }
        peers.current().await?;
        let commit = nabedra_rt::ids::uuid_v4();
        let outcome = publish_attempt(
            peers, storage, &request, bytes, lease, &binding, base, commit, budget,
        )
        .await?;
        match outcome {
            PublicationOutcome::IdentityConflict => return Err(identity_conflict()),
            PublicationOutcome::Unknown => {
                let deadline = nabedra_rt::time::now() + Duration::from_secs(5);
                let budget =
                    HistoryBudget::new(4096, 64 * 1024 * 1024, deadline).map_err(|_| unknown())?;
                return replay(storage, &binding, budget)
                    .await?
                    .map(terminal)
                    .ok_or_else(unknown);
            }
            PublicationOutcome::NeedsRecompute => {
                nabedra_rt::time::sleep(crate::storage::cas_retry_delay(attempt)).await;
            }
            PublicationOutcome::Terminal(result) => {
                if result.response_status == 200
                    && matches!(operation, Operation::Drop(_))
                    && storage.finish_table_drop(peers.fence, id).await.is_err()
                {
                    return replay(storage, &binding, budget)
                        .await?
                        .map(terminal)
                        .ok_or_else(unknown);
                }
                return Ok(terminal(result));
            }
        }
    }
    Err(unknown())
}

async fn save(
    peers: &Peers<'_>,
    storage: &DataStorage,
    request: &Request,
    bytes: &[u8],
    lease: &mut PayloadLease,
    binding: &TableRequestBinding,
    work: engine::Work<'_>,
) -> Result<EncodedResponse> {
    use super::queue_runtime::{pin_at_one_moment, plan_tables, release_pin};
    let tables = match work {
        engine::Work::Save(payload) => plan_tables(payload.plan.plan()),
        engine::Work::Load(_) => Vec::new(),
    };
    let pins = pin_at_one_moment(storage, &tables, |table| {
        storage.pin_table_reader(table, peers.fence, nabedra_rt::ids::uuid_v4())
    })
    .await?;
    let answer = async {
        let scans = Scans {
            peers,
            pins: &pins,
            source: peers
                .worker
                .owners
                .fork_source(lease)
                .map_err(owner_error)?,
        };
        let guard = || -> std::pin::Pin<Box<dyn Future<Output = _> + Send + '_>> {
            Box::pin(peers.current())
        };
        let save = engine::Save {
            store: peers.data.storage(),
            pool: &peers.worker.cpu,
            target: partition_size(peers)?,
            fence: peers.fence,
            others: Some(&scans),
            guard: &guard,
        };
        let save = Box::pin(save.save(request, bytes, work, binding, &pins));
        storage.while_extending(&pins, save).await
    }
    .await;
    for pin in &pins {
        release_pin(storage, pin.snapshot().descriptor.id, pin.pin_id()).await;
    }
    answer
}

fn partition_size(peers: &Peers<'_>) -> Result<crate::partition_size::PartitionSize> {
    let template = &peers.worker.ready.prepared.input.value.template;
    template.partition_size.parse().map_err(|_| invalid())
}

#[allow(clippy::too_many_arguments)]
async fn publish_attempt(
    peers: &Peers<'_>,
    storage: &DataStorage,
    request: &Request,
    bytes: &[u8],
    lease: &mut PayloadLease,
    binding: &TableRequestBinding,
    base: LoadedTableHead,
    commit: Uuid,
    budget: HistoryBudget,
) -> Result<PublicationOutcome> {
    let op = &request.operation;
    let calculated: Result<(TableSnapshot, ExecuteResult)> = async {
        let snapshot = base.snapshot();
        binding
            .check_columns(op, &snapshot.descriptor)
            .map_err(|err| match err {
                StorageError::Conflict => http::operation_error(
                    ErrorCode::Conflict,
                    "operation schema changed after admission",
                ),
                _ => storage_error(err),
            })?;
        match op {
            Operation::Drop(_) => Ok((snapshot.clone(), ExecuteResult::Null)),
            Operation::AddColumn(_) | Operation::DropColumn(_) => {
                let next = engine::evolve_snapshot(snapshot, op)?;
                let result = ExecuteResult::Descriptor(next.descriptor.clone());
                Ok((next, result))
            }
            _ => {
                let (index, result) =
                    write_shards(peers, storage, snapshot, op.clone(), commit, lease).await?;
                let mut next = snapshot.clone();
                next.index = index;
                Ok((next, ExecuteResult::Mutation(result)))
            }
        }
    }
    .await;
    let base = if !matches!(
        op,
        Operation::Drop(_) | Operation::AddColumn(_) | Operation::DropColumn(_)
    ) {
        // A writer may have captured a shard immediately before DROP or a
        // competing publication. Replan before classifying a failed child
        // or publishing an index built from an obsolete snapshot.
        let fresh = storage
            .load_table_head(binding.table_id())
            .await
            .map_err(storage_error)?;
        if fresh.state() != TableHeadState::Live
            || fresh.fence() != peers.fence
            || fresh.snapshot() != base.snapshot()
        {
            return Ok(PublicationOutcome::NeedsRecompute);
        }
        fresh
    } else {
        base
    };
    let id = request.request_id;
    let (mut snapshot, encoded) = match calculated {
        Ok((snapshot, value)) => (snapshot, response::encode_success(id, &value, false)),
        Err(err)
            if matches!(
                err.code,
                ErrorCode::ValidationError
                    | ErrorCode::NotFound
                    | ErrorCode::Conflict
                    | ErrorCode::LimitExceeded
            ) =>
        {
            (
                base.snapshot().clone(),
                response::encode_error(Some(id), err),
            )
        }
        Err(err) => return Err(err),
    };
    let drop = matches!(op, Operation::Drop(_)) && encoded.status == 200;
    if encoded.status != 200 {
        snapshot = base.snapshot().clone();
    }
    let candidate = decision(commit, Some(&base), id, bytes, encoded)?;
    let publication = if drop {
        PreparedTablePublication::prepare_drop(base, peers.fence, binding.clone(), candidate)
    } else {
        PreparedTablePublication::prepare(base, peers.fence, binding.clone(), snapshot, candidate)
    }
    .map_err(storage_error)?;
    peers.current().await?;
    publication
        .publish(storage, budget)
        .await
        .map_err(storage_error)
}

fn envelope(
    peers: &Peers<'_>,
    snapshot: &TableSnapshot,
    pin_id: Option<Uuid>,
    task: Task,
    object_sha256: Option<crate::storage::ObjectHash>,
) -> JobEnvelope {
    let lower = match &task {
        Task::Prepare { range, .. }
        | Task::Get {
            file: FileInput::Partition { range, .. },
            ..
        } => range.lower.as_ref(),
        Task::Scan { files, .. } => match files.first().map(|one| &one.file) {
            Some(FileInput::Partition { range, .. }) => range.lower.as_ref(),
            _ => None,
        },
        _ => None,
    };
    JobEnvelope {
        queue_binding: peers.queue_binding,
        context: peers.context.clone(),
        version: job::CAPTURED_JOB_VERSION,
        cluster_id: peers.worker.ready.prepared.input.value.cluster_id,
        operation_id: peers.binding.operation_id(),
        job_id: job::logical_job_id(
            snapshot.descriptor.id,
            snapshot.index.root,
            lower,
            object_sha256,
            &task,
        ),
        attempt_id: nabedra_rt::ids::uuid_v4(),
        request_digest: peers.digest.clone(),
        snapshot: job::Snapshot {
            catalog_revision: peers.fence.scheduler_term,
            catalog_commit_id: peers.fence.run_id,
            catalog_etag: snapshot.index.root.to_string(),
            table_capture: Some(job::TableCapture {
                root: snapshot.index.root,
                pin_id,
                object_sha256,
            }),
        },
        // The job identity and captured lower fence identify the shard.
        ordinal: 0,
        table: snapshot.descriptor.clone(),
        task,
    }
}

fn owner_error(err: OwnerError) -> ProtocolError {
    match err {
        OwnerError::LimitExceeded => error(ErrorCode::LimitExceeded),
        _ => unavailable(),
    }
}

/// Reads the file that has the key on one worker.
async fn get(
    peers: &Peers<'_>,
    storage: &Arc<DataStorage>,
    pin: &ReaderPin,
    id: Uuid,
    payload: protocol::KeyPayload,
    lease: &mut PayloadLease,
) -> Result<EncodedResponse> {
    let captured = pin.snapshot();
    let table = &captured.descriptor;
    let operation = Operation::Get(payload);
    operation.validate_for_table(table)?;
    let Operation::Get(payload) = operation else {
        unreachable!("made above");
    };
    let index =
        engine::open_accounted_index(storage, &peers.worker.cpu, table.id, &captured.index, false)
            .await?;
    let located = index.route(&payload.key).await.map_err(storage_error)?;
    let Some(located) = located else {
        return Ok(response::encode_success(
            id,
            &ExecuteResult::Row(None),
            false,
        ));
    };
    let (shard, _endpoint_memory) = located.into_parts();
    if snapshot::is_large(table, &shard.file) {
        let pool = &peers.worker.cpu;
        let row = engine::plan::one_row(storage, pool, table, &shard, payload.key).await?;
        return Ok(response::encode_success(
            id,
            &ExecuteResult::Row(row),
            false,
        ));
    }
    let task = Task::Get {
        file: shard.file.into(),
        key: payload.key,
    };
    let job = envelope(
        peers,
        captured,
        Some(pin.pin_id()),
        task,
        Some(shard.object_sha256),
    );
    let source = peers
        .worker
        .owners
        .fork_source(lease)
        .map_err(owner_error)?;
    let (_, mut child) = peers.dispatch_job(job, &[], &source).await?;
    let taken = child.command(Command::TakeChargedRows).await;
    child.dispose().await.map_err(owner_error)?;
    let Reply::ChargedRows(mut rows, charge) = taken.map_err(owner_error)? else {
        return Err(invalid());
    };
    let response = response::encode_success(id, &ExecuteResult::Row(rows.pop()), false);
    drop(charge);
    Ok(response)
}

/// The workers of the cluster, for the first steps of a query.
struct Scans<'a> {
    peers: &'a Peers<'a>,
    pins: &'a [ReaderPin],
    source: super::payload_owner::ForkSource,
}

impl Others for Scans<'_> {
    fn gather<'a>(
        &'a self,
        leaves: Vec<Leaf>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Away>> + Send + 'a>> {
        Box::pin(self.gather(leaves))
    }
}

impl Scans<'_> {
    async fn gather(&self, leaves: Vec<Leaf>) -> Result<Away> {
        let peers = self.peers;
        let mut away = Away::default();
        let root = peers.worker.root().await?;
        let seat = peers.worker.seat.as_ref();
        let nodes = peers.worker.remote_scheduler.view(&root, seat)?.nodes;
        if nodes.len() < 2 {
            return Ok(away);
        }
        let window = nodes.len().min(peers.cap);
        let workers: Vec<_> = nodes.values().map(|node| node.node_id).collect();
        // What is left goes on here with the rest of the memory.
        let most = peers.worker.cpu.resources().working_bytes() / 4;
        let has_room = || peers.worker.cpu.scheduler().has_room_for_task(0);
        let mut held = 0;
        for leaf in &leaves {
            let pin = self
                .pins
                .iter()
                .find(|pin| pin.snapshot().descriptor.id == leaf.table)
                .ok_or_else(unavailable)?;
            let mut pieces = leaf.pieces(&workers, job::MAX_SCAN_FILES).into_iter();
            let mut running = FuturesUnordered::new();
            let mut full = false;
            let mut failure = None;
            loop {
                full |= !has_room();
                while !full && failure.is_none() && running.len() < window {
                    let Some(piece) = pieces.next() else {
                        break;
                    };
                    let files = piece.files.iter().map(|(_, shard)| job::ScanFile {
                        file: shard.file.clone().into(),
                        sha256: shard.object_sha256,
                    });
                    let task = Task::Scan {
                        files: files.collect(),
                        work: leaf.work.to_string(),
                    };
                    let hash = Some(piece.files[0].1.object_sha256);
                    let job = envelope(peers, pin.snapshot(), Some(pin.pin_id()), task, hash);
                    let numbers: Vec<_> = piece.files.iter().map(|(number, _)| *number).collect();
                    let homes = piece.homes;
                    running.push(async move { (numbers, self.scan(job, homes).await) });
                }
                let Some((files, scanned)) = running.next().await else {
                    break;
                };
                match scanned {
                    // What goes on here needs a task, and it couldn't start beside these rows. They are
                    // read again then, as part of it.
                    Ok(_) if !has_room() => full = true,
                    Ok(arrived) => {
                        held += arrived.memory.bytes();
                        full |= held > most;
                        away.put(leaf, &files, arrived);
                    }
                    // The attempt can't go on, or nobody knows whether it does.
                    Err(error)
                        if error.code == ErrorCode::StorageUnavailable
                            && matches!(peers.origin, Origin::Queue(_)) =>
                    {
                        failure.get_or_insert(error);
                    }
                    // They are read here, where there is more room and the error names the column. A
                    // read of this machine goes on without the others when it has to.
                    Err(_) => full = true,
                }
            }
            if let Some(error) = failure {
                return Err(error);
            }
            if full {
                break;
            }
        }
        Ok(away)
    }

    async fn scan(&self, mut job: JobEnvelope, homes: Vec<Uuid>) -> Result<Arrived> {
        let (peers, source) = (self.peers, &self.source);
        let asked = peers.dispatch_job(job.clone(), &homes, source).await;
        let (envelope, mut child) = match asked {
            // The home has work of others that this machine doesn't know of.
            Err(error) if error.code == ErrorCode::Overloaded && homes.len() > 1 => {
                job.job_id = nabedra_rt::ids::uuid_v4();
                job.attempt_id = nabedra_rt::ids::uuid_v4();
                peers.dispatch_job(job, &homes[1..], source).await?
            }
            asked => asked?,
        };
        let taken = child.command(Command::TakeScan).await;
        child.dispose().await.map_err(owner_error)?;
        let (JobResult::Scanned { rows, did, .. }, Reply::Scan(batches, memory)) =
            (envelope.result, taken.map_err(owner_error)?)
        else {
            return Err(invalid());
        };
        Ok(Arrived {
            batches,
            rows,
            memory,
            did,
        })
    }
}

async fn write_shards(
    peers: &Peers<'_>,
    storage: &DataStorage,
    snapshot: &TableSnapshot,
    operation: Operation,
    commit: Uuid,
    lease: &mut PayloadLease,
) -> Result<(RangeIndexHead, engine::MutationResult)> {
    let table = &snapshot.descriptor;
    operation.validate_for_table(table)?;
    if !table.is_keyed() {
        let pool = &peers.worker.cpu;
        let target = partition_size(peers)?;
        return engine::insert_after(
            &peers.data.storage(),
            pool,
            snapshot,
            &operation,
            commit,
            target,
        )
        .await;
    }
    let index =
        engine::open_accounted_index(storage, &peers.worker.cpu, table.id, &snapshot.index, false)
            .await?;
    let target = partition_size(peers)?;
    let (tasks, batch_len) = plan_write(&index, table, operation, target.bytes() as u64).await?;
    drop(index);
    if tasks.is_empty() {
        return Ok((snapshot.index.clone(), engine::MutationResult::Count(0)));
    }
    let source = peers
        .worker
        .owners
        .fork_source(lease)
        .map_err(owner_error)?;
    let mut pending = tasks.into_iter().enumerate();
    let mut running = FuturesUnordered::new();
    let frontier = peers.frontier().await?;
    let mut replacements = BTreeMap::new();
    let mut upload_ordinal = 0u32;
    let mut result = engine::MutationResult::Null;
    let mut failure = None;
    loop {
        while failure.is_none() && running.len() < frontier {
            let Some((sequence, planned)) = pending.next() else {
                break;
            };
            let job = envelope(peers, snapshot, None, planned.task, planned.hash);
            let source = &source;
            running.push(async move {
                let _endpoint_memory = planned.endpoint_memory;
                (
                    sequence,
                    planned.position,
                    peers.dispatch_job(job, &[], source).await,
                )
            });
        }
        let Some((sequence, position, received)) = running.next().await else {
            break;
        };
        let (received, mut child) = match received {
            Ok(value) => value,
            Err(err) => {
                failure.get_or_insert(err);
                continue;
            }
        };
        let processed = async {
            if failure.is_some() {
                return Ok(());
            }
            let JobResult::Prepared { effect, .. } = received.result else {
                return Err(invalid());
            };
            let Reply::Parts(parts) = child
                .command(Command::StagePrepared {
                    table: table.id,
                    commit,
                    ordinal: upload_ordinal,
                })
                .await
                .map_err(owner_error)?
            else {
                return Err(invalid());
            };
            if let Some(parts) = parts {
                upload_ordinal = upload_ordinal
                    .checked_add(
                        u32::try_from(parts.len()).map_err(|_| error(ErrorCode::LimitExceeded))?,
                    )
                    .ok_or_else(|| error(ErrorCode::LimitExceeded))?;
                child
                    .command(Command::UploadStaged(peers.data.storage()))
                    .await
                    .map_err(owner_error)?;
                replacements.insert(sequence, (position, parts));
            }
            result = match effect {
                job::Effect::Null {} => engine::MutationResult::Null,
                job::Effect::Found { value } => engine::MutationResult::Found(value),
                job::Effect::Count { value } => engine::MutationResult::Count(
                    usize::try_from(value).map_err(|_| error(ErrorCode::LimitExceeded))?,
                ),
            };
            Ok(())
        }
        .await;
        let disposed = child.dispose().await.map_err(owner_error);
        if let Err(err) = processed.and(disposed) {
            failure.get_or_insert(err);
        }
    }
    if let Some(err) = failure {
        return Err(err);
    }
    if let Some(n) = batch_len {
        result = engine::MutationResult::Count(n);
    }
    let index = splice_changes(storage, &peers.worker.cpu, snapshot, replacements).await?;
    Ok((index, result))
}

struct PlannedShard {
    position: RangeIndexPosition,
    task: Task,
    hash: Option<crate::storage::ObjectHash>,
    endpoint_memory: [Option<crate::scheduling::MemoryCharge>; 2],
}

async fn plan_write(
    index: &RangeIndex<'_, RuntimeStore>,
    table: &TableDescriptor,
    operation: Operation,
    target_bytes: u64,
) -> Result<(Vec<PlannedShard>, Option<usize>)> {
    let task = |located: Option<LocatedShard>, mutation| {
        let (position, file, range, hash, endpoint_memory) = match located {
            Some(located) => {
                let position = located.lower_position.clone();
                let (shard, source_memory) = located.into_parts();
                let range = &shard.file.range;
                let copy_memory = index
                    .retain_range_copy(range.lower.as_ref(), range.upper.as_ref())
                    .map_err(storage_error)?;
                let range = range.clone();
                (
                    position,
                    Some(shard.file.into()),
                    range,
                    Some(shard.object_sha256),
                    [source_memory, copy_memory],
                )
            }
            None => (
                RangeIndexPosition::first(),
                None,
                FULL_RANGE,
                None,
                [None, None],
            ),
        };
        Ok::<_, ProtocolError>(PlannedShard {
            position,
            task: Task::Prepare {
                file,
                range,
                mutation,
                target_bytes,
            },
            hash,
            endpoint_memory,
        })
    };

    let mut tasks = Vec::new();
    let batch_len = match operation {
        Operation::InsertMany(p) => {
            let rows = crate::columns::read_rows_by_column(table, &p)?;
            let count = rows.batch.num_rows();
            let mut start = 0;
            let mut located: Option<LocatedShard> = None;
            let mut tasks_of = Vec::new();
            for row in 0..count {
                let key = snapshot::batch_key(table, &rows.batch, row);
                let routed = located.as_ref().is_some_and(|shard| {
                    shard.shard.file.range.contains(&key, index.head().key_type) == Ok(true)
                });
                if !routed && !index.head().is_empty() {
                    if row != start {
                        tasks_of.push((located.take(), start..row));
                        start = row;
                    }
                    located = Some(
                        index
                            .route(&key)
                            .await
                            .map_err(storage_error)?
                            .ok_or_else(unavailable)?,
                    );
                }
            }
            if count != 0 {
                tasks_of.push((located, start..count));
            }
            let pieces = rows.pieces(&p, tasks_of.iter().map(|(_, rows)| rows.clone()))?;
            for ((located, range), insert) in tasks_of.into_iter().zip(pieces) {
                let payload = snapshot::batch_payload(table, &rows.batch, range.start, range.end)?;
                let mutation = RowMutation::InsertMany(job::ColumnsMutation {
                    rows: range.len() as u64,
                    payload_bytes: payload as u64,
                    insert,
                });
                tasks.push(task(located, mutation)?);
            }
            Some(count)
        }
        operation => {
            let (key, mutation) = match operation {
                Operation::Insert(p) => (engine::row_key(table, &p.row), RowMutation::Insert(p)),
                Operation::Upsert(p) => (engine::row_key(table, &p.row), RowMutation::Upsert(p)),
                Operation::Update(p) => (p.key.clone(), RowMutation::Update(p)),
                Operation::Delete(p) => (p.key.clone(), RowMutation::Delete(p)),
                _ => return Err(invalid()),
            };
            let located = index.route(&key).await.map_err(storage_error)?;
            tasks.push(task(located, mutation)?);
            None
        }
    };
    Ok((tasks, batch_len))
}

async fn splice_changes(
    storage: &DataStorage,
    pool: &crate::worker_pool::WorkerPool,
    snapshot: &TableSnapshot,
    replacements: BTreeMap<usize, (RangeIndexPosition, Vec<IndexedShard>)>,
) -> Result<RangeIndexHead> {
    let mut head = snapshot.index.clone();
    let id = snapshot.descriptor.id;
    // Right-to-left preserves the lower fence of every earlier rewrite.
    for (position, parts) in replacements.into_values().rev() {
        let index = engine::open_accounted_index(storage, pool, id, &head, false).await?;
        head = engine::splice_shard(&index, &position, parts)
            .await
            .map_err(storage_error)?;
    }
    Ok(head)
}
