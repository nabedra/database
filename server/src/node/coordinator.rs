//! Captured remote shards and one table-head publication per logical mutation.
use super::{
    admission::{Binding, StartSubject},
    auth::{self, RequestIds, Route},
    http::{self, Result, cpu, invalid, unavailable},
    job::{self, FileInput, JobEnvelope, JobResult, RowMutation, Task},
    payload_owner::{Command, OwnerError, PayloadLease, Reply},
    runtime::Worker,
};
use crate::{
    api::response::{self, EncodedResponse},
    engine::{self, ExecuteResult, aggregate},
    protocol::{self, ErrorCode, Operation, Outcome, ProtocolError, Request, TableDescriptor},
    snapshot,
    storage::{
        Decision, HistoryBudget, IndexedShard, KeyRange, LoadedTableHead, LoadedTableNamespace,
        LocatedShard, PreparedTablePublication, PublicationOutcome, RangeIndex, RangeIndexCursor,
        RangeIndexHead, RangeIndexPosition, ReaderPin, RuntimeStore, Storage, StorageError,
        TableHeadState, TableRequestBinding, TableSnapshot,
    },
};
use futures_util::{
    StreamExt,
    stream::{FuturesOrdered, FuturesUnordered},
};
use nabedra_protocol::ExactCount;
use std::collections::{BTreeMap, BTreeSet};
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
struct Peers<'a> {
    worker: &'a std::sync::Arc<Worker>,
    key: crate::request_queue::RequestKey,
    data: super::runtime::DataGrant,
    binding: Binding,
    authority: StartSubject,
    digest: String,
    opened: tokio::sync::Mutex<BTreeMap<Uuid, crate::cluster::member::Node>>,
    fence: crate::storage::CatalogFence,
    queue_binding: job::QueueBinding,
    sequence: u64,
    cap: usize,
    mutation: bool,
}
impl Peers<'_> {
    async fn frontier(&self) -> Result<usize> {
        let root = self.worker.root().await?;
        super::queue_runtime::validate_coordination_capacity(&root, None, None)
    }
    async fn current(&self) -> Result<()> {
        let root = self.worker.root().await?;
        if self.worker.queue.current_binding(self.key.clone())? != self.queue_binding {
            return Err(unavailable());
        }
        if root.scheduler.scheduler_term != self.fence.scheduler_term
            || root.scheduler.coordinator_node != self.worker.signer.sender().node_id()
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
        let root = self.worker.root().await?;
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
        let signer = self.worker.signer.clone();
        let ids = RequestIds {
            operation: Some(self.binding.operation_id()),
            admission: Some(self.binding.admission_id()),
            digest: Some(self.digest.clone()),
            ..Default::default()
        };
        let endpoint = member.endpoint.clone().ok_or_else(unavailable)?;
        let context = cpu(&self.worker.control_cpu, move |_| {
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
            &self.worker.client,
            &self.worker.signer,
            context,
            &endpoint,
            &self.worker.storage,
            &self.worker.control_cpu,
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
        self.opened.lock().await.insert(permit, member.clone());
        if !self
            .control(&member, permit, Route::DependencyOpen)
            .await
            .inspect_err(|error| {
                job.count_failure("coordinator_dependency_open", error.code);
            })?
        {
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
        let count = matches!(&job.task, Task::Count { .. });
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
        let deadline = nabedra_rt::time::now() + Duration::from_secs(30);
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
/// Memory a coordinator charges for rows it retains until the reduction.
fn retained_charge(table: &TableDescriptor, rows: &[protocol::Row]) -> Result<u64> {
    let payload = rows.iter().try_fold(0usize, |sum, row| {
        sum.checked_add(crate::snapshot::row_payload(row))
            .ok_or_else(|| error(ErrorCode::LimitExceeded))
    })?;
    crate::snapshot::memory_shape(table, rows.len(), payload, 0)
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
        source: &super::payload_owner::ForkSource,
    ) -> Result<(job::ResultEnvelope, PayloadLease)> {
        let deadline = nabedra_rt::time::now() + Duration::from_secs(60);
        self.current().await.inspect_err(|error| {
            job.count_failure("coordinator_authority", error.code);
        })?;
        let root = self.worker.root().await?;
        let view = self
            .worker
            .remote_scheduler
            .view(&root)
            .inspect_err(|error| {
                job.count_failure("coordinator_placement_view", error.code);
            })?;
        let estimate = resources::task_bytes(&job)?;
        let memory = if job.task.aggregate_query().is_some() {
            // The bound assumes every row starts a distinct group. Admit up
            // to a worker's task budget and check actual growth on the worker.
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
        let grant = view
            .scheduler
            .reserve_remote_memory(self.sequence, self.cap, memory)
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
        let count = matches!(&job.task, Task::Count { .. });
        let result = async {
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
        }
        .await;
        if count && let Err(error) = &result {
            super::count_failure(request_id, Some(job_id), "coordinator_dispatch", error.code);
        }
        let child = if may_exist {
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
                let _ = self
                    .worker
                    .mark_reconciling(self.key.clone(), self.queue_binding)
                    .await;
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
    worker: &std::sync::Arc<Worker>,
    key: crate::request_queue::RequestKey,
    data: super::runtime::DataGrant,
    binding: Binding,
    authority: StartSubject,
    record: &crate::request_queue::RequestRecord,
    request: Request,
    bytes: Box<[u8]>,
    lease: &mut PayloadLease,
) -> Result<EncodedResponse> {
    let queue_binding = worker.queue.current_binding(key.clone())?;
    let mutation = request.operation.is_mutation();
    let peers = Peers {
        worker,
        key: key.clone(),
        data,
        binding,
        authority,
        digest: http::digest(&bytes),
        opened: tokio::sync::Mutex::new(BTreeMap::new()),
        fence: crate::storage::CatalogFence {
            run_id: queue_binding.run_id,
            scheduler_term: queue_binding.scheduler_term,
        },
        queue_binding,
        sequence: worker.queue.request_sequence(key).ok_or_else(unavailable)?,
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
    let result = execute_inner(&peers, record, request, &bytes, lease).await;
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
        Operation::Explain(p) => {
            let pin = super::queue_runtime::request_reader_pins(record, &storage)
                .await?
                .pop()
                .ok_or_else(unavailable)?;
            ExecuteResult::Explain(engine::explain_query(&pin.snapshot().descriptor, &p.query)?)
        }
        op @ (Operation::CollectPlan(_) | Operation::CountPlan(_) | Operation::ExplainPlan(_)) => {
            let pins = super::queue_runtime::request_reader_pins(record, &storage).await?;
            return super::stream::answer_on_worker(
                peers.worker,
                peers.fence.scheduler_term,
                record.context.clone(),
                id,
                op,
                &pins,
            )
            .await;
        }
        op @ (Operation::Get(_) | Operation::Collect(_) | Operation::Count(_)) => {
            let pin = super::queue_runtime::request_reader_pins(record, &storage)
                .await?
                .pop()
                .ok_or_else(unavailable)?;
            // The queue owns this replicated pin across attempts. query()
            // drains all dispatched children before queue terminal settlement.
            return query(peers, &storage, &pin, id, op, lease).await;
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
    if let Some(found) = replay(storage, &binding, budget).await? {
        return Ok(terminal(found));
    }
    peers.namespace(storage).await?;
    let admitted = binding.admitted_fence().ok_or_else(unknown)?;
    if admitted != peers.fence {
        if admitted.run_id == peers.fence.run_id
            && admitted.scheduler_term > peers.fence.scheduler_term
        {
            return Err(unknown());
        }
        if !matches!(request.operation, Operation::Create(_)) {
            let head = storage
                .load_table_head(binding.table_id())
                .await
                .map_err(|_| unknown())?;
            if head.state() != TableHeadState::Retired && head.fence() != peers.fence {
                return Err(unknown());
            }
        }
        // Replay again after observing the completed barrier. A last PUT from
        // the original term can commit between the first read and recovery.
        if let Some(found) = replay(storage, &binding, budget).await? {
            return Ok(terminal(found));
        }
        return Ok(response::encode_error(
            Some(request.request_id),
            http::operation_error(
                ErrorCode::NotFound,
                "mutation was fenced before publication",
            ),
        ));
    }
    if bound.is_some_and(|schema| binding.admitted_schema() != Some(schema)) {
        return Err(unknown());
    }
    if let Operation::Create(payload) = &request.operation {
        return create(peers, storage, &request, bytes, &binding, budget, payload).await;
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
        }
        | Task::Collect {
            file: FileInput::Partition { range, .. },
            ..
        }
        | Task::Count {
            file: FileInput::Partition { range, .. },
            ..
        } => range.lower.as_ref(),
        _ => None,
    };
    JobEnvelope {
        queue_binding: Some(peers.queue_binding),
        version: job::CAPTURED_JOB_VERSION,
        cluster_id: peers.worker.ready.prepared.input.value.cluster_id,
        operation_id: peers.binding.operation_id(),
        job_id: job::logical_job_id(
            snapshot.descriptor.id,
            snapshot.index.root,
            lower,
            object_sha256,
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

enum Scan<'a> {
    Point(Option<LocatedShard>),
    Range(RangeIndexCursor<'a, RuntimeStore>),
}
impl Scan<'_> {
    async fn next(&mut self) -> Result<Option<LocatedShard>> {
        match self {
            Self::Point(shard) => Ok(shard.take()),
            Self::Range(cursor) => cursor.next().await.map_err(storage_error),
        }
    }
}

enum Partial {
    Rows(Vec<protocol::Row>, crate::scheduling::MemoryCharge),
    Groups(aggregate::Groups, crate::scheduling::MemoryCharge),
    Count(u64),
}

async fn take_partial(received: job::ResultEnvelope, child: &mut PayloadLease) -> Result<Partial> {
    match received.result {
        JobResult::Get { .. } | JobResult::Collect { .. } => {
            let Reply::ChargedRows(rows, charge) = child
                .command(Command::TakeChargedRows)
                .await
                .map_err(owner_error)?
            else {
                return Err(invalid());
            };
            Ok(Partial::Rows(rows, charge))
        }
        JobResult::Count { matched_rows, .. } => {
            child
                .command(Command::ClearReceived)
                .await
                .map_err(owner_error)?;
            Ok(Partial::Count(matched_rows))
        }
        JobResult::Aggregate { .. } => {
            let Reply::Aggregate(part, charge) = child
                .command(Command::TakeAggregate)
                .await
                .map_err(owner_error)?
            else {
                return Err(invalid());
            };
            Ok(Partial::Groups(part, charge))
        }
        _ => Err(invalid()),
    }
}

fn owner_error(err: OwnerError) -> ProtocolError {
    match err {
        OwnerError::LimitExceeded => error(ErrorCode::LimitExceeded),
        _ => unavailable(),
    }
}

impl Peers<'_> {
    async fn reduction_grant(&self) -> Result<crate::scheduling::Reservation> {
        let root = self.worker.root().await?;
        let remote = self.worker.remote_scheduler.view(&root)?;
        let local = remote
            .nodes
            .iter()
            .find(|(_, node)| Some(node.node_id) == self.worker.signer.sender().node_id())
            .map(|(id, _)| *id)
            .ok_or_else(unavailable)?;
        // The local pool separately charges the accumulator and the CPU task.
        remote
            .scheduler
            .reserve_on(self.sequence, self.cap, local, 0)
            .await
    }
}

#[derive(Default)]
struct ScanResult {
    rows: Vec<protocol::Row>,
    groups: aggregate::Groups,
    count: ExactCount,
    charge: Option<crate::scheduling::MemoryCharge>,
}

impl ScanResult {
    async fn merge(
        &mut self,
        peers: &Peers<'_>,
        table: &TableDescriptor,
        op: &Operation,
        part: Partial,
    ) -> Result<()> {
        if let Partial::Count(n) = part {
            self.count += n;
            return Ok(());
        }
        let budget = peers.worker.cpu.resources().task_memory_limit_bytes;
        let mut charges: Vec<_> = self.charge.take().into_iter().collect();
        let table = table.clone();
        let op = op.clone();
        let work = match part {
            Partial::Rows(rows, charge) => {
                charges.push(charge);
                (Some((std::mem::take(&mut self.rows), rows)), None)
            }
            Partial::Groups(groups, charge) => {
                charges.push(charge);
                (None, Some((std::mem::take(&mut self.groups), groups)))
            }
            Partial::Count(_) => unreachable!(),
        };
        let merge_budget = charges.iter().try_fold(0u64, |sum, charge| {
            sum.checked_add(charge.bytes())
                .ok_or_else(|| error(ErrorCode::LimitExceeded))
        })?;
        if merge_budget > budget {
            return Err(error(ErrorCode::LimitExceeded));
        }
        let ((rows, groups, retained), mut charge) = peers
            .worker
            .cpu
            .submit_buffered(
                peers.sequence,
                peers.cap,
                charges,
                merge_budget,
                move |_, _| {
                    let (rows, groups, retained) = match work {
                        (Some((mut rows, part)), None) => {
                            let query = match &op {
                                Operation::Collect(p) => Some(&p.query),
                                Operation::Get(_) => None,
                                _ => return Err(invalid()),
                            };
                            if let Some(query) = query {
                                engine::merge_collect_candidates(&table, query, &mut rows, part)?;
                            } else {
                                rows = part;
                            }
                            let retained_table = query
                                .map_or(std::borrow::Cow::Borrowed(&table), |query| {
                                    engine::retained_collect_table(&table, query)
                                });
                            let retained = retained_charge(&retained_table, &rows)?;
                            (rows, aggregate::Groups::default(), retained)
                        }
                        (None, Some((mut groups, part))) => {
                            let query = match &op {
                                Operation::Collect(p) | Operation::Count(p) => &p.query,
                                _ => return Err(invalid()),
                            };
                            aggregate::merge_into(&mut groups, part, query, merge_budget)?;
                            let retained = groups.memory_bytes();
                            (Vec::new(), groups, retained)
                        }
                        _ => return Err(invalid()),
                    };
                    Ok((rows, groups, retained))
                },
            )
            .await?
            .receive()
            .await?;
        charge.shrink_to(retained)?;
        self.rows = rows;
        self.groups = groups;
        self.charge = Some(charge);
        Ok(())
    }

    async fn finish(
        self,
        peers: &Peers<'_>,
        id: Uuid,
        table: TableDescriptor,
        op: Operation,
    ) -> Result<EncodedResponse> {
        let Self {
            mut rows,
            groups,
            count,
            charge,
        } = self;
        if let Operation::Count(p) = &op
            && !p.query.is_aggregate()
        {
            return Ok(count_response(id, count, &p.query));
        }
        let _grant = peers.reduction_grant().await?;
        let budget = peers.worker.cpu.resources().task_memory_limit_bytes;
        let work = move |_, _: &crate::worker_pool::WorkerRuntime| {
            let value = match op {
                Operation::Get(_) => ExecuteResult::Row(rows.pop()),
                Operation::Collect(p) if p.query.is_aggregate() => ExecuteResult::AggregateRows(
                    aggregate::reduce_collect(&table, &p.query, [groups], budget)?,
                ),
                Operation::Count(p) => ExecuteResult::Count(aggregate::reduce_count(
                    &table,
                    &p.query,
                    [groups],
                    budget,
                )?),
                Operation::Collect(p) => {
                    ExecuteResult::Rows(engine::reduce_collect(&table, &p.query, &rows)?)
                }
                _ => return Err(invalid()),
            };
            Ok(response::encode_success(id, &value, false))
        };
        if let Some(charge) = charge {
            let (response, _charge) = peers
                .worker
                .cpu
                .submit_buffered(peers.sequence, peers.cap, vec![charge], budget, work)
                .await?
                .receive()
                .await?;
            Ok(response)
        } else {
            peers
                .worker
                .cpu
                .submit_request(peers.sequence, peers.cap, budget, work)
                .await?
                .receive()
                .await
        }
    }
}

fn count_response(id: Uuid, count: ExactCount, query: &protocol::Query) -> EncodedResponse {
    response::encode_success(
        id,
        &ExecuteResult::Count(engine::limit_count(count, query.limit.as_ref())),
        false,
    )
}

#[cfg(test)]
#[test]
fn distributed_count_response_uses_the_original_integer_limit() {
    let count = ExactCount::from(u64::MAX) + &ExactCount::from(2);
    for (wire, expected) in [
        ("null", "18446744073709551617"),
        ("18446744073709551615", "18446744073709551615"),
        ("18446744073709551616", "18446744073709551616"),
        ("18446744073709551618", "18446744073709551617"),
    ] {
        let query = serde_json::from_str(&format!(
            r#"{{"select":null,"filter":null,"group_by":null,"aggregates":null,"order_by":null,"limit":{wire}}}"#,
        ))
        .unwrap();
        let reply = count_response(Uuid::from_u128(1), count.clone(), &query);
        assert_eq!(reply.status, 200);
        let wire: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(wire["data"], expected);
    }
}

async fn query(
    peers: &Peers<'_>,
    storage: &DataStorage,
    pin: &ReaderPin,
    id: Uuid,
    op: Operation,
    lease: &mut PayloadLease,
) -> Result<EncodedResponse> {
    let snapshot = pin.snapshot();
    let table = &snapshot.descriptor;
    op.validate_for_table(table)?;
    if let Operation::Count(payload) = &op
        && let Some(count) =
            engine::index_count(storage, &peers.worker.cpu, snapshot, &payload.query).await?
    {
        return Ok(count_response(id, count, &payload.query));
    }
    let point = matches!(&op, Operation::Get(_));
    let index = engine::open_accounted_index(
        storage,
        &peers.worker.cpu,
        table.id,
        &snapshot.index,
        !point,
    )
    .await
    .inspect_err(|error| {
        if matches!(&op, Operation::Count(_)) {
            super::count_failure(id, None, "coordinator_index_open", error.code);
        }
    })?;
    let mut index = Some(index);
    let mut scan = match &op {
        Operation::Get(p) => Scan::Point(
            index
                .take()
                .expect("point index")
                .route(&p.key)
                .await
                .map_err(storage_error)?,
        ),
        _ => Scan::Range(
            index
                .as_ref()
                .expect("scan index")
                .cursor(&FULL_RANGE)
                .map_err(storage_error)?,
        ),
    };
    let source = peers
        .worker
        .owners
        .fork_source(lease)
        .map_err(owner_error)?;
    let window = peers.frontier().await?.clamp(1, SCAN_WINDOW);
    let mut running = FuturesOrdered::new();
    let mut ready = std::collections::VecDeque::new();
    let mut result = ScanResult::default();
    let mut failure = None;
    let mut eof = false;
    loop {
        while failure.is_none() && !eof && running.len() + ready.len() < window {
            let located = match scan.next().await {
                Ok(Some(shard)) => shard,
                Ok(None) => {
                    eof = true;
                    break;
                }
                Err(err) => {
                    failure = Some(err);
                    break;
                }
            };
            let (shard, endpoint_memory) = located.into_parts();
            let hash = shard.object_sha256;
            let file = FileInput::from(shard.file);
            let task = match &op {
                Operation::Get(p) => Task::Get {
                    file,
                    key: p.key.clone(),
                },
                Operation::Collect(p) => Task::Collect {
                    file,
                    query: p.query.clone(),
                },
                Operation::Count(p) => Task::Count {
                    file,
                    query: p.query.clone(),
                },
                _ => unreachable!(),
            };
            let job = envelope(peers, snapshot, Some(pin.pin_id()), task, Some(hash));
            let source = &source;
            running.push_back(async move {
                let _endpoint_memory = endpoint_memory;
                peers.dispatch_job(job, source).await
            });
        }
        let Some(received) = (match ready.pop_front() {
            Some(part) => Some(part),
            None => running.next().await,
        }) else {
            break;
        };
        let (envelope, mut child) = match received {
            Ok(value) => value,
            Err(err) => {
                failure.get_or_insert(err);
                continue;
            }
        };
        let part = if failure.is_none() {
            take_partial(envelope, &mut child).await.map(Some)
        } else {
            Ok(None)
        };
        if let Err(err) = child.dispose().await {
            failure.get_or_insert_with(|| owner_error(err));
        }
        let part = match part {
            Ok(Some(part)) if failure.is_none() => part,
            Ok(_) => continue,
            Err(err) => {
                failure.get_or_insert(err);
                continue;
            }
        };
        let _grant = if matches!(part, Partial::Count(_)) {
            None
        } else {
            // If all request members are busy, continue polling accepted
            // jobs while admission waits. Their ordered completions share
            // the same bounded window with the in-flight futures.
            let grant = peers.reduction_grant();
            tokio::pin!(grant);
            let grant = loop {
                tokio::select! {
                    grant = &mut grant => break grant,
                    completed = running.next(), if !running.is_empty() => {
                        if let Some(completed) = completed {
                            ready.push_back(completed);
                        }
                    }
                }
            };
            match grant {
                Ok(grant) => Some(grant),
                Err(err) => {
                    failure = Some(err);
                    continue;
                }
            }
        };
        if let Err(err) = result.merge(peers, table, &op, part).await {
            failure = Some(err);
        }
    }
    if let Some(err) = failure {
        return Err(err);
    }
    drop(scan);
    drop(index);
    result.finish(peers, id, table.clone(), op).await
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
    engine::validate_row_mutation(table, &operation)?;
    let index =
        engine::open_accounted_index(storage, &peers.worker.cpu, table.id, &snapshot.index, false)
            .await?;
    let target: crate::partition_size::PartitionSize = peers
        .worker
        .ready
        .prepared
        .input
        .value
        .template
        .partition_size
        .parse()
        .map_err(|_| invalid())?;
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
    let frontier = peers.frontier().await?.clamp(1, SCAN_WINDOW);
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
                    peers.dispatch_job(job, source).await,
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
            let n = p.rows.len();
            let mut rows: Vec<_> = p
                .rows
                .into_iter()
                .map(|row| (engine::row_key(table, &row), row))
                .collect();
            rows.sort_unstable_by(|(a, _), (b, _)| match (a, b) {
                (protocol::Key::Int64(a), protocol::Key::Int64(b)) => a.cmp(b),
                (protocol::Key::Utf8(a), protocol::Key::Utf8(b)) => a.cmp(b),
                _ => unreachable!("validated primary key type"),
            });
            let mut located: Option<LocatedShard> = None;
            let mut batch = Vec::new();
            for (key, row) in rows {
                let routed = located.as_ref().is_some_and(|shard| {
                    shard.shard.file.range.contains(&key, index.head().key_type) == Ok(true)
                });
                if !routed && !index.head().is_empty() {
                    if !batch.is_empty() {
                        let mutation = RowMutation::InsertMany(protocol::BatchPayload {
                            table_id: table.id,
                            rows: std::mem::take(&mut batch),
                        });
                        tasks.push(task(located.take(), mutation)?);
                    }
                    located = Some(
                        index
                            .route(&key)
                            .await
                            .map_err(storage_error)?
                            .ok_or_else(unavailable)?,
                    );
                }
                batch.push(row);
            }
            if !batch.is_empty() {
                let mutation = RowMutation::InsertMany(protocol::BatchPayload {
                    table_id: table.id,
                    rows: batch,
                });
                tasks.push(task(located, mutation)?);
            }
            Some(n)
        }
        Operation::InsertColumns(p) => {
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
                let mutation = RowMutation::InsertColumns(job::ColumnsMutation {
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
