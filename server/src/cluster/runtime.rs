//! Configured API process, retained controller ownership and worker enrollment.
use super::{
    attachment::{AttachedConfig, attach_storage},
    controller::{Owner, OwnershipObservation},
    leading::{LOOK_ANYWAY, Lead, Others, Start, deadline, sample},
    machine::{
        door::{Peer, Streams},
        serve::Seat,
        tls::Service,
    },
    member::{Node, NodeState, Registration},
    membership::{ReadinessInput, RegistrationPlan, ready_candidate, registration_plan},
    startup_material::composition::{self, StartupError, prepare_api},
    state::{
        CONTROL_VERSION, Config, Control, Controller, LeaseState, Policy, PolicyMode, Provisioning,
        Scheduler,
    },
    store::{LoadedControl, OwnershipOutcome},
};
use crate::{
    api::response::{EncodedResponse, encode_error},
    executor::Executor,
    node::{
        auth,
        http::{self, HttpClient, Signer, cpu, failure, invalid, unavailable},
    },
    protocol::{self, ErrorCode},
    storage::{Namespace, RuntimeStore, Storage},
    worker_pool::WorkerPool,
};
use axum::{
    Router,
    body::Body,
    extract::{Path, Request, State},
    response::Response,
    routing::{get, post},
};
use nabedra_rt::{ids, task, time};
use serde::Deserialize;
use serde_json::json;
use std::{
    num::NonZeroUsize,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, UnixStream},
    sync::{Semaphore, SemaphorePermit, oneshot, watch},
    time::Instant,
};
use uuid::Uuid;
type Result<T> = http::Result<T>;
mod machine;
mod others;
#[path = "provider_runtime.rs"]
mod provider_runtime;
#[path = "receipt_observation.rs"]
mod receipt_observation;
mod unassigned;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InitialPolicy {
    mode: String,
    desired: u64,
    min_nodes: u64,
    max_nodes: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Init {
    version: u64,
    #[serde(rename = "type")]
    kind: String,
    name: String,
    initial_policy: InitialPolicy,
    provisioning: String,
    bridge: Option<provider_runtime::Bridge>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Message {
    version: u64,
    #[serde(rename = "type")]
    kind: String,
}
struct QueueExchanges {
    submits: Semaphore,
    lookups: Semaphore,
}

impl QueueExchanges {
    fn new() -> Self {
        Self {
            submits: Semaphore::new(8),
            lookups: Semaphore::new(4),
        }
    }

    async fn acquire(&self, submission: bool) -> Result<SemaphorePermit<'_>> {
        let lane = if submission {
            &self.submits
        } else {
            &self.lookups
        };
        let end = time::now() + Duration::from_secs(5);
        match time::timeout_at(end, lane.acquire()).await {
            Ok(Ok(permit)) if time::now() < end => Ok(permit),
            Ok(Err(_)) => Err(unavailable()),
            _ => Err(failure(ErrorCode::Overloaded)),
        }
    }
}

struct Api {
    bridge: Option<provider_runtime::Bridge>,
    attached: AttachedConfig,
    storage: Arc<Storage<RuntimeStore>>,
    pool: WorkerPool,
    client: HttpClient,
    signer: Arc<Signer>,
    lead: Lead<RuntimeStore, others::Machines>,
    data: Executor,
    controls: Executor,
    submissions: Executor,
    queue_exchanges: QueueExchanges,
    stream_frontend: crate::api::stream::Frontend,
    accepting: AtomicBool,
    seat: Option<Seat>,
    /// When somebody asked for something last.
    asked: Mutex<Instant>,
    /// Latest readiness sample and when it was taken.
    readiness: Mutex<Option<(Instant, bool)>>,
}
impl Api {
    async fn enroll(&self, bytes: Vec<u8>, peer: Option<Peer>) -> Result<Vec<u8>> {
        let proof = cpu(&self.pool, move |_| {
            auth::verify_enrollment(&bytes).map_err(|_| failure(ErrorCode::Unauthorized))
        })
        .await?;
        if proof.claims().resources().is_none() {
            return Err(invalid());
        }
        // A machine enrolls its own worker and no other.
        if self.seat.is_some() && peer.map(|peer| peer.id) != Some(proof.claims().node_id()) {
            return Err(failure(ErrorCode::Unauthorized));
        }
        let _work = self.lead.work.read().await;
        self.lead.ownership().await?;
        let _serial = self.lead.changes.lock().await;
        let loaded = self.lead.load().await?;
        let owner = self.lead.owner()?;
        let cluster = proof.claims().cluster_id();
        let node_id = proof.claims().node_id();
        let incarnation = proof.claims().incarnation();
        let session = proof.claims().session_id();
        let root = loaded.root().clone();
        let resource = proof.claims().resources().ok_or_else(invalid)?;
        resource
            .validate_execution(&root.template.execution)
            .map_err(|_| invalid())?;
        let mut advertised = root.template.clone();
        advertised.resources = Some(resource);
        if proof.claims().operation_slots()
            != crate::node::queue_runtime::coordination_capacity(&advertised)? as u64
            || proof.claims().partition_slots()
                != crate::node::queue_runtime::job_coordination_capacity(&advertised)? as u64
        {
            return Err(invalid());
        }
        crate::node::queue_runtime::validate_coordination_capacity(
            &root,
            Some((node_id, resource)),
            None,
        )?;
        let replaces = root.nodes.iter().any(|n| {
            n.node_id == node_id
                && n.incarnation.is_some_and(|before| before != incarnation)
                && matches!(n.state, NodeState::Ready | NodeState::Starting)
        });
        let plan = cpu(&self.pool, move |_| {
            registration_plan(&root, owner, &proof, ids::uuid_v4())
                .map_err(|_| failure(ErrorCode::Conflict))
        })
        .await
        .inspect_err(|_| {
            if replaces {
                self.lead.others.doubt(node_id);
            }
        })?;
        let node = match plan {
            RegistrationPlan::Existing(node) => node,
            RegistrationPlan::Change(candidate) => self
                .lead
                .publish(loaded, candidate)
                .await?
                .root()
                .nodes
                .iter()
                .find(|n| n.node_id == node_id)
                .cloned()
                .ok_or_else(unavailable)?,
        };
        let bytes = serde_json::to_vec(&json!({"version":1,"cluster_id":cluster,"node_id":node_id,"incarnation":incarnation,"session_id":session,
            "registration":if node.registration == Registration::Verified {"verified"} else {"registered"},"api_public_key":http::hex(&self.signer.public_key())})).map_err(|_| invalid())?;
        auth::EnrollmentReply::decode(&bytes).map_err(|_| invalid())?;
        Ok(bytes)
    }
    async fn probe_readiness(&self, root: Control, node: Node) -> Result<ReadinessInput> {
        let challenge = ids::uuid_v4();
        let initial = serde_json::to_vec(&json!({"version":1,"challenge":challenge}))
            .map_err(|_| invalid())?;
        let signer = self.signer.clone();
        let expected_cluster = root.cluster_id;
        let endpoint = node.endpoint.clone().ok_or_else(unavailable)?;
        let context = cpu(&self.pool, {
            let node = node.clone();
            move |_| {
                signer.context(
                    &root,
                    &node,
                    auth::Route::Readiness,
                    auth::RequestIds::default(),
                    initial,
                )
            }
        })
        .await?;
        let reply = http::small_exchange(
            &self.client,
            &self.signer,
            context,
            &endpoint,
            &self.storage,
            &self.pool,
        )
        .await?;
        let checked = reply.readiness().ok_or_else(unavailable)?;
        if checked.challenge() != challenge || !checked.initialized() {
            return Err(unavailable());
        }
        Ok(ReadinessInput {
            cluster_id: expected_cluster,
            member: node,
            observation: reply.observation().clone(),
            challenge,
            verified_challenge: checked.challenge(),
            initialized: checked.initialized(),
        })
    }

    /// Those of `nodes` that prove they are initialized, under exactly this control root.
    async fn ready_to_join(&self, root: &Control, nodes: Vec<Node>) -> Vec<ReadinessInput> {
        futures_util::future::join_all(
            nodes.into_iter().map(|node| {
                time::timeout(READINESS_LIMIT, self.probe_readiness(root.clone(), node))
            }),
        )
        .await
        .into_iter()
        .filter_map(|answer| answer.ok()?.ok())
        .collect()
    }

    /// Lets every machine in that waits, with one change of the control root. A machine that joins
    /// while this runs is in the next change.
    async fn join_waiting(&self, loaded: &LoadedControl) -> Result<()> {
        let waiting = starting(loaded.root());
        if waiting.is_empty() {
            return Ok(());
        }
        // Ask first without the lock, so a machine that does not answer holds up nobody.
        let answering = self
            .ready_to_join(loaded.root(), waiting)
            .await
            .into_iter()
            .map(|input| input.member.node_id)
            .collect::<std::collections::BTreeSet<_>>();
        if answering.is_empty() {
            return Err(unavailable());
        }
        let serial = self.lead.changes.lock().await;
        let loaded = self.lead.load().await?;
        let owner = self.lead.owner()?;
        let root = loaded.root().clone();
        let mut waiting = starting(&root);
        waiting.retain(|node| answering.contains(&node.node_id));
        use crate::node::queue_runtime::{Command, JoinBase, Reply};
        let scheduler = match join_requirement(&root) {
            Ok(JoinRequirement::Copy(scheduler)) => Some(scheduler),
            Ok(JoinRequirement::FirstEnrollment) => {
                // The first one has the queue that the others copy.
                waiting.truncate(1);
                None
            }
            Err(error) => {
                // Ready holders exist but no Ready scheduler can copy their
                // queue (SCHED-1). Repair the assignment; a later probe joins.
                drop(serial);
                let _ = self.lead.ensure_catalog_fence(owner).await;
                return Err(error);
            }
        };
        let mut inputs = self.ready_to_join(&root, waiting).await;
        if inputs.is_empty() {
            return Err(unavailable());
        }
        if let Some(scheduler) = scheduler {
            let base = JoinBase::of(&root);
            let node_ids = inputs.iter().map(|input| input.member.node_id).collect();
            let result = async {
                let bytes = serde_json::to_vec(&Command::FencedJoin { node_ids, base })
                    .map_err(|_| invalid())?;
                let result = time::timeout(
                    HELD_EXCHANGE,
                    crate::node::queue_transport::exchange(
                        &self.client,
                        &self.signer,
                        &root,
                        scheduler,
                        bytes,
                    ),
                )
                .await
                .map_err(|_| unavailable())??;
                match serde_json::from_slice::<Reply>(&result).map_err(|_| invalid())? {
                    Reply::FencedJoined {
                        base: sealed,
                        copied,
                    } if sealed == base => Ok(copied),
                    Reply::Error { error } => Err(error),
                    // Only the reply bound to this base authorizes readiness.
                    _ => Err(unavailable()),
                }
            }
            .await;
            match result {
                Ok(copied) => inputs.retain(|input| copied.contains(&input.member.node_id)),
                Err(error) => {
                    // A lost reply may hide a sealed copy. Change the old base
                    // even when we did not receive proof of that seal.
                    self.lead.abort_readiness(loaded, owner).await;
                    return Err(error);
                }
            }
        }
        let candidate = cpu(&self.pool, move |_| {
            ready_candidate(&root, owner, &inputs, ids::uuid_v4()).map_err(|_| unavailable())
        })
        .await;
        let published = match candidate {
            Ok(candidate) => self
                .lead
                .publish(loaded.clone(), candidate)
                .await
                .map(|_| ()),
            Err(error) => Err(error),
        };
        if let Err(error) = published {
            self.lead.abort_readiness(loaded, owner).await;
            return Err(error);
        }
        drop(serial);
        self.lead.ensure_catalog_fence(owner).await?;
        self.lead.new_run.store(false, Ordering::Release);
        Ok(())
    }
    async fn queue_call(
        &self,
        command: crate::node::queue_runtime::Command,
    ) -> Result<crate::node::queue_runtime::Reply> {
        use crate::node::queue_runtime::Command;
        let submission = matches!(command, Command::Submit { .. });
        let loaded = self.lead.load().await?;
        let root = loaded.root();
        let node = crate::node::queue_runtime::scheduler(root)?;
        let bytes = serde_json::to_vec(&command).map_err(|_| invalid())?;
        // Lookup replies carry receipt results that need aggregate-aware decoding.
        let lookup = matches!(command, Command::Lookup { .. });
        // A machine that is gone may never close its connections. The caller asks the next
        // scheduler as soon as there is one. The other commands run while the lock on changes is
        // held, so there cannot be one.
        let replaced = async {
            if !submission && !lookup {
                return time::sleep(HELD_EXCHANGE).await;
            }
            loop {
                time::sleep(SCHEDULER_CHECK).await;
                if let Ok(current) = self.lead.load().await
                    && !same_scheduler(root, current.root())
                {
                    return;
                }
            }
        };
        let answered = tokio::select! {
            biased;
            answered = crate::node::queue_transport::exchange(
                &self.client,
                &self.signer,
                root,
                node,
                bytes,
            ) => answered,
            _ = replaced => Err(unavailable()),
        };
        let bytes = answered.map_err(|error| {
            // A worker transport 429 is issued before executing Submit.
            if submission && error.code != ErrorCode::Overloaded {
                unknown()
            } else {
                error
            }
        })?;
        let reply = crate::node::queue_runtime::Reply::decode(&bytes, lookup)
            .map_err(|error| if submission { unknown() } else { error })?;
        match reply {
            crate::node::queue_runtime::Reply::Error { error } => Err(error),
            other => Ok(other),
        }
    }
    fn request_context(
        &self,
        headers: &axum::http::HeaderMap,
    ) -> Result<Option<crate::storage::context::RequestContext>> {
        let now = time::wall_now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| unavailable())?
            .as_secs();
        crate::request_queue::admission::decode_context(
            &self.attached.local().prepared.input.value.template,
            headers,
            now,
        )
    }
    async fn submit(
        &self,
        bytes: Vec<u8>,
        context: Option<crate::storage::context::RequestContext>,
        disconnected: impl Future + Send,
    ) -> Result<crate::request_queue::RequestRecord> {
        let mutation = protocol::parse_request(&bytes)?.operation.is_mutation();
        self.is_asked();
        // A caller can withdraw while queued. Once admitted, keep the signed
        // submission independent of its socket so the worker can finish it.
        let _permit = tokio::select! {
            biased;
            _ = disconnected => return Err(unavailable()),
            permit = self.queue_exchanges.acquire(true) => permit?,
        };
        let error = match self
            .queue_call(crate::node::queue_runtime::Command::Submit {
                body: bytes,
                context,
            })
            .await
        {
            Ok(crate::node::queue_runtime::Reply::Record { record }) => {
                if mutation {
                    self.lead.owes_clean_up();
                }
                return Ok(record);
            }
            Ok(_) => unknown(),
            Err(error) => error,
        };
        // A missing read acknowledgement leaves no mutation to reconcile.
        Err(
            if !mutation && error.outcome == protocol::Outcome::Unknown {
                unavailable()
            } else {
                error
            },
        )
    }
    async fn lookup(
        &self,
        run_id: Uuid,
        request_id: Uuid,
        context: Option<crate::storage::context::RequestContext>,
    ) -> Result<crate::request_queue::Receipt> {
        self.is_asked();
        let _permit = self.queue_exchanges.acquire(false).await?;
        match self
            .queue_call(crate::node::queue_runtime::Command::Lookup {
                run_id,
                request_id,
                context,
            })
            .await?
        {
            crate::node::queue_runtime::Reply::Receipt { receipt } => {
                if receipt.state.terminal() {
                    // It may have been a change that took long.
                    self.lead.owes_clean_up();
                }
                Ok(receipt)
            }
            _ => Err(invalid()),
        }
    }
    async fn route(
        &self,
        bytes: Vec<u8>,
        context: Option<crate::storage::context::RequestContext>,
        staging: crate::scheduling::MemoryCharge,
        disconnected: oneshot::Receiver<()>,
    ) -> Result<EncodedResponse> {
        receipt_observation::route(self, bytes, context, staging, disconnected).await
    }
}
impl crate::api::stream::Backend for Api {
    const PROXY_BATCH_BYTES: usize = crate::node::stream::wire::MAX_BATCH_BYTES
        + crate::node::stream::wire::BATCH_FRAME_PREFIX_BYTES;

    fn frontend(&self) -> &crate::api::stream::Frontend {
        &self.stream_frontend
    }

    fn scheduler(&self) -> &crate::scheduling::ResourceScheduler {
        self.pool.scheduler()
    }

    fn authorize(
        &self,
        headers: &axum::http::HeaderMap,
    ) -> std::result::Result<
        Option<crate::storage::context::RequestContext>,
        crate::node::stream::wire::Error,
    > {
        if !http::bearer(headers, &self.attached.local().prepared.auth.data_token) {
            return Err(failure(ErrorCode::Unauthorized).into());
        }
        if !self.accepting.load(Ordering::Acquire) {
            return Err(unavailable().into());
        }
        Ok(self.request_context(headers)?)
    }

    async fn call(
        &self,
        request: crate::node::stream::wire::Request,
        context: Option<crate::storage::context::RequestContext>,
    ) -> std::result::Result<crate::node::stream::wire::Reply, crate::node::stream::wire::Error>
    {
        self.is_asked();
        let control = self.lead.load().await.map_err(|error| {
            if error.code == ErrorCode::StorageUnavailable {
                failure(ErrorCode::Overloaded)
            } else {
                error
            }
        })?;
        let root = control.root();
        let check_authority = async {
            use crate::node::queue_runtime::scheduler;
            let current = self.lead.load().await?;
            let current = current.root();
            let previous_owner = scheduler(root)?;
            let current_owner = scheduler(current)?;
            if current.cluster_id != root.cluster_id
                || current.scheduler.scheduler_term != root.scheduler.scheduler_term
                || current_owner.node_id != previous_owner.node_id
                || current_owner.incarnation != previous_owner.incarnation
                || current_owner.session != previous_owner.session
            {
                return Err(unavailable());
            }
            Ok(())
        };
        crate::node::stream::remote(
            &self.client,
            &self.signer,
            root,
            request,
            context,
            check_authority,
        )
        .await
    }
    async fn renew(&self, token: Uuid) -> bool {
        let Ok(_charge) = self.pool.scheduler().charge_memory(0, 32 * 1024) else {
            return false;
        };
        let Ok(control) = self.lead.load().await else {
            return false;
        };
        crate::node::stream::renew(&self.client, &self.signer, control.root(), token)
            .await
            .is_ok()
    }

    async fn release(&self, token: Uuid) {
        if let (Ok(_charge), Ok(control)) = (
            self.pool.scheduler().charge_memory(0, 32 * 1024),
            self.lead.load().await,
        ) {
            let _ = crate::node::stream::release(&self.client, &self.signer, control.root(), token)
                .await;
        }
    }
}

impl receipt_observation::QueueAccess for Api {
    async fn submit(
        &self,
        body: Vec<u8>,
        context: Option<crate::storage::context::RequestContext>,
        disconnected: impl Future + Send,
    ) -> Result<crate::request_queue::RequestRecord> {
        Api::submit(self, body, context, disconnected).await
    }
    async fn lookup(
        &self,
        run_id: Uuid,
        request_id: Uuid,
        context: Option<crate::storage::context::RequestContext>,
    ) -> Result<crate::request_queue::Receipt> {
        Api::lookup(self, run_id, request_id, context).await
    }
}
/// How long a machine that wants to join may take to prove that it is initialized.
const READINESS_LIMIT: Duration = Duration::from_secs(3);
/// The longest wait for the scheduler while the lock on changes is held. The lease is renewed
/// under the same lock, and a scheduler that is gone does not answer.
const HELD_EXCHANGE: Duration = Duration::from_secs(10);
/// How often a wait for the scheduler looks whether it is still the scheduler.
const SCHEDULER_CHECK: Duration = Duration::from_millis(500);

fn starting(root: &Control) -> Vec<Node> {
    root.nodes
        .iter()
        .filter(|node| {
            node.state == NodeState::Starting && node.registration == Registration::Registered
        })
        .cloned()
        .collect()
}

fn same_scheduler(then: &Control, now: &Control) -> bool {
    use crate::node::queue_runtime::scheduler;
    now.scheduler.scheduler_term == then.scheduler.scheduler_term
        && scheduler(now)
            .ok()
            .map(|node| (node.node_id, node.incarnation))
            == scheduler(then)
                .ok()
                .map(|node| (node.node_id, node.incarnation))
}

/// How the controller may publish a Starting worker Ready (R03).
enum JoinRequirement<'a> {
    /// Copy the queue and stream registry from this Ready scheduler first.
    Copy(&'a Node),
    /// No worker holds a queue copy: the first enrollment of a run, or every
    /// holder is gone. Nothing accepted can be missing from the joiner.
    FirstEnrollment,
}

/// A worker is never published Ready without a copy while any Ready worker
/// may hold accepted requests (SCHED-1). The old probe skipped the copy
/// whenever the coordinator was not Ready, for example between a published
/// owner loss and the coordinator reassignment.
fn join_requirement(root: &Control) -> Result<JoinRequirement<'_>> {
    match crate::node::queue_runtime::scheduler(root) {
        Ok(node) => Ok(JoinRequirement::Copy(node)),
        Err(_) if crate::node::queue_runtime::members(root).is_empty() => {
            Ok(JoinRequirement::FirstEnrollment)
        }
        Err(error) => Err(error),
    }
}

fn response(value: EncodedResponse) -> Response {
    Response::builder()
        .status(value.status)
        .header("content-type", "application/json")
        .header("content-length", value.body.len())
        .header("connection", "close")
        .body(Body::from(value.body))
        .unwrap()
}
async fn enroll(State(api): State<Arc<Api>>, request: Request) -> Response {
    if !api.accepting.load(Ordering::Acquire) {
        return response(encode_error(None, unavailable()));
    }
    if !http::bearer(
        request.headers(),
        &api.attached.local().prepared.auth.enrollment_token,
    ) {
        return response(encode_error(None, failure(ErrorCode::Unauthorized)));
    }
    let admitted = match api.controls.try_admit() {
        Ok(v) => v,
        Err(e) => return response(encode_error(None, e)),
    };
    let peer = request.extensions().get::<Peer>().copied();
    let work = admitted.spawn(move || async move {
        let result = async {
            let length = http::framing(request.headers(), 16 * 1024, false)?.ok_or_else(invalid)?;
            let bytes = http::read_small(
                request.into_body(),
                length,
                time::now() + Duration::from_secs(30),
            )
            .await?;
            api.enroll(bytes, peer).await
        }
        .await;
        Ok(response(match result {
            Ok(body) => EncodedResponse { status: 200, body },
            Err(e) => encode_error(None, e),
        }))
    });
    match work {
        Ok(work) => work
            .receive()
            .await
            .unwrap_or_else(|e| response(encode_error(None, e))),
        Err(e) => response(encode_error(None, e)),
    }
}
fn route_failure(id: Uuid, accepted: bool, error: protocol::ProtocolError) -> EncodedResponse {
    encode_error(Some(id), if accepted { unknown() } else { error })
}

fn unknown() -> protocol::ProtocolError {
    protocol::ProtocolError::new(
        ErrorCode::OutcomeUnknown,
        "logical request outcome unavailable",
        protocol::Outcome::Unknown,
    )
}
async fn operations(State(api): State<Arc<Api>>, request: Request) -> Response {
    if !api.accepting.load(Ordering::Acquire) {
        return response(encode_error(None, failure(ErrorCode::Overloaded)));
    }
    if !http::bearer(
        request.headers(),
        &api.attached.local().prepared.auth.data_token,
    ) {
        return response(encode_error(None, failure(ErrorCode::Unauthorized)));
    }
    let context = match api.request_context(request.headers()) {
        Ok(context) => context,
        Err(error) => return response(encode_error(None, error)),
    };
    if request.uri().query().is_some() {
        return response(encode_error(None, invalid()));
    }

    if !crate::api::json_content_type(request.headers()) {
        return response(encode_error(None, invalid()));
    }
    let admitted = match api.data.try_admit() {
        Ok(v) => v,
        Err(error) => return response(encode_error(None, error)),
    };
    // Signal disconnect to the admission wait and receipt observation.
    let (_client, disconnected) = oneshot::channel::<()>();
    let work = admitted.spawn(move || async move {
        let result = async {
            let _staging = api.pool.scheduler().charge_memory(
                0,
                (3 * protocol::MAX_BODY_BYTES + protocol::MAX_DECODED_PAYLOAD_BYTES) as u64,
            )?;
            let length = http::framing(request.headers(), protocol::MAX_BODY_BYTES, false)?
                .ok_or_else(invalid)?;
            let bytes = http::read_small(
                request.into_body(),
                length,
                time::now() + Duration::from_secs(30),
            )
            .await?;
            api.route(bytes, context, _staging, disconnected).await
        }
        .await;
        Ok(response(result.unwrap_or_else(|e| encode_error(None, e))))
    });
    match work {
        Ok(work) => work
            .receive()
            .await
            .unwrap_or_else(|e| response(encode_error(None, e))),
        Err(e) => response(encode_error(None, e)),
    }
}

#[cfg(any(test, feature = "olap-join-preview"))]
async fn collect_join(State(api): State<Arc<Api>>, request: Request) -> Response {
    let task = async {
        if !http::bearer(
            request.headers(),
            &api.attached.local().prepared.auth.data_token,
        ) {
            return Err(failure(ErrorCode::Unauthorized));
        }
        if !api.accepting.load(Ordering::Acquire) {
            return Err(failure(ErrorCode::Overloaded));
        }
        let context = api.request_context(request.headers())?;
        if request.uri().query().is_some() || !crate::api::json_content_type(request.headers()) {
            return Err(invalid());
        }
        api.data.try_admit()?.spawn(move || async move {
            use crate::{api::join, node::queue_runtime::scheduler};
            let budget = api.pool.scheduler();
            let _memory = budget.charge_memory(0, 16 * join::REQUEST_BYTES as u64)?;
            let length = http::framing(request.headers(), join::REQUEST_BYTES, false)?
                .ok_or_else(invalid)?;
            let body = http::read_small(
                request.into_body(),
                length,
                time::now() + Duration::from_secs(30),
            )
            .await?;
            let id = join::parse_request(&body)?.request_id();
            let body = String::from_utf8(body).map_err(|_| invalid())?;
            let result = async {
                let expected = api.lead.load().await?;
                let root = expected.root();
                let (status, body) = crate::node::stream::remote_join(
                    &api.client,
                    &api.signer,
                    root,
                    body,
                    context.clone(),
                    budget,
                )
                .await?;
                let current = api.lead.load().await?;
                let current = current.root();
                let before = scheduler(root)?;
                let after = scheduler(current)?;
                if current.cluster_id != root.cluster_id
                    || current.scheduler.scheduler_term != root.scheduler.scheduler_term
                    || before.node_id != after.node_id
                    || before.incarnation != after.incarnation
                    || before.session != after.session
                {
                    return Err(unavailable());
                }
                crate::request_queue::admission::validate_context(
                    &current.template,
                    context.as_ref(),
                    crate::node::queue_runtime::now_ms() / 1000,
                )?;
                Ok(Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .expect("validated signed join response"))
            }
            .await;
            Ok(result.unwrap_or_else(|error| response(encode_error(Some(id), error))))
        })
    }
    .await;

    match task {
        Ok(task) => task
            .receive()
            .await
            .unwrap_or_else(|error| response(encode_error(None, error))),
        Err(error) => response(encode_error(None, error)),
    }
}

async fn run_initialization(State(api): State<Arc<Api>>, request: Request) -> Response {
    if !http::bearer(
        request.headers(),
        &api.attached.local().prepared.auth.enrollment_token,
    ) {
        return response(encode_error(None, failure(ErrorCode::Unauthorized)));
    }
    let result = async {
        let loaded = api
            .storage
            .load_table_namespace()
            .await
            .map_err(|_| unavailable())?;
        // A run that never had a verified queue holder has no queue to copy, also
        // after an API restart before its first worker or a lost create reply.
        let control = api.lead.load().await?;
        if loaded.is_frozen() || loaded.owner_cluster() != Some(control.root().cluster_id)
            || loaded.fence().scheduler_term != control.root().scheduler.scheduler_term
        {
            return Err(unavailable());
        }
        let allowed = (control.root().scheduler.coordinator_node.is_none()
            && api.lead.new_run.load(Ordering::Acquire))
            || never_held(control.root());
        Ok::<_, protocol::ProtocolError>(EncodedResponse {
            status: 200,
            body: serde_json::to_vec(
                &json!({"fence":(!loaded.is_frozen()).then(|| loaded.fence()),"initialization_allowed":allowed}),
            )
            .map_err(|_| invalid())?,
        })
    }
    .await;
    response(result.unwrap_or_else(|e| encode_error(None, e)))
}

async fn submit_request(State(api): State<Arc<Api>>, request: Request) -> Response {
    if !http::bearer(
        request.headers(),
        &api.attached.local().prepared.auth.data_token,
    ) {
        return response(encode_error(None, failure(ErrorCode::Unauthorized)));
    }
    let context = match api.request_context(request.headers()) {
        Ok(context) => context,
        Err(error) => return response(encode_error(None, error)),
    };
    if request.uri().query().is_some() {
        return response(encode_error(None, invalid()));
    }

    if !crate::api::json_content_type(request.headers()) {
        return response(encode_error(None, invalid()));
    }
    let admitted = match api.submissions.try_admit() {
        Ok(admitted) => admitted,
        Err(error) => return response(encode_error(None, error)),
    };
    let (_client, disconnected) = oneshot::channel::<()>();
    let operation=admitted.spawn(move||async move{
        if !api.accepting.load(Ordering::Acquire){return Err(unavailable());}
        let _staging=api.pool.scheduler().charge_memory(0,(3*protocol::MAX_BODY_BYTES+protocol::MAX_DECODED_PAYLOAD_BYTES) as u64)?;
        let length=http::framing(request.headers(),protocol::MAX_BODY_BYTES,false)?.ok_or_else(invalid)?;
        let bytes=http::read_small(request.into_body(),length,time::now()+Duration::from_secs(30)).await?;
        let parsed=protocol::parse_request(&bytes)?;let id=parsed.request_id;drop(parsed);
        Ok(match api.submit(bytes, context, disconnected).await{
            Ok(record)=>EncodedResponse{status:202,body:serde_json::to_vec(&json!({"request_id":record.request_id,"run_id":record.run_id,"state":"queued"})).map_err(|_|invalid())?},
            Err(error)=>encode_error(Some(id),error),
        })
    });
    let result = match operation {
        Ok(operation) => operation.receive().await,
        Err(error) => Err(error),
    };
    response(result.unwrap_or_else(|error| encode_error(None, error)))
}
async fn receipt_request(
    State(api): State<Arc<Api>>,
    Path((run_id, request_id)): Path<(String, String)>,
    request: Request,
) -> Response {
    if !http::bearer(
        request.headers(),
        &api.attached.local().prepared.auth.data_token,
    ) {
        return response(encode_error(None, failure(ErrorCode::Unauthorized)));
    }
    let context = match api.request_context(request.headers()) {
        Ok(context) => context,
        Err(error) => return response(encode_error(None, error)),
    };
    if request.uri().query().is_some() {
        return response(encode_error(None, invalid()));
    }

    let (run_id, request_id) = match (Uuid::parse_str(&run_id), Uuid::parse_str(&request_id)) {
        (Ok(run), Ok(id)) => (run, id),
        _ => return response(encode_error(None, invalid())),
    };
    if request.uri().query().is_some() {
        return response(encode_error(Some(request_id), invalid()));
    }
    response(match api.lookup(run_id, request_id, context).await {
        Ok(receipt) => crate::api::response::encode_receipt(&receipt),
        Err(error) => encode_error(Some(request_id), error),
    })
}

async fn frame(stream: &mut UnixStream, end: Option<Instant>) -> Result<Vec<u8>> {
    crate::supervisor::frame(stream, end)
        .await
        .map_err(|error| {
            if error.kind() == std::io::ErrorKind::InvalidData {
                invalid()
            } else {
                unavailable()
            }
        })
}
async fn send(stream: &mut UnixStream, value: serde_json::Value, end: Instant) -> Result<()> {
    crate::supervisor::send(stream, &value, end)
        .await
        .map_err(|_| unavailable())
}
const INCOMPATIBLE: &str = "incompatible_cluster";
/// A startup refusal the supervisor reports as `incompatible_cluster`.
fn incompatible() -> protocol::ProtocolError {
    protocol::ProtocolError::new(
        ErrorCode::Conflict,
        INCOMPATIBLE,
        protocol::Outcome::NotApplied,
    )
}
fn is_incompatible(error: &protocol::ProtocolError) -> bool {
    error.code == ErrorCode::Conflict && error.message == INCOMPATIBLE
}
fn supervisor() -> Result<UnixStream> {
    crate::supervisor::open().map_err(|_| invalid())
}
pub async fn run_api(path: PathBuf) -> std::result::Result<(), &'static str> {
    run_api_configured(path, false).await
}
pub async fn run_api_with_cold_start(
    path: PathBuf,
    cold_start: bool,
) -> std::result::Result<(), &'static str> {
    run_api_configured(path, cold_start).await
}
pub async fn run_api_configured(
    path: PathBuf,
    cold_start: bool,
) -> std::result::Result<(), &'static str> {
    let channel = supervisor().map_err(|_| "protocol_error")?;
    let start = Start {
        cold: cold_start,
        ..Start::default()
    };
    run_api_on(path, channel, start, None).await
}
/// The API of a machine. `after` is the last run, if all of it has stopped.
pub(crate) async fn run_machine_api(
    path: PathBuf,
    channel: UnixStream,
    after: Option<Uuid>,
    seat: Seat,
) -> std::result::Result<(), &'static str> {
    let start = Start {
        cold: after.is_some(),
        after,
        new: false,
    };
    run_api_on(path, channel, start, Some(seat)).await
}
async fn run_api_on(
    path: PathBuf,
    mut channel: UnixStream,
    start: Start,
    seat: Option<Seat>,
) -> std::result::Result<(), &'static str> {
    let (pool, threads) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .map_err(|_| "startup_failed")?;
    let result = api_process(path, &mut channel, pool, start, seat).await;
    if let Err(error) = &result {
        let code = if is_incompatible(error) {
            "incompatible_cluster"
        } else {
            "startup_failed"
        };
        let _ = send(
            &mut channel,
            json!({"version":1,"type":"fatal","code":code}),
            time::now() + Duration::from_secs(2),
        )
        .await;
    }
    let joined = threads.shutdown().await.map_err(|_| "startup_failed");
    result.map_err(|_| "startup_failed").and(joined)
}
async fn await_catalog_startup(
    api: &Api,
    channel: &mut UnixStream,
    begins: bool,
    initial_deadline: Instant,
) -> Result<()> {
    // Additional APIs can route once an existing fenced scheduler is ready.
    let startup = async {
        loop {
            if api.lead.ownership().await.is_ok() {
                return Ok(());
            }
            if api.lead.after.is_some()
                && let Ok(catalog) = api.storage.load_table_namespace().await
            {
                api.lead.cold(catalog.fence());
            }
            if !begins && !api.lead.cold_start.load(Ordering::Acquire) && api.lead.look().await {
                return Ok(());
            }
            time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::pin!(startup);
    let mut seen = 0;
    let mut inactivity = initial_deadline;
    loop {
        let check_progress = (time::now() + Duration::from_secs(5)).min(inactivity);
        tokio::select! {
            result = &mut startup => return result,
            ready = channel.readable() => {
                match ready.and_then(|_| channel.try_read(&mut [0; 1])) {
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                    // The supervisor sends no data before readiness except to
                    // stop the child. EOF also cancels the outstanding walk.
                    _ => return Err(unavailable()),
                }
            }
            _ = time::sleep_until(check_progress) => {
                let current = api.lead.recovery_progress.lock().unwrap().changed;
                if current != seen {
                    seen = current;
                    inactivity = time::now() + Duration::from_secs(30);
                    send(
                        channel,
                        json!({"version":1,"type":"recovering","cluster_id":api.attached.root().cluster_id}),
                        deadline(),
                    ).await?;
                } else if time::now() >= inactivity {
                    return Err(unavailable());
                }
            }
        }
    }
}

async fn api_process(
    path: PathBuf,
    channel: &mut UnixStream,
    pool: WorkerPool,
    start: Start,
    seat: Option<Seat>,
) -> Result<()> {
    let startup_end = time::now() + Duration::from_secs(30);
    let init: Init =
        serde_json::from_slice(&frame(channel, Some(startup_end)).await?).map_err(|_| invalid())?;
    let provisioning = match (init.provisioning.as_str(), init.bridge.as_ref()) {
        ("external", None) if init.initial_policy.mode == "fixed" => Provisioning::External,
        ("managed", Some(bridge)) => {
            bridge.validate()?;
            Provisioning::Managed
        }
        _ => return Err(invalid()),
    };
    let policy_mode = match init.initial_policy.mode.as_str() {
        "fixed" => PolicyMode::Fixed,
        "autoscale" => PolicyMode::Autoscale,
        _ => return Err(invalid()),
    };
    if init.version != 1
        || init.kind != "init"
        || init.initial_policy.max_nodes > 1024
        || init.initial_policy.min_nodes > init.initial_policy.desired
        || init.initial_policy.desired > init.initial_policy.max_nodes
        || (policy_mode == PolicyMode::Fixed
            && (init.initial_policy.desired != init.initial_policy.min_nodes
                || init.initial_policy.desired != init.initial_policy.max_nodes))
        || (policy_mode == PolicyMode::Autoscale
            && (init.initial_policy.min_nodes == 0
                || init.initial_policy.desired != init.initial_policy.min_nodes))
    {
        return Err(invalid());
    }
    protocol::validate_identifier(&init.name)?;
    let on_machine = seat.is_some();
    let local = cpu(&pool, move |runtime| {
        let prepared = if on_machine {
            std::fs::read(&path)
                .map_err(|_| StartupError::InvalidConfig)
                .and_then(|bytes| composition::machine(&path, &bytes, startup_end.into_std()))
                .map(|(prepared, _)| prepared)
        } else {
            prepare_api(&path, startup_end.into_std())
        };
        prepared
            .and_then(|p| runtime.block_on(p.connect_async()))
            .map_err(|_| {
                eprintln!("nabedra-db: startup material invalid");
                invalid()
            })
    })
    .await?;
    let template = &local.prepared.input.value.template;
    let namespace = match &template.storage {
        super::configuration::Storage::Http(h) => {
            Namespace::new(&h.namespace).map_err(|_| invalid())?
        }
        super::configuration::Storage::S3(s) => {
            Namespace::new(&s.namespace).map_err(|_| invalid())?
        }
    };
    let client = match &seat {
        Some(seat) => seat.client(Service::Worker),
        None => HttpClient::new(local.prepared.tls.as_ref())?,
    };
    let process = ids::uuid_v4();
    let signer = Arc::new(Signer::api(
        local.prepared.input.value.cluster_id,
        process,
        &local.prepared.auth.admin_token,
    )?);
    enum Ingress {
        Own(TcpListener),
        Door(Streams),
    }
    let (listener, bound_url) = match &seat {
        Some(seat) => (
            Ingress::Door(seat.rooms.open(Service::Api)),
            seat.endpoint.clone(),
        ),
        None => {
            let listener = TcpListener::bind(&local.prepared.input.value.bind)
                .await
                .map_err(|_| unavailable())?;
            let scheme = if local.prepared.tls.is_some() {
                "https"
            } else {
                "http"
            };
            let address = listener.local_addr().map_err(|_| unavailable())?;
            (Ingress::Own(listener), format!("{scheme}://{address}"))
        }
    };
    // The connected backend must stay the same object used by attachment identity.
    let storage = Arc::new(Storage::new(local.backend.client.clone(), namespace));
    let initial = Control {
        version: CONTROL_VERSION,
        cluster_id: local.prepared.input.value.cluster_id,
        name: init.name.clone(),
        config: Config {
            generation: 2,
            storage_fingerprint: local.backend.storage.as_str().into(),
            auth_fingerprint: local.authentication.as_str().into(),
            template_fingerprint: template.fingerprint().map_err(|_| invalid())?,
            lifecycle_fingerprint: local.lifecycle.as_str().into(),
            worker_semantic_fingerprint: local.backend.worker.as_str().into(),
            adapter_contract: (provisioning == Provisioning::Managed)
                .then(|| "meshdb.callbacks.v1".into()),
        },
        provisioning,
        template: template.clone(),
        timing: local.prepared.input.value.lifecycle.clone(),
        revision: 1,
        change_id: ids::uuid_v4(),
        policy: Policy {
            revision: 1,
            mode: policy_mode,
            desired: init.initial_policy.desired,
            min_nodes: init.initial_policy.min_nodes,
            max_nodes: init.initial_policy.max_nodes,
        },
        controller: Controller {
            owner_id: None,
            epoch: 0,
            lease_state: LeaseState::Released,
            lease_until_ms: None,
            machine: None,
            cleaned_ms: None,
        },
        scheduler: Scheduler {
            coordinator_node: None,
            scheduler_term: 0,
            cooldown_until_ms: 0,
            backoff_until_ms: 0,
            failures: 0,
            low_since_ms: None,
        },
        admin_seq: 0,
        admin_head: None,
        nodes: vec![],
        intents: vec![],
    };
    let proposed_fence = crate::storage::CatalogFence {
        run_id: ids::uuid_v4(),
        scheduler_term: 1,
    };
    // Identity first: nothing is written to an existing database before it matches.
    let (attached, initialization_new) = cpu(&pool, {
        let storage = storage.clone();
        move |runtime| {
            runtime
                .block_on(attach_storage(
                    &storage,
                    &initial,
                    proposed_fence,
                    startup_end,
                    local,
                    &init.name,
                    provisioning,
                ))
                .map_err(|e| match e {
                    StartupError::IncompatibleCluster => incompatible(),
                    _ => {
                        eprintln!("nabedra-db: startup storage {e}");
                        unavailable()
                    }
                })
        }
    })
    .await?;
    // A machine has found out before whether the last run is over.
    if !start.cold
        && seat.is_none()
        && !initialization_new
        && !previous_run_reachable(&client, &signer, &storage, &pool, attached.root()).await
    {
        eprintln!(
            "nabedra-db: no worker of the previous run confirmed it is alive within 3 seconds \
             (stopped, unreachable or stalled). If every worker and API process of that run \
             has stopped, start again with --cold-start; otherwise retry"
        );
        return Err(unavailable());
    }
    let tls = crate::runtime::retained_tls(attached.local().prepared.tls.as_ref())?;
    let bridge = init.bridge;
    let data_coordination =
        crate::node::queue_runtime::coordination_capacity(&attached.root().template)?;
    let others = others::Machines::new(
        seat.clone(),
        client.clone(),
        signer.clone(),
        storage.clone(),
        pool.clone(),
    );
    let lead = Lead::new(
        storage.clone(),
        Some(pool.clone()),
        others,
        process,
        seat.as_ref().map(Seat::id),
        Start {
            new: initialization_new,
            ..start
        },
    );
    // What a process that stopped left behind.
    lead.owes_clean_up();
    let api = Arc::new(Api {
        bridge,
        attached,
        storage,
        pool,
        client,
        signer,
        lead,
        data: Executor::new(data_coordination, 0)?,
        controls: Executor::new(8, 0)?,
        submissions: Executor::new(16, 0)?,
        queue_exchanges: QueueExchanges::new(),
        stream_frontend: crate::api::stream::Frontend::new()?,
        accepting: AtomicBool::new(false),
        seat,
        asked: Mutex::new(time::now()),
        readiness: Mutex::new(None),
    });
    let authorizer = if api.bridge.is_some() {
        Some(
            TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|_| unavailable())?,
        )
    } else {
        None
    };
    let authorize_url = authorizer.as_ref().map(|l| {
        format!(
            "http://127.0.0.1:{}/private/v1/authorize",
            l.local_addr().unwrap().port()
        )
    });
    send(channel, json!({"version":1,"type":"prepared","cluster_id":api.attached.root().cluster_id,"bound_url":bound_url,"authorize_url":authorize_url}), startup_end).await?;
    let activate: Message =
        serde_json::from_slice(&frame(channel, Some(startup_end)).await?).map_err(|_| invalid())?;
    if activate.version != 1 || activate.kind != "activate" {
        return Err(invalid());
    }
    let (stop, mut renew_stop) = watch::channel(false);
    let renewal_interval = Duration::from_millis(api.attached.root().timing.renew_ms);
    let owner = api.clone();
    let renewal = task::spawn(async move {
        loop {
            tokio::select! {
                _ = renew_stop.changed() => break,
                () = owner.lead.tend(renewal_interval) => {}
            }
        }
    });
    let startup = await_catalog_startup(&api, channel, initialization_new, startup_end).await;
    if let Err(error) = startup {
        let _ = stop.send(true);
        let _ = renewal.await;
        return Err(error);
    }

    let authorizer = authorizer.map(|listener| {
        task::spawn(provider_runtime::authorizer(
            api.clone(),
            listener,
            stop.subscribe(),
        ))
    });
    let mut lane = 0;
    let maintenance = super::olap::MaintenanceCursor::lanes().map(|mut cursor| {
        let owner = api.clone();
        let mut maintenance_stop = stop.subscribe();
        let this = lane;
        lane += 1;
        task::spawn(async move {
            loop {
                tokio::select! {
                    _ = maintenance_stop.changed() => break,
                    _ = time::sleep(Duration::from_secs(2)) => {}
                }
                tokio::select! {
                    _ = maintenance_stop.changed() => break,
                    () = owner.lead.clean_page(this, &mut cursor) => {}
                }
            }
        })
    });
    let owner = api.clone();
    let mut repair_stop = stop.subscribe();
    let fence_repair = task::spawn(async move {
        loop {
            tokio::select! {
                _ = repair_stop.changed() => break,
                _ = time::sleep(renewal_interval.min(Duration::from_secs(1))) => {}
            }
            if owner.lead.in_order.load(Ordering::Acquire) {
                continue;
            }
            let _work = owner.lead.work.read().await;
            if let Ok(current) = owner.lead.owner() {
                tokio::select! {
                    _ = repair_stop.changed() => break,
                    _ = async {
                        if let Ok(loaded) = owner.lead.ensure_catalog_fence(current).await {
                            owner.probe_unassigned_holders(loaded).await;
                        }
                    } => {}
                }
            }
        }
    });
    let owner = api.clone();
    let mut registration_stop = stop.subscribe();
    let registrations = task::spawn(async move {
        while !*registration_stop.borrow() {
            if owner
                .lead
                .seen()
                .is_some_and(|root| !starting(&root).is_empty())
            {
                let _work = owner.lead.work.read().await;
                if owner.lead.leads()
                    && let Ok(loaded) = owner.lead.load().await
                {
                    owner.join_starting(loaded, &registration_stop).await;
                }
            }
            // Let an active warm queue copy publish or abort its seal before
            // stopping, while preventing another probe or retry on shutdown.
            tokio::select! { _ = registration_stop.changed() => break, _ = time::sleep(Duration::from_millis(250)) => {} }
        }
    });
    let owner = api.clone();
    let mut observation_stop = stop.subscribe();
    let observations = task::spawn(async move {
        let mut pace = Pace::new();
        loop {
            owner
                .lead
                .busy
                .store(owner.provider_waits(), Ordering::Release);
            if owner.lead.leads() {
                let _work = owner.lead.work.read().await;
                let _ = owner.lead.observe_losses().await;
                let revision = owner.lead.seen().map_or(0, |root| root.revision);
                if owner.was_asked() || !pace.rests(revision, false) {
                    pace.looks(revision, false);
                    let _ = owner.provider_tick().await;
                }
            }
            tokio::select! { _ = observation_stop.changed() => break, _ = time::sleep(Duration::from_millis(250)) => {} }
        }
    });
    let owner = api.clone();
    let mut news_stop = stop.subscribe();
    let news = task::spawn(async move {
        loop {
            tokio::select! { _ = news_stop.changed() => break, () = owner.hear() => {} }
        }
    });
    // The first readiness sample exists before the listener accepts a probe.
    let first = api.sample_readiness().await;
    *api.readiness.lock().unwrap() = Some((time::now(), first));
    let owner = api.clone();
    let mut readiness_stop = stop.subscribe();
    let sampler = task::spawn(async move {
        let mut pace = Pace::new();
        loop {
            tokio::select! { _ = readiness_stop.changed() => break, _ = time::sleep(READINESS_INTERVAL) => {} }
            let before = owner
                .readiness
                .lock()
                .unwrap()
                .is_some_and(|(_, ready)| ready);
            let asked = owner.was_asked();
            let Some(root) = owner.lead.seen() else {
                continue;
            };
            let there = root
                .scheduler
                .coordinator_node
                .is_none_or(|node| !owner.lead.others.looks_dead(node));
            let ready = if before && there && !asked && pace.rests(root.revision, before) {
                true
            } else {
                pace.looks(root.revision, before);
                owner.sample_readiness().await
            };
            *owner.readiness.lock().unwrap() = Some((time::now(), ready));
        }
    });
    api.accepting.store(true, Ordering::Release);
    let ready = send(channel, json!({"version":1,"type":"ready","cluster_id":api.attached.root().cluster_id,"bound_url":bound_url}), deadline()).await;
    let app = Router::new();
    #[cfg(any(test, feature = "olap-join-preview"))]
    let app = app.route(crate::api::join::PATH, post(collect_join));
    let app = app
        .route("/v1/operations", post(operations))
        .route(
            "/v1/cluster/operations",
            post(provider_runtime::cluster_operations),
        )
        .route("/v1/requests", post(submit_request))
        .route("/v1/requests/{run_id}/{request_id}", get(receipt_request))
        .route("/internal/v1/enroll", post(enroll))
        .route("/internal/v1/queue/run", get(run_initialization))
        .route("/health/live", get(|| async { "true" }))
        .route("/health/ready", get(readiness))
        .merge(crate::api::stream::routes::<Api>());
    let app = if api.seat.is_some() {
        app.route("/internal/v1/machine/{what}", post(machine::told))
    } else {
        app
    };
    let app = app.with_state(api.clone());
    let served = if ready.is_ok() {
        let stop = async {
            tokio::select! {
                _ = frame(channel, None) => {}
                // A machine stops its API itself, after its worker.
                _ = crate::runtime::shutdown_signal(), if api.seat.is_none() => {}
            }
            api.accepting.store(false, Ordering::Release);
            api.data.stop_accepting();
            api.controls.stop_accepting();
            api.submissions.stop_accepting();
            api.stream_frontend.stop_accepting();
        };
        match listener {
            Ingress::Own(listener) => crate::runtime::serve_router(listener, app, tls, stop).await,
            Ingress::Door(streams) => crate::network::serve_streams(streams, app, 64, stop).await,
        }
        .map_err(|_| unavailable())
    } else {
        ready
    };
    api.accepting.store(false, Ordering::Release);
    api.data.stop_accepting();
    api.controls.stop_accepting();
    api.submissions.stop_accepting();
    stop.send_replace(true);
    let (renewed, repaired, registered, observed, heard, sampled) = tokio::join!(
        renewal,
        fence_repair,
        registrations,
        observations,
        news,
        sampler
    );
    for lane in maintenance {
        let _ = lane.await;
    }
    api.data.drain().await;
    api.controls.drain().await;
    api.submissions.drain().await;
    api.stream_frontend.drain().await;
    renewed.map_err(|_| unavailable())?;
    repaired.map_err(|_| unavailable())?;
    registered.map_err(|_| unavailable())?;
    observed.map_err(|_| unavailable())?;
    heard.map_err(|_| unavailable())?;
    sampled.map_err(|_| unavailable())?;
    if let Some(authorizer) = authorizer {
        authorizer.await.map_err(|_| unavailable())??;
    }
    if api.seat.is_some() {
        let _ = api.lead.release_lease().await;
    }
    served
}

/// No node of this control root ever became a verified queue holder, so the
/// run has no queue to copy and no accepted request to lose.
fn never_held(root: &Control) -> bool {
    root.nodes
        .iter()
        .all(|n| n.registration != Registration::Verified && n.retired_incarnations.is_empty())
}
/// An authenticated readiness exchange addressed to the stored incarnation and
/// session of `node`. Only that worker process can sign the reply, so another
/// process listening on a reused address never counts. Bounded by `deadline`.
async fn holder_answers(
    client: &HttpClient,
    signer: &Signer,
    storage: &Arc<Storage<RuntimeStore>>,
    pool: &WorkerPool,
    root: &Control,
    node: &Node,
    deadline: Instant,
) -> bool {
    let challenge = ids::uuid_v4();
    let (Some(endpoint), Ok(initial)) = (
        node.endpoint.as_deref(),
        serde_json::to_vec(&json!({"version":1,"challenge":challenge})),
    ) else {
        return false;
    };
    let Ok(context) = signer.context(
        root,
        node,
        auth::Route::Readiness,
        auth::RequestIds::default(),
        initial,
    ) else {
        return false;
    };
    let exchange = http::small_exchange(client, signer, context, endpoint, storage, pool);
    match time::timeout_at(deadline, exchange).await {
        Ok(Ok(reply)) => reply
            .readiness()
            .is_some_and(|checked| checked.challenge() == challenge && checked.initialized()),
        _ => false,
    }
}
/// A run continues without `--cold-start` only while a worker that holds its
/// queue still proves it is alive. After a full stop none does, and a restart
/// would report ready to a scheduler that cannot serve. Bounded and read-only:
/// the first authenticated answer ends the wait.
async fn previous_run_reachable(
    client: &HttpClient,
    signer: &Signer,
    storage: &Arc<Storage<RuntimeStore>>,
    pool: &WorkerPool,
    root: &Control,
) -> bool {
    use futures_util::StreamExt;
    let members = crate::node::queue_runtime::members(root);
    if root.scheduler.scheduler_term == 0 || members.is_empty() {
        return true;
    }
    let deadline = time::now() + Duration::from_secs(3);
    let mut probes = root
        .nodes
        .iter()
        .filter(|n| members.contains(&n.node_id))
        .map(|node| holder_answers(client, signer, storage, pool, root, node, deadline))
        .collect::<futures_util::stream::FuturesUnordered<_>>();
    while let Some(live) = probes.next().await {
        if live {
            return true;
        }
    }
    false
}
const READINESS_INTERVAL: Duration = Duration::from_secs(2);
const READINESS_MAX_AGE: Duration = Duration::from_secs(5);
impl Api {
    /// One bounded, read-only readiness sample: the control root and the catalog
    /// load, the catalog is fenced at the term of the root, and when workers are
    /// ready the coordinator proves it is alive.
    async fn sample_readiness(&self) -> bool {
        let end = time::now() + Duration::from_secs(2);
        let check = async {
            if !self.lead.look().await {
                return None;
            }
            let root = &*self.lead.seen()?;
            match crate::node::queue_runtime::scheduler(root) {
                Ok(node) => holder_answers(
                    &self.client,
                    &self.signer,
                    &self.storage,
                    &self.pool,
                    root,
                    node,
                    end,
                )
                .await
                .then_some(()),
                // No coordinator to probe, so no data request can be served.
                // Ready only when the policy wants no workers (an
                // administration-only cluster).
                Err(_) => administration_only_ready(root).then_some(()),
            }
        };
        time::timeout_at(end, check).await.ok().flatten().is_some()
    }
}
/// Probes read the latest background sample and never wait on storage or a
/// worker, so frequent load-balancer probes hold no admission slot for long.
async fn readiness(State(api): State<Arc<Api>>) -> Response {
    // Never waits: an absent or stale sample answers "not ready" at once, so
    // probes never hold the admission slots that liveness and admin need.
    let sampled =
        (*api.readiness.lock().unwrap()).filter(|(at, _)| time::now() - *at <= READINESS_MAX_AGE);
    let ready = api.accepting.load(Ordering::Acquire) && sampled.is_some_and(|(_, ready)| ready);
    let mut response = Response::new(Body::from(if ready { "true" } else { "false" }));
    if !ready {
        *response.status_mut() = axum::http::StatusCode::SERVICE_UNAVAILABLE;
    }
    response
}
/// Readiness without a coordinator: only for a cluster whose policy wants no
/// workers. A cluster that wants workers is not ready until one coordinates,
/// because its first data request would fail.
fn administration_only_ready(root: &Control) -> bool {
    root.policy.desired == 0 && root.policy.min_nodes == 0
}

/// How often to look again at something that says by itself when it changes. The longer nothing
/// has changed the longer the next look can wait.
struct Pace {
    revision: u64,
    good: bool,
    since: Instant,
    looked: Instant,
}
impl Pace {
    fn new() -> Self {
        Self {
            revision: 0,
            good: false,
            since: time::now(),
            looked: time::now(),
        }
    }
    fn rests(&self, revision: u64, good: bool) -> bool {
        let pause = if good {
            LOOK_ANYWAY
        } else {
            (time::elapsed(self.since) / 10).min(LOOK_ANYWAY)
        };
        self.revision == revision && self.good == good && time::elapsed(self.looked) < pause
    }
    fn looks(&mut self, revision: u64, good: bool) {
        if self.revision != revision || self.good != good {
            (self.revision, self.good) = (revision, good);
            self.since = time::now();
        }
        self.looked = time::now();
    }
}
/// How long after a request the answers to it still decide whether the cluster is ready.
const BUSY: Duration = Duration::from_secs(10);

impl Api {
    fn is_asked(&self) {
        *self.asked.lock().unwrap() = time::now();
    }
    fn was_asked(&self) -> bool {
        time::elapsed(*self.asked.lock().unwrap()) < BUSY
    }

    /// One turn of listening for what the other machines say. It asks the bucket only after news.
    async fn hear(&self) {
        let Some(seat) = &self.seat else {
            time::sleep(others::PROBE).await;
            if let Some(root) = self.lead.seen() {
                self.lead.others.probe(&root).await;
            }
            return;
        };
        let mut news = seat.directory.news();
        let _ = news.changed().await;
        // Machines that fail together are one piece of news.
        time::sleep(Duration::from_millis(500)).await;
        let _ = self.lead.load().await;
    }
}

#[cfg(test)]
mod queue_response_tests {
    use super::*;
    use nabedra_rt::ids;
    #[test]
    fn u02_q05_follower_api_attaches_only_to_live_matching_authority() {
        let mut controller = Controller {
            owner_id: Some(ids::uuid_v4()),
            epoch: 3,
            lease_state: LeaseState::Held,
            lease_until_ms: Some(2000),
        };
        let fence = crate::storage::CatalogFence {
            run_id: ids::uuid_v4(),
            scheduler_term: 7,
        };
        assert!(follower_ready(&controller, 7, Some(fence), 1000, false));
        assert!(!follower_ready(&controller, 7, Some(fence), 1000, true));
        assert!(!follower_ready(&controller, 8, Some(fence), 1000, false));
        assert!(!follower_ready(&controller, 7, None, 1000, false));
        assert!(!follower_ready(&controller, 0, Some(fence), 1000, false));
        assert!(!follower_ready(&controller, 7, Some(fence), 2000, false));
        controller.lease_state = LeaseState::Released;
        assert!(!follower_ready(&controller, 7, Some(fence), 1000, false));
        controller.lease_state = LeaseState::Held;
        controller.owner_id = None;
        assert!(!follower_ready(&controller, 7, Some(fence), 1000, false));
    }
    fn with_endpoint(endpoint: &str) -> Control {
        let mut root = crate::node::queue_runtime::fixture_root(2);
        for node in &mut root.nodes {
            node.endpoint = Some(endpoint.into());
        }
        root
    }
    #[tokio::test]
    async fn restart_without_cold_start_needs_an_authenticated_worker_of_the_previous_run() {
        let client = HttpClient::new(None).unwrap();
        let f = crate::cluster::attachment::tests::Fixture::new();
        let local = f.ready(&f.input());
        let storage = Arc::new(Storage::new(
            local.backend.client.clone(),
            Namespace::new("test").unwrap(),
        ));
        let signer = Signer::api(ids::uuid_v4(), ids::uuid_v4(), &"A".repeat(43)).unwrap();
        let (pool, threads) = WorkerPool::start(
            NonZeroUsize::new(1).unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let (c, s, st, p) = (&client, &signer, &storage, &pool);
        let reachable =
            move |root: Control| async move { previous_run_reachable(c, s, st, p, &root).await };
        // Full stop: the run's queue holders no longer answer.
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = closed.local_addr().unwrap();
        drop(closed);
        let stopped = with_endpoint(&format!("http://{address}"));
        let began = time::now();
        assert!(!reachable(stopped.clone()).await);
        assert!(time::now() - began < Duration::from_secs(4));
        // A reused address: another process answers 200 on every route. It
        // cannot sign as the stored worker session, so it never counts.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let impostor = Router::new().fallback(|| async { "true" });
        let server = task::spawn(async move { axum::serve(listener, impostor).await });
        assert!(!reachable(with_endpoint(&format!("http://{address}"))).await);
        server.abort();
        // No previous queue holder: nothing to lose.
        assert!(reachable(crate::node::queue_runtime::fixture_root(0)).await);
        let mut fresh = stopped.clone();
        fresh.scheduler.scheduler_term = 0;
        assert!(reachable(fresh).await);
        drop(pool);
        threads.shutdown().await.unwrap();
    }
    #[test]
    fn a_cluster_that_wants_workers_is_not_ready_without_a_coordinator() {
        let process = ids::uuid_v4();
        let mut root = crate::node::queue_runtime::fixture_root(0);
        root.controller.owner_id = Some(process);
        // The README path: fixed policy with one local worker, none joined yet.
        root.policy.desired = 1;
        root.policy.min_nodes = 1;
        root.policy.max_nodes = 1;
        assert!(!administration_only_ready(&root, process));
        // An administration-only cluster is ready in its controller only.
        root.policy.desired = 0;
        root.policy.min_nodes = 0;
        root.policy.max_nodes = 0;
        assert!(administration_only_ready(&root, process));
        assert!(!administration_only_ready(&root, ids::uuid_v4()));
    }
    #[test]
    fn readiness_requires_live_authority_fenced_catalog_and_coordinator() {
        let mut root = crate::node::queue_runtime::fixture_root(2);
        root.controller = Controller {
            owner_id: Some(ids::uuid_v4()),
            epoch: 1,
            lease_state: LeaseState::Held,
            lease_until_ms: Some(2000),
        };
        let fence = Some(crate::storage::CatalogFence {
            run_id: ids::uuid_v4(),
            scheduler_term: 1,
        });
        assert!(serving(&root, fence, 1000));
        assert!(!serving(&root, fence, 2000));
        assert!(!serving(&root, None, 1000));
        let mut stale = fence;
        stale.as_mut().unwrap().scheduler_term = 2;
        assert!(!serving(&root, stale, 1000));
        let mut lost = root.clone();
        lost.nodes[0].state = NodeState::Lost;
        assert!(!serving(&lost, fence, 1000));
        let mut empty = crate::node::queue_runtime::fixture_root(0);
        empty.controller = root.controller.clone();
        assert!(serving(&empty, fence, 1000));
    }
    #[test]
    fn r01_r03_joiner_without_scheduler_is_not_published_ready() {
        let joiner = |root: &mut Control| {
            let mut node = root.nodes[0].clone();
            node.node_id = Uuid::from_u128(99);
            node.state = NodeState::Starting;
            node.registration = Registration::Registered;
            root.nodes.push(node);
        };
        // A owns the queue; B and C hold copies; D is starting.
        let mut root = crate::node::queue_runtime::fixture_root(3);
        joiner(&mut root);
        assert!(matches!(
            join_requirement(&root),
            Ok(JoinRequirement::Copy(node)) if node.node_id == Uuid::from_u128(10)
        ));
        // The owner's loss is published but the coordinator is not yet
        // reassigned. B and C still hold every accepted request: D must wait.
        root.nodes[0].state = NodeState::Lost;
        assert!(join_requirement(&root).is_err());
        // No holder is left: the first enrollment of a run may publish.
        for node in &mut root.nodes[1..3] {
            node.state = NodeState::Lost;
        }
        assert!(matches!(
            join_requirement(&root),
            Ok(JoinRequirement::FirstEnrollment)
        ));
        let mut fresh = crate::node::queue_runtime::fixture_root(0);
        joiner_into_empty(&mut fresh);
        assert!(matches!(
            join_requirement(&fresh),
            Ok(JoinRequirement::FirstEnrollment)
        ));
    }
    fn joiner_into_empty(root: &mut Control) {
        let mut node = crate::node::queue_runtime::fixture_root(1).nodes[0].clone();
        node.state = NodeState::Starting;
        node.registration = Registration::Registered;
        root.nodes.push(node);
    }
    #[test]
    fn q04_t04_post_accept_lookup_failure_preserves_identity_and_unknown_outcome() {
        let id = ids::uuid_v4();
        let encoded = route_failure(id, true, http::failure(ErrorCode::LimitExceeded));
        let value: serde_json::Value = serde_json::from_slice(&encoded.body).unwrap();
        assert_eq!(encoded.status, 503);
        assert_eq!(value["request_id"], id.to_string());
        assert_eq!(value["error"]["code"], "outcome_unknown");
        assert_eq!(value["error"]["outcome"], "unknown");
        let encoded = route_failure(id, false, http::failure(ErrorCode::Overloaded));
        assert_eq!(encoded.status, 429);
        let value: serde_json::Value = serde_json::from_slice(&encoded.body).unwrap();
        assert_eq!(value["error"]["outcome"], "not_applied");
    }

    #[tokio::test(start_paused = true)]
    async fn q02_queue_exchanges_have_independent_bounded_lanes() {
        let exchanges = QueueExchanges::new();
        let submits = exchanges.submits.try_acquire_many(8).unwrap();
        let lookup = exchanges.acquire(false).await.unwrap();
        let lookups = exchanges.lookups.try_acquire_many(3).unwrap();
        let start = time::now();

        let (submit, lookup_wait) = tokio::join!(exchanges.acquire(true), exchanges.acquire(false));
        assert_eq!(submit.unwrap_err().code, ErrorCode::Overloaded);
        assert_eq!(lookup_wait.unwrap_err().code, ErrorCode::Overloaded);
        assert_eq!(time::now() - start, Duration::from_secs(5));

        drop((submits, lookup, lookups));
        assert!(exchanges.acquire(true).await.is_ok());
        assert!(exchanges.acquire(false).await.is_ok());
    }

    #[tokio::test]
    async fn u02_q02_preadmission_overload_is_definite_on_api_and_worker() {
        use super::super::attachment::tests::{Fixture, candidate, store};
        use std::sync::atomic::{AtomicU16, AtomicUsize};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let fixture = Fixture::new();
        let mut input = fixture.input();
        input["storage"]["options"]["base_url"] = json!(endpoint);
        let local = fixture.ready(&input);
        let storage = Arc::new(Storage::new(
            local.backend.client.clone(),
            Namespace::new("owned").unwrap(),
        ));
        let mut root = candidate(&local, false);
        let mut node = crate::node::queue_runtime::fixture_root(1).nodes.remove(0);
        node.endpoint = Some(endpoint);
        root.scheduler.coordinator_node = Some(node.node_id);
        root.scheduler.scheduler_term = 1;
        root.policy.desired = 1;
        root.policy.min_nodes = 1;
        root.policy.max_nodes = 1;
        root.nodes.push(node);
        let loaded = store(Some(&root)).load_control(deadline()).await.unwrap();
        let attached = crate::cluster::attachment::check_attach(
            loaded,
            local,
            "Fleet_1",
            Provisioning::External,
        )
        .unwrap();
        let root_bytes = root.encode().unwrap();
        let peer_status = Arc::new(AtomicU16::new(429));
        let status = peer_status.clone();
        let peer_requests = Arc::new(AtomicUsize::new(0));
        let requests = peer_requests.clone();
        let peer = Router::new()
            .route(
                "/v1/objects/owned/cluster/control.json",
                get(move || {
                    let bytes = root_bytes.clone();
                    async move {
                        Response::builder()
                            .header("etag", "\"fixture\"")
                            .body(Body::from(bytes))
                            .unwrap()
                    }
                }),
            )
            .route(
                "/internal/v1/queue",
                post(move || {
                    requests.fetch_add(1, Ordering::SeqCst);
                    let status = status.load(Ordering::SeqCst);
                    async move {
                        Response::builder()
                            .status(status)
                            .body(Body::empty())
                            .unwrap()
                    }
                }),
            );
        let peer = task::spawn(async move { axum::serve(listener, peer).await.unwrap() });
        let (pool, threads) =
            WorkerPool::start(NonZeroUsize::MIN, tokio::runtime::Handle::current()).unwrap();
        let process = ids::uuid_v4();
        let signer = Signer::api(
            root.cluster_id,
            process,
            &attached.local().prepared.auth.admin_token,
        )
        .unwrap();
        let api = Arc::new(Api {
            bridge: None,
            attached,
            storage,
            pool,
            client: HttpClient::new(None).unwrap(),
            signer: Arc::new(signer),
            process,
            guard: Mutex::new(OwnershipGuard::new(process)),
            changes: tokio::sync::Mutex::new(()),
            catalog_recovery: tokio::sync::Mutex::new(()),
            recovery_progress: Mutex::new(RecoveryProgress::default()),
            observations: Arc::new(Mutex::new(Observations::new(process, time::now()))),
            status_observations: Mutex::new(Observations::new(process, time::now())),
            data: Executor::new(1, 0).unwrap(),
            controls: Executor::new(1, 0).unwrap(),
            submissions: Executor::new(1, 0).unwrap(),
            queue_exchanges: QueueExchanges::new(),
            stream_frontend: crate::api::stream::Frontend::new().unwrap(),
            accepting: AtomicBool::new(true),
            cold_start: AtomicBool::new(false),
            cold_fence: Mutex::new(None),
            after: None,
            seat: None,
            authority_epoch: AtomicU64::new(0),
            new_run: AtomicBool::new(false),
            member_lost: AtomicBool::new(false),
            lease_ends: AtomicU64::new(0),
            readiness: Mutex::new(None),
        });
        let request = |body: Body, length: usize| {
            Request::builder()
                .method("POST")
                .uri("/v1/operations")
                .header(
                    "authorization",
                    format!("Bearer {}", api.attached.local().prepared.auth.data_token),
                )
                .header("content-type", "application/json")
                .header("content-length", length)
                .body(body)
                .unwrap()
        };
        let error = |response: Response| async {
            let status = response.status().as_u16();
            let bytes = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            (
                status,
                value["request_id"].clone(),
                value["error"]["code"].clone(),
                value["error"]["outcome"].clone(),
            )
        };
        let occupied = api.data.try_admit().unwrap();
        let unread = Body::from_stream(futures_util::stream::poll_fn(
            |_| -> std::task::Poll<Option<std::result::Result<bytes::Bytes, std::io::Error>>> {
                panic!("a saturated synchronous executor must not poll the body")
            },
        ));
        let saturated = error(operations(State(api.clone()), request(unread, 1)).await).await;
        drop(occupied);

        let id = ids::uuid_v4();
        let read =
            serde_json::to_vec(&json!({"request_id":id,"operation":"table.list","payload":{}}))
                .unwrap();
        let write = serde_json::to_vec(&json!({"request_id":id,"operation":"table.create","payload":{"name":"table","schema":{"id":"int64"},"key":"id","format":"parquet"}})).unwrap();
        let read_overload = error(
            operations(
                State(api.clone()),
                request(Body::from(read.clone()), read.len()),
            )
            .await,
        )
        .await;
        let write_overload = error(
            operations(
                State(api.clone()),
                request(Body::from(write.clone()), write.len()),
            )
            .await,
        )
        .await;
        peer_status.store(503, Ordering::SeqCst);
        let lost_read = error(
            operations(
                State(api.clone()),
                request(Body::from(read.clone()), read.len()),
            )
            .await,
        )
        .await;
        let mut receipt_submit = request(Body::from(read.clone()), read.len());
        *receipt_submit.uri_mut() = "/v1/requests".parse().unwrap();
        let lost_receipt = error(submit_request(State(api.clone()), receipt_submit).await).await;
        let rejected_read = (
            503,
            json!(id),
            json!("storage_unavailable"),
            json!("not_applied"),
        );
        assert_eq!(
            (lost_read, lost_receipt),
            (rejected_read.clone(), rejected_read)
        );
        let lost_reply = error(
            operations(
                State(api.clone()),
                request(Body::from(write.clone()), write.len()),
            )
            .await,
        )
        .await;

        // A full user receipt lane must still let provider drain progress.
        let lookups = api.queue_exchanges.lookups.try_acquire_many(4).unwrap();
        let Err(control) = api
            .queue_call(crate::node::queue_runtime::Command::Stats)
            .await
        else {
            panic!("expected the peer's injected control failure");
        };
        assert_eq!(control.code, ErrorCode::StorageUnavailable);
        drop(lookups);

        let submits = api.queue_exchanges.submits.try_acquire_many(8).unwrap();
        let requests_before = peer_requests.load(Ordering::SeqCst);
        let (client, disconnected) = oneshot::channel::<()>();
        let submitting = api.submit(read, None, disconnected);
        let mut submitting = std::pin::pin!(submitting);
        assert!(futures_util::poll!(&mut submitting).is_pending());
        drop(client);
        let Err(canceled) = submitting.await else {
            panic!("disconnected submission acquired a permit");
        };
        assert_eq!(canceled.code, ErrorCode::StorageUnavailable);
        assert_eq!(peer_requests.load(Ordering::SeqCst), requests_before);
        drop(submits);

        peer.abort();
        let _ = peer.await;
        threads.shutdown().await.unwrap();
        assert_eq!(
            (saturated, read_overload, write_overload, lost_reply),
            (
                (
                    429,
                    serde_json::Value::Null,
                    json!("overloaded"),
                    json!("not_applied")
                ),
                (429, json!(id), json!("overloaded"), json!("not_applied")),
                (429, json!(id), json!("overloaded"), json!("not_applied")),
                (503, json!(id), json!("outcome_unknown"), json!("unknown")),
            ),
        );
    }
}
