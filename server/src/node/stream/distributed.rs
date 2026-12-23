//! Signed stream traffic, all-ready installation, and sealed join handoff.
use super::{
    Authority, Dependency, Driver, Entry, FENCE_READ_BYTES, Key, ReadFence, Registry, Source,
    Stored, Version, call_fenced, check_commit, now_ms, record_bytes,
    state::{MAX_IDENTITIES, MAX_RECORD_BYTES, Recovery, RecoveryView},
    wire::{self, Batch, Capabilities, Error, Format, Opened, Reply, Request, SnapshotOpened},
};
use crate::{
    api::response::EncodedResponse,
    cluster::{
        member::{Node, NodeState, Registration},
        state::Control,
    },
    node::{
        http,
        queue_runtime::{BootstrapProgress, JoinBase, JoinReset, members, scheduler},
        queue_transport,
        runtime::Worker,
    },
    protocol::{Operation, ProtocolError},
    scheduling::{MemoryCharge, ResourceScheduler},
    storage::{LoadedTableNamespace, ReaderPin, RuntimeStore, context::RequestContext},
    worker_pool::WorkerPool,
};
use axum::{
    body::Body,
    extract::State,
    http::{Request as HttpRequest, Response},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::sync::OwnedSemaphorePermit;
use uuid::Uuid;

pub(crate) const PATH: &str = "/internal/v1/streams";
const CONTROL_REPLY_BYTES: usize = 16 << 10;
const CONTROL_REQUEST_BYTES: usize = wire::MAX_REQUEST_BYTES + (64 << 10);
const TRANSACTION_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_RECOVERY_KEY_BYTES: usize = 4 << 10;
const RECOVERY_CURSOR_BYTES: u64 = (4 * MAX_RECOVERY_KEY_BYTES) as u64;

fn ready_stream_worker(node: &Node) -> bool {
    node.state == NodeState::Ready && node.registration == Registration::Verified
}

fn stream_recovery_view(authority: Authority, root: &Control) -> RecoveryView {
    let mut ready = Sha256::new();
    for node in root.nodes.iter().filter(|node| ready_stream_worker(node)) {
        ready.update(node.node_id.as_bytes());
        ready.update(node.incarnation.unwrap_or_default().as_bytes());
        ready.update(
            node.session
                .as_ref()
                .map_or(Uuid::nil(), |session| session.id)
                .as_bytes(),
        );
    }
    RecoveryView {
        run: authority.run,
        term: authority.term,
        ready: ready.finalize().into(),
    }
}

fn charge_stream_staging(
    control: &ResourceScheduler,
    working: &ResourceScheduler,
    bytes: u64,
) -> Result<MemoryCharge, ProtocolError> {
    control
        .charge_memory(0, bytes)
        .or_else(|_| working.charge_memory(0, bytes))
        .map_err(|_| wire::overloaded())
}

fn plan_read_bytes(wire_bytes: usize) -> u64 {
    // A stream record may contain a large manifest. Only the plan inside it, which is bounded,
    // takes this much.
    (wire_bytes.min(wire::MAX_REQUEST_BYTES) * nabedra_protocol::plan::PLAN_READ_FACTOR) as u64
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "command",
    content = "payload",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum Command {
    StreamRequest {
        request: Request,
        context: Option<RequestContext>,
        delivery: Option<Uuid>,
    },
    StreamInstall {
        entry: Box<Entry>,
    },
    /// The rest of a result that the machine which read it can't keep, as it isn't the coordinator.
    StreamKeep {
        entry: Box<Entry>,
    },
    StreamReset {
        run: Uuid,
        /// The control-root base of the join that sends this reset.
        base: JoinBase,
    },
    StreamPage {
        run: Uuid,
        after: Option<Key>,
    },
    StreamRelease {
        token: Uuid,
        renew: bool,
    },
}
impl Command {
    fn name(&self) -> &'static str {
        match self {
            Self::StreamRequest { .. } => "stream_request",
            Self::StreamInstall { .. } => "stream_install",
            Self::StreamKeep { .. } => "stream_keep",
            Self::StreamReset { .. } => "stream_reset",
            Self::StreamPage { .. } => "stream_page",
            Self::StreamRelease { .. } => "stream_release",
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "payload",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum ControlReply {
    Capabilities(Capabilities),
    Opened(Opened),
    SnapshotOpened(SnapshotOpened),
    Eof { expires_at: u64 },
    Closed,
    Error { error: Error },
    Installed,
    Released,
    Page { entry: Option<Box<Entry>> },
}
enum WorkerReply {
    Control(ControlReply),
    Batch(Batch),
}

struct StagedReply {
    reply: ControlReply,
    _charge: MemoryCharge,
}

enum StreamPage {
    Entry(Box<Entry>, MemoryCharge),
    End,
}

impl WorkerReply {
    fn from_served(reply: Reply, fence: Option<&ReadFence>) -> Self {
        match reply {
            Reply::Capabilities(value) => Self::Control(ControlReply::Capabilities(value)),
            Reply::Opened(value) => Self::Control(ControlReply::Opened(value)),
            Reply::SnapshotOpened(value) => Self::Control(ControlReply::SnapshotOpened(value)),
            Reply::Batch(batch) => Self::Batch(batch),
            Reply::Eof => Self::Control(ControlReply::Eof {
                expires_at: fence.expect("EOF has a stream fence").expires_at,
            }),
            Reply::Closed => Self::Control(ControlReply::Closed),
        }
    }
}

pub(crate) async fn remote(
    client: &http::HttpClient,
    signer: &http::Signer,
    root: &Control,
    request: Request,
    context: Option<RequestContext>,
    check_authority: impl std::future::Future<Output = Result<(), ProtocolError>>,
) -> Result<Reply, Error> {
    let node = scheduler(root)?;
    let delivery = matches!(request, Request::Batch { .. }).then(nabedra_rt::ids::uuid_v4);
    let command = Command::StreamRequest {
        request,
        context,
        delivery,
    };
    let response_cap = if delivery.is_some() {
        crate::engine::plan::ROW_BYTES
    } else {
        CONTROL_REPLY_BYTES
    };
    let reply = exchange(client, signer, root, node, &command, response_cap, |_| {
        Ok(())
    })
    .await;
    if let (Err(_), Some(token)) = (&reply, delivery) {
        let _ =
            nabedra_rt::time::timeout(Duration::from_secs(2), release(client, signer, root, token))
                .await;
    }
    let (reply, ()) = reply?;
    let expires_at = match &reply {
        WorkerReply::Control(ControlReply::Opened(value)) => Some(value.expires_at),
        WorkerReply::Control(ControlReply::SnapshotOpened(value)) => Some(value.expires_at),
        WorkerReply::Control(ControlReply::Eof { expires_at }) => Some(*expires_at),
        WorkerReply::Batch(batch) => Some(batch.expires_at),
        _ => None,
    };
    if let Some(expires_at) = expires_at {
        let accepted = check_authority.await.map_err(Error::from).and_then(|()| {
            if now_ms() < expires_at {
                Ok(())
            } else {
                Err(Error::expired())
            }
        });
        if let Err(error) = accepted {
            if let Some(token) = delivery {
                let _ = nabedra_rt::time::timeout(
                    Duration::from_secs(2),
                    release(client, signer, root, token),
                )
                .await;
            }
            return Err(error);
        }
    }
    match reply {
        WorkerReply::Control(ControlReply::Capabilities(value)) => Ok(Reply::Capabilities(value)),
        WorkerReply::Control(ControlReply::Opened(value)) => Ok(Reply::Opened(value)),
        WorkerReply::Control(ControlReply::SnapshotOpened(value)) => {
            Ok(Reply::SnapshotOpened(value))
        }
        WorkerReply::Control(ControlReply::Eof { .. }) => Ok(Reply::Eof),
        WorkerReply::Control(ControlReply::Closed) => Ok(Reply::Closed),
        WorkerReply::Control(ControlReply::Error { error }) => Err(error),
        WorkerReply::Batch(mut batch) if delivery.is_some() => {
            batch.release = delivery;
            Ok(Reply::Batch(batch))
        }
        _ => Err(wire::invalid().into()),
    }
}

pub(crate) async fn release(
    client: &http::HttpClient,
    signer: &http::Signer,
    root: &Control,
    token: Uuid,
) -> Result<(), ProtocolError> {
    settle_delivery(client, signer, root, token, false).await
}

pub(crate) async fn renew(
    client: &http::HttpClient,
    signer: &http::Signer,
    root: &Control,
    token: Uuid,
) -> Result<(), ProtocolError> {
    settle_delivery(client, signer, root, token, true).await
}

async fn settle_delivery(
    client: &http::HttpClient,
    signer: &http::Signer,
    root: &Control,
    token: Uuid,
    renew: bool,
) -> Result<(), ProtocolError> {
    let node = scheduler(root)?;
    let (reply, ()) = exchange(
        client,
        signer,
        root,
        node,
        &Command::StreamRelease { token, renew },
        CONTROL_REPLY_BYTES,
        |_| Ok(()),
    )
    .await?;
    match reply {
        WorkerReply::Control(ControlReply::Released) => Ok(()),
        _ => Err(wire::unavailable()),
    }
}

async fn exchange<T>(
    client: &http::HttpClient,
    signer: &http::Signer,
    root: &Control,
    node: &Node,
    command: &Command,
    response_cap: usize,
    reserve_reply: impl FnOnce(usize) -> Result<T, ProtocolError>,
) -> Result<(WorkerReply, T), ProtocolError> {
    let cap = match command {
        Command::StreamInstall { .. } | Command::StreamKeep { .. } => MAX_RECORD_BYTES + 4096,
        _ => CONTROL_REQUEST_BYTES,
    };
    let length = queue_transport::encoded_len(command, cap)?;
    let bytes = queue_transport::encode_exact(command, length)?;
    let (bytes, charge) = queue_transport::exchange_accounted(
        client,
        signer,
        root,
        node,
        bytes,
        response_cap.saturating_add(wire::BATCH_FRAME_PREFIX_BYTES),
        None,
        reserve_reply,
    )
    .await?;
    let Some(&marker) = bytes.first() else {
        return Err(wire::invalid());
    };
    let reply = match marker {
        0 => {
            WorkerReply::Control(serde_json::from_slice(&bytes[1..]).map_err(|_| wire::invalid())?)
        }
        1..=4 if bytes.len() > wire::BATCH_FRAME_PREFIX_BYTES => WorkerReply::Batch(Batch {
            expires_at: u64::from_be_bytes(
                bytes[1..wire::BATCH_FRAME_PREFIX_BYTES].try_into().unwrap(),
            ),
            bytes: Bytes::from(bytes).slice(wire::BATCH_FRAME_PREFIX_BYTES..),
            format: if marker % 2 == 1 {
                Format::Rows
            } else {
                Format::Arrow
            },
            release: None,
            last: marker > 2,
        }),
        _ => return Err(wire::invalid()),
    };
    Ok((reply, charge))
}

#[derive(Clone)]
struct WorkerDriver(Arc<Worker>, u64);
impl Driver for WorkerDriver {
    type Store = RuntimeStore;

    fn registry(&self) -> &Arc<Registry> {
        &self.0.queue.streams
    }
    fn pool(&self) -> &WorkerPool {
        &self.0.cpu
    }

    fn protection_owner(
        &self,
        authority: Authority,
    ) -> Result<crate::storage::StreamProtectionOwner, ProtocolError> {
        let signer = self.0.signer.sender();
        Ok(crate::storage::StreamProtectionOwner {
            run: authority.run,
            term: authority.term,
            incarnation: signer.incarnation().ok_or_else(wire::unavailable)?,
            session: signer.session_id().ok_or_else(wire::unavailable)?,
        })
    }

    async fn authority(&self) -> Result<Authority, ProtocolError> {
        if self.registry().stopped.load(Ordering::Acquire) {
            return Err(wire::unavailable());
        }
        let (authority, root) = self.0.stream_authority().await?;
        if authority.term != self.1 {
            return Err(wire::unavailable());
        }
        self.0
            .ensure_stream_recovered(stream_recovery_view(authority, &root))
            .await?;
        Ok(authority)
    }

    async fn source(
        &self,
        context: Option<RequestContext>,
    ) -> Result<Source<RuntimeStore>, ProtocolError> {
        let stage = match context {
            Some(context) => {
                let grant = self.0.open_database(context).await?;
                Source::Worker {
                    storage: grant.storage(),
                    database: Some(grant),
                }
            }
            None if self.0.ready.prepared.input.value.template.mode.is_fixed() => Source::Worker {
                storage: self.0.storage.clone(),
                database: None,
            },
            None => return Err(wire::unauthorized()),
        };
        Ok(stage)
    }

    async fn namespace(
        &self,
        source: &Source<RuntimeStore>,
    ) -> Result<LoadedTableNamespace, ProtocolError> {
        let root = self.0.root().await?;
        if let Source::Worker {
            database: Some(grant),
            ..
        } = source
        {
            self.0.owned_namespace(&root, grant).await
        } else {
            self.0
                .storage
                .load_table_namespace()
                .await
                .map_err(|_| wire::unavailable())
        }
    }

    async fn commit(
        &self,
        authority: Authority,
        entry: Entry,
        previous: Option<Version>,
        dependency: Option<Dependency>,
    ) -> Result<Arc<Stored>, Error> {
        let _change =
            nabedra_rt::time::timeout(TRANSACTION_TIMEOUT, self.0.queue.lock_stream_changes())
                .await
                .map_err(|_| wire::unavailable())?;
        let (observed, root) = self.0.stream_authority().await?;
        if observed.run != authority.run {
            return Err(Error::abandoned());
        }
        let view = stream_recovery_view(observed, &root);
        if observed.term != authority.term || !self.registry().recovered(view) {
            return Err(wire::unavailable().into());
        }
        check_commit(
            self.registry(),
            &entry,
            previous,
            dependency.as_ref(),
            now_ms(),
        )?;
        let bytes = record_bytes(&entry)?;
        let stored = self
            .registry()
            .install_fenced(
                observed,
                entry,
                Some(previous),
                bytes,
                self.pool().scheduler(),
                now_ms(),
            )?
            .ok_or_else(Error::expired)?;
        let own = self
            .0
            .signer
            .sender()
            .node_id()
            .ok_or_else(wire::unavailable)?;
        let ready = members(&root);
        // Transfer to every holder concurrently: the critical section under
        // the stream change lock is one round trip, not one per holder
        // (OLAPS-2). The reply still waits for every acknowledgement.
        let install = async {
            let transfers = futures_util::future::join_all(
                root.nodes
                    .iter()
                    .filter(|node| node.node_id != own && ready.contains(&node.node_id))
                    .map(|node| self.0.transfer_stream(&root, node, &stored, false)),
            )
            .await;
            transfers
                .into_iter()
                .collect::<Result<Vec<()>, ProtocolError>>()?;
            Ok::<(), ProtocolError>(())
        };
        nabedra_rt::time::timeout(TRANSACTION_TIMEOUT, install)
            .await
            .map_err(|_| wire::unavailable())??;
        let (current, fresh) = self.0.stream_authority().await?;
        if current.run != observed.run {
            return Err(Error::abandoned());
        }
        if stream_recovery_view(current, &fresh) != view || !self.registry().recovered(view) {
            return Err(wire::unavailable().into());
        }
        Ok(stored)
    }

    async fn reading(&self) -> Result<Authority, ProtocolError> {
        let root = self.0.root().await?;
        if self.0.owns_queue_scheduler(&root) {
            return self.authority().await;
        }
        let authority = self.0.stream_fence(&root).await?;
        if authority.term != self.1 {
            return Err(wire::unavailable());
        }
        Ok(authority)
    }

    async fn keep(&self, authority: Authority, entry: Entry) -> Result<Option<Arc<Stored>>, Error> {
        let root = self.0.root().await?;
        if self.0.owns_queue_scheduler(&root) {
            return super::keep_here(self, authority, entry).await.map(Some);
        }
        let entry = Box::new(entry);
        let reply = self
            .0
            .stream_exchange(
                &root,
                scheduler(&root)?,
                &Command::StreamKeep { entry },
                CONTROL_REPLY_BYTES,
                false,
            )
            .await?;
        match reply.reply {
            ControlReply::Installed => Ok(None),
            _ => Err(wire::invalid().into()),
        }
    }

    fn may_speculate(&self) -> bool {
        let (_, occupied, bytes) = self.pool().scheduler().usage()[0];
        !self.0.queue.has_pending()
            && occupied < self.pool().resources().max_threads
            && bytes < self.pool().resources().working_bytes() / 2
    }
}

/// Answers a query of a plan. The coordinator keeps what doesn't fit into the first part, and reads it
/// again when somebody asks for more, unless it is this machine.
pub(in crate::node) async fn answer(
    worker: &Arc<Worker>,
    term: u64,
    context: Option<RequestContext>,
    id: Uuid,
    operation: Operation,
    pins: &[ReaderPin],
    others: &dyn crate::engine::plan::Others,
) -> Result<EncodedResponse, ProtocolError> {
    let driver = WorkerDriver(worker.clone(), term);
    super::answer(&driver, context, id, operation, pins, Some(others)).await
}

pub(in crate::node) fn start_pin_reaper(
    worker: &Arc<Worker>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let worker = worker.clone();
    nabedra_rt::task::spawn(async move {
        let mut after = None;
        while !*stop.borrow() {
            tokio::select! {
                _ = stop.changed() => break,
                _ = nabedra_rt::time::sleep(Duration::from_secs(1)) => {}
            }
            if let Some(record) = worker.queue.streams.expired_pin(after.as_ref(), now_ms()) {
                after = Some(record.entry.key.clone());
                let _ = nabedra_rt::time::timeout(Duration::from_secs(5), async {
                    let root = worker.root().await?;
                    let driver = WorkerDriver(worker.clone(), root.scheduler.scheduler_term);
                    if scheduler(&root)?.node_id
                        == worker
                            .signer
                            .sender()
                            .node_id()
                            .ok_or_else(wire::unavailable)?
                    {
                        super::reclaim_expired(&driver, record).await
                    } else {
                        // Keep expired copies for takeover until a
                        // durable terminal fence can drive reclamation.
                        super::observe_expired_release(&driver, &record).await
                    }
                })
                .await;
            } else {
                after = None;
            }
        }
    })
}

impl Worker {
    pub(in crate::node) async fn recover_streams_before_handoff(
        &self,
        root: &Control,
    ) -> Result<RecoveryView, ProtocolError> {
        let authority = self.stream_fence(root).await?;
        let view = stream_recovery_view(authority, root);
        self.ensure_stream_recovered(view).await?;
        if !self.queue.streams.recovered(view) {
            return Err(wire::unavailable());
        }
        Ok(view)
    }

    /// Called with both queues sealed, after stream recovery has completed.
    pub(in crate::node) async fn verify_stream_handoff(
        &self,
        expected: RecoveryView,
    ) -> Result<(), ProtocolError> {
        self.check_stream_view(expected).await?;
        if !self.queue.streams.recovered(expected) {
            return Err(wire::unavailable());
        }
        Ok(())
    }

    async fn ensure_stream_recovered(&self, expected: RecoveryView) -> Result<(), ProtocolError> {
        let registry = &self.queue.streams;
        if registry.recovered(expected) {
            return Ok(());
        }
        nabedra_rt::time::timeout(TRANSACTION_TIMEOUT, async {
            let _change = self.queue.lock_stream_changes().await;
            let mut progress = registry.recovery.lock().await;
            if registry.recovered(expected) {
                return Ok(());
            }
            let root = self.check_stream_view(expected).await?;
            if progress
                .as_ref()
                .is_none_or(|recovery| recovery.view != expected)
            {
                *progress = None;
                let charge = self
                    .cpu
                    .scheduler()
                    .charge_memory(0, RECOVERY_CURSOR_BYTES)?;
                registry.begin_recovery(expected)?;
                *progress = Some(Recovery::new(expected, charge));
            }
            let recovery = progress.as_mut().unwrap();
            self.repair_stream_replicas(&root, recovery).await?;
            self.check_stream_view(expected).await?;
            registry.mark_recovered(expected)?;
            *progress = None;
            Ok(())
        })
        .await
        .map_err(|_| wire::unavailable())?
    }

    /// A fenced predecessor can leave a complete record on any surviving
    /// holder. Preserve page progress across request deadlines and restore
    /// all ready copies before admitting stream work in this view.
    async fn repair_stream_replicas(
        &self,
        root: &Control,
        recovery: &mut Recovery,
    ) -> Result<(), ProtocolError> {
        let own = self
            .signer
            .sender()
            .node_id()
            .ok_or_else(wire::unavailable)?;
        let peers = root
            .nodes
            .iter()
            .filter(|node| node.node_id != own && ready_stream_worker(node));
        let authority = Authority {
            run: recovery.view.run,
            term: recovery.view.term,
        };
        if let Some(cursor) = recovery.merge.as_mut() {
            while let Some(node) = peers.clone().nth(cursor.peer) {
                match self
                    .fetch_stream_page(root, node, authority.run, cursor.after.as_ref())
                    .await?
                {
                    StreamPage::Entry(entry, _charge) => {
                        cursor.check_page()?;
                        queue_transport::encoded_len(&entry.key, MAX_RECOVERY_KEY_BYTES)?;
                        let key = entry.key.clone();
                        self.install_stream_replica(authority, *entry)?;
                        cursor.finish_page(key);
                    }
                    StreamPage::End => cursor.finish_peer(),
                }
            }
            recovery.merge = None;
        }

        let cursor = &mut recovery.repair;
        while let Some(node) = peers.clone().nth(cursor.peer) {
            if let Some(stored) = self.queue.streams.page(authority, cursor.after.as_ref())? {
                queue_transport::encoded_len(&stored.entry.key, MAX_RECOVERY_KEY_BYTES)?;
                self.transfer_stream(root, node, &stored, true).await?;
                cursor.finish_page(stored.entry.key.clone());
            } else {
                cursor.finish_peer();
            }
        }
        Ok(())
    }

    async fn check_stream_view(&self, expected: RecoveryView) -> Result<Control, ProtocolError> {
        let (authority, root) = self.stream_authority().await?;
        if stream_recovery_view(authority, &root) != expected {
            return Err(wire::unavailable());
        }
        Ok(root)
    }

    pub(super) async fn stream_authority(&self) -> Result<(Authority, Control), ProtocolError> {
        let root = self.root().await?;
        if !self.owns_queue_scheduler(&root) {
            return Err(wire::unavailable());
        }
        let fence = self.stream_fence(&root).await?;
        Ok((fence, root))
    }

    async fn stream_fence(&self, root: &Control) -> Result<Authority, ProtocolError> {
        // With the fresh root still at the term of a fence already read, that
        // fence is current: a term's catalog fence is written once, after the
        // root moved to the term. One catalog read per term on each worker
        // instead of two per commit and one per install (OLAPS-2).
        if let Some(fence) = self.queue.current_fence(root) {
            return Ok(Authority {
                run: fence.run_id,
                term: fence.scheduler_term,
            });
        }
        let _catalog = self.charge_stream_bootstrap(FENCE_READ_BYTES)?;
        let loaded = self
            .storage
            .load_table_namespace()
            .await
            .map_err(|_| wire::unavailable())?;
        let fence = loaded.fence();
        if loaded.is_frozen() || loaded.owner_cluster() != Some(root.cluster_id) {
            return Err(wire::unavailable());
        }
        if fence.scheduler_term != root.scheduler.scheduler_term {
            return Err(wire::unavailable());
        }
        self.queue.observe_fence(fence);
        Ok(Authority {
            run: fence.run_id,
            term: fence.scheduler_term,
        })
    }

    fn charge_stream_bootstrap(&self, bytes: u64) -> Result<MemoryCharge, ProtocolError> {
        charge_stream_staging(&self.control_budget, self.cpu.scheduler(), bytes)
    }

    async fn stream_exchange(
        &self,
        root: &Control,
        node: &Node,
        command: &Command,
        response_cap: usize,
        bootstrap: bool,
    ) -> Result<StagedReply, ProtocolError> {
        let encoded = queue_transport::encoded_len(command, MAX_RECORD_BYTES + 4096)? as u64;
        let reserve = |bytes| {
            if bootstrap {
                self.charge_stream_bootstrap(bytes)
            } else {
                self.cpu
                    .scheduler()
                    .charge_memory(0, bytes)
                    .map_err(|_| wire::overloaded())
            }
        };
        let _request = reserve(encoded + 64 * 1024)?;
        let (reply, charge) = exchange(
            &self.client,
            &self.signer,
            root,
            node,
            command,
            response_cap,
            |length| {
                let decode = match command {
                    Command::StreamPage { .. } => plan_read_bytes(length),
                    _ => 0,
                };
                reserve(4 * length as u64 + 4096 + decode)
            },
        )
        .await?;
        match reply {
            WorkerReply::Control(ControlReply::Error {
                error: Error::Protocol(error),
            }) => Err(error),
            WorkerReply::Control(ControlReply::Error { .. }) => Err(wire::unavailable()),
            WorkerReply::Control(reply) => Ok(StagedReply {
                reply,
                _charge: charge,
            }),
            _ => Err(wire::invalid()),
        }
    }

    async fn transfer_stream(
        &self,
        root: &Control,
        node: &Node,
        stored: &Arc<Stored>,
        bootstrap: bool,
    ) -> Result<(), ProtocolError> {
        let command = Command::StreamInstall {
            entry: Box::new(stored.entry.clone()),
        };
        match self
            .stream_exchange(root, node, &command, CONTROL_REPLY_BYTES, bootstrap)
            .await?
            .reply
        {
            ControlReply::Installed => Ok(()),
            _ => Err(wire::invalid()),
        }
    }

    /// The starting worker first loads a complete live-run view from a ready
    /// peer. The scheduler then repeats the copy while sealing admissions,
    /// before publishing the joiner's readiness.
    pub(in crate::node) async fn load_stream_replicas(
        &self,
        root: &Control,
        node: &Node,
        run: Uuid,
        progress: &mut BootstrapProgress,
    ) -> Result<(), ProtocolError> {
        let authority = Authority {
            run,
            term: root.scheduler.scheduler_term,
        };
        self.queue.streams.reset_replica(authority)?;
        let mut after = None;
        for count in 0..=MAX_IDENTITIES {
            let StreamPage::Entry(entry, _charge) = progress
                .wait(self.fetch_stream_page(root, node, run, after.as_ref()))
                .await?
            else {
                return Ok(());
            };
            if count == MAX_IDENTITIES {
                return Err(wire::invalid());
            }
            after = Some(entry.key.clone());
            self.install_stream_replica(authority, *entry)?;
            progress.advance(nabedra_rt::time::now());
        }
        Err(wire::invalid())
    }

    async fn fetch_stream_page(
        &self,
        root: &Control,
        node: &Node,
        run: Uuid,
        after: Option<&Key>,
    ) -> Result<StreamPage, ProtocolError> {
        let command = Command::StreamPage {
            run,
            after: after.cloned(),
        };
        let result = self
            .stream_exchange(root, node, &command, MAX_RECORD_BYTES + 4096, true)
            .await;
        let StagedReply { reply, _charge } = result?;
        match reply {
            ControlReply::Page { entry: Some(entry) }
                if entry.run == run
                    && entry.version.term <= root.scheduler.scheduler_term
                    && after.is_none_or(|after| after < &entry.key) =>
            {
                Ok(StreamPage::Entry(entry, _charge))
            }
            ControlReply::Page { entry: None } => Ok(StreamPage::End),
            _ => Err(wire::invalid()),
        }
    }

    pub(in crate::node) async fn copy_stream_replicas(
        &self,
        root: &Control,
        node: &Node,
        run: Uuid,
        base: JoinBase,
    ) -> Result<(), ProtocolError> {
        let authority = Authority {
            run,
            term: root.scheduler.scheduler_term,
        };
        match self
            .stream_exchange(
                root,
                node,
                &Command::StreamReset { run, base },
                CONTROL_REPLY_BYTES,
                true,
            )
            .await?
            .reply
        {
            ControlReply::Installed => {}
            _ => return Err(wire::invalid()),
        }
        let mut after = None;
        while let Some(stored) = self.queue.streams.page(authority, after.as_ref())? {
            self.transfer_stream(root, node, &stored, true).await?;
            after = Some(stored.entry.key.clone());
        }
        Ok(())
    }

    fn install_stream_replica(
        &self,
        authority: Authority,
        entry: Entry,
    ) -> Result<(), ProtocolError> {
        let bytes = record_bytes(&entry)?;
        self.queue.streams.install_fenced(
            authority,
            entry,
            None,
            bytes,
            self.cpu.scheduler(),
            now_ms(),
        )?;
        Ok(())
    }
}

pub(in crate::node) async fn handler(
    State(worker): State<Arc<Worker>>,
    request: HttpRequest<Body>,
) -> Response<Body> {
    handle(&worker, request).await.unwrap_or_else(|error| {
        let response = crate::api::response::encode_error(None, error);
        Response::builder()
            .status(response.status)
            .header("content-type", "application/json")
            .body(Body::from(response.body))
            .unwrap()
    })
}

async fn handle(
    worker: &Arc<Worker>,
    request: HttpRequest<Body>,
) -> Result<Response<Body>, ProtocolError> {
    let headers = request.headers().clone();
    worker.stir();
    let root = worker.root().await?;
    let queue_transport::StreamAuthentication {
        nonce,
        sender,
        digest,
        command: expected,
        class,
        stale_term,
    } = queue_transport::preauthenticate_stream(
        &headers,
        &root,
        worker.signer.sender(),
        &worker.pin,
        &mut worker.queue.seen.lock().unwrap(),
    )?;
    let cap = match expected.as_str() {
        "stream_install" | "stream_keep" => MAX_RECORD_BYTES + 4096,
        "stream_request" => CONTROL_REQUEST_BYTES,
        "stream_reset" | "stream_page" | "stream_release" => CONTROL_REPLY_BYTES,
        _ => return Err(wire::invalid()),
    };
    let transport = worker.queue.transport(&class)?;
    let length = http::framing(&headers, cap, false)?.ok_or_else(wire::invalid)?;
    let reserve = |bytes| match class.as_str() {
        "bootstrap" => worker.charge_stream_bootstrap(bytes),
        "progress" => worker.progress_budget.charge_memory(0, bytes),
        _ => worker.cpu.scheduler().charge_memory(0, bytes),
    };
    let decode = match expected.as_str() {
        "stream_request" | "stream_install" | "stream_keep" => plan_read_bytes(length),
        _ => 0,
    };
    let _ingress =
        reserve(64 * 1024 + length as u64 * 5 + decode).map_err(|_| wire::overloaded())?;
    let bytes = http::read_small(
        request.into_body(),
        length,
        nabedra_rt::time::now() + Duration::from_secs(30),
    )
    .await?;
    if http::digest(&bytes) != digest {
        return Err(wire::invalid());
    }
    let command = http::cpu(&worker.control_cpu, move |_| {
        serde_json::from_slice::<Command>(&bytes).map_err(|_| wire::invalid())
    })
    .await?;
    if command.name() != expected {
        return Err(wire::invalid());
    }
    if stale_term {
        return Err(wire::unavailable());
    }
    if matches!(expected.as_str(), "stream_request" | "stream_keep") {
        worker.caught_up(&root).await;
    }
    let (context, delivery) = match &command {
        Command::StreamRequest {
            context, delivery, ..
        } => (context.clone(), *delivery),
        _ => (None, None),
    };
    let (mut reply, reply_fence) = accept(worker, &root, sender, command)
        .await
        .unwrap_or_else(|error| (WorkerReply::Control(ControlReply::Error { error }), None));
    if expected == "stream_request" {
        let (authority, current) = worker.stream_authority().await?;
        if authority.term != root.scheduler.scheduler_term
            || stream_recovery_view(authority, &current) != stream_recovery_view(authority, &root)
        {
            return Err(wire::unavailable());
        }
        worker.queue.streams.observe(authority)?;
        if let Some(fence) = reply_fence {
            if !fence.renewable.is_empty() {
                let driver = WorkerDriver(worker.clone(), authority.term);
                let source = driver.source(context.clone()).await?;
                fence
                    .verify_protection(&driver, &source, authority)
                    .await
                    .map_err(|error| match error {
                        Error::Protocol(error) => error,
                        Error::Stream(_) => wire::unavailable(),
                    })?;
            }
            let now = now_ms();
            let accepted = fence.check(&worker.queue.streams, now).and_then(|()| {
                crate::request_queue::admission::validate_context(
                    &current.template,
                    context.as_ref(),
                    now / 1000,
                )?;
                if let (WorkerReply::Batch(batch), Some(token)) = (&reply, delivery) {
                    worker.queue.streams.hold_delivery(
                        token,
                        batch.bytes.clone(),
                        authority,
                        fence,
                        now,
                    )?;
                }
                Ok(())
            });
            if let Err(error) = accepted {
                reply = WorkerReply::Control(ControlReply::Error { error });
            }
        }
    }
    let (prefix, body) = match reply {
        WorkerReply::Control(control) => {
            let len = queue_transport::encoded_len(&control, MAX_RECORD_BYTES + 4096)?;
            let charge = reserve(len as u64 + 4096)?;
            let bytes = queue_transport::encode_exact(&control, len)?;
            (
                Bytes::from_static(&[0]),
                Bytes::from_owner(ChargedBytes {
                    bytes: Bytes::from(bytes),
                    _charge: charge,
                }),
            )
        }
        WorkerReply::Batch(batch) => {
            let mut prefix = [0; wire::BATCH_FRAME_PREFIX_BYTES];
            prefix[0] = 1 + u8::from(batch.format == Format::Arrow) + 2 * u8::from(batch.last);
            prefix[1..].copy_from_slice(&batch.expires_at.to_be_bytes());
            (Bytes::copy_from_slice(&prefix), batch.bytes)
        }
    };
    let body = Bytes::from_owner(TransportBytes {
        bytes: body,
        _transport: transport,
    });
    queue_transport::stream_reply(&worker.signer, &root, &headers, nonce, prefix, body)
}

struct ChargedBytes {
    bytes: Bytes,
    _charge: crate::scheduling::MemoryCharge,
}
impl AsRef<[u8]> for ChargedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
struct TransportBytes {
    bytes: Bytes,
    _transport: OwnedSemaphorePermit,
}
impl AsRef<[u8]> for TransportBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

async fn accept(
    worker: &Arc<Worker>,
    root: &Control,
    sender: Option<Uuid>,
    command: Command,
) -> Result<(WorkerReply, Option<ReadFence>), Error> {
    let reply = match command {
        Command::StreamRequest {
            request,
            context,
            delivery,
        } => {
            if sender.is_some() {
                return Err(wire::unauthorized().into());
            }
            if matches!(request, Request::Batch { .. }) != delivery.is_some() {
                return Err(wire::invalid().into());
            }
            crate::request_queue::admission::validate_context(
                &root.template,
                context.as_ref(),
                now_ms() / 1000,
            )?;
            let (reply, fence) = call_fenced(
                WorkerDriver(worker.clone(), root.scheduler.scheduler_term),
                request,
                context,
            )
            .await?;
            return Ok((WorkerReply::from_served(reply, fence.as_ref()), fence));
        }
        Command::StreamInstall { entry } => {
            let fence = worker.stream_fence(root).await?;
            if sender != Some(scheduler(root)?.node_id)
                || entry.run != fence.run
                || entry.version.term > fence.term
            {
                return Err(wire::unauthorized().into());
            }
            crate::request_queue::admission::validate_context(
                &root.template,
                entry.context.as_ref(),
                0,
            )
            .or_else(|error| {
                if entry.scan.is_none() {
                    Ok(())
                } else {
                    Err(error)
                }
            })?;
            worker.install_stream_replica(fence, *entry)?;
            ControlReply::Installed
        }
        Command::StreamKeep { entry } => {
            // The signature says that a member sends it.
            if sender.is_none() || !entry.continued() || entry.closed_at.is_some() {
                return Err(wire::unauthorized().into());
            }
            crate::request_queue::admission::validate_context(
                &root.template,
                entry.context.as_ref(),
                now_ms() / 1000,
            )?;
            let driver = WorkerDriver(worker.clone(), root.scheduler.scheduler_term);
            let authority = driver.authority().await?;
            if entry.run != authority.run || entry.version.term != authority.term {
                return Err(wire::unavailable().into());
            }
            super::keep_here(&driver, authority, *entry).await?;
            ControlReply::Installed
        }
        Command::StreamReset { run, base } => {
            let fence = worker.stream_fence(root).await?;
            let own = worker
                .signer
                .sender()
                .node_id()
                .ok_or_else(wire::unavailable)?;
            if sender != Some(scheduler(root)?.node_id)
                || fence.run != run
                || root
                    .nodes
                    .iter()
                    .find(|node| node.node_id == own)
                    .is_none_or(|node| {
                        node.state != NodeState::Starting
                            || node.registration != Registration::Registered
                    })
            {
                return Err(wire::unauthorized().into());
            }
            let current = worker.root().await?;
            worker
                .queue
                .admit_join_reset(JoinReset::Stream, base, &current, || {
                    worker.queue.streams.reset_replica(fence)
                })?;
            ControlReply::Installed
        }
        Command::StreamPage { run, after } => {
            if sender.is_none() {
                return Err(wire::unauthorized().into());
            }
            let fence = worker.stream_fence(root).await?;
            if fence.run != run {
                return Err(wire::unauthorized().into());
            }
            ControlReply::Page {
                entry: worker
                    .queue
                    .streams
                    .page(fence, after.as_ref())?
                    .map(|stored| Box::new(stored.entry.clone())),
            }
        }
        Command::StreamRelease { token, renew } => {
            if sender.is_some() || token.is_nil() {
                return Err(wire::unauthorized().into());
            }
            if renew {
                let (authority, current) = worker.stream_authority().await?;
                if authority.term != root.scheduler.scheduler_term
                    || stream_recovery_view(authority, &current)
                        != stream_recovery_view(authority, root)
                {
                    return Err(wire::unavailable().into());
                }
                worker
                    .queue
                    .streams
                    .renew_delivery(token, authority, now_ms())?;
            } else {
                worker.queue.streams.release_delivery(token);
            }
            ControlReply::Released
        }
    };
    Ok((WorkerReply::Control(reply), None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::WorkerResources, protocol::ErrorCode};

    fn memory_budget(bytes: u64) -> ResourceScheduler {
        ResourceScheduler::new(vec![(
            0,
            WorkerResources {
                max_threads: 1,
                memory_limit_bytes: bytes,
                task_memory_limit_bytes: bytes - 1,
                control_memory_reserve_bytes: 1,
            },
        )])
        .unwrap()
    }

    #[test]
    fn st03_small_control_reserve_charges_fence_reads_to_working_memory() {
        let control = memory_budget(4 << 20);
        let working = memory_budget(16 << 20);
        let existing = control.charge_memory(0, 3 << 20).unwrap();

        let page = charge_stream_staging(&control, &working, 64 << 10).unwrap();
        let fence = charge_stream_staging(&control, &working, FENCE_READ_BYTES).unwrap();
        assert_eq!(control.usage()[0].2, (3 << 20) + (64 << 10));
        assert_eq!(working.usage()[0].2, FENCE_READ_BYTES);
        let error = charge_stream_staging(&control, &working, FENCE_READ_BYTES)
            .err()
            .unwrap();
        assert_eq!(error.code, ErrorCode::Overloaded);

        drop((existing, page, fence));
        assert_eq!(control.usage()[0].2, 0);
        assert_eq!(working.usage()[0].2, 0);
    }
}
