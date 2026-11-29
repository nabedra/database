//! Owner: F. The leader task that proposes `Closed` once a second per range
//! while a search worker asked for floors (contract-w2 1.1 F and 2.3 `Close`,
//! plan section 3 "Closing a timestamp", spec `SearchSnapshot` `ProposeClosed`,
//! `Commit`, `Elect`).
//!
//! Each tick with interest, the closer fetches one timestamp from the
//! Timestamp group and remembers when it came back. On every range it leads
//! with interest it proposes the newest timestamp it fetched at least `AGE`
//! ago, so one the Timestamp group handed out at least 1 s before
//! (`close_unallocated`). Apply refuses `Closed` while an intent is open or
//! on a frozen split source (`closed_ignores_intents`,
//! `prefix_frozen_source_closes`); those and the other retryable refusals
//! wait for the next tick. A new leader's closer starts from its own fetches.
//!
//! The closer also installs the worker's `SearchLeader`, the leader memory the
//! barrier endpoint reads, with the Status and Catalog reads of
//! `LeaderServices`.
//!
//! A data leader reads Status decisions as `ParticipantProof { source_group:
//! <its range> }`: Control grants that action to a replica member of the
//! range, and Status answers `StatusDecision` under it (the split endpoint's
//! settlement reads use the same grant). A single worker reads its own Status.
use super::DirectLeaderServices;
use crate::{
    oltp::{
        mvcc::{
            catalog::{CatalogHandle, CatalogRead},
            store::{
                Fault, ParticipantCommand, ParticipantFuture, ParticipantHandle, ParticipantReply,
                search::{Closed, SearchReply},
                search_leader::{SearchLeader, SearchServices},
            },
        },
        pool::{ByteClass, WorkerSharedResources},
    },
    oltp_replication::{
        authority::{
            consensus::ConsensusFuture,
            control::{ControlClient, ServiceAction},
            status::{StatusService, StatusTopology, VerifiedStatusDecision},
            timestamp::{DirectTimestampSource, TimestampService},
        },
        multiplex::WorkerClient,
        owned::OwnedCommand,
        service_rpc::{StatusProofClient, direct::registered_replicas},
        types::{
            Authority, CommitTs, GroupIdentity, GroupKind, ManifestRef, ReadTs, TxnDecision, TxnId,
        },
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use std::{
    collections::VecDeque,
    sync::{Arc, Weak},
    time::Duration,
};

/// One `Closed` per range and tick.
pub(crate) const TICK: Duration = Duration::from_secs(1);
/// A closed timestamp was handed out at least this long before.
pub(crate) const AGE: Duration = Duration::from_secs(1);
/// Fetches kept: a few ticks beyond `AGE`.
const KEPT: usize = 8;
const PROPOSAL: Duration = Duration::from_secs(5);
/// Resolve pages per settled transaction (each up to 128 writes).
const RESOLVE_PAGES: usize = 1 << 14;
/// Routing pages a frozen source reads to find itself.
const ROUTE_PAGES: usize = 1 << 12;

/// Where a data leader reads Status decisions.
#[derive(Clone)]
pub(crate) enum LeaderStatus {
    /// This process's own Status service (a single worker).
    Local(Arc<dyn StatusService>),
    /// The Status partitions over the service lane (`ParticipantStatus`).
    Remote(StatusTopology),
}

/// What the leader hook passes once the direct executor runs: the Timestamp
/// client and the Catalog the executor uses, and the Status reads.
pub(crate) struct LeaderPorts {
    pub(crate) timestamps: Arc<dyn DirectTimestampSource>,
    pub(crate) retention: Arc<dyn TimestampService>,
    pub(crate) catalog: CatalogHandle,
    pub(crate) status: LeaderStatus,
    pub(crate) control: Arc<ControlClient>,
}

/// Owns the closer and its search leader registration.
pub(crate) struct Running {
    leader: Arc<SearchLeader>,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    pub(super) async fn stop(mut self) {
        self.cancel();
        let _ = (&mut self.task).await;
    }

    fn cancel(&self) {
        self.leader.uninstall();
        self.task.abort();
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// Installs the search leader and starts the closer while the caller keeps
/// the returned `Running`. A worker without Status reads (`None`) serves no
/// barrier and closes nothing.
pub(super) fn spawn(services: &DirectLeaderServices, ports: Option<LeaderPorts>) -> Option<Running> {
    let Some(LeaderPorts {
        timestamps,
        retention: _,
        catalog,
        status,
        control,
    }) = ports
    else {
        tracing::debug!("search closer not started: this worker passes no Status reads");
        return None;
    };
    let status: Arc<dyn Decisions> = match status {
        LeaderStatus::Local(status) => Arc::new(status),
        LeaderStatus::Remote(topology) => Arc::new(ParticipantStatus {
            topology,
            shared: Arc::downgrade(&services.shared),
            transport: services.transport.clone(),
            control,
        }),
    };
    let leader_services = Arc::new(LeaderServices {
        status,
        catalog: Some(catalog),
    });
    start(&services.shared, leader_services, timestamps)
        .inspect_err(|error| tracing::warn!(code = ?error.code, "search closer not started"))
        .ok()
}

/// Installs the search leader memory of the worker that owns `resources` and
/// starts its closer, both alive while the caller keeps the result.
pub(crate) fn start(
    resources: &Arc<WorkerSharedResources>,
    services: Arc<dyn SearchServices>,
    timestamps: Arc<dyn DirectTimestampSource>,
) -> Result<Running, ProtocolError> {
    let leader = SearchLeader::install(resources, services)?;
    let clock: Clock = Arc::new(nabedra_rt::time::unix_ms);
    let mut closer = Closer::new(resources, leader.clone(), timestamps, clock);
    let task = nabedra_rt::task::spawn(async move {
        let mut tick = nabedra_rt::time::interval(TICK);
        tick.set_missed_tick_behavior(nabedra_rt::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if closer.tick().await.is_none() {
                return;
            }
        }
    });
    Ok(Running { leader, task })
}

/// The timestamps this closer fetched, oldest first, each with the wall time
/// it came back.
#[derive(Debug, Default)]
pub(crate) struct Stamps(VecDeque<(CommitTs, u64)>);
impl Stamps {
    pub(crate) fn fetched(&mut self, ts: CommitTs, unix_ms: u64) {
        if self.0.back().is_some_and(|(last, _)| *last >= ts) {
            return;
        }
        self.0.push_back((ts, unix_ms));
        while self.0.len() > KEPT {
            self.0.pop_front();
        }
    }
    /// The newest fetch at least `AGE` old at `now`; older ones are dropped.
    pub(crate) fn ripe(&mut self, now: u64) -> Option<(CommitTs, u64)> {
        let age = AGE.as_millis() as u64;
        let ripe = self
            .0
            .iter()
            .rev()
            .find(|(_, at)| at.saturating_add(age) <= now)
            .copied()?;
        self.0.retain(|(ts, _)| *ts >= ripe.0);
        Some(ripe)
    }
}

/// The wall clock in Unix ms (a test steps its own).
pub(crate) type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

pub(crate) struct Closer {
    resources: Weak<WorkerSharedResources>,
    leader: Arc<SearchLeader>,
    timestamps: Arc<dyn DirectTimestampSource>,
    stamps: Stamps,
    clock: Clock,
}
impl Closer {
    pub(crate) fn new(
        resources: &Arc<WorkerSharedResources>,
        leader: Arc<SearchLeader>,
        timestamps: Arc<dyn DirectTimestampSource>,
        clock: Clock,
    ) -> Self {
        Self {
            resources: Arc::downgrade(resources),
            leader,
            timestamps,
            stamps: Stamps::default(),
            clock,
        }
    }
    /// One tick: the ranges it closed, or `None` once the worker is gone.
    pub(crate) async fn tick(&mut self) -> Option<usize> {
        let deadline = nabedra_rt::time::now() + TICK;
        let resources = self.resources.upgrade()?;
        let wanted = self.leader.wanted((self.clock)());
        // A range closes only while it has interest; otherwise nothing is
        // fetched or written.
        if wanted.is_empty() {
            return Some(0);
        }
        match nabedra_rt::time::timeout_at(deadline, self.timestamps.allocate_direct(1)).await {
            Ok(Ok(range)) => self.stamps.fetched(range.first(), (self.clock)()),
            Ok(Err(error)) => tracing::debug!(code = ?error.code, "closer timestamp fetch failed"),
            Err(_) => {
                tracing::debug!("closer timestamp fetch timed out");
                return Some(0);
            }
        }
        let Some((ts, unix_ms)) = self.stamps.ripe((self.clock)()) else {
            return Some(0);
        };
        let ranges = registered_replicas(&resources)
            .into_iter()
            .filter(|handle| wanted.contains(&handle.identity().group_id));
        let leader = &self.leader;
        let closed = futures_util::future::join_all(
            ranges.map(|handle| async move { close(leader, &handle, ts, unix_ms, deadline).await }),
        )
        .await;
        Some(closed.into_iter().filter(|closed| *closed).count())
    }
}

/// Proposes `Closed { ts }` on `handle` if this node leads it and its floor is
/// lower. True when the entry raised the floor to `ts`.
async fn close(
    leader: &SearchLeader,
    handle: &ParticipantHandle,
    ts: CommitTs,
    unix_ms: u64,
    deadline: tokio::time::Instant,
) -> bool {
    let group = handle.identity().group_id;
    if leader.floor(group).is_some_and(|(floor, _)| floor >= ts) {
        return false;
    }
    let Ok(clock) = handle.direct_clock() else {
        return false;
    };
    if clock.leader_token().is_none() {
        return false;
    }
    let proposed = async {
        let epochs = nabedra_rt::time::timeout_at(deadline, handle.direct_epochs())
            .await
            .map_err(|_| unknown("closed epoch read timed out"))??;
        let command = OwnedCommand::new_owned(
            ParticipantCommand::Closed(Closed {
                authority: epochs.authority,
                ts,
                unix_ms,
            }),
            handle.resources(),
            ByteClass::Progress,
        )?;
        nabedra_rt::time::timeout(PROPOSAL, handle.propose(command))
            .await
            .map_err(|_| unknown("closed proposal timed out"))?
    };
    match proposed.await.map(|applied| applied.reply) {
        Ok(ParticipantReply::Search(SearchReply::Closed { floor })) if floor == ts => {
            leader.closed(group, ts, unix_ms);
            true
        }
        Ok(ParticipantReply::Search(SearchReply::Closed { .. })) => false,
        // An open intent, a split, a fence or a new run: the next tick tries again.
        Ok(
            ParticipantReply::Search(SearchReply::Rejected(fault))
            | ParticipantReply::Rejected(fault),
        ) => {
            if !matches!(
                fault,
                Fault::Incomplete
                    | Fault::SplitInProgress
                    | Fault::DirectInactive
                    | Fault::StaleAuthority
            ) {
                tracing::warn!(?fault, group = %group, "closed refused");
            }
            false
        }
        Ok(other) => {
            tracing::warn!(?other, group = %group, "closed answered an unexpected reply");
            false
        }
        Err(error) => {
            tracing::debug!(code = ?error.code, group = %group, "closed proposal failed");
            false
        }
    }
}

/// Status as the barrier reads it: the decision of one transaction with an
/// intent on the range `source`.
pub(crate) trait Decisions: Send + Sync {
    fn decision<'a>(
        &'a self,
        source: &'a GroupIdentity,
        txn: TxnId,
        manifest: ManifestRef,
    ) -> ConsensusFuture<'a, Option<VerifiedStatusDecision>>;
}
impl Decisions for Arc<dyn StatusService> {
    fn decision<'a>(
        &'a self,
        _source: &'a GroupIdentity,
        txn: TxnId,
        manifest: ManifestRef,
    ) -> ConsensusFuture<'a, Option<VerifiedStatusDecision>> {
        self.lookup_decision(txn, manifest)
    }
}

/// Status over the service lane, as a replica member of the range.
pub(crate) struct ParticipantStatus {
    pub(crate) topology: StatusTopology,
    pub(crate) shared: Weak<WorkerSharedResources>,
    pub(crate) transport: WorkerClient,
    pub(crate) control: Arc<ControlClient>,
}
/// The Status partition that decides `txn` and the action a leader of
/// `source` reads it under. A manifest naming another partition is refused.
pub(crate) fn decision_route(
    topology: &StatusTopology,
    source: &GroupIdentity,
    txn: TxnId,
    manifest: ManifestRef,
) -> Result<(GroupIdentity, ServiceAction), ProtocolError> {
    if !matches!(source.kind, GroupKind::Data { .. }) {
        return Err(unknown("not a Data group"));
    }
    let home = topology.manifest(txn, manifest)?.clone();
    Ok((
        home,
        ServiceAction::ParticipantProof {
            source_group: source.group_id,
        },
    ))
}
impl Decisions for ParticipantStatus {
    fn decision<'a>(
        &'a self,
        source: &'a GroupIdentity,
        txn: TxnId,
        manifest: ManifestRef,
    ) -> ConsensusFuture<'a, Option<VerifiedStatusDecision>> {
        Box::pin(async move {
            let (home, action) = decision_route(&self.topology, source, txn, manifest)?;
            let shared = self.shared.upgrade().ok_or_else(|| unknown("worker stopped"))?;
            StatusProofClient::new(
                home,
                shared,
                self.transport.clone(),
                self.control.clone(),
                action,
            )?
            .decision(txn, manifest)
            .await
        })
    }
}

/// The barrier's reads outside the range: Status decisions, resolved through
/// the transaction resolver's participant step, and the Catalog's routes.
pub(crate) struct LeaderServices {
    pub(crate) status: Arc<dyn Decisions>,
    pub(crate) catalog: Option<CatalogHandle>,
}
impl SearchServices for LeaderServices {
    fn settle<'a>(
        &'a self,
        handle: &'a ParticipantHandle,
        authority: Authority,
        txn: TxnId,
        manifest: ManifestRef,
    ) -> ParticipantFuture<'a, ()> {
        Box::pin(async move {
            let Some(decision) = self
                .status
                .decision(handle.identity(), txn, manifest)
                .await?
            else {
                return Ok(());
            };
            if !matches!(decision.statement().decision, TxnDecision::Commit { .. }) {
                return Ok(());
            }
            // As `TransactionCoordinator::resolve_participant`: page until
            // complete. The coordinator's own pages stay idempotent.
            for _ in 0..RESOLVE_PAGES {
                match handle
                    .resolve(authority, decision.clone(), 128)
                    .await?
                    .reply
                {
                    ParticipantReply::Resolved { complete: true, .. } => return Ok(()),
                    ParticipantReply::Resolved {
                        complete: false, ..
                    } => {}
                    _ => return Err(unknown("resolution refused")),
                }
            }
            Err(unknown("resolution did not complete"))
        })
    }
    fn moved<'a>(
        &'a self,
        group: &'a GroupIdentity,
        authority: Authority,
        routing_epoch: u64,
    ) -> ParticipantFuture<'a, Option<u64>> {
        Box::pin(async move {
            let catalog = self.catalog.as_ref().ok_or_else(|| unknown("no Catalog"))?;
            let crate::oltp_replication::types::GroupKind::Data { table_id, .. } = group.kind
            else {
                return Err(unknown("not a Data group"));
            };
            let latest = ReadTs::new(u64::MAX).map_err(|_| unknown("read timestamp"))?;
            let pin = catalog.snapshot(latest, authority)?;
            let root = match catalog.routing_root(&pin, table_id).await? {
                CatalogRead::Value {
                    record: Some(root), ..
                } => root,
                _ => return Err(unknown("routes not readable")),
            };
            let mut next = root.first_page;
            for _ in 0..ROUTE_PAGES {
                let Some(page_id) = next else {
                    return Ok(Some(root.routing_epoch));
                };
                let page = match catalog.routing_page(&pin, table_id, page_id).await? {
                    CatalogRead::Value {
                        record: Some(page), ..
                    } => page,
                    _ => return Err(unknown("routes not readable")),
                };
                if page
                    .shards
                    .iter()
                    .any(|shard| shard.group == *group && shard.routing_epoch == routing_epoch)
                {
                    return Ok(None);
                }
                next = page.next_page;
            }
            Err(unknown("routes too long"))
        })
    }
}

fn unknown(message: &'static str) -> ProtocolError {
    ProtocolError::new(ErrorCode::StorageUnavailable, message, Outcome::NotApplied)
}

#[cfg(test)]
mod tests;
