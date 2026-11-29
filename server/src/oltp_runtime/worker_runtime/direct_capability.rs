//! The worker's view of `data.direct.v1` and the `direct_oltp` switch
//! (plan Decisions "Rollout", section 4 "Mixed versions", addendum
//! 2026-11-19).
//!
//! - `is_direct_active()`: Control activated the capability. It never turns
//!   off. While it is on, every eligible request that goes queued must first
//!   commit `DirectForward` at its anchor (T6), even with `direct_oltp`
//!   false, and incremental backups are refused.
//! - `direct_oltp()`: the process configuration (default `true`). `false`
//!   keeps the capability but routes eligible operations queued.
//! - `routes_direct()`: both, so the gateway may send eligible operations to
//!   the range leader (T6) and the leader may propose `Direct` (T5).
//! - `history_settling()` (T7c): Control activated with queued history (a
//!   queue owner reserved an eligible mutation without a forward marker
//!   before activation), and one dedup retention since the activation has
//!   not passed. Such a request id may still be retried, and only the
//!   queued path knows it, so leaders execute no new mutation directly and
//!   gateways settle eligible mutations at their anchor and go queued.
//! - `direct_batch()` (GC2): Control enabled the `data.direct.batch` cluster
//!   feature, so this leader may pack several direct commits to one range
//!   into one `DirectBatch` entry. It never turns off.
use crate::{
    oltp::mvcc::planner::{ResolveFuture, direct_fence::DirectActivationProbe},
    oltp_replication::{
        authority::control::{
            ControlClient, DIRECT_BATCH_FEATURE, DIRECT_VERSION, DirectCapability,
            DirectCapabilityOperation, EnabledFeatures, QUEUED_SNAPSHOT_RETRY_FEATURE,
            VECTOR_FEATURE, watch_cluster_features,
        },
        types::WorkerIdentity,
    },
    protocol::ProtocolError,
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{sync::watch, task::JoinHandle, time::Instant};

/// Poll period while the capability is inactive.
const POLL: Duration = Duration::from_secs(5);
/// Every this many polls an inactive worker asks Control to re-evaluate
/// activation (a member that never advertised may have left).
const REEVALUATE_EVERY: u32 = 12;

type OnActive = Box<dyn Fn() + Send + Sync>;

#[derive(Default)]
struct SnapshotRetry {
    enabled: AtomicBool,
    next_probe: Mutex<Option<Instant>>,
}

impl SnapshotRetry {
    async fn check<F>(&self, read: impl FnOnce() -> F) -> bool
    where
        F: std::future::Future<Output = Result<bool, ProtocolError>>,
    {
        if self.enabled.load(Ordering::Acquire) {
            return true;
        }
        {
            let mut next_probe = self.next_probe.lock().unwrap_or_else(|e| e.into_inner());
            let now = nabedra_rt::time::now();
            // Share one refresh interval with the watcher. Reserve it before
            // the read so concurrent stale prepares don't each call Control.
            if next_probe.is_some_and(|next| now < next) {
                return self.enabled.load(Ordering::Acquire);
            }
            *next_probe = Some(now + POLL);
        }
        if read().await == Ok(true) {
            self.enabled.store(true, Ordering::Release);
        }
        self.enabled.load(Ordering::Acquire)
    }
}

fn now_ms() -> u64 {
    nabedra_rt::time::unix_ms()
}

pub(crate) struct DirectSwitch {
    control: Arc<ControlClient>,
    local: WorkerIdentity,
    direct_oltp: bool,
    active: AtomicBool,
    /// GC2: Control enabled `data.direct.batch` (as last observed; sticky).
    batch: AtomicBool,
    snapshot_retry: SnapshotRetry,
    /// `data.vector.v1`, watched from activation on.
    features: Arc<EnabledFeatures>,
    /// End (Unix ms) of the queued-history window, 0 without one (T7c).
    history_until: AtomicU64,
    /// Control recorded this owner's pre-activation queued history (T7c).
    history_noted: AtomicBool,
    /// `WorkerRuntime::without_direct_for_test`: the owner neither notes
    /// history nor settles (T7c), as if the capability never activated.
    #[cfg(test)]
    disabled_for_test: AtomicBool,
    on_active: Mutex<Vec<OnActive>>,
    stop: watch::Sender<bool>,
    watcher: Mutex<Option<JoinHandle<()>>>,
    /// T5's executor and its expiry task, once active (`serve_direct_when_active`).
    executor: Mutex<
        Option<(
            Arc<crate::oltp_runtime::direct::DirectExecutor>,
            JoinHandle<()>,
        )>,
    >,
    /// The search leader tasks (closer, barrier memory), which live as long
    /// as the executor.
    leader_tasks: Mutex<Option<crate::oltp_runtime::search::LeaderTasks>>,
    /// The Catalog under the `DirectLeader` role, once active: the
    /// executor's schema reads and a worker gateway's topology fills use it,
    /// so neither needs the queue owner's role (T6 concern 3).
    catalog: Mutex<Option<crate::oltp::mvcc::catalog::CatalogHandle>>,
}

impl DirectSwitch {
    pub(crate) fn new(
        control: Arc<ControlClient>,
        local: WorkerIdentity,
        direct_oltp: bool,
    ) -> Arc<Self> {
        let switch = Arc::new(Self {
            control,
            local,
            direct_oltp,
            active: AtomicBool::new(false),
            batch: AtomicBool::new(false),
            snapshot_retry: SnapshotRetry::default(),
            features: Arc::default(),
            history_until: AtomicU64::new(0),
            history_noted: AtomicBool::new(false),
            #[cfg(test)]
            disabled_for_test: AtomicBool::new(false),
            on_active: Mutex::new(Vec::new()),
            stop: watch::channel(false).0,
            watcher: Mutex::new(None),
            executor: Mutex::new(None),
            leader_tasks: Mutex::new(None),
            catalog: Mutex::new(None),
        });
        #[cfg(feature = "sim")]
        if let (Some(world), Some(node)) =
            (nabedra_rt::sim::world(), nabedra_rt::sim::current_node())
        {
            let switch = Arc::downgrade(&switch);
            world.observe(Arc::new(move |event| {
                if matches!(event, nabedra_rt::sim::SimEvent::Crash { node: cut } if *cut == node)
                    && let Some(switch) = switch.upgrade()
                {
                    // The executor also holds its gate (this switch). Normal
                    // drain breaks the cycle after joining; SIGKILL cannot drain.
                    drop(switch.take_leader_tasks());
                    let executor = switch.executor.lock().unwrap().take();
                    drop(executor);
                }
            }));
        }
        switch
    }

    /// Control activated `data.direct.v1` (as last observed; never reverts).
    pub(crate) fn is_direct_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }
    /// GC2: Control enabled `data.direct.batch` (as last observed; never
    /// reverts). Only meaningful once the capability is active.
    pub(crate) fn is_batch_enabled(&self) -> bool {
        self.batch.load(Ordering::Acquire)
    }
    /// Control enabled `data.vector.v1` (as last observed; never reverts).
    pub(crate) fn vector_enabled(&self) -> bool {
        self.features.enabled(VECTOR_FEATURE)
    }
    pub(crate) async fn queued_snapshot_retry_enabled(&self) -> bool {
        self.snapshot_retry
            .check(|| self.control.queued_snapshot_retry_enabled())
            .await
    }

    /// The `direct_oltp` configuration of this process.
    pub(crate) fn direct_oltp(&self) -> bool {
        self.direct_oltp
    }
    /// Eligible operations may take the direct path.
    pub(crate) fn routes_direct(&self) -> bool {
        self.direct_oltp && self.is_direct_active()
    }
    /// An eligible operation that goes queued must first commit
    /// `DirectForward` at its anchor (plan addendum), whatever `direct_oltp`
    /// says, because another gateway may have sent the same request id
    /// directly.
    pub(crate) fn requires_forward(&self) -> bool {
        self.is_direct_active()
    }

    /// Runs `hook` once the capability is active (immediately if it is).
    pub(crate) fn on_active(&self, hook: impl Fn() + Send + Sync + 'static) {
        let mut hooks = self.on_active.lock().unwrap_or_else(|e| e.into_inner());
        if self.is_direct_active() {
            drop(hooks);
            hook();
        } else {
            hooks.push(Box::new(hook));
        }
    }

    /// T7c: within the queued-history window (see the module doc).
    pub(crate) fn history_settling(&self) -> bool {
        let until = self.history_until.load(Ordering::Acquire);
        until != 0 && now_ms() < until
    }

    /// T7c, called by a queue owner before it reserves an eligible mutation
    /// while this switch has not observed activation: either Control is (or
    /// now becomes) active, and the owner settles the request at its anchor
    /// first, or Control durably records pre-activation queued history
    /// before the reservation, so every later activation opens the window.
    /// Returns whether the capability is active. One Control write per
    /// process; after that the recorded history covers every reservation.
    pub(crate) async fn note_queued_history(&self) -> Result<bool, ProtocolError> {
        #[cfg(test)]
        if self.disabled_for_test.load(Ordering::Acquire) {
            return Ok(false);
        }
        if self.is_direct_active() {
            return Ok(true);
        }
        if self.history_noted.load(Ordering::Acquire) {
            return Ok(false);
        }
        let capability = self
            .change(DirectCapabilityOperation::QueuedHistory)
            .await?;
        if capability.version != DIRECT_VERSION {
            return Err(ProtocolError::new(
                crate::protocol::ErrorCode::StorageUnavailable,
                "invalid Control direct capability",
                crate::protocol::Outcome::NotApplied,
            ));
        }
        if self.observe(capability) {
            return Ok(true);
        }
        self.history_noted.store(true, Ordering::Release);
        Ok(false)
    }

    fn observe(&self, capability: DirectCapability) -> bool {
        if capability.version != DIRECT_VERSION {
            return false;
        }
        let Some(activation) = capability.activation else {
            return false;
        };
        // Set before `active`, so no reader sees the capability active
        // without its window.
        if let Some(until) = activation
            .history_until(crate::oltp::mvcc::store::direct::DEFAULT_DIRECT_DEDUP_RETENTION_MS)
        {
            self.history_until.store(until.max(1), Ordering::Release);
        }
        if !self.active.swap(true, Ordering::AcqRel) {
            let hooks =
                std::mem::take(&mut *self.on_active.lock().unwrap_or_else(|e| e.into_inner()));
            for hook in hooks {
                hook();
            }
        }
        true
    }

    /// A strong Control read unless sticky activation was already observed.
    pub(crate) async fn refresh(&self) -> Result<bool, ProtocolError> {
        #[cfg(test)]
        if self.disabled_for_test.load(Ordering::Acquire) {
            return Ok(false);
        }
        if self.is_direct_active() {
            return Ok(true);
        }
        let capability = self.control.direct_capability().await?;
        Ok(self.observe(capability))
    }

    async fn change(
        &self,
        action: DirectCapabilityOperation,
    ) -> Result<DirectCapability, ProtocolError> {
        // A fresh operation each time: a replayed receipt would return a
        // stale activation state.
        let _ = self.local;
        self.control
            .change_direct_capability(nabedra_rt::ids::uuid_v4(), action)
            .await
    }

    /// GC2: one round of the `data.direct.batch` watch. Advertises the
    /// feature until Control reports the advert, asks for re-evaluation every
    /// `reevaluate`, and records an enablement. An older Control answers an
    /// error, which is retried. Returns whether the feature is enabled.
    async fn watch_batch(&self, reevaluate: bool) -> bool {
        if self.is_batch_enabled() {
            return true;
        }
        let Ok(features) = self.control.direct_features().await else {
            return false;
        };
        if features.batch.is_none() {
            if !features.batch_advertised {
                self.control
                    .advertise_direct_feature(DIRECT_BATCH_FEATURE, self.local)
                    .await;
            } else if reevaluate {
                let _ = self.change(DirectCapabilityOperation::Activate).await;
            } else {
                return false;
            }
            let Ok(features) = self.control.direct_features().await else {
                return false;
            };
            if features.batch.is_none() {
                return false;
            }
        }
        self.batch.store(true, Ordering::Release);
        true
    }

    /// Advertises this worker's support and watches until Control enables
    /// direct commits, direct batching and queued snapshot retries.
    /// An older Control or a leader change may require another poll.
    pub(crate) fn start(self: &Arc<Self>) {
        let (control, local, features) = (self.control.clone(), self.local, self.features.clone());
        self.on_active(move || {
            watch_cluster_features(&control, local, &[VECTOR_FEATURE], &features);
        });
        let switch = Arc::downgrade(self);
        let mut stop = self.stop.subscribe();
        let task = nabedra_rt::task::spawn(async move {
            let mut advertised = false;
            let mut polls = 0u32;
            // T7c process tests hold activation, then release it: ask for
            // re-evaluation on every poll there.
            #[cfg(test)]
            let reevaluate_every = if std::env::var_os("NABEDRA_OLTP_TEST_DIRECT_HOLD").is_some() {
                1
            } else {
                REEVALUATE_EVERY
            };
            #[cfg(not(test))]
            let reevaluate_every = REEVALUATE_EVERY;
            loop {
                let Some(switch) = switch.upgrade() else {
                    return;
                };
                let reevaluate = polls % reevaluate_every == reevaluate_every - 1;
                let snapshot_retry = switch.queued_snapshot_retry_enabled().await;
                if !snapshot_retry {
                    switch
                        .control
                        .advertise_direct_feature(QUEUED_SNAPSHOT_RETRY_FEATURE, switch.local)
                        .await;
                }
                if switch.is_direct_active() {
                    if !snapshot_retry && reevaluate {
                        let _ = switch.change(DirectCapabilityOperation::Activate).await;
                    }
                    if switch.watch_batch(reevaluate).await && snapshot_retry {
                        return;
                    }
                } else {
                    let result = if !advertised {
                        let result = switch
                            .change(DirectCapabilityOperation::Advertise {
                                version: DIRECT_VERSION,
                            })
                            .await;
                        // GC2: the feature advert right behind it, so the
                        // last member's adverts enable both in two entries.
                        switch
                            .control
                            .advertise_direct_feature(DIRECT_BATCH_FEATURE, switch.local)
                            .await;
                        result
                    } else if reevaluate {
                        switch.change(DirectCapabilityOperation::Activate).await
                    } else {
                        switch.control.direct_capability().await
                    };
                    if let Ok(capability) = result {
                        advertised = capability.advertised;
                        // An advert that reached Control before this worker
                        // was ready could not enable the feature: ask for a
                        // re-evaluation right away.
                        if switch.observe(capability)
                            && switch.watch_batch(true).await
                            && snapshot_retry
                        {
                            return;
                        }
                    }
                }
                polls = polls.wrapping_add(1);
                drop(switch);
                tokio::select! {
                    _ = nabedra_rt::time::sleep(POLL) => {}
                    _ = stop.changed() => return,
                }
            }
        });
        *self.watcher.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
    }

    #[cfg(test)]
    pub(crate) fn disable_for_test(&self) {
        self.disabled_for_test.store(true, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn install_leader_tasks_for_test(
        &self,
        tasks: crate::oltp_runtime::search::LeaderTasks,
    ) {
        *self.leader_tasks.lock().unwrap_or_else(|e| e.into_inner()) = Some(tasks);
    }

    fn take_leader_tasks(&self) -> Option<crate::oltp_runtime::search::LeaderTasks> {
        self.leader_tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }

    /// Joins the watcher and the leader tasks.
    pub(crate) async fn stop(&self) {
        let _ = self.stop.send(true);
        let task = self
            .watcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(task) = task {
            let _ = task.await;
        }
        if let Some(tasks) = self.take_leader_tasks() {
            tasks.stop().await;
        }
        let executor = self
            .executor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some((_, expiry)) = executor {
            expiry.abort();
            let _ = expiry.await;
        }
    }
}

impl Drop for DirectSwitch {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

impl DirectActivationProbe for DirectSwitch {
    fn active(&self) -> ResolveFuture<'_, bool> {
        Box::pin(self.refresh())
    }
}

/// T3's `ReserveWindow` predicate on a hosted Timestamp replica: true once
/// Control activated `data.direct.v1`, which covers every Timestamp member
/// (every member is an enrolled worker that advertised). A strong read until
/// active; `true` is final.
pub(crate) struct ControlReserveWindowGate {
    control: Arc<ControlClient>,
    active: AtomicBool,
}
impl ControlReserveWindowGate {
    pub(crate) fn new(control: Arc<ControlClient>) -> Arc<Self> {
        Arc::new(Self {
            control,
            active: AtomicBool::new(false),
        })
    }
}
impl crate::oltp_replication::authority::timestamp::DirectTimestampGate
    for ControlReserveWindowGate
{
    fn reserve_window_supported<'a>(
        &'a self,
        _: &'a crate::oltp_replication::types::GroupIdentity,
    ) -> crate::oltp_replication::authority::consensus::ConsensusFuture<'a, bool> {
        Box::pin(async move {
            if self.active.load(Ordering::Acquire) {
                return Ok(true);
            }
            let active = self
                .control
                .direct_capability()
                .await
                .is_ok_and(|capability| capability.active());
            if active {
                self.active.store(true, Ordering::Release);
            }
            Ok(active)
        })
    }
}

/// T5's gate: the leader proposes direct commands only while Control's
/// `data.direct.v1` is active.
impl crate::oltp_runtime::direct::DirectGate for DirectSwitch {
    fn direct_active(&self) -> bool {
        self.is_direct_active()
    }
    fn direct_batch(&self) -> bool {
        #[cfg(feature = "sim")]
        if crate::oltp_runtime::sim::limits().is_some_and(|limits| !limits.direct_batch) {
            return false;
        }
        self.is_batch_enabled()
    }
    fn history_settling(&self) -> bool {
        DirectSwitch::history_settling(self)
    }
    fn vector(&self) -> bool {
        self.vector_enabled()
    }
}

/// What a worker that leads Data ranges needs to serve `Method::Direct`.
pub(crate) struct DirectLeaderServices {
    pub shared: Arc<crate::oltp::pool::WorkerSharedResources>,
    pub transport: crate::oltp_replication::multiplex::WorkerClient,
    pub catalog: crate::oltp_replication::types::GroupIdentity,
    pub timestamps: crate::oltp_replication::types::GroupIdentity,
    /// This worker's own Timestamp replica, if it hosts one.
    pub local_timestamps:
        Option<Arc<dyn crate::oltp_replication::authority::timestamp::DirectTimestampSource>>,
    /// Where the search barrier reads Status decisions (F); `None` leaves the
    /// barrier and the closer off on this worker.
    pub status: Option<crate::oltp_runtime::search::LeaderStatus>,
}

impl DirectSwitch {
    /// Once `data.direct.v1` is active, builds T5's executor (a Catalog
    /// schema reader and a coalescing `AllocateDirect` client, both under the
    /// `DirectLeader` role), installs it as this worker's `Method::Direct`
    /// service and starts its expiry task. Errors are logged and leave the
    /// worker on the queued path.
    pub(crate) fn serve_direct_when_active(self: &Arc<Self>, services: DirectLeaderServices) {
        let switch = Arc::downgrade(self);
        self.on_active(move || {
            let Some(switch) = switch.upgrade() else {
                return;
            };
            match switch.build_executor(&services) {
                Ok(()) => {}
                Err(error) => tracing::warn!(
                    code = ?error.code,
                    message = error.message,
                    "direct executor not installed; the worker stays on the queued path"
                ),
            }
        });
    }

    fn build_executor(
        self: &Arc<Self>,
        services: &DirectLeaderServices,
    ) -> Result<(), ProtocolError> {
        use crate::oltp_replication::{
            authority::control::ServiceAction,
            service_rpc::{ParticipantClient, TimestampClient},
        };
        let catalog = ParticipantClient::new(
            services.catalog.clone(),
            services.shared.clone(),
            services.transport.clone(),
            self.control.clone(),
            ServiceAction::DirectLeader,
        )?;
        let catalog = crate::oltp::mvcc::catalog::CatalogHandle::new(Arc::new(
            crate::oltp::mvcc::store::ParticipantHandle::remote(
                services.catalog.clone(),
                services.shared.clone(),
                catalog,
            )?,
        ))?;
        let remote: Arc<dyn crate::oltp_replication::authority::timestamp::DirectTimestampSource> =
            TimestampClient::new(
                services.timestamps.clone(),
                services.shared.clone(),
                services.transport.clone(),
                self.control.clone(),
                ServiceAction::DirectLeader,
            )?;
        let ports = services
            .status
            .clone()
            .map(|status| crate::oltp_runtime::search::LeaderPorts {
                timestamps: remote.clone(),
                catalog: catalog.clone(),
                status,
                control: self.control.clone(),
            });
        let timestamps = crate::oltp_replication::authority::timestamp::DirectTimestampClient::new(
            services.local_timestamps.clone(),
            remote,
        );
        *self.catalog.lock().unwrap_or_else(|e| e.into_inner()) = Some(catalog.clone());
        #[cfg_attr(not(any(test, feature = "sim")), allow(unused_mut))]
        let mut config = crate::oltp_runtime::direct::DirectConfig::default();
        // T9 D12: a registered test child can shrink the leader's in-flight budget
        // so a process-level load deterministically exceeds it.
        #[cfg(test)]
        if let Some(limit) = std::env::var("NABEDRA_OLTP_TEST_DIRECT_MAX_IN_FLIGHT")
            .ok()
            .and_then(|value| value.parse().ok())
        {
            config.max_in_flight = limit;
        }
        #[cfg(feature = "sim")]
        if let Some(limits) = crate::oltp_runtime::sim::limits() {
            config.max_in_flight = limits.direct_max_in_flight;
        }
        let executor = crate::oltp_runtime::direct::DirectExecutor::new(
            services.shared.clone(),
            config,
            self.clone(),
            Arc::new(crate::oltp_runtime::direct::CatalogSchema::new(catalog)),
            timestamps,
        );
        executor.install();
        // Vector search leader tasks (contract-w2 4.2; F and K fill them in).
        let leader_tasks =
            crate::oltp_runtime::search::spawn_leader_tasks(services, &executor, ports);
        *self.leader_tasks.lock().unwrap_or_else(|e| e.into_inner()) = Some(leader_tasks);
        let expiry = executor.spawn_expiry();
        *self.executor.lock().unwrap_or_else(|e| e.into_inner()) = Some((executor, expiry));
        Ok(())
    }

    /// The Catalog under the `DirectLeader` role, once active.
    pub(crate) fn direct_catalog(&self) -> Option<crate::oltp::mvcc::catalog::CatalogHandle> {
        self.catalog
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// The installed executor's `direct` stats, once active.
    pub(crate) fn direct_stats(&self) -> Option<crate::oltp_runtime::direct::DirectStatsSnapshot> {
        self.executor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|(executor, _)| executor.stats())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{ErrorCode, Outcome};
    use std::cell::Cell;

    #[tokio::test(start_paused = true)]
    async fn o02_o08_fixa_negative_snapshot_retry_probes_are_bounded() {
        let retry = SnapshotRetry::default();
        let reads = Cell::new(0);
        let read = |reply| {
            || {
                reads.set(reads.get() + 1);
                std::future::ready(reply)
            }
        };
        let old_control = Err(ProtocolError::new(
            ErrorCode::ValidationError,
            "invalid Control authority request",
            Outcome::NotApplied,
        ));
        assert!(!retry.check(read(old_control.clone())).await);
        for _ in 0..20 {
            assert!(!retry.check(read(old_control.clone())).await);
        }
        assert_eq!(reads.get(), 1, "old Control reads in one poll interval");

        tokio::time::advance(POLL).await;
        assert!(!retry.check(read(Ok(false))).await);
        assert!(!retry.check(read(Ok(true))).await);
        assert_eq!(reads.get(), 2, "disabled responses also expire");

        tokio::time::advance(POLL).await;
        assert!(retry.check(read(Ok(true))).await);
        tokio::time::advance(POLL).await;
        assert!(retry.check(read(old_control)).await);
        assert_eq!(reads.get(), 3, "enabled responses are sticky");
    }
}
