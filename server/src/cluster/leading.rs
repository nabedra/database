//! Changing the cluster: who may do it, and what is written down.
//!
//! No machine is special. Whoever has a reason takes the lease in the control root, does the work,
//! and gives the lease back. A cluster without work has no leader and writes nothing.
//!
//! Three things decide, and all of them are conditional writes to the bucket. The lease has an
//! epoch, so the root of an earlier owner never replaces a later one. Every change of who runs the
//! accepted requests has a new term, and the catalog refuses what an earlier term still sends.
//! What a query reads is pinned until a time that it knows. So being wrong about who is alive costs
//! time: a member that was written down as lost enrolls again.
use super::{
    controller::{
        Owner, OwnershipChange, OwnershipEvidence, OwnershipGuard, OwnershipObservation,
        OwnershipProposal, OwnershipSample,
    },
    member::{Node, NodeState, Registration},
    membership::{MembershipCandidate, fence_readiness, loss_candidate},
    olap::{CleanUp, MaintenanceCursor, sweep_page},
    state::{Control, LeaseState},
    store::{LoadedControl, OwnershipOutcome, PreparedMembership, PreparedScheduler},
};
use crate::{
    node::{
        http::{Result, cpu, invalid, unavailable},
        queue_runtime::{members, scheduler},
    },
    protocol::ErrorCode,
    storage::{CLOCK_MARGIN_MS, CatalogFence, FenceTransition, ObjectStore, Storage, StorageError},
    worker_pool::WorkerPool,
};
use nabedra_rt::{ids, time};
use nabedra_swim::Liveness;
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};
use uuid::Uuid;

/// News says when something changed. This is for the case that no news arrived.
pub(crate) const LOOK_ANYWAY: Duration = Duration::from_secs(600);

pub(crate) fn sample() -> std::result::Result<OwnershipSample, StorageError> {
    OwnershipSample::from_system_time(time::now(), time::wall_now())
}
pub(crate) fn deadline() -> Instant {
    time::now() + Duration::from_secs(10)
}

/// What a process knows about the other machines. Nothing of it proves anything.
pub(crate) trait Others: Send + Sync + 'static {
    /// Whether to doubt that this member still runs.
    fn looks_dead(&self, node: Uuid) -> bool;
    /// Asks the worker itself. Only the incarnation that the root names can answer.
    fn answers(&self, root: &Control, node: &Node) -> impl Future<Output = bool> + Send;
}

/// A machine that hears fewer than half of the others may be the one that is cut off, so it leaves
/// it to them for this long. The same for a machine that is not on the list as it is known here.
const DEFER: Duration = Duration::from_secs(5);

/// Since when the machines that SWIM does not reach are silent.
#[derive(Default)]
pub(crate) struct Silence(Mutex<BTreeMap<Uuid, Instant>>);

impl Silence {
    /// Whether what SWIM holds for this machine is a reason to doubt it.
    pub(crate) fn doubts(
        &self,
        node: Uuid,
        liveness: Option<Liveness>,
        hears_half: impl FnOnce() -> bool,
    ) -> bool {
        let mut silent = self.0.lock().unwrap();
        if matches!(liveness, Some(Liveness::Alive | Liveness::Suspect)) {
            silent.remove(&node);
            return false;
        }
        let since = *silent.entry(node).or_insert_with(time::now);
        (liveness.is_some() && hears_half()) || time::elapsed(since) >= DEFER
    }
}

#[derive(Default)]
pub(crate) struct RecoveryProgress {
    fence: Option<CatalogFence>,
    last_name: Option<String>,
    pub(crate) changed: u64,
}

impl RecoveryProgress {
    fn observe(&mut self, fence: CatalogFence, name: Option<&str>) {
        if self.fence != Some(fence) {
            self.fence = Some(fence);
            self.last_name = None;
            self.changed = self.changed.wrapping_add(1);
        }
        if let Some(name) = name
            && self.last_name.as_deref().is_none_or(|last| name > last)
        {
            self.last_name = Some(name.to_owned());
            self.changed = self.changed.wrapping_add(1);
        }
    }
}

/// Whether to begin a new run.
#[derive(Clone, Copy, Default)]
pub(crate) struct Start {
    pub(crate) cold: bool,
    /// The cold start is only for the case that this run is still the last one.
    pub(crate) after: Option<Uuid>,
    /// The cluster was made just now.
    pub(crate) new: bool,
}

pub(crate) struct Lead<B, O> {
    storage: Arc<Storage<B>>,
    /// Where large records are decoded.
    pool: Option<WorkerPool>,
    pub(crate) others: O,
    process: Uuid,
    /// The machine this process runs on, if it joined the database by itself.
    machine: Option<Uuid>,
    pub(crate) guard: Mutex<OwnershipGuard>,
    /// Held while this process reads the root, decides and writes it.
    pub(crate) changes: tokio::sync::Mutex<()>,
    /// Held for reading by whoever works under the lease, so it is not given back meanwhile.
    pub(crate) work: tokio::sync::RwLock<()>,
    catalog_recovery: tokio::sync::Mutex<()>,
    pub(crate) recovery_progress: Mutex<RecoveryProgress>,
    pub(crate) cold_start: AtomicBool,
    cold_fence: Mutex<Option<CatalogFence>>,
    pub(crate) after: Option<Uuid>,
    pub(crate) new_run: AtomicBool,
    /// A member was written down as lost, and the scheduler term from before goes on.
    member_lost: AtomicBool,
    /// The lease was still held by somebody, who may have stopped in the middle of something.
    took_over: AtomicBool,
    /// The root and the catalog agree, as far as this process knows.
    pub(crate) in_order: AtomicBool,
    /// Something else waits for whoever leads.
    pub(crate) busy: AtomicBool,
    /// The end of the lease that was read last, in Unix milliseconds.
    lease_ends: AtomicU64,
    /// The root that was read or written last.
    seen: Mutex<Option<Arc<Control>>>,
    clean_up: CleanUp,
    /// Somebody has a reason to lead.
    pub(crate) stirred: Notify,
}

impl<B: ObjectStore + 'static, O: Others> Lead<B, O> {
    pub(crate) fn new(
        storage: Arc<Storage<B>>,
        pool: Option<WorkerPool>,
        others: O,
        process: Uuid,
        machine: Option<Uuid>,
        start: Start,
    ) -> Self {
        Self {
            storage,
            pool,
            others,
            process,
            machine,
            guard: Mutex::new(OwnershipGuard::new(process)),
            changes: tokio::sync::Mutex::new(()),
            work: tokio::sync::RwLock::new(()),
            catalog_recovery: tokio::sync::Mutex::new(()),
            recovery_progress: Mutex::default(),
            cold_start: AtomicBool::new(start.cold),
            cold_fence: Mutex::new(None),
            after: start.after,
            new_run: AtomicBool::new(start.new),
            member_lost: AtomicBool::new(false),
            took_over: AtomicBool::new(false),
            in_order: AtomicBool::new(false),
            busy: AtomicBool::new(false),
            lease_ends: AtomicU64::new(0),
            seen: Mutex::new(None),
            clean_up: CleanUp::default(),
            stirred: Notify::new(),
        }
    }

    async fn offload<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        match &self.pool {
            Some(pool) => cpu(pool, move |_| work()).await,
            None => work(),
        }
    }
    async fn offload_io<T: Send + 'static>(
        &self,
        work: impl Future<Output = T> + Send + 'static,
    ) -> Result<T> {
        match &self.pool {
            Some(pool) => cpu(pool, move |runtime| Ok(runtime.block_on(work))).await,
            None => Ok(work.await),
        }
    }

    pub(crate) async fn load(&self) -> Result<LoadedControl> {
        let storage = self.storage.clone();
        let loaded = self
            .offload_io(async move { storage.load_control(deadline()).await })
            .await?
            .map_err(|error| match error {
                StorageError::InvalidCatalog | StorageError::UnsupportedCatalog => invalid(),
                _ => unavailable(),
            })?;
        self.saw(&loaded);
        Ok(loaded)
    }
    fn saw(&self, loaded: &LoadedControl) {
        let mut seen = self.seen.lock().unwrap();
        if seen
            .as_ref()
            .is_none_or(|seen| seen.revision < loaded.root().revision)
        {
            *seen = Some(Arc::new(loaded.root().clone()));
        }
    }
    /// The root as this process read it last. It may have changed since.
    pub(crate) fn seen(&self) -> Option<Arc<Control>> {
        self.seen.lock().unwrap().clone()
    }

    /// Something changed that may leave files behind.
    pub(crate) fn owes_clean_up(&self) {
        self.clean_up.owe();
        self.stirred.notify_one();
    }
    /// With a wrong clock it leaves the files, and does not keep others from leading.
    fn has_to_clean(&self) -> bool {
        self.clean_up.is_owed() && self.storage.check_clock().is_ok()
    }
    /// Whether this machine runs the accepted requests with a wrong clock, and another one could.
    /// It would not pin what they read.
    fn hands_over(&self, root: &Control) -> bool {
        self.machine.is_some()
            && root.scheduler.coordinator_node == self.machine
            && self.storage.check_clock().is_err()
            && (root.nodes.iter()).any(|n| self.could_run(n) && self.machine != Some(n.node_id))
    }
    fn could_run(&self, node: &Node) -> bool {
        node.state == NodeState::Ready
            && node.registration == Registration::Verified
            && !self.others.looks_dead(node.node_id)
    }
    /// Whether this process has a reason of its own to lead. What it does not know is told to it by
    /// a request or by SWIM.
    pub(crate) fn has_reason(&self) -> bool {
        self.cold_start.load(Ordering::Acquire)
            || !self.in_order.load(Ordering::Acquire)
            || self.busy.load(Ordering::Acquire)
            || self.has_to_clean()
            || self.seen().is_none_or(|root| {
                root.nodes.iter().any(|n| n.state == NodeState::Starting)
                    || self.doubted(&root).next().is_some()
                    || self.hands_over(&root)
            })
    }
    #[cfg(all(test, feature = "sim"))]
    pub(crate) fn reasons(&self) -> String {
        let root = self.seen();
        let doubted = root.as_ref().map_or(0, |root| self.doubted(root).count());
        format!(
            "leads {}, in order {}, clean-up owed {}, doubts {doubted}",
            self.leads(),
            self.in_order.load(Ordering::Acquire),
            self.clean_up.is_owed(),
        )
    }
    /// The members that the cluster counts on and that look dead from here. A machine that was
    /// itself written down as lost says nothing about the others while one of them answers.
    fn doubted<'a>(&'a self, root: &'a Control) -> impl Iterator<Item = &'a Node> {
        let lost = self.machine.is_some_and(|me| {
            root.nodes
                .iter()
                .any(|n| n.node_id == me && n.state == NodeState::Lost)
        });
        let silent = lost
            && counted_on(root)
                .any(|n| n.state == NodeState::Ready && !self.others.looks_dead(n.node_id));
        counted_on(root).filter(move |n| !silent && self.others.looks_dead(n.node_id))
    }

    pub(crate) fn owner(&self) -> Result<Owner> {
        self.guard
            .lock()
            .unwrap()
            .check(sample())
            .map_err(|_| unavailable())
    }
    pub(crate) fn leads(&self) -> bool {
        self.owner().is_ok()
    }

    /// Leads, with the catalog at the term of the root.
    pub(crate) async fn ownership(&self) -> Result<Owner> {
        let owner = self.ownership_lease().await?;
        self.ensure_catalog_fence(owner).await?;
        Ok(owner)
    }

    /// Takes the lease or renews it.
    pub(crate) async fn ownership_lease(&self) -> Result<Owner> {
        let _serial = self.changes.lock().await;
        let loaded = self.load().await?;
        let root = loaded.root().clone();
        self.lease_ends.store(
            root.controller.lease_until_ms.unwrap_or(0),
            Ordering::Release,
        );
        if let Some(cleaned) = root.controller.cleaned_ms {
            let sure = cleaned.saturating_sub(CLOCK_MARGIN_MS);
            self.clean_up.settle(sure);
        }
        let observation = {
            let root = root.clone();
            self.offload(move || OwnershipObservation::new(&root).map_err(|_| unavailable()))
                .await?
        };
        let now = sample().map_err(|_| unavailable())?;
        let existing = {
            let mut guard = self.guard.lock().unwrap();
            guard.observe(&observation).map_err(|_| unavailable())?;
            guard.check(Ok(now)).ok()
        };
        if let Some(owner) = existing
            && root.controller.lease_until_ms.is_some_and(|until| {
                until.saturating_sub(now.unix_ms()) > root.timing.lease_ms - root.timing.renew_ms
            })
        {
            return Ok(owner);
        }
        let holder = root.controller.owner_id.map(|process_id| Owner {
            process_id,
            epoch: root.controller.epoch,
        });
        let held = root.controller.lease_state == LeaseState::Held;
        let change = match holder.filter(|_| held) {
            Some(owner) if owner.process_id == self.process => OwnershipChange::Renew(owner),
            _ => match self.machine {
                Some(machine) => OwnershipChange::Lead {
                    process_id: self.process,
                    machine,
                    instead_of: holder.filter(|_| self.leader_is_over(&root)),
                },
                None => OwnershipChange::Acquire {
                    process_id: self.process,
                },
            },
        };
        let takes = !matches!(change, OwnershipChange::Renew(_));
        if !self.change_lease(loaded, change, now).await? {
            return Err(unavailable());
        }
        if takes && held {
            self.took_over.store(true, Ordering::Release);
            self.in_order.store(false, Ordering::Release);
        }
        self.owner()
    }

    /// Reads whether the cluster is in order, and changes nothing.
    pub(crate) async fn look(&self) -> bool {
        let read = async {
            let control = self.load().await.ok()?;
            let catalog = self.storage.load_table_namespace().await.ok()?;
            let root = control.root();
            let fence = (!catalog.is_frozen()).then(|| catalog.fence());
            Some(catalog.owner_cluster() == Some(root.cluster_id) && in_order(root, fence))
        };
        let good = read.await;
        if let Some(good) = good {
            self.in_order.store(good, Ordering::Release);
        }
        good == Some(true)
    }

    /// One turn of the lease: takes or renews it while there is a reason, and gives it back when
    /// there is none. Returns when the next turn is due.
    pub(crate) async fn tend(&self, renewal: Duration) {
        if !self.in_order.load(Ordering::Acquire) && !self.leads() {
            self.look().await;
        }
        let pause = if self.has_reason() {
            let _ = self.ownership_lease().await;
            if self.seen().is_some_and(|root| self.hands_over(&root)) {
                self.in_order.store(false, Ordering::Release);
            }
            self.next_lease_look(renewal)
        } else if self.rest().await.unwrap_or(true) {
            Duration::from_secs(1)
        } else {
            let reason = async {
                while !self.has_reason() {
                    time::sleep(Duration::from_millis(250)).await;
                }
            };
            tokio::select! {
                () = reason => {}
                () = time::sleep(LOOK_ANYWAY) => {
                    self.look().await;
                }
            }
            return;
        };
        tokio::select! {
            () = self.stirred.notified() => {}
            () = time::sleep(pause) => {}
        }
    }

    /// Whether the process that holds the lease looks dead. The one before this one on the same
    /// machine is over for sure, because this one has locked the key of the machine.
    fn leader_is_over(&self, root: &Control) -> bool {
        root.controller.machine.is_some_and(|machine| {
            self.machine == Some(machine) && root.controller.owner_id != Some(self.process)
                || self.others.looks_dead(machine)
        })
    }

    /// When to look at the lease again: whoever does not lead tries as soon as it ends.
    pub(crate) fn next_lease_look(&self, renewal: Duration) -> Duration {
        let ends = self.lease_ends.load(Ordering::Acquire);
        if self.leads() || ends == 0 {
            return renewal;
        }
        let dead = self.seen().is_some_and(|root| self.leader_is_over(&root));
        match ends.saturating_sub(crate::node::queue_runtime::now_ms()) {
            left if left == 0 || dead => renewal.min(Duration::from_secs(1)),
            // Not all of them in the same moment.
            left => renewal.min(Duration::from_millis(left + ids::random_u64() % 250)),
        }
    }

    /// Gives the lease back when this process has no reason to lead any more. Returns whether it
    /// still leads.
    pub(crate) async fn rest(&self) -> Result<bool> {
        let Ok(_idle) = self.work.try_write() else {
            return Ok(self.leads());
        };
        let _serial = self.changes.lock().await;
        if self.has_reason() {
            return Ok(self.leads());
        }
        let cleaned_ms = self.clean_up.cleaned();
        self.give_back(|owner| OwnershipChange::Rest { owner, cleaned_ms })
            .await?;
        Ok(false)
    }
    /// Lets another process lead at once instead of when the lease ends. This one stops.
    pub(crate) async fn release_lease(&self) -> Result<()> {
        let _serial = self.changes.lock().await;
        self.give_back(OwnershipChange::Release).await
    }
    /// The caller holds `changes`.
    async fn give_back(&self, change: impl FnOnce(Owner) -> OwnershipChange) -> Result<()> {
        let now = sample().map_err(|_| unavailable())?;
        let owner = self.guard.lock().unwrap().check(Ok(now));
        let Ok(owner) = owner else { return Ok(()) };
        let loaded = self.load().await?;
        let observation = OwnershipObservation::new(loaded.root()).map_err(|_| unavailable())?;
        self.guard
            .lock()
            .unwrap()
            .observe(&observation)
            .map_err(|_| unavailable())?;
        self.change_lease(loaded, change(owner), now)
            .await
            .map(|_| ())
    }

    /// The caller holds `changes`.
    async fn change_lease(
        &self,
        loaded: LoadedControl,
        change: OwnershipChange,
        now: OwnershipSample,
    ) -> Result<bool> {
        let root = loaded.root().clone();
        let proposal = self
            .offload(move || {
                OwnershipProposal::new(&root, change, ids::uuid_v4(), Ok(now))
                    .map_err(|_| unavailable())
            })
            .await?;
        let stamp = self
            .guard
            .lock()
            .unwrap()
            .begin(&proposal)
            .map_err(|_| unavailable())?;
        let storage = self.storage.clone();
        let result = self
            .offload_io(async move {
                let prepared = proposal.prepare(loaded)?;
                OwnershipEvidence::new(prepared.submit(&storage, deadline()).await?)
            })
            .await
            .unwrap_or(Err(StorageError::Unavailable));
        self.guard
            .lock()
            .unwrap()
            .finish(stamp, result, sample())
            .map_err(|_| unavailable())
    }

    /// Whether this process still has to begin a new run. Another one may have begun it.
    pub(crate) fn cold(&self, last: CatalogFence) -> bool {
        let cold = self.cold_start.load(Ordering::Acquire);
        if cold && self.after.is_some_and(|run| run != last.run_id) {
            let mut mine = self.cold_fence.lock().unwrap();
            if *mine != Some(last) {
                *mine = None;
                self.cold_start.store(false, Ordering::Release);
                return false;
            }
        }
        cold
    }

    /// Brings the root and the catalog to one term, with a coordinator that is Ready.
    pub(crate) async fn ensure_catalog_fence(&self, owner: Owner) -> Result<LoadedControl> {
        let settled = self.settle_catalog(owner).await;
        let good = settled.as_ref().is_ok_and(|control| {
            let root = control.root();
            members(root).is_empty() || scheduler(root).is_ok()
        });
        self.in_order.store(good, Ordering::Release);
        settled
    }
    async fn settle_catalog(&self, owner: Owner) -> Result<LoadedControl> {
        let _recovery = self.catalog_recovery.lock().await;
        let changes = self.changes.lock().await;
        let loaded = self
            .storage
            .load_table_namespace()
            .await
            .map_err(|_| unavailable())?;
        let old = loaded.fence();
        let cold = self.cold(old);
        let control = self.load().await?;
        if loaded.owner_cluster() != Some(control.root().cluster_id)
            || control.root().controller.owner_id != Some(owner.process_id)
            || control.root().controller.epoch != owner.epoch
            || self.owner().ok() != Some(owner)
        {
            return Err(unavailable());
        }
        let current_term = control.root().scheduler.scheduler_term;
        // An acknowledged scheduler change can outlive a lost freeze or
        // recovery reply. Reuse its term while completing the barrier.
        if current_term != 0 && old.scheduler_term > current_term {
            return Err(unavailable());
        }
        let pending_cold = *self.cold_fence.lock().unwrap();
        if cold
            && pending_cold.is_none()
            && loaded.is_frozen()
            && old.scheduler_term == current_term
        {
            drop(changes);
            self.recover_catalog(old, owner).await?;
            return Err(unavailable());
        }
        let pending =
            current_term > old.scheduler_term || loaded.is_frozen() || pending_cold == Some(old);
        let previous = control.root().scheduler.coordinator_node;
        // A cold run starts vacant even while the previous Ready record remains. An already
        // unassigned term can only be filled by exact, current-run evidence.
        let hands_over = self.hands_over(control.root());
        let coordinator = if cold || previous.is_none() {
            None
        } else {
            control
                .root()
                .nodes
                .iter()
                .filter(|node| {
                    node.state == NodeState::Ready && node.registration == Registration::Verified
                })
                .filter(|node| !hands_over || previous != Some(node.node_id))
                .min_by_key(|node| {
                    // Two machines may have crashed together, and one is still to be found out.
                    let silent = self.others.looks_dead(node.node_id);
                    // Not always to the same one: its clock may be wrong too.
                    let any = if hands_over { ids::random_u64() } else { 0 };
                    (Some(node.node_id) != previous, silent, any, node.node_id)
                })
                .map(|node| node.node_id)
        };
        // Whoever gave the lease back had finished. Whoever lost it may still be in the middle of
        // something, and the next term refuses that.
        let took_over = self.took_over.load(Ordering::Acquire);
        // A pending older transition with a retained assignment cannot open
        // the explicit cold run. Supersede it with an unassigned term.
        let cold_displaces_incumbent = cold && pending_cold.is_none() && previous.is_some();
        // A read that waits for a job of a lost member settles once its term is over. A pending
        // newer term is over already.
        let member_lost = self.member_lost.load(Ordering::Acquire);
        let advance = cold_displaces_incumbent
            || (!pending
                && (((took_over || member_lost) && current_term > 0)
                    || cold
                    || (previous.is_some() && previous != coordinator)));
        let changed = cold_displaces_incumbent
            || (!pending && (current_term == 0 || previous != coordinator || advance));
        let term = if changed {
            let prepared = PreparedScheduler::prepare(control, owner, coordinator, advance)
                .map_err(|_| unavailable())?;
            match prepared
                .submit(&self.storage, deadline())
                .await
                .map_err(|_| unavailable())?
            {
                OwnershipOutcome::Acknowledged(root) | OwnershipOutcome::ObservedExact(root) => {
                    self.saw(&root);
                    root.root().scheduler.scheduler_term
                }
                _ => return Err(unavailable()),
            }
        } else {
            control.root().scheduler.scheduler_term
        };
        // Before `changes` is free, so the next loss is not forgotten.
        self.member_lost.store(false, Ordering::Release);
        self.took_over.store(false, Ordering::Release);
        let next = if cold {
            let mut pending = self.cold_fence.lock().unwrap();
            *pending.get_or_insert_with(|| CatalogFence {
                run_id: ids::uuid_v4(),
                scheduler_term: term,
            })
        } else {
            CatalogFence {
                run_id: old.run_id,
                scheduler_term: term,
            }
        };
        if next.scheduler_term != term || self.owner().ok() != Some(owner) {
            return Err(unavailable());
        }
        if old != next {
            // What the last term did not finish is cleaned up in this one.
            self.owes_clean_up();
            self.storage
                .freeze_table_namespace(
                    old,
                    next,
                    if old.run_id == next.run_id {
                        FenceTransition::Takeover
                    } else {
                        FenceTransition::ColdStart
                    },
                )
                .await
                .map_err(|_| unavailable())?;
        }
        drop(changes);
        if old != next || loaded.is_frozen() {
            self.recover_catalog(next, owner).await?;
        }
        let _changes = self.changes.lock().await;
        let control = self
            .validate_catalog_authority(owner, term)
            .await
            .map_err(|_| unavailable())?;
        if cold {
            if control.root().scheduler.coordinator_node.is_some() {
                return Err(unavailable());
            }
            self.new_run.store(true, Ordering::Release);
            *self.cold_fence.lock().unwrap() = None;
            self.cold_start.store(false, Ordering::Release);
        }
        Ok(control)
    }
    async fn recover_catalog(&self, fence: CatalogFence, owner: Owner) -> Result<()> {
        self.storage
            .recover_table_namespace_checked(
                fence,
                |last_name| {
                    self.recovery_progress
                        .lock()
                        .unwrap()
                        .observe(fence, last_name)
                },
                || async {
                    let changes = self.changes.lock().await;
                    self.validate_catalog_authority(owner, fence.scheduler_term)
                        .await?;
                    Ok(changes)
                },
            )
            .await
            .map_err(|_| unavailable())?;
        Ok(())
    }

    async fn validate_catalog_authority(
        &self,
        owner: Owner,
        term: u64,
    ) -> std::result::Result<LoadedControl, StorageError> {
        let current = self.load().await.map_err(|error| match error.code {
            ErrorCode::ValidationError => StorageError::InvalidCatalog,
            _ => StorageError::Unavailable,
        })?;
        if current.root().controller.owner_id != Some(owner.process_id)
            || current.root().controller.epoch != owner.epoch
            || current.root().scheduler.scheduler_term != term
            || self.guard.lock().unwrap().check(sample())? != owner
        {
            return Err(StorageError::Conflict);
        }
        Ok(current)
    }

    /// Writes a change of the members under the lease that this process still has.
    pub(crate) async fn publish(
        &self,
        loaded: LoadedControl,
        candidate: MembershipCandidate,
    ) -> Result<LoadedControl> {
        let (observed, prepared) = self
            .offload(move || {
                let observed =
                    OwnershipObservation::new(loaded.root()).map_err(|_| unavailable())?;
                let prepared =
                    PreparedMembership::prepare(loaded, candidate).map_err(|_| unavailable())?;
                Ok((observed, prepared))
            })
            .await?;
        {
            let mut guard = self.guard.lock().unwrap();
            guard.observe(&observed).map_err(|_| unavailable())?;
            let generation = guard.authorization_generation();
            guard
                .authorize(generation, &observed, sample())
                .map_err(|_| unavailable())?;
        }
        let storage = self.storage.clone();
        let outcome = self
            .offload_io(async move { prepared.submit(&storage, deadline()).await })
            .await?
            .map_err(|_| unavailable())?;
        match outcome {
            OwnershipOutcome::Acknowledged(root) | OwnershipOutcome::ObservedExact(root) => {
                self.saw(&root);
                Ok(root)
            }
            _ => Err(unavailable()),
        }
    }
    pub(crate) async fn abort_readiness(&self, loaded: LoadedControl, owner: Owner) {
        let root = loaded.root().clone();
        let abort = self
            .offload(move || {
                fence_readiness(&root, owner, ids::uuid_v4()).map_err(|_| unavailable())
            })
            .await;
        if let Ok(abort) = abort {
            // Match the exact old token. If readiness already won, this
            // loses. The worker observes whichever root won.
            let _ = self.publish(loaded, abort).await;
        }
    }

    /// Writes down the members that look dead and do not answer.
    pub(crate) async fn observe_losses(&self) -> Result<()> {
        // Machines that fail together are one takeover, not one after another.
        let mut lost = None;
        while let Some(owner) = self.publish_loss().await? {
            lost = Some(owner);
        }
        if let Some(owner) = lost {
            self.ensure_catalog_fence(owner).await?;
        }
        Ok(())
    }
    async fn publish_loss(&self) -> Result<Option<Owner>> {
        if self
            .seen()
            .is_some_and(|root| self.doubted(&root).next().is_none())
        {
            return Ok(None);
        }
        // Without the lock, so a member that does not answer holds up nobody.
        let loaded = self.load().await?;
        let root = loaded.root();
        let silent = futures_util::future::join_all(self.doubted(root).map(|node| async move {
            (!self.others.answers(root, node).await).then_some((node.node_id, node.incarnation))
        }))
        .await;
        let silent: Vec<_> = silent.into_iter().flatten().collect();
        if silent.is_empty() {
            return Ok(None);
        }
        let _serial = self.changes.lock().await;
        let loaded = self.load().await?;
        let root = loaded.root().clone();
        let owner = self.owner()?;
        let Some(node) =
            counted_on(&root).find(|node| silent.contains(&(node.node_id, node.incarnation)))
        else {
            return Ok(None);
        };
        let candidate =
            loss_candidate(&root, owner, node, ids::uuid_v4()).map_err(|_| unavailable())?;
        self.publish(loaded, candidate).await?;
        self.note_loss(&root, node.node_id);
        Ok(Some(owner))
    }
    /// `root` is the one before the loss. Without a coordinator nobody waits for the member.
    pub(crate) fn note_loss(&self, root: &Control, node_id: Uuid) {
        self.in_order.store(false, Ordering::Release);
        if root.scheduler.coordinator_node.is_some()
            && root
                .nodes
                .iter()
                .any(|n| n.node_id == node_id && n.state == NodeState::Ready)
        {
            self.member_lost.store(true, Ordering::Release);
        }
    }

    /// One page of clean-up, if this process leads and something is to be cleaned up.
    pub(crate) async fn clean_page(&self, lane: usize, cursor: &mut MaintenanceCursor) {
        if !self.has_to_clean() || !self.in_order.load(Ordering::Acquire) {
            return;
        }
        let _work = self.work.read().await;
        if !self.leads() {
            return;
        }
        let Ok(catalog) = self.storage.load_table_namespace().await else {
            return;
        };
        let owner = self.seen().map(|root| root.cluster_id);
        match sweep_page(&self.storage, owner, catalog.fence(), cursor).await {
            Ok(None) => {}
            Ok(Some(began)) => self.clean_up.passed(lane, began, cursor),
            Err(StorageError::Conflict) => cursor.reset(),
            Err(error) => eprintln!("nabedra-db: OLAP maintenance will retry ({error})"),
        }
    }
}

/// The catalog is open at the term of the root, and somebody runs what the members accepted.
fn in_order(root: &Control, fence: Option<CatalogFence>) -> bool {
    root.scheduler.scheduler_term > 0
        && fence.is_some_and(|fence| fence.scheduler_term == root.scheduler.scheduler_term)
        && (members(root).is_empty() || scheduler(root).is_ok())
}

/// The members that the cluster gives work to, or is about to.
pub(crate) fn counted_on(root: &Control) -> impl Iterator<Item = &Node> {
    root.nodes.iter().filter(|n| {
        matches!(n.state, NodeState::Ready | NodeState::Starting)
            && n.registration != Registration::Unregistered
    })
}
