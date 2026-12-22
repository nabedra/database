//! Fill an unassigned scheduler term only with evidence from its live run.
use super::{
    Api, CatalogFence, Control, LoadedControl, Node, NodeState, Registration, Result, cpu, ids,
    sample, time, unavailable,
};
use crate::{cluster::membership::unassigned_candidate, node::queue_runtime::probe_queue_run};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{
    future::Future,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

impl Api {
    async fn unassigned_fence(&self, root: &Control) -> Result<CatalogFence> {
        let catalog = self
            .storage
            .load_table_namespace()
            .await
            .map_err(|_| unavailable())?;
        let fence = catalog.fence();
        if catalog.is_frozen()
            || catalog.owner_cluster() != Some(root.cluster_id)
            || fence.scheduler_term != root.scheduler.scheduler_term
            || root.scheduler.coordinator_node.is_some()
        {
            return Err(unavailable());
        }
        Ok(fence)
    }

    pub(super) async fn probe_unassigned(&self, base: &LoadedControl, member: Node) -> Result<()> {
        let (loaded, candidate, becomes_coordinator, _changes) =
            time::timeout(Duration::from_secs(2), async {
                let root = base.root();
                let fence = self.unassigned_fence(root).await?;
                let input = self.probe_readiness(root.clone(), member).await?;
                let worker_run =
                    probe_queue_run(&self.client, &self.signer, root, &input.member).await?;

                // A probe never holds the changes lock during worker I/O.
                // Reject any changed ETag, fence, lease, or signed membership view.
                let changes = self.changes.lock().await;
                let loaded = self.load().await?;
                if &loaded != base || self.unassigned_fence(loaded.root()).await? != fence {
                    return Err(unavailable());
                }
                let owner = self
                    .guard
                    .lock()
                    .unwrap()
                    .check(sample())
                    .map_err(|_| unavailable())?;
                let root = loaded.root().clone();
                let candidate = cpu(&self.pool, move |_| {
                    unassigned_candidate(&root, owner, &input, fence, worker_run, ids::uuid_v4())
                        .map_err(|_| unavailable())
                })
                .await?;
                Ok((loaded, candidate, worker_run == fence.run_id, changes))
            })
            .await
            .map_err(|_| unavailable())??;

        self.publish(loaded, candidate).await?;
        if becomes_coordinator {
            self.new_run.store(false, Ordering::Release);
        }
        Ok(())
    }

    pub(super) async fn probe_unassigned_holders(&self, base: LoadedControl) {
        // Keep this work on the repair task, separate from ordinary heartbeat
        // loss observation. An unreachable member cannot stall the latter.
        let _ = probe_member_groups(
            base,
            ProbeMembers::VacantHolders,
            || false,
            || self.load(),
            |base, member| async move { self.probe_unassigned(&base, member).await },
        )
        .await;
    }

    pub(super) async fn probe_starting_workers(
        &self,
        base: LoadedControl,
        stop: &tokio::sync::watch::Receiver<bool>,
    ) {
        let _ = probe_member_groups(
            base,
            ProbeMembers::StartingRegistrations,
            || *stop.borrow(),
            || self.load(),
            |base, member| async move {
                self.probe(&base, member).await?;
                self.after_join(stop.clone()).await;
                Ok(())
            },
        )
        .await;
    }

    /// Requests that run while a worker joins begin again with the new members. When many
    /// workers join one after the other, a request would begin again each time and never end. So
    /// the next one joins when those that waited for this one are done.
    async fn after_join(&self, mut stop: tokio::sync::watch::Receiver<bool>) {
        let joined = time::now();
        let done = async {
            loop {
                let stats = self
                    .queue_call(crate::node::queue_runtime::Command::Stats)
                    .await;
                if let Ok(crate::node::queue_runtime::Reply::Stats { oldest_wait_ms, .. }) = stats
                    && u128::from(oldest_wait_ms) <= (time::now() - joined).as_millis()
                {
                    return;
                }
                time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::select! {
            _ = stop.wait_for(|stop| *stop) => {}
            _ = time::timeout(BETWEEN_JOINS, done) => {}
        }
    }
}

const BETWEEN_JOINS: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProbeMembers {
    VacantHolders,
    StartingRegistrations,
}

impl ProbeMembers {
    fn matches(self, member: &Node) -> bool {
        matches!(
            (self, member.state, member.registration),
            (
                Self::VacantHolders,
                NodeState::Ready,
                Registration::Verified
            ) | (
                Self::StartingRegistrations,
                NodeState::Starting,
                Registration::Registered
            )
        )
    }

    fn width(self) -> usize {
        match self {
            Self::VacantHolders => 4,
            // A warm registration may briefly seal the live scheduler's
            // queue while copying it. Keep those probes serialized.
            Self::StartingRegistrations => 1,
        }
    }
}

async fn probe_member_groups<Load, Probe>(
    mut base: LoadedControl,
    cohort: ProbeMembers,
    stopped: impl Fn() -> bool,
    load: impl Fn() -> Load,
    probe: impl Fn(Arc<LoadedControl>, Node) -> Probe,
) -> Result<()>
where
    Load: Future<Output = Result<LoadedControl>>,
    Probe: Future<Output = Result<()>>,
{
    let term = base.root().scheduler.scheduler_term;
    let mut after = None;
    while !stopped() {
        let root = base.root();
        if cohort == ProbeMembers::VacantHolders
            && (root.scheduler.coordinator_node.is_some() || root.scheduler.scheduler_term != term)
        {
            return Ok(());
        }
        let base_for_group = Arc::new(base);
        let root = base_for_group.root();
        let start = root
            .nodes
            .partition_point(|member| after.is_some_and(|id| member.node_id <= id));
        let members = root.nodes[start..]
            .iter()
            .filter(|member| cohort.matches(member));
        let mut probes = FuturesUnordered::new();
        for member in members.take(cohort.width()) {
            after = Some(member.node_id);
            probes.push(probe(base_for_group.clone(), member.clone()));
        }
        if probes.is_empty() {
            return Ok(());
        }
        while let Some(result) = probes.next().await {
            if result.is_ok() && cohort == ProbeMembers::VacantHolders {
                return Ok(());
            }
        }
        if stopped() {
            break;
        }
        // Earlier timeouts can span a lease renewal. Give the next group a
        // fresh ETag and current member bindings without rewinding the scan.
        base = load().await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
