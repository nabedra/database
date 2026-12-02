//! Fill an unassigned scheduler term only with evidence from its live run.
use super::{
    Api, CatalogFence, Control, LoadedControl, Node, NodeState, Registration, Result, cpu, ids,
    sample, time, unavailable,
};
use crate::{cluster::membership::unassigned_candidate, node::queue_runtime::probe_queue_run};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::sync::atomic::Ordering;
use std::time::Duration;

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

    pub(super) async fn probe_unassigned_holders(&self, base: &LoadedControl) {
        let root = base.root();
        if root.scheduler.coordinator_node.is_some() {
            return;
        }
        // Keep this work on the repair task, separate from ordinary heartbeat
        // loss observation. An unreachable member cannot stall the latter.
        let mut members = root.nodes.iter().filter(|member| {
            member.state == NodeState::Ready && member.registration == Registration::Verified
        });
        let mut probes = FuturesUnordered::new();
        for member in members.by_ref().take(4) {
            probes.push(self.probe_unassigned(base, member.clone()));
        }
        while let Some(result) = probes.next().await {
            if result.is_ok() {
                // Publication changes the root. Use a fresh view for the
                // next repair, whichever proof was accepted here.
                break;
            }
            if let Some(member) = members.next() {
                probes.push(self.probe_unassigned(base, member.clone()));
            }
        }
    }
}
