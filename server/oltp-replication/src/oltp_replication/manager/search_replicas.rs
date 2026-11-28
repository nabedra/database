//! The replicas a search endpoint serves from (contract-w2 2.3): a running
//! local replica of the group that is not retiring.
use super::*;
use crate::oltp::mvcc::store::ParticipantHandle;
use crate::oltp_replication::search_rpc::LocalReplicas;
use std::sync::Weak;

pub(super) struct HostedReplicas {
    routes: Weak<Mutex<BTreeMap<uuid::Uuid, GroupRoutes>>>,
    shared: Arc<WorkerSharedResources>,
}
impl HostedReplicas {
    pub(super) fn new(manager: &HostedGroupManager) -> Arc<Self> {
        Arc::new(Self {
            routes: Arc::downgrade(&manager.routes),
            shared: manager.shared.clone(),
        })
    }
}
impl LocalReplicas for HostedReplicas {
    fn participant(&self, group: &GroupIdentity) -> Option<Arc<ParticipantHandle>> {
        let routes = self.routes.upgrade()?;
        let running = {
            let routes = routes.lock().ok()?;
            routes
                .get(&group.group_id)?
                .replicas
                .values()
                .filter(|route| !route.retiring)
                .find_map(|route| {
                    route
                        .typed
                        .clone()
                        .downcast::<RaftConsensus<DataConfig, ParticipantMachine>>()
                        .ok()
                })?
        };
        if running.state.store().identity() != group {
            return None;
        }
        let machine = ParticipantMachine::new(running.state.store().clone()).ok()?;
        Some(Arc::new(ParticipantHandle::new(machine, running)))
    }
    fn resources(&self) -> &Arc<WorkerSharedResources> {
        &self.shared
    }
}

impl HostedGroupManager {
    pub(super) fn search_feed_endpoint(
        &self,
        group: GroupIdentity,
        roles: Arc<dyn crate::oltp_replication::search_rpc::RoleCheck>,
    ) -> Arc<crate::oltp_replication::search_rpc::SearchRpcEndpoint> {
        crate::oltp_replication::search_rpc::feed_endpoint(
            group,
            roles,
            HostedReplicas::new(self),
            self.search_images.clone(),
        )
    }
}

#[cfg(test)]
mod tests;
