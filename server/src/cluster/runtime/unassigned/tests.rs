use super::*;
use crate::{
    cluster::{
        attachment::tests::{deadline, store},
        controller::{Owner, OwnershipChange, OwnershipObservation},
        membership::ReadinessInput,
        state::LeaseState,
        store::{OwnershipOutcome, PreparedMembership, PreparedOwnership},
    },
    node::queue_runtime::fixture_root,
};
use std::sync::Mutex;
use uuid::Uuid;

#[tokio::test(start_paused = true)]
async fn probe_scan_refreshes_lease_before_reaching_a_healthy_trailing_worker() {
    const UNRESPONSIVE: usize = 12;
    let owner = Owner {
        process_id: Uuid::from_u128(42),
        epoch: 1,
    };
    for cohort in [
        ProbeMembers::VacantHolders,
        ProbeMembers::StartingRegistrations,
    ] {
        let started = time::now();
        let mut root = fixture_root(UNRESPONSIVE + 1);
        root.scheduler.coordinator_node = None;
        root.controller.owner_id = Some(owner.process_id);
        root.controller.epoch = owner.epoch;
        root.controller.lease_state = LeaseState::Held;
        root.controller.lease_until_ms = Some(15_000);
        if cohort == ProbeMembers::StartingRegistrations {
            for member in &mut root.nodes {
                member.state = NodeState::Starting;
                member.registration = Registration::Registered;
            }
        }
        let healthy = root.nodes[UNRESPONSIVE].node_id;
        let fence = CatalogFence {
            run_id: Uuid::from_u128(43),
            scheduler_term: root.scheduler.scheduler_term,
        };
        let storage = store(Some(&root));
        let base = storage.load_control(deadline()).await.unwrap();
        let launches = Mutex::new(Vec::new());
        let launches = &launches;
        let probe_store = &storage;
        let scan = probe_member_groups(
            base,
            cohort,
            || false,
            || async {
                storage
                    .load_control(deadline())
                    .await
                    .map_err(|_| unavailable())
            },
            |base, member| async move {
                launches
                    .lock()
                    .unwrap()
                    .push((member.node_id, base.root().revision));
                if member.node_id != healthy {
                    time::sleep(Duration::from_secs(2)).await;
                    return Err(unavailable());
                }

                // Stub only the signed network proof. Election still binds
                // the observed member and submits through the original CAS.
                let root = base.root();
                let challenge = Uuid::from_u128(44);
                let proof = ReadinessInput {
                    cluster_id: root.cluster_id,
                    member,
                    observation: OwnershipObservation::new(root).unwrap(),
                    challenge,
                    verified_challenge: challenge,
                    initialized: true,
                };
                let candidate = unassigned_candidate(
                    root,
                    owner,
                    &proof,
                    fence,
                    fence.run_id,
                    Uuid::from_u128(45),
                )
                .unwrap();
                let prepared = PreparedMembership::prepare((*base).clone(), candidate).unwrap();
                match prepared.submit(probe_store, deadline()).await.unwrap() {
                    OwnershipOutcome::Acknowledged(_) => Ok(()),
                    _ => Err(unavailable()),
                }
            },
        );
        let healthy_at = 2 * (UNRESPONSIVE / cohort.width()) as u64;
        let renew = async {
            let mut last_renew = 0;
            for at in (5..healthy_at).step_by(5) {
                time::sleep_until(started + Duration::from_secs(at)).await;
                let loaded = storage.load_control(deadline()).await.unwrap();
                let renewal = PreparedOwnership::prepare(
                    loaded,
                    OwnershipChange::Renew(owner),
                    at * 1000,
                    Uuid::from_u128(2000 + at as u128),
                )
                .unwrap();
                assert!(matches!(
                    renewal.submit(&storage, deadline()).await.unwrap(),
                    OwnershipOutcome::Acknowledged(_)
                ));
                last_renew = at;
            }
            last_renew
        };
        let (scanned, last_renew) = tokio::join!(scan, renew);
        scanned.unwrap();
        assert_eq!(time::now() - started, Duration::from_secs(healthy_at));

        let current = storage.load_control(deadline()).await.unwrap();
        assert_eq!(current.root().scheduler.coordinator_node, Some(healthy));
        assert_eq!(
            current.root().scheduler.scheduler_term,
            fence.scheduler_term
        );
        assert_eq!(
            current.root().controller.lease_until_ms,
            Some(15_000 + last_renew * 1000)
        );
        assert_eq!(current.root().nodes[UNRESPONSIVE].state, NodeState::Ready);
        let launches = launches.lock().unwrap();
        assert_eq!(launches.len(), root.nodes.len());
        assert_eq!(
            launches.last(),
            Some(&(healthy, current.root().revision - 1))
        );
        let mut visited = launches
            .iter()
            .map(|(node_id, _)| *node_id)
            .collect::<Vec<_>>();
        visited.sort_unstable();
        assert_eq!(
            visited,
            root.nodes
                .iter()
                .map(|node| node.node_id)
                .collect::<Vec<_>>()
        );
    }
}
