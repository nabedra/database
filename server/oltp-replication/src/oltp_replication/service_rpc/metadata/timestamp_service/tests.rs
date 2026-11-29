use super::*;

#[test]
fn d01_t9_allocate_direct_admits_the_direct_leader_role() {
    assert!(allocate_direct_permitted(&ServiceAction::DirectLeader));
    assert!(allocate_direct_permitted(&ServiceAction::Owner));
    assert!(allocate_direct_permitted(
        &ServiceAction::ParticipantProof {
            source_group: nabedra_rt::ids::uuid_v4(),
        }
    ));
    assert!(!allocate_direct_permitted(&ServiceAction::ApiIngress));
}

#[test]
fn vs16_collection_floor_admits_only_the_owner_and_direct_leader_roles() {
    assert!(advance_floor_permitted(&ServiceAction::Owner));
    assert!(advance_floor_permitted(&ServiceAction::DirectLeader));
    assert!(!advance_floor_permitted(&ServiceAction::ApiIngress));
    assert!(!advance_floor_permitted(&ServiceAction::ParticipantProof {
        source_group: nabedra_rt::ids::uuid_v4(),
    }));
}
