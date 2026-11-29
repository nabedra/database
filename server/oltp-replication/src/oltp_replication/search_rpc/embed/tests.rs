use super::*;
use crate::oltp::mvcc::store::embed::EmbedRecord;

fn item(attempts: u32) -> EmbedItem {
    let source_version = CommitTs::new(1).unwrap();
    EmbedItem {
        key: MvccKey::Row {
            table_id: Uuid::from_u128(123),
            primary_key: Key::Int64(1),
        },
        column: 1,
        record: EmbedRecord {
            source_version,
            id: source_version,
            generation: 0,
            attempts,
            limit: 10,
            failed: None,
        },
    }
}

#[test]
fn vs13_embedding_lease_expires_after_lost_message_or_crash() {
    let mut leases = Leases::default();
    let now = time::now();
    let expires = now + Duration::from_secs(1);
    let claim = claim(&item(0)).unwrap();
    assert!(leases.available(&claim));
    leases.until.insert(claim, expires);
    leases.refresh(None, now);
    assert!(!leases.available(&claim));
    leases.refresh(None, expires);
    assert!(leases.available(&claim));
    assert_eq!(item(0).record.attempts, 0);
}

#[test]
fn vs13_embedding_a_counted_failure_can_lease_the_next_attempt() {
    let mut leases = Leases::default();
    let now = time::now();
    let old = claim(&item(0)).unwrap();
    let new = claim(&item(1)).unwrap();
    leases.until.insert(old, now + Duration::from_secs(1));
    assert!(!leases.available(&old));
    assert!(leases.available(&new));
}

#[test]
fn vs17_embedding_request_frame_limits() {
    let mut req = SearchPrologue {
        version: SEARCH_VERSION,
        method: MethodName::EmbedSet,
        body_bytes: REQUEST_BYTES,
        vector_bytes: VECTOR_BYTES,
    };
    assert!(bounds(&req).is_ok());
    req.body_bytes += 1;
    assert!(bounds(&req).is_err());
    req.body_bytes = 0;
    assert!(bounds(&req).is_err());
    req.body_bytes = 1;
    for bad in [0, 1, 5, VECTOR_BYTES + 4] {
        req.vector_bytes = bad;
        assert!(bounds(&req).is_err());
    }
    req.method = MethodName::EmbedFail;
    req.vector_bytes = 4;
    assert!(bounds(&req).is_err());
    req.vector_bytes = 0;
    assert!(bounds(&req).is_ok());
}

#[test]
fn vs12_embedding_row_binding_refuses_another_table() {
    let key = item(0).key;
    let mut group = GroupIdentity {
        kind: GroupKind::Data {
            table_id: Uuid::from_u128(123),
            shard_id: Uuid::from_u128(3),
        },
        cluster_id: Uuid::from_u128(1),
        group_id: Uuid::from_u128(2),
        database: Text::try_from("db").unwrap(),
        group_format_version: 1,
    };
    assert_eq!(
        row(&group, &key).unwrap(),
        (Uuid::from_u128(123), Key::Int64(1))
    );
    group.kind = GroupKind::Data {
        table_id: Uuid::from_u128(124),
        shard_id: Uuid::from_u128(3),
    };
    assert!(row(&group, &key).is_err());
}

#[test]
fn vs13_embedding_post_apply_reply_refusal_preserves_unknown() {
    let error = ProtocolError::new(
        ErrorCode::Overloaded,
        "reply buffer full",
        Outcome::NotApplied,
    );
    for method in [
        MethodName::EmbedSet,
        MethodName::EmbedFail,
        MethodName::Requeue,
    ] {
        assert_eq!(after_reply(method, error.clone()).outcome, Outcome::Unknown);
    }
    assert_eq!(
        after_reply(MethodName::EmbedLease, error).outcome,
        Outcome::NotApplied
    );
}

#[test]
fn vs17_embedding_refuses_nonfinite_and_partial_vector_sections() {
    let shared = WorkerSharedResources::new(2, Default::default(), Default::default()).unwrap();
    let finite = 1.0f32.to_le_bytes();
    assert!(dense(&shared, VecRef { offset: 0, len: 4 }, &finite).is_ok());
    for value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        assert!(dense(&shared, VecRef { offset: 0, len: 4 }, &value.to_le_bytes()).is_err());
    }
    assert!(dense(&shared, VecRef { offset: 0, len: 4 }, &[0; 8]).is_err());
    assert!(dense(&shared, VecRef { offset: 4, len: 4 }, &[0; 8]).is_err());
    assert!(dense(&shared, VecRef { offset: 0, len: 0 }, &[]).is_err());
}

#[tokio::test]
async fn vs13_embedding_leader_change_discards_the_previous_terms_leases() {
    use crate::oltp::{
        mvcc::store::direct::RangeClock,
        pool::{OltpPool, PoolIdentity},
    };

    let root = std::env::temp_dir().join(format!("embed-clock-{}", nabedra_rt::ids::uuid_v4()));
    let group = GroupIdentity {
        kind: GroupKind::Data {
            table_id: Uuid::from_u128(123),
            shard_id: Uuid::from_u128(3),
        },
        cluster_id: Uuid::from_u128(1),
        group_id: Uuid::from_u128(2),
        database: Text::try_from("db").unwrap(),
        group_format_version: 1,
    };
    let shared = WorkerSharedResources::new(2, Default::default(), Default::default()).unwrap();
    let pool = OltpPool::open_development(
        &root,
        PoolIdentity {
            engine: "oltp".into(),
            pool_format_version: 2,
            cluster_id: group.cluster_id,
            worker_id: nabedra_rt::ids::uuid_v4(),
            pool_id: nabedra_rt::ids::uuid_v4(),
        },
        shared,
    )
    .unwrap();
    let store = pool.group(group).await.unwrap();
    let clock = RangeClock::for_store(&store);
    clock.lead(1);
    clock.observe_applied(AppliedPosition {
        index: 1,
        term: 1,
        node_id: 1,
    });
    let now = time::now();
    let claim = claim(&item(0)).unwrap();
    let mut leases = Leases::default();
    leases.refresh(clock.leader_token(), now);
    leases.until.insert(claim, now + Duration::from_secs(60));
    leases.cursor = Some((item(0).key, 1));
    assert!(!leases.available(&claim));

    clock.step_down();
    clock.lead(2);
    clock.observe_applied(AppliedPosition {
        index: 2,
        term: 2,
        node_id: 1,
    });
    leases.refresh(clock.leader_token(), now);
    assert!(leases.available(&claim));
    assert!(leases.cursor.is_none());
    drop(clock);
    drop(store);
    drop(pool);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn vs17_embedding_lease_memory_has_a_hard_entry_cap() {
    let mut leases = Leases::default();
    let expires = time::now() + Duration::from_secs(60);
    for attempts in 0..MAX_LEASES {
        leases
            .until
            .insert(claim(&item(attempts as u32)).unwrap(), expires);
    }
    let extra = claim(&item(MAX_LEASES as u32)).unwrap();
    assert!(!leases.available(&extra));
}
