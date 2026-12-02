use super::*;
use crate::oltp::mvcc::store::{direct_entry, embed::EMBED, row, search::CollectVersions};
use nabedra_oltp_types::owned::{OwnedPayload, serialized_digest};
use serde_json::json;

#[tokio::test]
async fn vs16_participant_command_selects_and_round_trips_the_binary_search_payload() {
    let s = S::new().await;
    assert!(!s.f.first_fence.has_binary_section());
    let write = s.write(
        1,
        None,
        Some(json!({"id": 1})),
        vec![s.set(PLAIN, s.dense(1))],
    );
    let command = ParticipantCommand::Direct(s.commit(10, vec![write]));
    assert_eq!(command.to_string(), "participant-direct");
    assert!(command.has_binary_section());
    let bytes = command.binary_len().unwrap();
    assert!(bytes > 1);
    let mut encoded = vec![0; bytes];
    command.encode_binary(&mut encoded).unwrap();
    let budget = ParticipantCommand::binary_decode_budget(&encoded).unwrap();
    assert!(budget >= bytes);
    let resources = s.f.shared();
    let owner = Arc::new(resources.reserve_scratch(ByteClass::Data, budget).unwrap());
    let decoded = ParticipantCommand::decode_binary(&encoded, owner).unwrap();
    assert_eq!(
        serialized_digest(decoded.payload().unwrap()).unwrap(),
        serialized_digest(&command).unwrap()
    );
    assert_eq!(direct_entry::command_len(&command).unwrap(), bytes);
}

#[tokio::test]
async fn vs16_search_commands_charge_each_dynamic_key_and_require_owned_vectors() {
    let s = S::new().await;
    let key = "x".repeat(256);
    let additional = key.capacity();
    let command_bytes = |command| {
        OwnedCommand::new_owned(command, s.f.shared(), ByteClass::Data)
            .unwrap()
            .decode_owner()
            .unwrap()
            .bytes()
    };
    let set = s.set_vector(1, 10, 10, 11);
    let report = EmbedFailed {
        authority: s.f.authority,
        table_id: s.f.table,
        primary_key: Key::Int64(1),
        column: EMBEDDED,
        source_version: ts(10),
        id: ts(10),
        attempt: 0,
        generation: 0,
        terminal: false,
        reason: Text::try_from("backend returned an error").unwrap(),
    };
    let requeue = RequeueEmbedding {
        authority: s.f.authority,
        table_id: s.f.table,
        primary_key: Key::Int64(1),
        column: EMBEDDED,
        source_version: ts(10),
        id: ts(10),
        generation: 0,
    };
    let collect = CollectVersions {
        authority: s.f.authority,
        table_id: s.f.table,
        safe_ts: ts(10),
        through: s.last(),
        max_rows: 1,
        after: Some(Key::Int64(1)),
        vector_after: None,
    };
    for (small, large) in [
        (
            ParticipantCommand::SetVector(set.clone()),
            ParticipantCommand::SetVector(SetVector {
                primary_key: Key::Utf8(key.clone()),
                ..set.clone()
            }),
        ),
        (
            ParticipantCommand::EmbedFailed(report.clone()),
            ParticipantCommand::EmbedFailed(EmbedFailed {
                primary_key: Key::Utf8(key.clone()),
                ..report
            }),
        ),
        (
            ParticipantCommand::RequeueEmbedding(requeue.clone()),
            ParticipantCommand::RequeueEmbedding(RequeueEmbedding {
                primary_key: Key::Utf8(key.clone()),
                ..requeue
            }),
        ),
        (
            ParticipantCommand::CollectVersions(collect.clone()),
            ParticipantCommand::CollectVersions(CollectVersions {
                after: Some(Key::Utf8(key)),
                ..collect
            }),
        ),
    ] {
        let minimum = command_bytes(small) + additional;
        assert!(command_bytes(large) >= minimum);
    }

    let mut key = String::with_capacity(8 << 10);
    key.push_str("row");
    let unowned = ParticipantCommand::SetVector(SetVector {
        primary_key: Key::Utf8(key),
        value: serde_json::from_str(r#"{"kind":"dense","data":"AAAAAAAAAAA="}"#).unwrap(),
        ..set
    });
    assert!(OwnedCommand::new_owned(unowned, s.f.shared(), ByteClass::Data).is_err());
}

fn bool_fields(s: &S, row_charged: bool, vector_charged: bool) -> (CanonicalJson, VectorValue) {
    let row = if row_charged {
        s.f.json(json!({"id": 1}))
    } else {
        serde_json::from_str(r#"{"id":1}"#).unwrap()
    };
    let vector = if vector_charged {
        s.dense(1)
    } else {
        serde_json::from_str(r#"{"kind":"dense","data":"AAAAAAAAAAA="}"#).unwrap()
    };
    (row, vector)
}

#[tokio::test]
async fn vs16_prepared_and_direct_writes_charge_owned_heap_and_validate_every_dynamic_field() {
    let s = S::new().await;
    let wide = "x".repeat(8 << 10);
    let key = MvccKey::Row {
        table_id: s.f.table,
        primary_key: Key::Utf8(wide),
    };
    for (row_charged, vector_charged) in [(true, true), (true, false), (false, true)] {
        let (value, vector) = bool_fields(&s, row_charged, vector_charged);
        let write = PreparedWrite {
            key: key.clone(),
            expected_version: None,
            change: Change::PutRow {
                value,
                search: Box::new(RowSearch {
                    vectors: vec![s.set(PLAIN, vector)],
                    backfill: Vec::new(),
                }),
            },
        };
        assert_eq!(
            OwnedCommand::new_owned(write, s.f.shared(), ByteClass::Data).is_ok(),
            row_charged && vector_charged
        );
    }

    let prepared = |key| PreparedWrite {
        key,
        expected_version: None,
        change: Change::Delete,
    };
    let minimum = |key| {
        OwnedCommand::new_owned(prepared(key), s.f.shared(), ByteClass::Data)
            .unwrap()
            .decode_owner()
            .unwrap()
            .bytes()
    };
    assert!(minimum(key.clone()) >= minimum(s.f.key(1)) + key.heap_bytes());

    for (result_charged, row_charged, vector_charged) in [
        (true, true, true),
        (false, true, true),
        (true, false, true),
        (true, true, false),
    ] {
        let (value, vector) = bool_fields(&s, row_charged, vector_charged);
        let mut write = s.write(1, None, None, vec![s.set(PLAIN, vector)]);
        write.key = key.clone();
        write.value = Some(value);
        let mut commit = s.commit(10, vec![write]);
        if !result_charged {
            commit.result = serde_json::from_str("null").unwrap();
        }
        assert_eq!(
            commit.fields_attached(),
            result_charged && row_charged && vector_charged
        );
    }
    let mut write = s.write(1, None, None, Vec::new());
    let bare = s.commit(10, vec![write.clone()]).heap_bytes().unwrap();
    write.key = key.clone();
    assert!(s.commit(10, vec![write]).heap_bytes().unwrap() >= bare + key.heap_bytes());
}

#[tokio::test]
async fn vs16_applied_embedding_and_backfill_entries_release_registered_range_clock_writers() {
    let mut s = S::new().await;
    let write = s.write(1, None, Some(json!({"id": 1, "body": "word"})), Vec::new());
    assert_eq!(s.direct(10, write).await, applied(10));
    let clock = s.f.machine().clock.clone();
    clock.lead(1);
    let leader = clock.leader_token().unwrap();

    clock
        .register_pending(leader, ts(11), vec![s.f.key(1)])
        .unwrap();
    assert_eq!(clock.pending_len(), 1);
    assert_eq!(
        s.embed(s.set_vector(1, 10, 10, 11)).await,
        SearchReply::Set { commit_ts: ts(11) }
    );
    assert_eq!(clock.pending_len(), 0);

    clock.register_pending(leader, ts(12), Vec::new()).unwrap();
    assert_eq!(clock.pending_len(), 1);
    assert!(matches!(
        s.backfill(s.page(12)).await,
        SearchReply::Backfilled { .. }
    ));
    assert_eq!(clock.pending_len(), 0);
}

#[tokio::test]
async fn vs16_resolved_queued_transactions_replay_after_their_timestamp_closes() {
    let mut s = S::new().await;
    let write = s.put_row(1, None, json!({"id":1}), Vec::new());
    let plan = s.f.queued_plan(9, std::slice::from_ref(&write));
    assert!(matches!(
        s.f.prepare(&plan, vec![write]).await,
        ParticipantReply::PreparedPage { .. }
    ));
    s.f.seal_and_resolve(&plan, 10).await;
    assert!(matches!(s.close(20).await, SearchReply::Closed { .. }));
    let before = s.f.dump().await;
    s.f.seal_and_resolve(&plan, 10).await;
    assert_eq!(s.f.dump().await, before);
}

fn index_key(s: &S, row_id: i64) -> MvccKey {
    MvccKey::IndexEntry {
        table_id: s.f.table,
        index_id: Uuid::from_u128(73),
        values: Page::new(vec![IndexValue::Int64(1)]).unwrap(),
        primary_key: Key::Int64(row_id),
    }
}

#[tokio::test]
async fn vs16_secondary_index_values_never_create_row_embedding_work() {
    let mut s = S::new().await;
    let mut write = s.write(1, None, Some(json!({"id":1})), Vec::new());
    write.index.push(IndexChange {
        key: index_key(&s, 1),
        expected_version: None,
        value: Some(s.f.json(json!({"body":"index-only"}))),
    });
    assert_eq!(s.direct(10, write).await, applied(10));
    assert!(s.records(EMBED).await.is_empty());

    let index = PreparedWrite {
        key: index_key(&s, 2),
        expected_version: None,
        change: Change::Put(s.f.json(json!({"body":"index-only"}))),
    };
    let plan = s.f.queued_plan(11, std::slice::from_ref(&index));
    assert!(matches!(
        s.f.prepare(&plan, vec![index]).await,
        ParticipantReply::PreparedPage { .. }
    ));
    s.f.seal_and_resolve(&plan, 12).await;
    assert!(s.records(EMBED).await.is_empty());
}

#[tokio::test]
async fn vs16_direct_batch_reserves_base_overhead_and_search_cost_only_for_rows() {
    let s = S::new().await;
    let raw =
        s.f.machine()
            .store()
            .read(BUDGET, |view| {
                let raw = view.pinned(CONFIG)?.unwrap();
                view.copy_output(&raw)
            })
            .await
            .unwrap();
    let searched: Config = serde_json::from_slice(raw.as_slice()).unwrap();
    let plain = Config {
        search: None,
        ..searched.clone()
    };
    let mut write = s.write(1, None, Some(json!({"id":1})), Vec::new());
    write.index.push(IndexChange {
        key: index_key(&s, 1),
        expected_version: None,
        value: None,
    });
    let row_cost = row::write_cost(write.search.as_deref(), key_length(&write.key).unwrap());
    let command = s.commit(10, vec![write]);
    let base = batch_estimate(&plain, &command, 50).unwrap();
    assert!(base > 16 << 10);
    assert_eq!(
        batch_estimate(&searched, &command, 50).unwrap(),
        base + row_cost
    );
}

#[test]
fn vs16_fixed_canonical_json_refuses_bytes_after_the_complete_value() {
    let shared = shared();
    assert!(CanonicalJson::from_canonical_bytes(&shared, br#"{"id":1}"#, 32).is_ok());
    assert!(CanonicalJson::from_canonical_bytes(&shared, br#"{"id":1} "#, 32).is_err());
}
