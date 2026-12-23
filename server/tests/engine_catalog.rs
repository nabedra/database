#![allow(clippy::disallowed_methods)] // integration tests drive real processes and real time; the phase 7 seam covers server/src
use nabedra_database_server::{engine::Engine, protocol, storage};
use nabedra_database_server::{
    partition_size::PartitionSize,
    worker_pool::{WorkerPool, WorkerThreads},
};
use std::{collections::BTreeSet, num::NonZeroUsize};
#[path = "support/sharded.rs"]
mod sharded;
#[path = "support/storage.rs"]
mod support;

use protocol::{ColumnType, CreatePayload, ErrorCode, Outcome, TableFormat};
use storage::{Namespace, ObjectKey, Storage, SweepOutcome, TableHeadState, WriteCondition};
use support::Fake;

fn payload(name: &str) -> CreatePayload {
    CreatePayload {
        name: name.into(),
        schema: [
            ("id".into(), ColumnType::Int64),
            ("text".into(), ColumnType::Utf8),
            ("number".into(), ColumnType::Float64),
            ("flag".into(), ColumnType::Bool),
        ]
        .into(),
        key: "id".into(),
        format: TableFormat::Parquet,
        nullable_columns: Default::default(),
    }
}

async fn engine() -> (Engine<Fake>, WorkerThreads) {
    let storage = Storage::new(Fake::default(), Namespace::new("test/").unwrap());
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    sharded::initialize(&engine).await;
    (engine, workers)
}

async fn create(engine: &Engine<Fake>, name: &str) -> protocol::TableDescriptor {
    let table = engine.create(payload(name)).await.unwrap();
    sharded::stored(engine, &table).await
}

#[tokio::test]
async fn creation_publishes_a_namespace_binding_and_an_empty_table_head() {
    let (engine, workers) = engine().await;
    let clone = engine.clone(); // Fake deliberately does not implement Clone.
    assert!(std::sync::Arc::ptr_eq(
        engine.coordinator(),
        clone.coordinator()
    ));
    let table = create(&clone, "mixed").await;
    let store = engine.storage();
    let namespace = store.load_table_namespace().await.unwrap();
    let head = store.load_table_head(table.id).await.unwrap();
    assert_eq!(
        store.namespace_resolve(&namespace, "mixed").await.unwrap(),
        Some(table.id)
    );
    assert_eq!(head.state(), TableHeadState::Live);
    assert_eq!(head.fence(), namespace.fence());
    assert_eq!(head.snapshot().descriptor, table);
    assert_eq!(head.revision(), 1);
    assert_ne!(head.decision_head(), Some(table.id));
    assert!(head.snapshot().index.is_empty());
    assert_eq!(
        table.column_ids.keys().collect::<BTreeSet<_>>(),
        table.schema.keys().collect::<BTreeSet<_>>()
    );
    assert_eq!(head.snapshot().last_column_id, 4);
    assert!(sharded::shards(store, &table).await.is_empty());
    {
        let state = store.backend().state.lock().unwrap();
        let namespace_key = format!("test/{}", ObjectKey::table_namespace().as_str());
        let head_key = format!("test/{}", ObjectKey::table_head(table.id).as_str());
        let namespace_puts: Vec<_> = state
            .put_keys
            .iter()
            .enumerate()
            .filter_map(|(i, key)| (key == &namespace_key).then_some(i))
            .collect();
        let head_put = state
            .put_keys
            .iter()
            .position(|key| key == &head_key)
            .unwrap();
        assert_eq!(namespace_puts.len(), 3); // Initialize, reserve, publish.
        assert!(namespace_puts[1] < head_put && head_put < namespace_puts[2]);
        assert!(
            state
                .objects
                .values()
                .all(|(bytes, _)| !bytes.starts_with(b"PAR1"))
        );
    }
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn fresh_sorted_reads_and_rejected_creates_preserve_catalog() {
    let (engine, workers) = engine().await;
    let z = create(&engine, "zebra").await;
    let a = create(&engine.clone(), "alpha").await;
    let gets = engine.storage().backend().state.lock().unwrap().gets;
    assert_eq!(engine.list().await.unwrap(), vec![a.clone(), z.clone()]);
    assert_eq!(engine.describe("alpha".into()).await.unwrap(), a);
    assert_eq!(
        engine.storage().backend().state.lock().unwrap().gets,
        gets + 7 // Each lookup reads the control root, one name-index page, and its head(s).
    );
    let store = engine.storage();
    let namespace = store.load_table_namespace().await.unwrap();
    let a_head = store.load_table_head(a.id).await.unwrap();
    let z_head = store.load_table_head(z.id).await.unwrap();
    let request_id = uuid::Uuid::new_v4();
    let duplicate = serde_json::to_vec(&protocol::Request {
        request_id,
        operation: protocol::Operation::Create(payload("zebra")),
    })
    .unwrap();
    let response = engine
        .execute_table_request(&duplicate, namespace.fence(), None)
        .await
        .unwrap();
    assert_eq!(response.status, 409);
    let error = serde_json::from_slice::<protocol::ErrorResponse>(&response.body)
        .unwrap()
        .error;
    assert_eq!(
        (error.code, error.outcome),
        (ErrorCode::Conflict, Outcome::NotApplied)
    );
    let decision = engine
        .table_decision(request_id, Some(&duplicate))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decision.response_body.as_bytes(), response.body);
    let after = store.load_table_namespace().await.unwrap();
    assert_eq!(
        store
            .namespace_binding_page(&namespace, None, 100)
            .await
            .unwrap()
            .bindings,
        store
            .namespace_binding_page(&after, None, 100)
            .await
            .unwrap()
            .bindings
    );
    assert_eq!(store.load_table_head(a.id).await.unwrap(), a_head);
    assert_eq!(store.load_table_head(z.id).await.unwrap(), z_head);
    let after_duplicate = store.backend().state.lock().unwrap().objects.clone();
    for invalid in [
        payload("bad-name"),
        CreatePayload {
            key: "flag".into(),
            ..payload("bad_key")
        },
        CreatePayload {
            schema: Default::default(),
            ..payload("no_columns")
        },
    ] {
        assert_eq!(
            engine.create(invalid).await.unwrap_err().code,
            ErrorCode::ValidationError
        );
    }
    assert_eq!(
        engine.describe("bad-name".into()).await.unwrap_err().code,
        ErrorCode::ValidationError
    );
    assert_eq!(
        engine.describe("absent".into()).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert_eq!(
        store.backend().state.lock().unwrap().objects,
        after_duplicate
    );
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn drop_replays_by_uuid_and_reclaims_only_the_unpinned_retired_prefix() {
    use protocol::{
        Key, KeyPayload, Operation, Request, RowPayload, Scalar, SuccessResponse, TablePayload,
    };
    use storage::StorageError;
    use uuid::Uuid;

    let (engine, workers) = engine().await;
    let store = engine.storage();
    let fence = store.load_table_namespace().await.unwrap().fence();
    let old = create(&engine, "same").await;
    let row: protocol::Row = [
        ("id".into(), Scalar::Int64(1)),
        ("text".into(), Scalar::Utf8("one".into())),
        ("number".into(), Scalar::Float64(1.0)),
        ("flag".into(), Scalar::Bool(true)),
    ]
    .into();
    let insert = |table_id| {
        Operation::Insert(RowPayload {
            table_id,
            row: row.clone(),
        })
    };
    let wire = |operation| {
        serde_json::to_vec(&Request {
            request_id: Uuid::new_v4(),
            operation,
        })
        .unwrap()
    };
    let old_insert = wire(insert(old.id));
    let committed = engine
        .execute_table_request(&old_insert, fence, None)
        .await
        .unwrap();
    assert_eq!(committed.status, 200);

    let get = |table_id| KeyPayload {
        table_id,
        key: Key::Int64(1),
    };
    let operation = Operation::Get(get(old.id));
    let pin = engine
        .pin_operation(&operation, fence, Uuid::new_v4())
        .await
        .unwrap()
        .unwrap();
    let old_files = sharded::shards(store, &old).await;
    let data_key = ObjectKey::parse_partition(&old_files[0].file.object, old.id).unwrap();
    let drop_body = wire(Operation::Drop(TablePayload { table_id: old.id }));
    let dropped = engine
        .execute_table_request(&drop_body, fence, None)
        .await
        .unwrap();
    assert_eq!(dropped.status, 200);
    assert_eq!(
        store.load_table_head(old.id).await.unwrap().state(),
        TableHeadState::Retired
    );
    assert!(engine.list().await.unwrap().is_empty());
    assert_eq!(
        engine.get(get(old.id)).await.unwrap_err().code,
        ErrorCode::NotFound
    );

    let new = create(&engine, "same").await;
    assert_ne!(old.id, new.id);
    let mut ids = [old.id, new.id];
    ids.sort_unstable();
    let first = store.list_table_controls(None, 1).await.unwrap();
    assert_eq!(first.table_ids, ids[..1]);
    assert_eq!(first.next, Some(ids[0]));
    let last = store.list_table_controls(first.next, 1).await.unwrap();
    assert_eq!(last.table_ids, ids[1..]);
    assert_eq!(last.next, None);

    engine.execute(insert(new.id)).await.unwrap();
    assert_eq!(
        engine.drop(old.id).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert_eq!(engine.describe("same".into()).await.unwrap(), new);
    assert_eq!(
        store.sweep_retired_table(old.id, 1).await.unwrap(),
        SweepOutcome::Pinned
    );
    let response = engine
        .execute_table_request(&wire(operation), fence, Some(&pin))
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    let result: SuccessResponse<Option<protocol::Row>> =
        serde_json::from_slice(&response.body).unwrap();
    assert_eq!(result.data, Some(row.clone()));

    engine.release_operation_pin(Some(&pin)).await.unwrap();
    let old_prefix = format!("test/tables/{}/", old.id);
    let old_count = store
        .backend()
        .state
        .lock()
        .unwrap()
        .objects
        .keys()
        .filter(|key| key.starts_with(&old_prefix))
        .count();
    assert!(
        old_count > 1,
        "shards and index pages require more than one sweep"
    );
    for _ in 0..old_count {
        assert_eq!(
            store.sweep_retired_table(old.id, 1).await.unwrap(),
            SweepOutcome::Deleted(1)
        );
    }
    assert_eq!(
        store.sweep_retired_table(old.id, 1).await.unwrap(),
        SweepOutcome::Empty
    );
    assert_eq!(
        store.read(&data_key, 1).await.unwrap_err(),
        StorageError::NotFound
    );

    // A delayed upload can arrive after an empty listing.
    store
        .put(&data_key, b"late upload".to_vec(), WriteCondition::Create)
        .await
        .unwrap();
    assert_eq!(
        store.sweep_retired_table(old.id, 1).await.unwrap(),
        SweepOutcome::Deleted(1)
    );
    assert_eq!(
        store.sweep_retired_table(old.id, 1).await.unwrap(),
        SweepOutcome::Empty
    );
    assert_eq!(
        store.sweep_retired_table(new.id, 1).await.unwrap_err(),
        StorageError::Conflict
    );
    let replayed = engine
        .execute_table_request(&old_insert, fence, None)
        .await
        .unwrap();
    assert_eq!(
        (replayed.status, replayed.body),
        (committed.status, committed.body)
    );
    let replayed = engine
        .execute_table_request(&drop_body, fence, None)
        .await
        .unwrap();
    assert_eq!(
        (replayed.status, replayed.body),
        (dropped.status, dropped.body)
    );
    assert_eq!(engine.get(get(new.id)).await.unwrap(), Some(row));
    assert_eq!(engine.describe("same".into()).await.unwrap(), new);
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn namespace_read_failures_never_reset_serving_state() {
    let (engine, workers) = engine().await;
    let new = create(&engine, "same").await;
    let store = engine.storage();
    let puts = store.backend().state.lock().unwrap().puts;
    store.backend().state.lock().unwrap().read_failure = true;
    assert_eq!(
        engine.list().await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    assert_eq!(
        engine.describe("same".into()).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    assert_eq!(
        engine.create(payload("failed")).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    assert_eq!(
        engine.drop(new.id).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    let key = format!("test/{}", ObjectKey::table_namespace().as_str());
    {
        let mut state = store.backend().state.lock().unwrap();
        state.read_failure = false;
        state.objects.remove(&key).unwrap();
    }
    assert_eq!(
        engine.list().await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    assert!(
        !store
            .backend()
            .state
            .lock()
            .unwrap()
            .objects
            .contains_key(&key)
    );
    store
        .backend()
        .state
        .lock()
        .unwrap()
        .objects
        .insert(key, (b"invalid".to_vec(), "etag".into()));
    assert_eq!(
        engine.list().await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    assert_eq!(
        store
            .load_table_head(new.id)
            .await
            .unwrap()
            .snapshot()
            .descriptor,
        new
    );
    assert_eq!(store.backend().state.lock().unwrap().puts, puts);
    workers.shutdown().await.unwrap();
}
