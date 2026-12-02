use super::*;
use crate::{
    protocol::{ColumnType, TableFormat},
    storage::{
        Namespace, SweepOutcome,
        sim::{Fault, Rule, SimObjectStore},
    },
};
use serde_json::json;
use std::time::Duration;

const NS: &str = "sharded/";

#[tokio::test]
async fn retired_stream_pin_cutoff_fences_missing_activity_and_spares_query() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "a", 100).await;
    store
        .finish_table_create(fence(1), table, "a")
        .await
        .unwrap();
    let stream = id(300);
    let query = id(301);
    let expiry = crate::node::queue_runtime::now_ms() + 90_000;
    // A worker can exit between durable pin admission and stream replication.
    // Reclaim that slot even if the table remains live.
    let orphan = id(299);
    store
        .pin_table_stream(table, fence(1), orphan, expiry)
        .await
        .unwrap();
    assert!(
        !store
            .expire_stream_pin_at(table, orphan, expiry + 3_999)
            .await
            .unwrap()
    );
    assert!(
        store
            .expire_stream_pin_at(table, orphan, expiry + 4_000)
            .await
            .unwrap()
    );
    assert!(matches!(
        store.load_reader_pin(table, orphan).await,
        Err(StorageError::NotFound)
    ));
    assert!(store.stream_pin_is_sealed(table, orphan).await.unwrap());
    backend.inject(Rule::put(
        &key(ObjectKey::table_head(table)),
        Fault::LostResponse,
    ));
    let admitted = store
        .pin_table_stream(table, fence(1), stream, expiry)
        .await
        .unwrap();
    assert_eq!(admitted.hard_expires_at(), Some(expiry));
    assert_eq!(
        store
            .pin_table_stream(table, fence(1), stream, expiry + 1)
            .await
            .unwrap(),
        admitted
    );
    store
        .pin_table_reader(table, fence(1), query)
        .await
        .unwrap();
    let data = ObjectKey::partition(table, id(400), 0);
    store
        .put(&data, vec![1], WriteCondition::Create)
        .await
        .unwrap();
    drop_table(&store, store.load_table_head(table).await.unwrap()).await;
    store.finish_table_drop(fence(1), table).await.unwrap();

    let activity = ObjectKey::stream_pin_activity(table, stream);
    assert!(matches!(
        store.read(&activity, 1024).await,
        Err(StorageError::NotFound)
    ));
    assert_eq!(
        store
            .sweep_retired_table_at(table, 128, expiry + 3_999)
            .await
            .unwrap(),
        SweepOutcome::Pinned
    );
    assert_eq!(
        store.load_reader_pin(table, stream).await.unwrap(),
        admitted
    );
    assert!(matches!(
        store.read(&activity, 1024).await,
        Err(StorageError::NotFound)
    ));
    assert_eq!(
        store
            .sweep_retired_table_at(table, 128, expiry + 4_000)
            .await
            .unwrap(),
        SweepOutcome::Pinned
    );
    assert!(store.stream_pin_is_sealed(table, stream).await.unwrap());
    assert_eq!(
        store.begin_stream_pin_read(table, stream, 1, id(302)).await,
        Err(StorageError::NotFound)
    );
    assert_eq!(
        store.load_reader_pin(table, stream).await,
        Err(StorageError::NotFound)
    );
    assert_eq!(
        store
            .load_reader_pin(table, query)
            .await
            .unwrap()
            .hard_expires_at(),
        None
    );
    assert_eq!(store.read(&data, 1).await.unwrap().bytes, vec![1]);
    store.release_reader_pin(table, query).await.unwrap();
    assert!(matches!(
        store
            .sweep_retired_table_at(table, 128, expiry + 4_000)
            .await
            .unwrap(),
        SweepOutcome::Deleted(_)
    ));
}

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

fn fence(term: u64) -> CatalogFence {
    CatalogFence {
        run_id: id(1),
        scheduler_term: term,
    }
}

fn storage(backend: SimObjectStore) -> Storage<SimObjectStore> {
    Storage::new(backend, Namespace::new(NS).unwrap())
}

fn key(key: ObjectKey) -> String {
    format!("{NS}{}", key.as_str())
}

fn budget() -> HistoryBudget {
    HistoryBudget::new(
        32,
        super::super::MAX_DECISION_BYTES + 32 * super::super::MAX_INDEX_PAGE_BYTES,
        nabedra_rt::time::now() + Duration::from_secs(5),
    )
    .unwrap()
}

fn decision(
    commit: u128,
    request: u128,
    base: Option<&LoadedTableHead>,
    operation: &str,
    payload: serde_json::Value,
) -> Decision {
    let request_id = id(request);
    let base_revision = base.map_or(0, LoadedTableHead::revision);
    Decision {
        version: 1,
        id: id(commit),
        parent: base.and_then(LoadedTableHead::decision_head),
        base_revision,
        revision: base_revision + 1,
        request_id,
        request_body: json!({"request_id": request_id, "operation": operation, "payload": payload})
            .to_string(),
        response_status: 200,
        response_body: json!({"request_id": request_id, "data": {}}).to_string(),
    }
}

async fn bind(
    store: &Storage<SimObjectStore>,
    table: Uuid,
    decision: &Decision,
    fence: CatalogFence,
    head: Option<&LoadedTableHead>,
) -> TableRequestBinding {
    store
        .bind_table_request(
            decision.request_id,
            table,
            decision.request_body.as_bytes(),
            fence,
            head,
        )
        .await
        .unwrap()
}

async fn reserve(
    store: &Storage<SimObjectStore>,
    fence: CatalogFence,
    table: Uuid,
    name: &str,
    request: u128,
) -> TableRequestBinding {
    let (binding, snapshot, decision) = create_candidate(store, fence, table, name, request).await;
    assert!(matches!(
        store
            .reserve_table(fence, &binding, name, snapshot, decision)
            .await
            .unwrap(),
        TableCreateReservation::Reserved(_)
    ));
    binding
}

async fn create_candidate(
    store: &Storage<SimObjectStore>,
    fence: CatalogFence,
    table: Uuid,
    name: &str,
    request: u128,
) -> (TableRequestBinding, TableSnapshot, Decision) {
    let descriptor = TableDescriptor {
        id: table,
        name: name.into(),
        schema: [("id".into(), ColumnType::Int64)].into(),
        key: "id".into(),
        format: TableFormat::Parquet,
        nullable_columns: BTreeSet::new(),
        column_ids: [("id".into(), 1)].into(),
    };
    let snapshot = TableSnapshot {
        index: store
            .build_range_index(table, ColumnType::Int64, &[])
            .await
            .unwrap(),
        descriptor,
        last_column_id: 1,
    };
    let mut decision = decision(
        request + 500,
        request,
        None,
        "table.create",
        json!({
            "name": name, "schema": {"id": "int64"}, "key": "id", "format": "parquet",
        }),
    );
    decision.response_body =
        json!({"request_id": decision.request_id, "data": &snapshot.descriptor}).to_string();
    let binding = bind(store, table, &decision, fence, None).await;
    (binding, snapshot, decision)
}

async fn mutation(
    store: &Storage<SimObjectStore>,
    head: LoadedTableHead,
    commit: u128,
    request: u128,
) -> (TableRequestBinding, PreparedTablePublication) {
    let table = head.table_id();
    let decision = decision(
        commit,
        request,
        Some(&head),
        "table.insert",
        json!({
            "table_id": table, "row": {"id": 1},
        }),
    );
    let binding = bind(store, table, &decision, head.fence(), Some(&head)).await;
    let snapshot = head.snapshot().clone();
    let fence = head.fence();
    let prepared =
        PreparedTablePublication::prepare(head, fence, binding.clone(), snapshot, decision)
            .unwrap();
    (binding, prepared)
}

async fn drop_table(store: &Storage<SimObjectStore>, head: LoadedTableHead) -> TableRequestBinding {
    drop_table_with_request(store, head, 200).await
}

async fn drop_table_with_request(
    store: &Storage<SimObjectStore>,
    head: LoadedTableHead,
    request: u128,
) -> TableRequestBinding {
    let table = head.table_id();
    let decision = decision(
        request + 450,
        request,
        Some(&head),
        "table.drop",
        json!({"table_id": table}),
    );
    let binding = bind(store, table, &decision, head.fence(), Some(&head)).await;
    let fence = head.fence();
    let prepared =
        PreparedTablePublication::prepare_drop(head, fence, binding.clone(), decision).unwrap();
    assert!(matches!(
        prepared.publish(store, budget()).await.unwrap(),
        PublicationOutcome::Terminal(_)
    ));
    binding
}

#[tokio::test]
async fn takeover_recovers_reserved_create_without_a_head_and_fences_old_puts() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let a = id(10);
    let b = id(11);
    let create = reserve(&store, fence(1), a, "a", 100).await;
    assert_eq!(store.load_table_head(a).await, Err(StorageError::NotFound));
    assert_eq!(
        store.load_table_namespace().await.unwrap().resolve("a"),
        None
    );
    reserve(&store, fence(1), b, "b", 101).await;
    let head = store.finish_table_create(fence(1), b, "b").await.unwrap();
    let (binding, attempt) = mutation(&store, head, 609, 201).await;
    backend.inject(Rule::put(
        &key(ObjectKey::table_head(b)),
        Fault::DelayApply { steps: 1000 },
    ));
    assert_eq!(
        attempt.publish(&store, budget()).await.unwrap(),
        PublicationOutcome::Unknown
    );
    assert_eq!(backend.delayed_len(), 1);

    store
        .freeze_table_namespace(fence(1), fence(2), FenceTransition::Takeover)
        .await
        .unwrap();
    assert_eq!(
        store.finish_table_create(fence(1), a, "a").await,
        Err(StorageError::Conflict)
    );
    let restarted = storage(backend.clone());
    let live = restarted.recover_table_namespace(fence(2)).await.unwrap();
    assert!(!live.is_frozen());
    assert_eq!(live.resolve("a"), Some(a));
    let head_a = restarted.load_table_head(a).await.unwrap();
    assert_eq!(head_a.fence(), fence(2));
    assert!(matches!(
        restarted
            .lookup_table_decision(&head_a, &create, budget())
            .await
            .unwrap(),
        HistoryLookup::Found(_)
    ));
    backend.apply_delayed();
    let head_b = restarted.load_table_head(b).await.unwrap();
    assert_eq!(head_b.fence(), fence(2));
    assert_eq!(
        restarted
            .lookup_table_decision(&head_b, &binding, budget())
            .await
            .unwrap(),
        HistoryLookup::Absent
    );
    let rebased = decision(
        610,
        201,
        Some(&head_b),
        "table.insert",
        json!({
            "table_id": b, "row": {"id": 1},
        }),
    );
    let binding = restarted
        .load_table_request(binding.request_id())
        .await
        .unwrap();
    assert_eq!(binding.admitted_fence(), Some(fence(1)));
    assert!(matches!(
        PreparedTablePublication::prepare(
            head_b.clone(),
            fence(2),
            binding,
            head_b.snapshot().clone(),
            rebased
        ),
        Err(StorageError::Conflict)
    ));
}

#[tokio::test]
async fn independent_heads_and_replay_survive_lost_reply_drop_and_recreate() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let old = id(10);
    let other = id(11);
    let successor = id(12);
    let create = reserve(&store, fence(1), old, "a", 100).await;
    reserve(&store, fence(1), other, "b", 101).await;
    let left = store.finish_table_create(fence(1), old, "a").await.unwrap();
    let right = store
        .finish_table_create(fence(1), other, "b")
        .await
        .unwrap();
    let namespace = backend.object(&key(ObjectKey::catalog())).unwrap();
    let (binding, first) = mutation(&store, left.clone(), 610, 201).await;
    let (_, stale) = mutation(&store, left, 611, 202).await;
    let (_, independent) = mutation(&store, right, 612, 203).await;
    backend.inject(Rule::put(
        &key(ObjectKey::table_head(old)),
        Fault::LostResponse,
    ));
    backend.inject(Rule::get(
        &key(ObjectKey::table_head(old)),
        Fault::Status(503),
    ));
    let (first, independent) = tokio::join!(
        first.publish(&store, budget()),
        independent.publish(&store, budget())
    );
    assert_eq!(first.unwrap(), PublicationOutcome::Unknown);
    assert!(matches!(independent.unwrap(), PublicationOutcome::Terminal(d) if d.id == id(612)));
    assert_eq!(
        stale.publish(&store, budget()).await.unwrap(),
        PublicationOutcome::NeedsRecompute
    );
    assert_eq!(
        backend.object(&key(ObjectKey::catalog())).unwrap(),
        namespace
    );

    let drop_binding = drop_table(&store, store.load_table_head(old).await.unwrap()).await;
    let restarted = storage(backend.clone());
    // Simulated crash after seal and before releasing the name.
    assert_eq!(
        restarted.sweep_retired_table(old, 1).await.unwrap(),
        SweepOutcome::PendingNameRelease
    );
    restarted.finish_table_drop(fence(1), old).await.unwrap();
    reserve(&restarted, fence(1), successor, "a", 102).await;
    restarted
        .finish_table_create(fence(1), successor, "a")
        .await
        .unwrap();
    restarted.finish_table_drop(fence(1), old).await.unwrap();
    assert_eq!(
        restarted.load_table_namespace().await.unwrap().resolve("a"),
        Some(successor)
    );
    restarted
        .freeze_table_namespace(fence(1), fence(2), FenceTransition::Takeover)
        .await
        .unwrap();
    restarted.recover_table_namespace(fence(2)).await.unwrap();
    let original = restarted
        .load_table_request(binding.request_id())
        .await
        .unwrap();
    let retired = restarted
        .load_table_head(original.table_id())
        .await
        .unwrap();
    assert!(
        matches!(restarted.lookup_table_decision(&retired, &original, budget()).await.unwrap(), HistoryLookup::Found(d) if d.id == id(610))
    );
    assert!(
        matches!(restarted.replay_table_request(&original, budget()).await.unwrap(), Some(d) if d.id == id(610))
    );
    assert!(
        matches!(restarted.lookup_table_decision(&retired, &drop_binding, budget()).await.unwrap(), HistoryLookup::Found(d) if d.id == id(650))
    );
    assert!(
        matches!(restarted.replay_table_request(&create, budget()).await.unwrap(), Some(d) if d.id == id(600))
    );
    let replacement = restarted.load_table_head(successor).await.unwrap();
    assert_eq!(
        restarted
            .lookup_table_decision(&replacement, &original, budget())
            .await
            .unwrap(),
        HistoryLookup::IdentityConflict
    );
}

#[tokio::test]
async fn cold_start_cannot_rebind_an_uncommitted_mutation_to_the_new_run() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "a", 100).await;
    let head = store
        .finish_table_create(fence(1), table, "a")
        .await
        .unwrap();
    let (binding, prepared) = mutation(&store, head, 610, 201).await;
    let (creating, empty, create) = create_candidate(&store, fence(1), id(11), "b", 101).await;
    backend.inject(Rule::put(
        &key(ObjectKey::catalog()),
        Fault::DelayApply { steps: 1000 },
    ));
    assert_eq!(
        store
            .reserve_table(fence(1), &creating, "b", empty.clone(), create.clone())
            .await,
        Err(StorageError::Ambiguous)
    );
    backend.inject(Rule::put(
        &key(ObjectKey::table_head(table)),
        Fault::DelayApply { steps: 1000 },
    ));
    assert_eq!(
        prepared.publish(&store, budget()).await.unwrap(),
        PublicationOutcome::Unknown
    );

    let next = CatalogFence {
        run_id: id(2),
        scheduler_term: 1,
    };
    let restarted = storage(backend.clone());
    restarted
        .freeze_table_namespace(fence(1), next, FenceTransition::ColdStart)
        .await
        .unwrap();
    restarted.recover_table_namespace(next).await.unwrap();
    backend.apply_delayed();
    assert_eq!(
        restarted
            .reserve_table(next, &creating, "b", empty, create)
            .await,
        Err(StorageError::Conflict)
    );
    assert_eq!(
        restarted.resolve_table_name("b", next).await,
        Err(StorageError::NotFound)
    );
    let fresh = restarted.resolve_table_name("a", next).await.unwrap();
    let candidate = decision(
        611,
        201,
        Some(&fresh),
        "table.insert",
        json!({
            "table_id": table, "row": {"id": 1},
        }),
    );
    let original = bind(&restarted, table, &candidate, next, Some(&fresh)).await;
    assert_eq!(original, binding);
    assert_eq!(
        restarted
            .replay_table_request(&original, budget())
            .await
            .unwrap(),
        None
    );
    assert!(matches!(
        PreparedTablePublication::prepare(
            fresh.clone(),
            next,
            original,
            fresh.snapshot().clone(),
            candidate
        ),
        Err(StorageError::Conflict)
    ));
    assert_eq!(restarted.load_table_head(table).await.unwrap(), fresh);
}

async fn alter(
    store: &Storage<SimObjectStore>,
    base: LoadedTableHead,
    decision: Decision,
    next: TableSnapshot,
) -> LoadedTableHead {
    let table = base.table_id();
    let fence = base.fence();
    let binding = bind(store, table, &decision, fence, Some(&base)).await;
    let prepared = PreparedTablePublication::prepare(base, fence, binding, next, decision).unwrap();
    assert!(matches!(
        prepared.publish(store, budget()).await.unwrap(),
        PublicationOutcome::Terminal(_)
    ));
    store.load_table_head(table).await.unwrap()
}

#[tokio::test]
async fn delayed_drop_column_cannot_remove_a_readded_column() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "a", 100).await;
    let head = store
        .finish_table_create(fence(1), table, "a")
        .await
        .unwrap();
    let add = |head, commit, request| {
        decision(
            commit,
            request,
            Some(head),
            "table.add_column",
            json!({"table_id": table, "column": "v", "type": "int64"}),
        )
    };
    let drop = |head, commit, request| {
        decision(
            commit,
            request,
            Some(head),
            "table.drop_column",
            json!({"table_id": table, "column": "v"}),
        )
    };
    let mut with_v = head.snapshot().clone();
    with_v
        .descriptor
        .schema
        .insert("v".into(), ColumnType::Int64);
    with_v.descriptor.nullable_columns.insert("v".into());
    with_v.descriptor.column_ids.insert("v".into(), 2);
    with_v.last_column_id = 2;
    let head = alter(&store, head.clone(), add(&head, 610, 201), with_v.clone()).await;
    let stale = drop(&head, 611, 202);
    let binding = bind(&store, table, &stale, fence(1), Some(&head)).await;
    let mut without_v = head.snapshot().clone();
    without_v.descriptor.schema.remove("v");
    without_v.descriptor.nullable_columns.remove("v");
    without_v.descriptor.column_ids.remove("v");
    let prepared = PreparedTablePublication::prepare(
        head.clone(),
        fence(1),
        binding,
        without_v.clone(),
        stale.clone(),
    )
    .unwrap();
    backend.inject(Rule::put(
        &key(ObjectKey::table_head(table)),
        Fault::DelayApply { steps: 1000 },
    ));
    assert_eq!(
        prepared.publish(&store, budget()).await.unwrap(),
        PublicationOutcome::Unknown
    );
    let head = alter(
        &store,
        head.clone(),
        drop(&head, 612, 203),
        without_v.clone(),
    )
    .await;
    with_v.descriptor.column_ids.insert("v".into(), 3);
    with_v.last_column_id = 3;
    let head = alter(&store, head.clone(), add(&head, 613, 204), with_v).await;
    backend.apply_delayed();

    let restarted = storage(backend);
    let rebased = drop(&head, 614, 202);
    let binding = bind(&restarted, table, &rebased, fence(1), Some(&head)).await;
    assert!(!binding.matches_body(format!("{} ", stale.request_body).as_bytes()));
    assert_eq!(binding.admitted_schema().unwrap().column_ids["v"], 2);
    assert_eq!(
        restarted
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        None
    );
    without_v.last_column_id = 3;
    assert!(matches!(
        PreparedTablePublication::prepare(
            head.clone(),
            fence(1),
            binding.clone(),
            without_v,
            rebased.clone()
        ),
        Err(StorageError::Conflict)
    ));
    let mut rejection = rebased;
    rejection.response_status = 409;
    rejection.response_body = json!({
        "request_id": rejection.request_id,
        "error": {"code": "conflict", "outcome": "not_applied", "message": "schema changed"}
    })
    .to_string();
    let prepared = PreparedTablePublication::prepare(
        head.clone(),
        fence(1),
        binding.clone(),
        head.snapshot().clone(),
        rejection.clone(),
    )
    .unwrap();
    assert_eq!(
        prepared.publish(&restarted, budget()).await.unwrap(),
        PublicationOutcome::Terminal(rejection.clone())
    );
    assert_eq!(
        restarted
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        Some(rejection)
    );
    assert_eq!(
        restarted
            .load_table_head(table)
            .await
            .unwrap()
            .snapshot()
            .descriptor
            .column_ids["v"],
        3
    );
}

#[tokio::test]
async fn create_replay_waits_for_exact_name_publication() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    let binding = reserve(&store, fence(1), table, "a", 100).await;
    let catalog = key(ObjectKey::catalog());
    backend.inject(Rule::put(&catalog, Fault::EmbeddedError));
    assert_eq!(
        store.finish_table_create(fence(1), table, "a").await,
        Err(StorageError::Ambiguous)
    );

    let restarted = storage(backend.clone());
    let head = restarted.load_table_head(table).await.unwrap();
    assert_eq!(
        restarted.resolve_table_name("a", fence(1)).await,
        Err(StorageError::NotFound)
    );
    assert_eq!(
        restarted
            .lookup_table_decision(&head, &binding, budget())
            .await,
        Err(StorageError::Ambiguous)
    );
    backend.inject(Rule::put(&catalog, Fault::EmbeddedError));
    assert_eq!(
        restarted.replay_table_request(&binding, budget()).await,
        Err(StorageError::Ambiguous)
    );
    backend.inject(Rule::put(&catalog, Fault::LostResponse));
    let success = restarted
        .replay_table_request(&binding, budget())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(success.response_status, 200);
    assert_eq!(
        restarted
            .resolve_table_name("a", fence(1))
            .await
            .unwrap()
            .table_id(),
        table
    );
}

#[tokio::test]
async fn create_conflict_is_durable_across_lost_reply_drop_recreate_and_takeover() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "a", 100).await;
    let head = store
        .finish_table_create(fence(1), table, "a")
        .await
        .unwrap();
    let (binding, snapshot, candidate) = create_candidate(&store, fence(1), id(11), "a", 101).await;
    backend.inject(Rule::put(&key(ObjectKey::catalog()), Fault::LostResponse));
    let TableCreateReservation::Rejected(expected) = store
        .reserve_table(fence(1), &binding, "a", snapshot.clone(), candidate.clone())
        .await
        .unwrap()
    else {
        panic!("occupied name must settle as a conflict");
    };
    assert_eq!(expected.response_status, 409);

    drop_table(&store, head).await;
    store.finish_table_drop(fence(1), table).await.unwrap();
    let restarted = storage(backend);
    let binding = restarted
        .load_table_request(binding.request_id())
        .await
        .unwrap();
    assert_eq!(
        restarted.load_table_head(binding.table_id()).await,
        Err(StorageError::NotFound)
    );
    let mut different_bytes = candidate.clone();
    different_bytes.request_body.push(' ');
    assert_eq!(
        restarted
            .reserve_table(fence(1), &binding, "a", snapshot.clone(), different_bytes)
            .await,
        Err(StorageError::InvalidCatalog)
    );
    assert_eq!(
        restarted
            .reserve_table(fence(1), &binding, "a", snapshot, candidate)
            .await
            .unwrap(),
        TableCreateReservation::Rejected(expected.clone())
    );
    assert_eq!(
        restarted.load_table_namespace().await.unwrap().resolve("a"),
        None
    );
    let successor = id(12);
    reserve(&restarted, fence(1), successor, "a", 102).await;
    restarted
        .finish_table_create(fence(1), successor, "a")
        .await
        .unwrap();
    restarted
        .freeze_table_namespace(fence(1), fence(2), FenceTransition::Takeover)
        .await
        .unwrap();
    restarted.recover_table_namespace(fence(2)).await.unwrap();
    assert_eq!(
        restarted
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        Some(expected)
    );
    assert_eq!(
        restarted
            .resolve_table_name("a", fence(2))
            .await
            .unwrap()
            .table_id(),
        successor
    );
}

enum NamespaceFixture {
    Compact,
    Legacy,
}

// Fill a namespace to its writable name limit without creating thousands of
// table heads. Tests only operate on the real table and the CREATE under test.
async fn fill_namespace(backend: &SimObjectStore, layout: NamespaceFixture) {
    let catalog = key(ObjectKey::table_namespace());
    let (bytes, etag) = backend.object(&catalog).unwrap();
    let mut root: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let encode_binding = |table, request, visible| match layout {
        NamespaceFixture::Compact => json!([table, request, visible]),
        NamespaceFixture::Legacy => {
            json!({"table_id": table, "request_id": request, "visible": visible})
        }
    };
    let names = root["names"].as_object_mut().unwrap();
    for binding in names.values_mut() {
        *binding = if binding.is_object() {
            encode_binding(
                binding["table_id"].clone(),
                binding["request_id"].clone(),
                binding["visible"].clone(),
            )
        } else {
            encode_binding(binding[0].clone(), binding[1].clone(), binding[2].clone())
        };
    }
    let mut max_metadata = root.clone();
    if matches!(layout, NamespaceFixture::Compact) {
        max_metadata["revision"] = json!(u64::MAX);
        max_metadata["epoch"] = json!(u64::MAX);
        max_metadata["fence"]["scheduler_term"] = json!(u64::MAX);
        max_metadata["create_rejections"] = json!("0".repeat(64));
    }
    let base_bytes = serde_json::to_vec(&max_metadata).unwrap().len();
    let mut remaining = MAX_CATALOG_BYTES - base_bytes;
    let names = root["names"].as_object_mut().unwrap();
    // The comma, quoted name and colon add four bytes beyond the name itself.
    let entry_overhead = encode_binding(json!(id(1)), json!(id(1)), json!(false))
        .to_string()
        .len()
        + 4;
    let min_entry = entry_overhead + 9;
    let max_entry = entry_overhead + 64;
    for i in 0.. {
        let size = if remaining > max_entry {
            max_entry.min(remaining - min_entry)
        } else {
            remaining
        };
        let name = format!("f{i:08}{}", "x".repeat(size - min_entry));
        names.insert(
            name,
            encode_binding(json!(id(10_000 + i)), json!(id(20_000 + i)), json!(false)),
        );
        remaining -= size;
        if remaining == 0 {
            break;
        }
    }
    max_metadata["names"] = root["names"].clone();
    assert_eq!(
        serde_json::to_vec(&max_metadata).unwrap().len(),
        MAX_CATALOG_BYTES
    );
    backend
        .put(
            &catalog,
            serde_json::to_vec(&root).unwrap(),
            WriteCondition::Match(&etag),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn create_capacity_rejection_replays_exactly_after_lost_reply_and_recreate() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "table_to_drop", 100).await;
    let head = store
        .finish_table_create(fence(1), table, "table_to_drop")
        .await
        .unwrap();
    fill_namespace(&backend, NamespaceFixture::Compact).await;

    let (binding, snapshot, mut candidate) =
        create_candidate(&store, fence(1), id(11), "new_name", 101).await;
    backend.inject(Rule::put(&key(ObjectKey::catalog()), Fault::LostResponse));
    let TableCreateReservation::Rejected(expected) = store
        .reserve_table(
            fence(1),
            &binding,
            "new_name",
            snapshot.clone(),
            candidate.clone(),
        )
        .await
        .unwrap()
    else {
        panic!("namespace capacity must settle as a rejection");
    };
    assert_eq!(expected.response_status, 413);
    assert_eq!(expected.request_body, candidate.request_body);
    let response: crate::protocol::ErrorResponse =
        serde_json::from_str(&expected.response_body).unwrap();
    assert_eq!(response.request_id, Some(binding.request_id()));
    assert_eq!(
        response.error.code,
        crate::protocol::ErrorCode::LimitExceeded
    );
    assert_eq!(response.error.outcome, crate::protocol::Outcome::NotApplied);
    assert_eq!(response.error.message, "table namespace exceeds size limit");
    assert_eq!(
        store.load_table_head(binding.table_id()).await,
        Err(StorageError::NotFound)
    );

    drop_table(&store, head).await;
    store.finish_table_drop(fence(1), table).await.unwrap();
    let restarted = storage(backend);
    let binding = restarted
        .load_table_request(binding.request_id())
        .await
        .unwrap();
    assert_eq!(
        restarted
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        Some(expected.clone())
    );
    candidate.id = id(802);
    assert_eq!(
        restarted
            .reserve_table(fence(1), &binding, "new_name", snapshot, candidate)
            .await
            .unwrap(),
        TableCreateReservation::Rejected(expected.clone())
    );
    let successor = id(12);
    reserve(&restarted, fence(1), successor, "new_name", 102).await;
    let successor_head = restarted
        .finish_table_create(fence(1), successor, "new_name")
        .await
        .unwrap();
    drop_table_with_request(&restarted, successor_head, 201).await;
    restarted
        .finish_table_drop(fence(1), successor)
        .await
        .unwrap();
    let replacement = id(13);
    reserve(&restarted, fence(1), replacement, "new_name", 103).await;
    restarted
        .finish_table_create(fence(1), replacement, "new_name")
        .await
        .unwrap();
    assert_eq!(
        restarted
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        Some(expected)
    );
    assert_eq!(
        restarted
            .load_table_namespace()
            .await
            .unwrap()
            .resolve("new_name"),
        Some(replacement)
    );
}

#[tokio::test]
async fn delayed_create_capacity_rejection_cannot_override_success() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "table_to_drop", 100).await;
    let head = store
        .finish_table_create(fence(1), table, "table_to_drop")
        .await
        .unwrap();
    fill_namespace(&backend, NamespaceFixture::Compact).await;
    let (binding, snapshot, candidate) =
        create_candidate(&store, fence(1), id(11), "new_name", 101).await;
    backend.inject(Rule::put(
        &key(ObjectKey::catalog()),
        Fault::DelayApply { steps: 1000 },
    ));
    assert_eq!(
        store
            .reserve_table(
                fence(1),
                &binding,
                "new_name",
                snapshot.clone(),
                candidate.clone()
            )
            .await,
        Err(StorageError::Ambiguous)
    );
    assert_eq!(backend.delayed_len(), 1);
    assert_eq!(
        store
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        None
    );

    drop_table(&store, head).await;
    store.finish_table_drop(fence(1), table).await.unwrap();
    assert!(matches!(
        store
            .reserve_table(fence(1), &binding, "new_name", snapshot, candidate.clone())
            .await
            .unwrap(),
        TableCreateReservation::Reserved(_)
    ));
    backend.apply_delayed();
    store
        .finish_table_create(fence(1), binding.table_id(), "new_name")
        .await
        .unwrap();
    assert_eq!(
        store
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        Some(candidate)
    );
}

#[tokio::test]
async fn first_create_rejection_fits_a_full_legacy_namespace() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    reserve(&store, fence(1), id(10), "a", 100).await;
    store
        .finish_table_create(fence(1), id(10), "a")
        .await
        .unwrap();
    fill_namespace(&backend, NamespaceFixture::Legacy).await;
    let (binding, snapshot, decision) = create_candidate(&store, fence(1), id(11), "a", 101).await;
    let TableCreateReservation::Rejected(expected) = store
        .reserve_table(fence(1), &binding, "a", snapshot, decision)
        .await
        .unwrap()
    else {
        panic!("occupied name must settle as a conflict");
    };
    assert_eq!(expected.response_status, 409);
    assert_eq!(
        storage(backend)
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        Some(expected)
    );
}

#[tokio::test]
async fn delayed_create_rejection_loses_to_name_release_and_retry() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "a", 100).await;
    let head = store
        .finish_table_create(fence(1), table, "a")
        .await
        .unwrap();
    let successor = id(11);
    let (binding, snapshot, candidate) =
        create_candidate(&store, fence(1), successor, "a", 101).await;
    backend.inject(Rule::put(
        &key(ObjectKey::catalog()),
        Fault::DelayApply { steps: 1000 },
    ));
    assert_eq!(
        store
            .reserve_table(fence(1), &binding, "a", snapshot.clone(), candidate.clone())
            .await,
        Err(StorageError::Ambiguous)
    );
    assert_eq!(backend.delayed_len(), 1);
    assert_eq!(
        store
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        None
    );

    drop_table(&store, head).await;
    store.finish_table_drop(fence(1), table).await.unwrap();
    let restarted = storage(backend.clone());
    assert!(matches!(
        restarted
            .reserve_table(fence(1), &binding, "a", snapshot, candidate)
            .await
            .unwrap(),
        TableCreateReservation::Reserved(_)
    ));
    backend.apply_delayed();
    let result = restarted
        .replay_table_request(&binding, budget())
        .await
        .unwrap();
    assert_eq!(result, None);
    restarted
        .finish_table_create(fence(1), successor, "a")
        .await
        .unwrap();
    let result = restarted
        .replay_table_request(&binding, budget())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.response_status, 200);
    assert_eq!(
        restarted
            .resolve_table_name("a", fence(1))
            .await
            .unwrap()
            .table_id(),
        successor
    );
}

#[tokio::test]
async fn retirement_waits_for_durable_pin_and_resweeps_delayed_uploads() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let retired = id(10);
    let successor = id(11);
    reserve(&store, fence(1), retired, "a", 100).await;
    store
        .finish_table_create(fence(1), retired, "a")
        .await
        .unwrap();
    let pin = id(300);
    backend.inject(Rule::put(
        &key(ObjectKey::table_head(retired)),
        Fault::LostResponse,
    ));
    let captured = store
        .pin_table_reader(retired, fence(1), pin)
        .await
        .unwrap();
    let pending = ObjectKey::partition(retired, id(400), 0);
    backend.inject(Rule::put(
        &key(pending.clone()),
        Fault::DelayApply { steps: 1000 },
    ));
    assert_eq!(
        store.put(&pending, vec![1], WriteCondition::Create).await,
        Err(StorageError::Ambiguous)
    );
    let existing = ObjectKey::partition(retired, id(401), 0);
    store
        .put(&existing, vec![2], WriteCondition::Create)
        .await
        .unwrap();
    drop_table(&store, store.load_table_head(retired).await.unwrap()).await;
    store.finish_table_drop(fence(1), retired).await.unwrap();
    reserve(&store, fence(1), successor, "a", 101).await;
    let replacement = store
        .finish_table_create(fence(1), successor, "a")
        .await
        .unwrap();
    let restarted = storage(backend.clone());
    assert_eq!(
        restarted.load_reader_pin(retired, pin).await.unwrap(),
        captured
    );
    assert_eq!(
        restarted.pin_table_reader(retired, fence(1), id(301)).await,
        Err(StorageError::NotFound)
    );
    assert_eq!(
        restarted.sweep_retired_table(retired, 1).await.unwrap(),
        SweepOutcome::Pinned
    );
    assert_eq!(restarted.read(&existing, 1).await.unwrap().bytes, vec![2]);
    assert!(
        !restarted
            .resume_reader_pin_release(retired, pin)
            .await
            .unwrap()
    );
    // Simulate process loss after the owner drained readers and persisted release.
    store
        .put(
            &ObjectKey::table_pin_release(retired, pin),
            b"released".to_vec(),
            WriteCondition::Create,
        )
        .await
        .unwrap();
    assert!(
        restarted
            .resume_reader_pin_release(retired, pin)
            .await
            .unwrap()
    );
    restarted.release_reader_pin(retired, pin).await.unwrap();
    assert_eq!(
        restarted.load_reader_pin(retired, pin).await,
        Err(StorageError::NotFound)
    );
    assert_eq!(
        restarted.sweep_retired_table(retired, 1).await.unwrap(),
        SweepOutcome::Deleted(1)
    );
    assert_eq!(
        restarted.sweep_retired_table(retired, 1).await.unwrap(),
        SweepOutcome::Deleted(1)
    );
    assert_eq!(
        restarted.sweep_retired_table(retired, 1).await.unwrap(),
        SweepOutcome::Empty
    );
    backend.apply_delayed();
    assert_eq!(restarted.read(&pending, 1).await.unwrap().bytes, vec![1]);
    assert_eq!(
        restarted.sweep_retired_table(retired, 1).await.unwrap(),
        SweepOutcome::Deleted(1)
    );
    assert_eq!(
        restarted.sweep_retired_table(retired, 1).await.unwrap(),
        SweepOutcome::Empty
    );
    let index = &replacement.snapshot().index;
    restarted
        .read(
            &ObjectKey::range_index_page(successor, index.root.as_bytes()),
            65536,
        )
        .await
        .unwrap();

    let page = restarted.list_table_controls(None, 1).await.unwrap();
    assert_eq!(page.table_ids, vec![retired]);
    assert_eq!(page.next, Some(retired));
    let page = restarted.list_table_controls(page.next, 1).await.unwrap();
    assert_eq!(page.table_ids, vec![successor]);
    assert_eq!(page.next, None);
}

#[tokio::test]
async fn legacy_and_sharded_catalog_initializers_reject_each_others_format() {
    let sharded = storage(SimObjectStore::new());
    sharded
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    assert!(matches!(
        sharded.initialize_catalog().await,
        Err(StorageError::UnsupportedCatalog)
    ));
    let legacy = storage(SimObjectStore::new());
    legacy.initialize_catalog().await.unwrap();
    assert_eq!(
        legacy.initialize_table_namespace(fence(1), None).await,
        Err(StorageError::UnsupportedCatalog)
    );
}

#[tokio::test]
async fn delayed_pin_put_cannot_join_after_sealing() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "a", 100).await;
    store
        .finish_table_create(fence(1), table, "a")
        .await
        .unwrap();
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let table_key = key(ObjectKey::table_head(table));
    backend.inject(Rule::put(&table_key, Fault::Hold(gate.clone())));
    let reader = storage(backend.clone());
    let pin = id(300);
    let acquire = tokio::spawn(async move { reader.pin_table_reader(table, fence(1), pin).await });
    nabedra_rt::time::timeout(Duration::from_secs(5), async {
        while backend.fired().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop_table(&store, store.load_table_head(table).await.unwrap()).await;
    store.finish_table_drop(fence(1), table).await.unwrap();
    assert_eq!(
        store.sweep_retired_table(table, 1).await.unwrap(),
        SweepOutcome::Deleted(1)
    );
    gate.add_permits(1);
    assert_eq!(acquire.await.unwrap(), Err(StorageError::NotFound));
    assert_eq!(
        store.load_reader_pin(table, pin).await,
        Err(StorageError::NotFound)
    );
}

#[tokio::test]
async fn retired_sweep_retries_after_a_partial_page_delete() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "a", 100).await;
    store
        .finish_table_create(fence(1), table, "a")
        .await
        .unwrap();
    let first = ObjectKey::partition(table, id(400), 0);
    let second = ObjectKey::partition(table, id(400), 1);
    store
        .put(&first, vec![1], WriteCondition::Create)
        .await
        .unwrap();
    store
        .put(&second, vec![2], WriteCondition::Create)
        .await
        .unwrap();
    drop_table(&store, store.load_table_head(table).await.unwrap()).await;
    store.finish_table_drop(fence(1), table).await.unwrap();

    backend.inject(Rule::delete_version(
        &key(second.clone()),
        Fault::Status(503),
    ));
    assert_eq!(
        store.sweep_retired_table(table, 10).await,
        Err(StorageError::Unavailable)
    );
    assert_eq!(store.read(&first, 1).await, Err(StorageError::NotFound));
    assert_eq!(store.read(&second, 1).await.unwrap().bytes, vec![2]);
    assert_eq!(
        store.sweep_retired_table(table, 10).await.unwrap(),
        SweepOutcome::Deleted(2)
    );
    assert_eq!(
        store.sweep_retired_table(table, 10).await.unwrap(),
        SweepOutcome::Empty
    );
}

#[tokio::test]
async fn missing_staged_range_root_cannot_be_published() {
    let store = storage(SimObjectStore::new());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "a", 100).await;
    let base = store
        .finish_table_create(fence(1), table, "a")
        .await
        .unwrap();
    let decision = decision(
        610,
        201,
        Some(&base),
        "table.insert",
        json!({
            "table_id": table, "row": {"id": 1},
        }),
    );
    let binding = bind(&store, table, &decision, fence(1), Some(&base)).await;
    let mut snapshot = base.snapshot().clone();
    snapshot.index.root = crate::storage::ObjectHash::digest(b"absent staged root");
    let attempt =
        PreparedTablePublication::prepare(base.clone(), fence(1), binding, snapshot, decision)
            .unwrap();
    assert_eq!(
        attempt.publish(&store, budget()).await,
        Err(StorageError::InvalidCatalog)
    );
    assert_eq!(store.load_table_head(table).await.unwrap(), base);
}
