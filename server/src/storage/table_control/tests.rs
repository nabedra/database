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

mod namespace_oracle;
mod renewable_stream;

const NS: &str = "sharded/";

#[tokio::test]
async fn warm_replayed_read_does_not_release_the_original_pin_during_drop() {
    use crate::{
        config::WorkerResources,
        node::queue_runtime::{QueueCapture, ReadCapture, release_settled_capture},
        scheduling::ResourceScheduler,
    };
    let store = storage(SimObjectStore::new());
    let old = fence(1);
    let next = fence(2);
    store.initialize_table_namespace(old, None).await.unwrap();
    let table = id(10);
    reserve(&store, old, table, "a", 100).await;
    store.finish_table_create(old, table, "a").await.unwrap();
    let pin = id(300);
    let captured = store.pin_table_reader(table, old, pin).await.unwrap();
    let file = ObjectKey::partition(table, id(400), 0);
    store
        .put(&file, vec![1], WriteCondition::Create)
        .await
        .unwrap();
    let peer = ResourceScheduler::new(vec![(0, WorkerResources::default())]).unwrap();
    let late_reader = peer.charge_memory(0, 1024).unwrap();

    store
        .freeze_table_namespace(old, next, FenceTransition::Takeover)
        .await
        .unwrap();
    store.recover_table_namespace(next).await.unwrap();
    drop_table(&store, store.load_table_head(table).await.unwrap()).await;
    store.finish_table_drop(next, table).await.unwrap();

    release_settled_capture(
        &store,
        Some(QueueCapture::Reader {
            tables: vec![ReadCapture {
                table,
                pin,
                ends_at: captured.expires_at().unwrap(),
                index: captured.snapshot().index.clone(),
            }],
        }),
        next,
    )
    .await;
    assert_eq!(store.load_reader_pin(table, pin).await.unwrap(), captured);
    assert_eq!(
        store.sweep_retired_table(table, 16).await.unwrap(),
        SweepOutcome::Pinned
    );
    assert_eq!(
        store.read(&file, 1).await.unwrap().bytes,
        vec![1],
        "the late old read can still fetch physical data"
    );
    assert!(!store.resume_reader_pin_release(table, pin).await.unwrap());
    assert_eq!(peer.usage(), vec![(0, 0, 1024)]);
    drop(late_reader);
    assert_eq!(peer.usage(), vec![(0, 0, 0)]);
}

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
    // Before the end of the query's pin, which nobody extends here.
    let expiry = crate::node::queue_runtime::now_ms() + 20_000;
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
    assert_eq!(admitted.expires_at(), Some(expiry));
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
    assert!(
        store
            .load_reader_pin(table, query)
            .await
            .unwrap()
            .expires_at()
            .is_some_and(|end| end > expiry + 4_000),
        "the query's pin ends later"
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
        version: Decision::TABLE_FORMAT,
        id: id(commit),
        parent: base.and_then(LoadedTableHead::decision_head),
        base_revision,
        revision: base_revision.saturating_add(1),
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
        loaded: Vec::new(),
        index: store
            .build_range_index(table, crate::protocol::KeyType::Int64, &[])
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
            "name": name, "columns": [["id", "int"]], "key": "id", "format": "parquet",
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
        store
            .namespace_resolve(&store.load_table_namespace().await.unwrap(), "a")
            .await
            .unwrap(),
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
    assert_eq!(
        restarted.namespace_resolve(&live, "a").await.unwrap(),
        Some(a)
    );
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
        restarted
            .namespace_resolve(&restarted.load_table_namespace().await.unwrap(), "a")
            .await
            .unwrap(),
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
            json!({"table_id": table, "column": ["v", "int?"]}),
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
        restarted
            .namespace_resolve(&restarted.load_table_namespace().await.unwrap(), "a")
            .await
            .unwrap(),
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
    let prior = storage(SimObjectStore::new());
    prior
        .put(
            &ObjectKey::table_namespace(),
            br#"{"format_version":7}"#.to_vec(),
            WriteCondition::Create,
        )
        .await
        .unwrap();
    assert_eq!(
        prior.initialize_table_namespace(fence(1), None).await,
        Err(StorageError::UnsupportedCatalog)
    );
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
    let acquire =
        nabedra_rt::task::spawn(async move { reader.pin_table_reader(table, fence(1), pin).await });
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

#[tokio::test]
async fn takeover_restarts_multi_level_recovery_from_the_captured_names() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let name = |i| format!("name_{i:03}_{}", "x".repeat(55));
    let count = 96_u128;
    let mut expected = std::collections::BTreeMap::new();
    for shuffle in 0..count {
        let i = shuffle * 37 % count;
        let table = id(100 + i);
        let name = name(i);
        reserve(&store, fence(1), table, &name, 10_000 + i).await;
        if i % 4 != 0 {
            let head = store
                .finish_table_create(fence(1), table, &name)
                .await
                .unwrap();
            if i % 4 == 1 {
                drop_table_with_request(&store, head, 20_000 + i).await;
                continue;
            }
        }
        expected.insert(name, table);
    }

    let frozen = store
        .freeze_table_namespace(fence(1), fence(2), FenceTransition::Takeover)
        .await
        .unwrap();
    backend.inject(Rule::get(
        &key(ObjectKey::table_head(id(170))),
        Fault::Status(404),
    ));
    assert_eq!(
        store.recover_table_namespace(fence(2)).await,
        Err(StorageError::InvalidCatalog)
    );
    assert_eq!(store.load_table_namespace().await.unwrap(), frozen);
    assert_eq!(
        store.load_table_head(id(100)).await.unwrap().fence(),
        fence(2)
    );
    assert_eq!(
        store.load_table_head(id(191)).await.unwrap().fence(),
        fence(1)
    );

    let restarted = storage(backend);
    let live = restarted.recover_table_namespace(fence(2)).await.unwrap();
    let mut after = None;
    let mut observed = std::collections::BTreeMap::new();
    loop {
        let page = restarted
            .namespace_binding_page(&live, after.as_deref(), 7)
            .await
            .unwrap();
        for (name, binding) in page.bindings {
            assert!(binding.visible);
            assert!(observed.insert(name, binding.table_id).is_none());
            assert_eq!(
                restarted
                    .load_table_head(binding.table_id)
                    .await
                    .unwrap()
                    .fence(),
                fence(2)
            );
        }
        let Some(next) = page.next else { break };
        after = Some(next);
    }
    assert_eq!(observed, expected);
}

async fn sweep_namespace(store: &Storage<SimObjectStore>, fence: CatalogFence, now: u64) {
    let mut cursor = None;
    loop {
        cursor = store
            .sweep_namespace_metadata_at(fence, cursor, 2, now)
            .await
            .unwrap();
        if cursor.is_none() {
            return;
        }
    }
}

fn captured_page(root: &LoadedTableNamespace) -> ObjectKey {
    let page = root.root.names.as_ref().unwrap();
    ObjectKey::namespace_name_page(page.generation, &page.first, &page.hash)
}

#[tokio::test]
async fn membership_pins_capture_old_generations_after_renewal_and_lost_cas_reply() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    for (offset, name) in ["a", "b", "c"].into_iter().enumerate() {
        let table = id(100 + offset as u128);
        reserve(&store, fence(1), table, name, 1_000 + offset as u128).await;
        store
            .finish_table_create(fence(1), table, name)
            .await
            .unwrap();
    }
    let fourth = id(103);
    reserve(&store, fence(1), fourth, "d", 1_003).await;
    store
        .finish_table_create(fence(1), fourth, "d")
        .await
        .unwrap();
    let old = store.load_table_namespace().await.unwrap();
    let old_page = captured_page(&old);
    let start = crate::node::queue_runtime::now_ms();
    let first = store
        .namespace_membership_page_with_clock(&old, None, 1, &|| start)
        .await
        .unwrap();
    assert_eq!(first.entries, vec![("a".to_owned(), id(100))]);
    assert!(first.next.is_some());
    drop_table(&store, store.load_table_head(id(101)).await.unwrap()).await;
    store.finish_table_drop(fence(1), id(101)).await.unwrap();
    reserve(&store, fence(1), id(110), "b", 1_010).await;
    store
        .finish_table_create(fence(1), id(110), "b")
        .await
        .unwrap();
    let restarted = storage(backend.clone());
    restarted
        .freeze_table_namespace(fence(1), fence(2), FenceTransition::Takeover)
        .await
        .unwrap();
    let live = restarted.recover_table_namespace(fence(2)).await.unwrap();

    let minute = 60 * 1000;
    let renewed = start + 14 * minute;
    backend.inject(Rule::put(
        "table-control/namespace-pins/",
        Fault::LostResponse,
    ));
    let second = restarted
        .namespace_membership_page_with_clock(&live, first.next, 1, &|| renewed)
        .await
        .unwrap();
    assert_eq!(second.entries, vec![("b".into(), id(101))]);
    assert!(second.next.is_some());

    let later = start + 16 * minute;
    sweep_namespace(&restarted, fence(2), later).await;
    assert!(backend.object(&key(old_page.clone())).is_some());
    assert_eq!(
        restarted
            .namespace_membership_page_with_clock(&live, first.next, 1, &|| later)
            .await,
        Err(StorageError::NotFound)
    );
    let tail = restarted
        .namespace_membership_page_with_clock(&live, second.next, 2, &|| later)
        .await
        .unwrap();
    assert_eq!(
        tail.entries,
        vec![("c".into(), id(102)), ("d".into(), id(103))]
    );
    assert!(tail.next.is_none());
    assert_eq!(
        restarted.namespace_resolve(&live, "b").await.unwrap(),
        Some(id(110))
    );

    sweep_namespace(&restarted, fence(2), start + 30 * minute).await;
    assert!(backend.object(&key(old_page)).is_none());
    assert_eq!(
        restarted
            .namespace_membership_page_with_clock(&live, second.next, 2, &|| start + 30 * minute)
            .await,
        Err(StorageError::NotFound)
    );
    assert_eq!(
        restarted.namespace_resolve(&live, "b").await.unwrap(),
        Some(id(110))
    );
}

async fn wait_for_namespace_fault(backend: &SimObjectStore) {
    nabedra_rt::time::timeout(Duration::from_secs(5), async {
        while backend.fired().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn delayed_membership_pin_rechecks_the_root_before_admitting_a_cursor() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    for (name, table, request) in [("a", id(10), 100), ("b", id(11), 101)] {
        reserve(&store, fence(1), table, name, request).await;
        store
            .finish_table_create(fence(1), table, name)
            .await
            .unwrap();
    }
    let captured = store.load_table_namespace().await.unwrap();
    let old_page = captured_page(&captured);
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    backend.inject(Rule::put(
        "table-control/namespace-pins/",
        Fault::Hold(gate.clone()),
    ));
    let reader = storage(backend.clone());
    let listing = nabedra_rt::task::spawn(async move {
        reader.namespace_membership_page(&captured, None, 1).await
    });
    wait_for_namespace_fault(&backend).await;

    drop_table(&store, store.load_table_head(id(11)).await.unwrap()).await;
    store.finish_table_drop(fence(1), id(11)).await.unwrap();
    reserve(&store, fence(1), id(12), "b", 102).await;
    store
        .finish_table_create(fence(1), id(12), "b")
        .await
        .unwrap();
    let now = crate::node::queue_runtime::now_ms() + 61_000;
    sweep_namespace(&store, fence(1), now).await;
    assert!(backend.object(&key(old_page)).is_none());
    gate.add_permits(1);

    let page = listing.await.unwrap().unwrap();
    assert_eq!(page.entries, vec![("a".to_owned(), id(10))]);
    assert!(page.next.is_some());
    let live = store.load_table_namespace().await.unwrap();
    let tail = store
        .namespace_membership_page(&live, page.next, 1)
        .await
        .unwrap();
    assert_eq!(tail.entries, vec![("b".to_owned(), id(12))]);
}

#[tokio::test]
async fn maintenance_seals_a_staged_writer_and_resweeps_delayed_name_pages() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let (binding, snapshot, decision) = create_candidate(&store, fence(1), id(10), "a", 100).await;
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    backend.inject(Rule::put(
        &key(ObjectKey::table_namespace()),
        Fault::Hold(gate.clone()),
    ));
    let writer = storage(backend.clone());
    let retry = (binding.clone(), snapshot.clone(), decision.clone());
    let publication = nabedra_rt::task::spawn(async move {
        writer
            .reserve_table(fence(1), &binding, "a", snapshot, decision)
            .await
    });
    wait_for_namespace_fault(&backend).await;
    let old_key = backend
        .applied()
        .into_iter()
        .find(|put| put.key.contains("table-control/namespace-pages/"))
        .unwrap()
        .key;
    let now = crate::node::queue_runtime::now_ms();
    sweep_namespace(&store, fence(1), now).await;
    assert!(backend.object(&old_key).is_some());
    let (_, generation) = backend.object(&old_key).unwrap();
    store
        .backend
        .delete_version(&old_key, &generation)
        .await
        .unwrap();
    backend.inject(Rule::put(&old_key, Fault::DelayApply { steps: 1_000 }));
    let old_path = ObjectKey::parse_relative(old_key.strip_prefix(NS).unwrap()).unwrap();
    let staged = backend
        .applied()
        .into_iter()
        .find(|put| put.key == old_key)
        .unwrap();
    assert_eq!(
        store
            .put(&old_path, staged.bytes, WriteCondition::Create)
            .await,
        Err(StorageError::Ambiguous)
    );
    let later = now + 61_000;
    sweep_namespace(&store, fence(1), later).await;
    gate.add_permits(1);
    assert_eq!(publication.await.unwrap(), Err(StorageError::Conflict));
    backend.apply_delayed();
    assert!(backend.object(&old_key).is_some());

    let (binding, snapshot, decision) = retry;
    store
        .reserve_table(fence(1), &binding, "a", snapshot, decision)
        .await
        .unwrap();
    let live = store.load_table_namespace().await.unwrap();
    let new_key = key(captured_page(&live));
    assert_ne!(old_key, new_key);
    assert_eq!(old_key.rsplit('/').next(), new_key.rsplit('/').next());
    sweep_namespace(&store, fence(1), later).await;
    assert!(backend.object(&old_key).is_none());
    assert!(backend.object(&new_key).is_some());
    store
        .finish_table_create(fence(1), id(10), "a")
        .await
        .unwrap();
}

#[tokio::test]
async fn expiration_wins_against_a_delayed_membership_pin_renewal() {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    for (name, table, request) in [("a", id(10), 100), ("b", id(11), 101), ("c", id(12), 102)] {
        reserve(&store, fence(1), table, name, request).await;
        store
            .finish_table_create(fence(1), table, name)
            .await
            .unwrap();
    }
    let old = store.load_table_namespace().await.unwrap();
    let old_page = captured_page(&old);
    let now = crate::node::queue_runtime::now_ms();
    let first = store
        .namespace_membership_page_with_clock(&old, None, 1, &|| now)
        .await
        .unwrap();
    let continuation = first.next.unwrap();
    drop_table(&store, store.load_table_head(id(11)).await.unwrap()).await;
    store.finish_table_drop(fence(1), id(11)).await.unwrap();

    let clock = Arc::new(AtomicU64::new(now + 14 * 60 * 1_000));
    let task_clock = clock.clone();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    backend.inject(Rule::put(
        "table-control/namespace-pins/",
        Fault::Hold(gate.clone()),
    ));
    let reader = storage(backend.clone());
    let live = reader.load_table_namespace().await.unwrap();
    let pending = nabedra_rt::task::spawn(async move {
        reader
            .namespace_membership_page_with_clock(&live, Some(continuation), 1, &|| {
                task_clock.load(Ordering::Acquire)
            })
            .await
    });
    wait_for_namespace_fault(&backend).await;
    let expired = now + 16 * 60 * 1_000;
    clock.store(expired, Ordering::Release);
    sweep_namespace(&store, fence(1), expired).await;
    assert!(backend.object(&key(old_page)).is_none());
    gate.add_permits(1);
    assert_eq!(pending.await.unwrap(), Err(StorageError::NotFound));
    let live = store.load_table_namespace().await.unwrap();
    assert_eq!(
        store.namespace_resolve(&live, "c").await.unwrap(),
        Some(id(12))
    );
    assert_eq!(
        store
            .namespace_membership_page_with_clock(&live, Some(continuation), 1, &|| expired)
            .await,
        Err(StorageError::NotFound)
    );
}

#[tokio::test]
async fn saturated_head_revision_preserves_commits_replay_and_fencing() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    let create = reserve(&store, fence(1), table, "a", 100).await;
    let head = store
        .finish_table_create(fence(1), table, "a")
        .await
        .unwrap();
    let mut near_ceiling = head.head;
    near_ceiling.revision = u64::MAX - 1;
    store
        .write_table_head(&near_ceiling, WriteCondition::Match(&head.etag))
        .await
        .unwrap();

    let base = store.load_table_head(table).await.unwrap();
    let (first, publication) = mutation(&store, base, 501, 201).await;
    assert!(
        matches!(publication.publish(&store, budget()).await.unwrap(),
        PublicationOutcome::Terminal(d) if d.base_revision == u64::MAX - 1 && d.revision == u64::MAX)
    );
    let base = store.load_table_head(table).await.unwrap();
    let base_decision = base.decision_head();
    let base_nonce = base.head.publication_nonce;
    let (_, pre_pin) = mutation(&store, base.clone(), 502, 202).await;
    let (stale, too_late) = mutation(&store, base, 506, 206).await;

    let pin = id(700);
    store.pin_table_reader(table, fence(1), pin).await.unwrap();
    store.release_reader_pin(table, pin).await.unwrap();
    let base = store.load_table_head(table).await.unwrap();
    assert_eq!(base.revision(), u64::MAX);
    assert_eq!(base.decision_head(), base_decision);
    assert_ne!(base.head.publication_nonce, base_nonce);
    // Readers that came and went change nothing for a write. Another write does.
    assert!(
        matches!(pre_pin.publish(&store, budget()).await.unwrap(),
        PublicationOutcome::Terminal(d) if d.parent == base_decision && d.revision == u64::MAX)
    );
    assert_eq!(
        too_late.publish(&store, budget()).await.unwrap(),
        PublicationOutcome::NeedsRecompute
    );
    let base = store.load_table_head(table).await.unwrap();
    assert_eq!(
        store.replay_table_request(&stale, budget()).await.unwrap(),
        None
    );

    let (second, publication) = mutation(&store, base, 503, 203).await;
    backend.inject(Rule::put(
        &key(ObjectKey::table_head(table)),
        Fault::LostResponse,
    ));
    assert!(
        matches!(publication.publish(&store, budget()).await.unwrap(),
        PublicationOutcome::Terminal(d) if d.base_revision == u64::MAX && d.revision == u64::MAX)
    );
    let base = store.load_table_head(table).await.unwrap();
    let (obsolete, publication) = mutation(&store, base, 504, 204).await;
    backend.inject(Rule::put(
        &key(ObjectKey::table_head(table)),
        Fault::DelayApply { steps: 1_000 },
    ));
    assert_eq!(
        publication.publish(&store, budget()).await.unwrap(),
        PublicationOutcome::Unknown
    );

    store
        .freeze_table_namespace(fence(1), fence(2), FenceTransition::Takeover)
        .await
        .unwrap();
    let restarted = storage(backend.clone());
    restarted.recover_table_namespace(fence(2)).await.unwrap();
    backend.apply_delayed();
    assert_eq!(
        restarted
            .replay_table_request(&obsolete, budget())
            .await
            .unwrap(),
        None
    );
    let adopted = restarted.load_table_head(table).await.unwrap();
    assert_eq!(adopted.fence(), fence(2));
    assert_eq!(adopted.revision(), u64::MAX);
    assert_eq!(adopted.decision_head(), Some(id(503)));
    let (third, publication) = mutation(&restarted, adopted, 505, 205).await;
    assert!(
        matches!(publication.publish(&restarted, budget()).await.unwrap(),
        PublicationOutcome::Terminal(d) if d.parent == Some(id(503)) && d.revision == u64::MAX)
    );

    let latest = restarted.load_table_head(table).await.unwrap();
    let drop = drop_table_with_request(&restarted, latest, 301).await;
    restarted.finish_table_drop(fence(2), table).await.unwrap();
    for binding in [create, first, second, third, drop] {
        assert!(
            restarted
                .replay_table_request(&binding, budget())
                .await
                .unwrap()
                .is_some()
        );
    }
}

#[tokio::test]
async fn a_takeover_rechecks_authorization_after_adoption_and_cannot_thaw_a_successor() {
    use std::sync::Arc;
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, fence(1), table, "a", 100).await;
    let frozen = store
        .freeze_table_namespace(fence(1), fence(2), FenceTransition::Takeover)
        .await
        .unwrap();

    assert_eq!(
        store
            .recover_table_namespace_checked(
                fence(2),
                |_| {},
                || async { Err::<(), _>(StorageError::Conflict) },
            )
            .await,
        Err(StorageError::Conflict)
    );
    assert_eq!(
        store.load_table_head(table).await.unwrap().fence(),
        fence(2)
    );
    assert_eq!(store.load_table_namespace().await.unwrap(), frozen);

    let adopted = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let old_owner = storage(backend);
    let (reached, allow) = (adopted.clone(), release.clone());
    let obsolete = nabedra_rt::task::spawn(async move {
        old_owner
            .recover_table_namespace_checked(
                fence(2),
                |_| {},
                || async {
                    reached.add_permits(1);
                    allow.acquire().await.unwrap().forget();
                    Ok(())
                },
            )
            .await
    });
    adopted.acquire().await.unwrap().forget();
    let successor = store
        .freeze_table_namespace(fence(2), fence(3), FenceTransition::Takeover)
        .await
        .unwrap();
    release.add_permits(1);
    assert_eq!(obsolete.await.unwrap(), Err(StorageError::Conflict));
    assert_eq!(store.load_table_namespace().await.unwrap(), successor);
    store.recover_table_namespace(fence(3)).await.unwrap();
    assert_eq!(
        store
            .resolve_table_name("a", fence(3))
            .await
            .unwrap()
            .fence(),
        fence(3)
    );
}

struct DelayedNamespaceReads {
    backend: SimObjectStore,
    path: &'static str,
    delay: Duration,
    reads: std::sync::Mutex<std::collections::BTreeMap<String, usize>>,
    namespace_page_puts: std::sync::atomic::AtomicUsize,
}

impl DelayedNamespaceReads {
    fn new(backend: SimObjectStore, path: &'static str, delay: Duration) -> Self {
        Self {
            backend,
            path,
            delay,
            reads: Default::default(),
            namespace_page_puts: Default::default(),
        }
    }

    fn reads_of(&self, path: &str) -> usize {
        self.reads
            .lock()
            .unwrap()
            .get(path)
            .copied()
            .unwrap_or_default()
    }
}

impl ObjectStore for DelayedNamespaceReads {
    async fn get(&self, path: &str) -> Result<super::super::Download, StorageError> {
        if path.contains(self.path) {
            *self
                .reads
                .lock()
                .unwrap()
                .entry(path.to_owned())
                .or_default() += 1;
            nabedra_rt::time::sleep(self.delay).await;
        }
        self.backend.get(path).await
    }

    async fn put(
        &self,
        path: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        if path.contains("table-control/namespace-pages/") {
            self.namespace_page_puts
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.backend.put(path, bytes, condition).await
    }

    async fn list_keys(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<super::super::KeyPage, StorageError> {
        self.backend.list_keys(prefix, after, limit).await
    }

    async fn list_versions(
        &self,
        prefix: &str,
        after: Option<&super::super::VersionCursor>,
        limit: usize,
    ) -> Result<super::super::VersionPage, StorageError> {
        self.backend.list_versions(prefix, after, limit).await
    }

    async fn delete_version(&self, path: &str, version: &str) -> Result<(), StorageError> {
        self.backend.delete_version(path, version).await
    }
}

#[tokio::test(start_paused = true)]
async fn long_namespace_marks_continue_alongside_ddl_and_table_sweeps() {
    use crate::cluster::olap::{MaintenanceCursor, sweep_page};

    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    for (name, table, request) in [("a", id(10), 100), ("z", id(11), 101)] {
        reserve(&store, fence(1), table, name, request).await;
        store
            .finish_table_create(fence(1), table, name)
            .await
            .unwrap();
    }
    let captured = store.load_table_namespace().await.unwrap();
    let mut pins = Vec::new();
    for _ in 0..16 {
        let listing = store
            .namespace_membership_page(&captured, None, 1)
            .await
            .unwrap();
        pins.push(listing.next.unwrap());
    }
    let stage = captured.root.stage();
    let mut obsolete = Vec::new();
    for i in 0..24u128 {
        let name = format!("m{i:02}");
        let orphan = store
            .edit_namespace_index(
                None,
                stage,
                &name,
                Some(NamespaceBinding {
                    table_id: id(1_000 + i),
                    request_id: id(2_000 + i),
                    visible: false,
                }),
            )
            .await
            .unwrap()
            .unwrap();
        obsolete.push(key(ObjectKey::namespace_name_page(
            orphan.generation,
            &orphan.first,
            &orphan.hash,
        )));
    }
    let mut rotated = captured.root.clone();
    rotated.rotate_generation(crate::node::queue_runtime::now_ms());
    store
        .replace_table_namespace(rotated, &captured.etag)
        .await
        .unwrap();

    let slow = Storage::new(
        DelayedNamespaceReads::new(
            backend.clone(),
            "table-control/namespace-pages/",
            Duration::from_millis(60),
        ),
        Namespace::new(NS).unwrap(),
    );
    let [mut tables, mut metadata] = MaintenanceCursor::lanes();
    let old_timeout = Duration::from_secs(10);
    // This is the former runtime policy. Cancellation partway through mark
    // must not delete either the candidate versions or a pinned root.
    assert!(
        nabedra_rt::time::timeout(
            old_timeout,
            sweep_page(&slow, None, fence(1), &mut metadata)
        )
        .await
        .is_err()
    );
    assert!(obsolete.iter().all(|key| backend.object(key).is_some()));
    assert!(backend.object(&key(captured_page(&captured))).is_some());

    let started = nabedra_rt::time::now();
    let (mark, ()) = tokio::join!(sweep_page(&slow, None, fence(1), &mut metadata), async {
        for i in 0..3u128 {
            nabedra_rt::time::sleep(Duration::from_secs(1)).await;
            let table = id(100 + i);
            reserve(&store, fence(1), table, "another", 300 + i).await;
            let head = store
                .finish_table_create(fence(1), table, "another")
                .await
                .unwrap();
            let shard = ObjectKey::partition(table, id(10_000 + i), 0);
            store
                .put(&shard, vec![1], WriteCondition::Create)
                .await
                .unwrap();
            drop_table_with_request(&store, head, 400 + i).await;
            sweep_page(&slow, None, fence(1), &mut tables)
                .await
                .unwrap();
            assert!(backend.object(&key(shard)).is_none());
            let live = store.load_table_namespace().await.unwrap();
            let page = store
                .namespace_membership_page(&live, Some(pins[i as usize]), 1)
                .await
                .unwrap();
            assert_eq!(page.entries, vec![("z".to_owned(), id(11))]);
        }
    },);
    mark.unwrap();
    assert!(nabedra_rt::time::now() - started > old_timeout);
    assert!(obsolete.iter().any(|key| backend.object(key).is_none()));
    assert!(backend.object(&key(captured_page(&captured))).is_some());
}

#[tokio::test]
async fn ddl_seals_an_overdue_generation_when_a_sweep_loses_the_catalog_cas() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    let original = store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let catalog = key(ObjectKey::table_namespace());
    let (bytes, etag) = backend.object(&catalog).unwrap();
    let mut root: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    root["generation_deadline"] = json!(1);
    backend
        .put(
            &catalog,
            serde_json::to_vec(&root).unwrap(),
            WriteCondition::Match(&etag),
        )
        .await
        .unwrap();

    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    backend.inject(Rule::put(&catalog, Fault::Hold(gate.clone())));
    let collector = storage(backend.clone());
    let sweep = nabedra_rt::task::spawn(async move {
        collector.sweep_namespace_metadata(fence(1), None, 16).await
    });
    wait_for_namespace_fault(&backend).await;
    reserve(&store, fence(1), id(10), "a", 100).await;
    store
        .finish_table_create(fence(1), id(10), "a")
        .await
        .unwrap();
    let live = store.load_table_namespace().await.unwrap();
    assert_ne!(original.root.generation, live.root.generation);
    gate.add_permits(1);
    assert!(sweep.await.unwrap().is_ok());
    assert_eq!(
        store.namespace_resolve(&live, "a").await.unwrap(),
        Some(id(10))
    );
}

#[tokio::test(start_paused = true)]
async fn late_transient_recovery_failure_retries_without_rewalking_the_namespace() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    for i in 0..55u128 {
        let name = format!("name_{i:03}_{}", "x".repeat(55));
        let table = id(100 + i);
        reserve(&store, fence(1), table, &name, 1_000 + i).await;
        store
            .finish_table_create(fence(1), table, &name)
            .await
            .unwrap();
    }

    store
        .freeze_table_namespace(fence(1), fence(2), FenceTransition::Takeover)
        .await
        .unwrap();
    let late = key(ObjectKey::table_head(id(148)));
    backend.inject(Rule::get(&late, Fault::Status(503)));
    let slow = Storage::new(
        DelayedNamespaceReads::new(backend, "table-control/heads/", Duration::from_millis(750)),
        Namespace::new(NS).unwrap(),
    );
    let start = nabedra_rt::time::now();
    let mut previous = start;
    let mut adopted = 0;
    let recovered = slow
        .recover_table_namespace_checked(
            fence(2),
            |name| {
                let time = nabedra_rt::time::now();
                assert!(time - previous < Duration::from_secs(30));
                previous = time;
                adopted += usize::from(name.is_some());
            },
            || async { Ok(()) },
        )
        .await
        .unwrap();
    assert!(!recovered.is_frozen());
    assert!(nabedra_rt::time::now() - start > Duration::from_secs(40));
    assert_eq!(adopted, 55);
    assert_eq!(slow.backend.reads_of(&late), 2);
    assert_eq!(
        slow.backend.reads_of(&key(ObjectKey::table_head(id(100)))),
        1
    );
}

#[tokio::test]
async fn retired_descriptor_is_not_found_after_name_reuse_and_cold_start() {
    use crate::{
        engine::{describe_exact, list_descriptors},
        protocol::ErrorCode,
    };

    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let retired = id(10);
    reserve(&store, fence(1), retired, "same", 100).await;
    let original = store
        .finish_table_create(fence(1), retired, "same")
        .await
        .unwrap();
    let before_drop = store.load_table_namespace().await.unwrap();

    drop_table(&store, original).await;
    store.finish_table_drop(fence(1), retired).await.unwrap();
    let successor = id(11);
    reserve(&store, fence(1), successor, "same", 101).await;
    store
        .finish_table_create(fence(1), successor, "same")
        .await
        .unwrap();

    let cold = CatalogFence {
        run_id: id(2),
        scheduler_term: 1,
    };
    let restarted = storage(backend.clone());
    restarted
        .freeze_table_namespace(fence(1), cold, FenceTransition::ColdStart)
        .await
        .unwrap();
    let live = restarted.recover_table_namespace(cold).await.unwrap();
    let tombstone = restarted.load_table_head(retired).await.unwrap();
    assert_eq!(tombstone.state(), TableHeadState::Retired);
    assert_eq!(tombstone.fence(), fence(1));

    for expected in [None, Some(cold)] {
        let gone = describe_exact(&restarted, &live, retired, expected)
            .await
            .unwrap_err();
        assert_eq!(gone.code, ErrorCode::NotFound);
        assert_eq!(gone.status_code(), 404);
        let current = describe_exact(&restarted, &live, successor, expected)
            .await
            .unwrap();
        assert_eq!(current.id, successor);
        assert_eq!(current.name, "same");
    }
    assert!(
        list_descriptors(&restarted, &before_drop, Some(cold))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        describe_exact(&restarted, &live, successor, Some(fence(1)))
            .await
            .unwrap_err()
            .code,
        ErrorCode::StorageUnavailable
    );
    backend.inject(Rule::get(
        &key(ObjectKey::table_head(successor)),
        Fault::Status(503),
    ));
    assert_eq!(
        describe_exact(&restarted, &live, successor, Some(cold))
            .await
            .unwrap_err()
            .code,
        ErrorCode::StorageUnavailable
    );
}

#[tokio::test]
async fn ddl_fast_paths_save_object_requests_with_identical_durable_receipts() {
    // At one KiB per test page, 8 names stay in one leaf while 36
    // names split into a branch and leaf path.
    for names in [8u128, 36] {
        let mut counts = Vec::new();
        for fast in [false, true] {
            let backend = SimObjectStore::new();
            let store = storage(backend.clone());
            store
                .initialize_table_namespace(fence(1), None)
                .await
                .unwrap();
            for i in 0..names {
                let name = format!("existing_{i:03}");
                let table = id(100 + i);
                reserve(&store, fence(1), table, &name, 1_000 + i).await;
                store
                    .finish_table_create(fence(1), table, &name)
                    .await
                    .unwrap();
            }

            let table = id(42);
            let name = "existing_020_new";
            let (binding, snapshot, decision) =
                create_candidate(&store, fence(1), table, name, 400).await;
            let creates_before = (backend.requests(), backend.applied().len());
            let actual = if fast {
                store
                    .publish_table_create(fence(1), &binding, name, snapshot, decision.clone())
                    .await
                    .unwrap()
                    .unwrap()
            } else {
                assert!(matches!(
                    store
                        .reserve_table(fence(1), &binding, name, snapshot, decision.clone())
                        .await
                        .unwrap(),
                    TableCreateReservation::Reserved(_)
                ));
                store
                    .finish_table_create(fence(1), table, name)
                    .await
                    .unwrap();
                store
                    .replay_table_request(&binding, budget())
                    .await
                    .unwrap()
                    .unwrap()
            };
            let create = (
                backend.requests() - creates_before.0,
                backend.applied().len() - creates_before.1,
            );
            assert_eq!(actual, decision);
            assert_eq!(
                store
                    .replay_table_request(&binding, budget())
                    .await
                    .unwrap(),
                Some(decision)
            );

            let head = store.load_table_head(table).await.unwrap();
            let drop_binding = drop_table_with_request(&store, head, 401).await;
            let drops_before = (backend.requests(), backend.applied().len());
            if fast {
                store.finish_table_drop(fence(1), table).await.unwrap();
            } else {
                assert!(
                    store
                        .replay_table_request(&drop_binding, budget())
                        .await
                        .unwrap()
                        .is_some()
                );
            }
            let drop = (
                backend.requests() - drops_before.0,
                backend.applied().len() - drops_before.1,
            );
            assert!(
                store
                    .replay_table_request(&drop_binding, budget())
                    .await
                    .unwrap()
                    .is_some()
            );
            assert_eq!(
                store.resolve_table_name(name, fence(1)).await,
                Err(StorageError::NotFound)
            );
            counts.push((create, drop));
        }
        let [(classic_create, classic_drop), (fast_create, fast_drop)] = counts.as_slice() else {
            unreachable!()
        };
        println!(
            "DDL object requests / applied PUTs at {names} names: CREATE {classic_create:?} -> {fast_create:?}, DROP release {classic_drop:?} -> {fast_drop:?}"
        );
        assert!(classic_create.0 - fast_create.0 >= 10);
        assert!(classic_drop.0 - fast_drop.0 >= 1);
        assert_eq!(classic_create.1, fast_create.1);
        assert_eq!(classic_drop.1, fast_drop.1);
    }
}

#[tokio::test]
async fn fresh_create_uses_the_persisted_intent_and_replays_an_uncertain_promotion() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let table = id(42);
    let name = "name";
    let (binding, snapshot, original) = create_candidate(&store, fence(1), table, name, 400).await;
    let catalog = key(ObjectKey::table_namespace());

    // A previous attempt staged a different decision ID and lost the
    // reservation CAS. The fast path must return the first persisted intent.
    backend.inject(Rule::put(&catalog, Fault::Status(409)));
    assert_eq!(
        store
            .reserve_table(fence(1), &binding, name, snapshot.clone(), original.clone())
            .await,
        Err(StorageError::Conflict)
    );
    let mut retry = original.clone();
    retry.id = id(901);
    backend.inject(Rule::put(&catalog, Fault::LostResponse).after(1));
    assert_eq!(
        store
            .publish_table_create(fence(1), &binding, name, snapshot, retry)
            .await
            .unwrap(),
        Some(original.clone())
    );
    assert_eq!(
        store
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        Some(original)
    );

    let next = id(43);
    let (binding, snapshot, decision) =
        create_candidate(&store, fence(1), next, "pending", 402).await;
    // Lose the promotion CAS, after reservation and head creation. Replay
    // must publish the original name and prove exactly its stored decision.
    backend.inject(Rule::put(&catalog, Fault::Status(409)).after(1));
    assert_eq!(
        store
            .publish_table_create(fence(1), &binding, "pending", snapshot, decision.clone())
            .await,
        Err(StorageError::Conflict)
    );
    assert_eq!(
        store.resolve_table_name("pending", fence(1)).await,
        Err(StorageError::NotFound)
    );
    assert_eq!(
        store
            .replay_table_request(&binding, budget())
            .await
            .unwrap(),
        Some(decision)
    );
    assert_eq!(
        store
            .resolve_table_name("pending", fence(1))
            .await
            .unwrap()
            .table_id(),
        next
    );
}

#[tokio::test]
async fn namespace_stage_witnesses_save_attempted_puts_without_reusing_a_sealed_generation() {
    use std::sync::atomic::Ordering;

    let backend = SimObjectStore::new();
    let store = Storage::new(
        DelayedNamespaceReads::new(backend.clone(), "unmatched", Duration::ZERO),
        Namespace::new(NS).unwrap(),
    );
    let base = store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    let name = "witness";
    let binding = Some(NamespaceBinding {
        table_id: id(10),
        request_id: id(20),
        visible: true,
    });
    let count = || store.backend.namespace_page_puts.load(Ordering::Relaxed);
    let initial = store
        .edit_namespace_index(None, base.root.stage(), name, binding)
        .await
        .unwrap()
        .unwrap();
    let old_key = ObjectKey::namespace_name_page(initial.generation, &initial.first, &initial.hash);
    assert_eq!(count(), 1);
    let from_witness = store
        .edit_namespace_index(None, base.root.stage(), name, binding)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(from_witness, initial);
    assert_eq!(
        count(),
        1,
        "two identical active-generation stages use one attempted PUT"
    );

    // A witness still verifies the object's contents before stage succeeds.
    let (_, version) = backend.object(&key(old_key.clone())).unwrap();
    backend
        .put(
            &key(old_key.clone()),
            vec![0],
            WriteCondition::Match(&version),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .edit_namespace_index(None, base.root.stage(), name, binding)
            .await,
        Err(StorageError::Conflict)
    );
    assert_eq!(count(), 1);

    // In a sealed generation GC can remove even a witnessed staged object.
    // Recreating it from the old CAS input cannot publish over the winner.
    let now = crate::node::queue_runtime::now_ms();
    let mut rotated = base.root.clone();
    rotated.rotate_generation(now);
    let live = store
        .replace_table_namespace(rotated, &base.etag)
        .await
        .unwrap();
    let mut cursor = None;
    loop {
        cursor = store
            .sweep_namespace_metadata_at(fence(1), cursor, 2, now)
            .await
            .unwrap();
        if cursor.is_none() {
            break;
        }
    }
    assert!(backend.object(&key(old_key)).is_none());
    let rebuilt = store
        .edit_namespace_index(None, base.root.stage(), name, binding)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rebuilt, initial);
    assert_eq!(count(), 2);
    let mut stale = base.root;
    stale.names = Some(rebuilt);
    assert_eq!(
        store.replace_table_namespace(stale, &base.etag).await,
        Err(StorageError::Conflict)
    );

    let staged = store
        .edit_namespace_index(None, live.root.stage(), name, binding)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(staged.hash, initial.hash);
    assert_ne!(staged.generation, initial.generation);
    assert_eq!(count(), 3);
    let mut current = live.root;
    current.rotate_generation(now);
    current.names = Some(staged);
    let visible = store
        .replace_table_namespace(current, &live.etag)
        .await
        .unwrap();
    assert_eq!(
        store.namespace_binding(&visible, name).await.unwrap(),
        binding
    );
}
