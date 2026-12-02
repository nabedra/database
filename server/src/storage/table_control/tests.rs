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
) -> TableRequestBinding {
    store
        .bind_table_request(decision.request_id, table, decision.request_body.as_bytes())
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
    let binding = bind(store, table, &decision).await;
    store
        .reserve_table(fence, &binding, name, snapshot, decision)
        .await
        .unwrap();
    binding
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
    let binding = bind(store, table, &decision).await;
    let snapshot = head.snapshot().clone();
    let fence = head.fence();
    let prepared =
        PreparedTablePublication::prepare(head, fence, binding.clone(), snapshot, decision)
            .unwrap();
    (binding, prepared)
}

async fn drop_table(store: &Storage<SimObjectStore>, head: LoadedTableHead) -> TableRequestBinding {
    let table = head.table_id();
    let decision = decision(
        650,
        200,
        Some(&head),
        "table.drop",
        json!({"table_id": table}),
    );
    let binding = bind(store, table, &decision).await;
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
    reserve(&store, fence(1), old, "a", 100).await;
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
        matches!(restarted.lookup_table_decision(&retired, &drop_binding, budget()).await.unwrap(), HistoryLookup::Found(d) if d.id == id(650))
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
        Err(StorageError::Conflict)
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
    assert_eq!(acquire.await.unwrap(), Err(StorageError::Conflict));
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
    let binding = bind(&store, table, &decision).await;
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
