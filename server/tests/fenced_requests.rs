//! S4 regressions exercise actual conditional root updates and local execution.
#![allow(clippy::disallowed_methods)] // integration tests drive real processes and real time; the phase 7 seam covers server/src
use nabedra_database_server::{
    engine::Engine,
    partition_size::PartitionSize,
    protocol::{ErrorCode, Key, KeyPayload, parse_request},
    storage::*,
    worker_pool::{WorkerPool, WorkerThreads},
};
use serde_json::{Value, json};
use std::{
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{sync::Semaphore, time::Duration};
use uuid::Uuid;
#[path = "support/storage.rs"]
mod fake;
use fake::Fake;
fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}
fn fence(run: u128, term: u64) -> CatalogFence {
    CatalogFence {
        run_id: id(run),
        scheduler_term: term,
    }
}
fn body(n: u128, op: &str, payload: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"request_id":id(n),"operation":op,"payload":payload})).unwrap()
}
struct Gate {
    entered: Semaphore,
    release: Semaphore,
    after_apply: bool,
}
impl Gate {
    fn new(after_apply: bool) -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            after_apply,
        })
    }
    async fn stop(&self) {
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
    }
    async fn wait(&self) {
        self.entered.acquire().await.unwrap().forget();
    }
}
#[derive(Default)]
struct Gated {
    fake: Fake,
    head: Mutex<Option<(String, Arc<Gate>)>>,
    fail_table_at: AtomicUsize,
    table_attempts: AtomicUsize,
}
impl ObjectStore for Gated {
    async fn get(&self, key: &str) -> Result<Download, StorageError> {
        self.fake.get(key).await
    }
    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        if key.ends_with(".parquet") {
            let attempt = self.table_attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fail_table_at.load(Ordering::SeqCst) == attempt {
                return Err(StorageError::Unavailable);
            }
        }
        let gate = {
            let mut head = self.head.lock().unwrap();
            if head.as_ref().is_some_and(|(path, _)| path == key) {
                head.take().map(|(_, gate)| gate)
            } else {
                None
            }
        };
        if let Some(g) = gate.as_ref().filter(|g| !g.after_apply) {
            g.stop().await;
        }
        let result = self.fake.put(key, bytes, condition).await;
        if let Some(g) = gate.as_ref().filter(|g| g.after_apply) {
            g.stop().await;
            return Err(StorageError::Ambiguous);
        }
        result
    }
    async fn list_keys(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<KeyPage, StorageError> {
        self.fake.list_keys(prefix, after, limit).await
    }
}
async fn delayed_order(after_apply: bool) {
    let storage = Storage::new(Gated::default(), Namespace::new("fenced").unwrap());
    let (pool, threads) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    engine
        .initialize_standalone_namespace(fence(1, 1), false)
        .await
        .unwrap();
    let created = engine
        .execute_table_request(&body(9, "table.create", create_items()), fence(1, 1), None)
        .await
        .unwrap();
    assert_eq!(created.status, 200);
    let table = engine.describe("items".into()).await.unwrap();
    let gate = Gate::new(after_apply);
    let store = engine.storage();
    *store.backend().head.lock().unwrap() = Some((
        format!("fenced/{}", ObjectKey::table_head(table.id).as_str()),
        gate.clone(),
    ));
    let insert = body(
        10,
        "table.insert",
        json!({"table_id":table.id,"row":{"id":1,"text":"old"}}),
    );
    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            engine.execute_table_request(&insert, fence(1, 1), None),
            async {
                gate.wait().await;
                engine
                    .initialize_standalone_namespace(fence(2, 1), true)
                    .await
                    .unwrap();
                assert_eq!(
                    store.load_table_head(table.id).await.unwrap().fence(),
                    fence(2, 1)
                );
                gate.release.add_permits(1);
            }
        )
    })
    .await
    .unwrap();
    assert_eq!(
        store.load_table_namespace().await.unwrap().fence(),
        fence(2, 1)
    );
    let receipt = engine.table_decision(id(10), Some(&insert)).await.unwrap();
    if after_apply {
        let response = outcome.unwrap();
        assert_eq!(response.status, 200);
        let receipt = receipt.unwrap();
        assert_eq!(receipt.response_body.as_bytes(), response.body);
        let replay = engine
            .execute_table_request(&insert, fence(2, 1), None)
            .await
            .unwrap();
        assert_eq!(
            (replay.status, replay.body),
            (response.status, response.body)
        );
    } else {
        assert_eq!(outcome.err().unwrap().code, ErrorCode::OutcomeUnknown);
        assert!(receipt.is_none());
    }
    let row = engine
        .get(KeyPayload {
            table_id: table.id,
            key: Key::Int64(1),
        })
        .await
        .unwrap();
    assert_eq!(row.is_some(), after_apply);
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn t05_delayed_old_put_after_cold_fence_fails_same_cas() {
    delayed_order(false).await;
}
#[tokio::test]
async fn t04_t05_applied_put_before_cold_fence_survives_lost_reply() {
    delayed_order(true).await;
}
async fn engine() -> (Engine<Fake>, WorkerThreads) {
    let s = Storage::new(Fake::default(), Namespace::new("fenced").unwrap());
    let (pool, threads) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(s, pool, PartitionSize::default());
    engine
        .initialize_standalone_namespace(fence(1, 1), false)
        .await
        .unwrap();
    (engine, threads)
}
fn create_items() -> Value {
    json!({"name":"items","schema":{"id":"int64","text":"utf8"},"key":"id","format":"parquet"})
}

async fn run(e: &Engine<Fake>, n: u128, op: &str, payload: Value) -> (u16, Value) {
    let r = e
        .execute_table_request(&body(n, op, payload), fence(1, 1), None)
        .await
        .unwrap();
    (r.status, serde_json::from_slice(&r.body).unwrap())
}
#[tokio::test]
async fn t03_t06_local_identified_workflow_replay_noops_and_atomic_batch() {
    let (e, threads) = engine().await;
    let create =
        json!({"name":"items","schema":{"id":"int64","text":"utf8"},"key":"id","format":"parquet"});
    let (_, created) = run(&e, 100, "table.create", create.clone()).await;
    let table = created["data"]["id"].clone();
    let (_, replayed) = run(&e, 100, "table.create", create).await;
    assert_eq!(created, replayed);
    let batch = json!({"table_id":table,"rows":[{"id":1,"text":"a"},{"id":2,"text":"b"}]});
    assert_eq!(
        run(&e, 101, "table.insert_many", batch.clone()).await.0,
        200
    );
    assert_eq!(run(&e, 101, "table.insert_many", batch).await.0, 200);
    let id: Uuid = serde_json::from_value(table.clone()).unwrap();
    let before = e.storage().load_table_head(id).await.unwrap();
    let conflict =
        json!({"table_id":table,"rows":[{"id":3,"text":"c"},{"id":1,"text":"duplicate"}]});
    assert_eq!(
        run(&e, 102, "table.insert_many", conflict.clone()).await.0,
        409
    );
    assert_eq!(run(&e, 102, "table.insert_many", conflict).await.0, 409);
    let after = e.storage().load_table_head(id).await.unwrap();
    assert_eq!(before.snapshot(), after.snapshot());
    assert_eq!(after.revision(), before.revision() + 1);
    assert_eq!(
        run(
            &e,
            103,
            "table.insert_many",
            json!({"table_id":table,"rows":[]})
        )
        .await
        .1["data"],
        json!(0)
    );
    let query = body(
        104,
        "query.count",
        json!({"table_id":table,"query":{"select":null,"filter":null,"group_by":null,"aggregates":null,"order_by":null,"limit":null}}),
    );
    let request = parse_request(&query).unwrap();
    let pin = e
        .pin_operation(&request.operation, fence(1, 1), request.request_id)
        .await
        .unwrap()
        .unwrap();
    run(
        &e,
        105,
        "table.insert",
        json!({"table_id":table,"row":{"id":3,"text":"new"}}),
    )
    .await;
    let old = e
        .execute_table_request(&query, fence(1, 1), Some(&pin))
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&old.body).unwrap()["data"],
        2
    );
    e.release_operation_pin(Some(&pin)).await.unwrap();
    let wrong = e
        .execute_table_request(
            &body(100, "table.drop", json!({"table_id":table})),
            fence(1, 1),
            None,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(wrong.code, ErrorCode::Conflict);
    assert!(
        e.storage()
            .backend()
            .state
            .lock()
            .unwrap()
            .put_keys
            .iter()
            .all(|k| k.ends_with("catalog.json")
                || k.contains("/tables/")
                || k.contains("/table-control/"))
    );
    threads.shutdown().await.unwrap();
}
#[tokio::test]
async fn t03_concurrent_local_creates_recompute_cas_loser() {
    let (e, threads) = engine().await;
    let first = json!({"name":"alpha","schema":{"id":"int64"},"key":"id","format":"parquet"});
    let second = json!({"name":"beta","schema":{"id":"int64"},"key":"id","format":"parquet"});
    let (a, b) = tokio::join!(
        run(&e, 100, "table.create", first),
        run(&e, 101, "table.create", second)
    );
    assert_eq!((a.0, b.0), (200, 200));
    let namespace = e.storage().load_table_namespace().await.unwrap();
    assert_eq!(namespace.bindings().count(), 2);
    for name in ["alpha", "beta"] {
        let id = namespace.resolve(name).unwrap();
        assert_eq!(e.storage().load_table_head(id).await.unwrap().revision(), 1);
    }
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn t01_t02_local_upload_failure_leaves_entire_prior_catalog_visible() {
    for failed_upload in [1, 2] {
        let s = Storage::new(Gated::default(), Namespace::new("fenced").unwrap());
        let (pool, threads) = WorkerPool::start(
            NonZeroUsize::new(2).unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let e = Engine::new(s, pool, "4 KiB".parse().unwrap());
        e.initialize_standalone_namespace(fence(1, 1), false)
            .await
            .unwrap();
        let created=e.execute_identified(body(100,"table.create",json!({"name":"items","schema":{"id":"int64","text":"utf8"},"key":"id","format":"parquet"})),fence(1,1),None).await.unwrap();
        let table = serde_json::from_slice::<Value>(&created.body).unwrap()["data"]["id"].clone();
        let id: Uuid = serde_json::from_value(table.clone()).unwrap();
        let before = e.storage().load_table_head(id).await.unwrap();
        let namespace = e.storage().load_table_namespace().await.unwrap();
        e.storage()
            .backend()
            .fail_table_at
            .store(failed_upload, Ordering::SeqCst);
        let rows = (0..100)
            .map(|n| json!({"id":n,"text":format!("row{n:04}{}","x".repeat(500))}))
            .collect::<Vec<_>>();
        assert!(
            e.execute_identified(
                body(
                    101,
                    "table.insert_many",
                    json!({"table_id":table,"rows":rows})
                ),
                fence(1, 1),
                None
            )
            .await
            .is_err()
        );
        assert_eq!(e.storage().load_table_head(id).await.unwrap(), before);
        assert_eq!(e.storage().load_table_namespace().await.unwrap(), namespace);
        assert_eq!(
            e.storage().backend().table_attempts.load(Ordering::SeqCst),
            failed_upload
        );
        let object_count = e
            .storage()
            .backend()
            .fake
            .state
            .lock()
            .unwrap()
            .objects
            .keys()
            .filter(|k| k.ends_with(".parquet"))
            .count();
        assert_eq!(object_count, failed_upload - 1);
        threads.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn format_6_storage_bootstraps_attaches_and_cold_fences_once() {
    let s = Storage::new(Fake::default(), Namespace::new("bootstrap").unwrap());
    s.backend().state.lock().unwrap().lose_put_response = true;
    let created = s
        .initialize_fenced_cluster_catalog(fence(1, 1), false)
        .await
        .unwrap();
    assert_eq!(created.catalog().format_version, 6);
    assert_eq!(created.catalog().fence, Some(fence(1, 1)));
    assert_eq!(s.backend().state.lock().unwrap().puts, 1);
    let attached = s
        .initialize_fenced_cluster_catalog(fence(999, 999), false)
        .await
        .unwrap();
    assert_eq!(attached, created);
    assert_eq!(s.backend().state.lock().unwrap().puts, 1);
    let cold = s
        .initialize_fenced_cluster_catalog(fence(2, 1), true)
        .await
        .unwrap();
    assert_eq!(cold.catalog().fence, Some(fence(2, 1)));
    assert_eq!(s.backend().state.lock().unwrap().puts, 2);
}

#[tokio::test]
async fn olap_1_older_catalog_formats_are_refused() {
    // Format 6 is the only format: a legacy (format 2) root and every older
    // cluster root are refused, never read or migrated, and nothing is written.
    let s = Storage::new(Fake::default(), Namespace::new("migration").unwrap());
    s.initialize_catalog().await.unwrap();
    let puts = s.backend().state.lock().unwrap().puts;
    for cold in [false, true] {
        assert_eq!(
            s.initialize_fenced_cluster_catalog(fence(1, 1), cold)
                .await
                .err(),
            Some(StorageError::UnsupportedCatalog)
        );
    }
    assert_eq!(
        s.load_cluster_catalog().await.err(),
        Some(StorageError::UnsupportedCatalog)
    );
    assert_eq!(s.backend().state.lock().unwrap().puts, puts);
    for version in [3, 4, 5, 7] {
        let mut root: Value = serde_json::from_slice(
            &ClusterCatalog::empty(fence(1, 1), None)
                .unwrap()
                .encode()
                .unwrap(),
        )
        .unwrap();
        root["format_version"] = json!(version);
        let s = Storage::new(Fake::default(), Namespace::new("old").unwrap());
        s.put(
            &ObjectKey::catalog(),
            serde_json::to_vec(&root).unwrap(),
            WriteCondition::Create,
        )
        .await
        .unwrap();
        assert_eq!(
            s.load_cluster_catalog().await.err(),
            Some(StorageError::UnsupportedCatalog),
            "format {version}"
        );
        assert_eq!(
            s.initialize_owned_cluster_catalog(id(7), fence(1, 1), true)
                .await
                .err(),
            Some(StorageError::UnsupportedCatalog)
        );
        assert_eq!(s.backend().state.lock().unwrap().puts, 1);
    }
}

// A CREATE beyond the namespace byte budget must preserve existing heads,
// return a definite 413 and keep that outcome replayable for its request ID.
#[tokio::test]
async fn olap_3_overfull_namespace_create_is_a_replayable_413() {
    use nabedra_database_server::protocol::MAX_CATALOG_BYTES;

    let (e, threads) = engine().await;
    assert_eq!(run(&e, 1, "table.create", create_items()).await.0, 200);
    let s = e.storage();
    let items = e.describe("items".into()).await.unwrap();
    let head = s.load_table_head(items.id).await.unwrap();
    let key = ObjectKey::table_namespace();
    let stored = s.read(&key, MAX_CATALOG_BYTES).await.unwrap();
    let mut root: Value = serde_json::from_slice(&stored.bytes).unwrap();
    let target = MAX_CATALOG_BYTES - 128;
    let base_size = serde_json::to_vec(&root).unwrap().len();
    let filler = |n: usize| {
        json!({"table_id":id(0x10_0000 + n as u128),
        "request_id":id(0x20_0000 + n as u128),"visible":true})
    };
    // Compute the exact bytes for each entry, then pad names to the target.
    root["names"]["f00000"] = filler(0);
    let entry_size = serde_json::to_vec(&root).unwrap().len() - base_size;
    let count = (target - base_size) / entry_size;
    let mut pad = target - base_size - count * entry_size;
    let names = root["names"].as_object_mut().unwrap();
    names.remove("f00000");
    for n in 0..count {
        let extra = pad.min(58);
        names.insert(format!("f{n:05}{}", "x".repeat(extra)), filler(n));
        pad -= extra;
    }
    let bytes = serde_json::to_vec(&root).unwrap();
    assert_eq!(bytes.len(), target);
    s.put(&key, bytes, WriteCondition::Match(&stored.etag))
        .await
        .unwrap();
    let before = s.load_table_namespace().await.unwrap();
    let other = "n".repeat(64);
    let request = body(
        2,
        "table.create",
        json!({"name":other,"schema":{"id":"int64"},"key":"id","format":"parquet"}),
    );
    let first = e.execute_table_request(&request, fence(1, 1), None).await;
    let status = |response: &Result<
        nabedra_database_server::api::response::EncodedResponse,
        nabedra_database_server::protocol::ProtocolError,
    >| {
        match response {
            Ok(response) => response.status,
            Err(error) => error.status_code(),
        }
    };
    assert_eq!(status(&first), 413);
    let binding = s.load_table_request(id(2)).await.unwrap();
    let retry = e.execute_table_request(&request, fence(1, 1), None).await;
    assert_eq!(status(&retry), 413);
    assert_eq!(s.load_table_request(id(2)).await.unwrap(), binding);
    let after = s.load_table_namespace().await.unwrap();
    assert_eq!(
        after.bindings().collect::<Vec<_>>(),
        before.bindings().collect::<Vec<_>>()
    );
    assert_eq!(s.load_table_head(items.id).await.unwrap(), head);
    assert_eq!(
        s.load_table_head(binding.table_id()).await.err(),
        Some(StorageError::NotFound)
    );
    let decision = e
        .table_decision(id(2), Some(&request))
        .await
        .unwrap()
        .expect("a definite 413 must be recoverable from the namespace decision index");
    let retry = retry.unwrap();
    assert_eq!(decision.response_status, retry.status);
    assert_eq!(decision.response_body.as_bytes(), retry.body);
    threads.shutdown().await.unwrap();
}

#[allow(dead_code)]
fn test_fence() -> nabedra_database_server::storage::CatalogFence {
    nabedra_database_server::storage::CatalogFence {
        run_id: uuid::Uuid::from_u128(0xf3),
        scheduler_term: 1,
    }
}
/// A format 6 root holding a legacy-shaped table set, fenced by `test_fence`.
#[allow(dead_code)]
fn test_root(
    catalog: &nabedra_database_server::storage::Catalog,
) -> Result<
    nabedra_database_server::storage::ClusterCatalog,
    nabedra_database_server::storage::StorageError,
> {
    let mut root = nabedra_database_server::storage::ClusterCatalog::empty(test_fence(), None)?;
    root.revision = catalog.revision;
    root.commit_id = catalog.commit_id;
    root.tables = catalog.tables.clone();
    Ok(root)
}
/// Prepare under the base's own fence (every root is fenced).
#[allow(dead_code)]
fn prepare_test(
    base: nabedra_database_server::storage::LoadedClusterCatalog,
    tables: std::collections::BTreeMap<String, nabedra_database_server::storage::CatalogEntry>,
    decision: nabedra_database_server::storage::Decision,
) -> Result<
    nabedra_database_server::storage::PreparedPublication,
    nabedra_database_server::storage::StorageError,
> {
    let fence = base
        .catalog()
        .fence
        .ok_or(nabedra_database_server::storage::StorageError::InvalidCatalog)?;
    nabedra_database_server::storage::PreparedPublication::prepare_fenced(
        base, tables, decision, fence,
    )
}
