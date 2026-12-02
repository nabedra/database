#![allow(clippy::disallowed_methods)] // Native executor barriers in cancellation tests.
use super::*;
use crate::{
    config::{ExecutionConfig, StandaloneQueueBudget, WorkerResources},
    engine::Engine,
    protocol::{ColumnType, TableFormat},
    scheduling::ResourceScheduler,
    storage::{Download, KeyRange, ObjectStore, Storage, StorageError, WriteCondition},
    test_storage::Fake,
    worker_pool::WorkerPool,
};
use arrow_array::{Int64Array, StringArray};
use serde_json::{Value, json};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::Context,
    time::Duration,
};

#[derive(Default)]
pub(in crate::engine) struct CountingStore {
    inner: Fake,
    shard_gets: AtomicUsize,
}

impl CountingStore {
    pub(in crate::engine) fn shard_gets(&self) -> usize {
        self.shard_gets.load(Ordering::Relaxed)
    }
}

impl ObjectStore for CountingStore {
    async fn get(&self, key: &str) -> Result<Download, StorageError> {
        if key.ends_with(".parquet") {
            self.shard_gets.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get(key).await
    }

    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        self.inner.put(key, bytes, condition).await
    }
}

fn resources() -> WorkerResources {
    WorkerResources {
        max_threads: 1,
        memory_limit_bytes: 3 << 30,
        task_memory_limit_bytes: 1 << 30,
        control_memory_reserve_bytes: 256 << 20,
    }
}

fn cache(scheduler: &ResourceScheduler, bytes: u64) -> Arc<PartitionCache> {
    let namespace = Namespace::new("source").unwrap();
    PartitionCache::new(&namespace, scheduler.charge_memory(0, bytes).unwrap()).unwrap()
}

fn fixture() -> (TableDescriptor, PartitionFile, RecordBatch) {
    let table = TableDescriptor {
        id: Uuid::from_u128(1),
        name: "items".into(),
        schema: [
            ("id".into(), ColumnType::Int64),
            ("text".into(), ColumnType::Utf8),
        ]
        .into(),
        key: "id".into(),
        format: TableFormat::Parquet,
        nullable_columns: Default::default(),
        column_ids: Default::default(),
    };
    let value = "é".repeat(1024);
    let batch = arrow_array::record_batch!(
        ("id", Int64, [1, 2]),
        ("text", Utf8, [value.as_str(), value.as_str()])
    )
    .unwrap();
    let file = PartitionFile {
        object: ObjectKey::partition(table.id, Uuid::from_u128(2), 0)
            .as_str()
            .into(),
        range: KeyRange {
            lower: None,
            upper: None,
        },
        row_count: 2,
        byte_size: 100,
        payload_bytes: 2 * (8 + 8 + 2 + 8 + 8 + 4 + value.len()) as u64,
    };
    (table, file, batch)
}

#[test]
fn nullable_arrays_survive_an_independent_cache_copy() {
    let (mut table, file, _) = fixture();
    table.schema.insert("active".into(), ColumnType::Bool);
    table.schema.insert("score".into(), ColumnType::Float64);
    table.schema.insert("units".into(), ColumnType::Int64);
    table.nullable_columns.extend([
        "active".into(),
        "score".into(),
        "text".into(),
        "units".into(),
    ]);
    let batch = arrow_array::record_batch!(
        ("active", Boolean, [None, Some(false)]),
        ("id", Int64, [1, 2]),
        ("score", Float64, [Some(-0.0), None]),
        ("text", Utf8, [None, Some("")]),
        ("units", Int64, [None, Some(0)])
    )
    .unwrap();
    let mut builder = PartitionBuilder::new(&table, &file, 128 << 10).unwrap();
    builder.push(&batch).unwrap();
    let cached = builder.finish().unwrap();
    let copied = &cached.batches()[0];
    assert_eq!(copied.column(0).null_count(), 1);
    assert_eq!(copied.column(2).null_count(), 1);
    assert_eq!(copied.column(3).null_count(), 1);
    assert_eq!(copied.column(4).null_count(), 1);
    assert_eq!(copied.columns(), batch.columns());
}

fn decoded(
    cache: &PartitionCache,
    table: &TableDescriptor,
    file: &PartitionFile,
    batch: &RecordBatch,
) -> (CacheKey, DecodedPartition) {
    let key = cache.key(table, file, cache.reserved_bytes()).unwrap();
    let limit = cache
        .fill_budget(&key, table, file, cache.reserved_bytes())
        .unwrap();
    let mut builder = PartitionBuilder::new(table, file, limit).unwrap();
    // Copies must use the logical slice while counting the independent backing allocations.
    builder.push(&batch.slice(0, 1)).unwrap();
    builder.push(&batch.slice(1, 1)).unwrap();
    (key, builder.finish().unwrap())
}

#[test]
fn c02_m02_startup_budget_and_permanent_charge() {
    let mut resources = resources();
    resources.max_threads = 4;
    let execution = ExecutionConfig::default();
    let before = StandaloneQueueBudget::new(&execution, resources).unwrap();
    let headroom = before.startup_headroom;
    assert_eq!(
        PartitionCache::envelope(
            resources.memory_limit_bytes,
            before.cache_headroom(resources)
        ),
        16 << 20
    );
    assert_eq!(PartitionCache::envelope(32 << 20, 8 << 20), 4 << 20);
    resources.memory_limit_bytes -= headroom;
    let exact = StandaloneQueueBudget::new(&execution, resources).unwrap();
    assert_eq!(exact.startup_headroom, 0);
    assert_eq!(exact.cache_headroom(resources), 0);
    assert_eq!(exact.read_slots(resources, 0), Some(1));
    assert_eq!(exact.read_slots(resources, 1), None);
    let per_read =
        crate::config::STANDALONE_EXECUTION_WORKING_BYTES + resources.task_memory_limit_bytes;
    resources.memory_limit_bytes += per_read;
    let boundary = StandaloneQueueBudget::new(&execution, resources).unwrap();
    assert_eq!(boundary.cache_headroom(resources), 0);
    assert_eq!(boundary.read_slots(resources, 0), Some(2));

    resources.memory_limit_bytes += 1 << 20;
    let budget = StandaloneQueueBudget::new(&execution, resources).unwrap();
    assert_eq!(budget.cache_headroom(resources), 1 << 20);
    assert_eq!(budget.read_slots(resources, 1 << 20), Some(2));

    let mut capped = resources;
    capped.max_threads = 2;
    capped.memory_limit_bytes += per_read;
    let budget = StandaloneQueueBudget::new(&execution, capped).unwrap();
    let cache_bytes =
        PartitionCache::envelope(capped.memory_limit_bytes, budget.cache_headroom(capped));
    assert_eq!(cache_bytes, 16 << 20);
    assert_eq!(budget.read_slots(capped, cache_bytes), Some(2));

    let scheduler = ResourceScheduler::new(vec![(0, resources)]).unwrap();
    let namespace = Namespace::new("source").unwrap();
    let tiny = scheduler.charge_memory(0, 1).unwrap();
    assert!(PartitionCache::new(&namespace, tiny).is_none());
    assert_eq!(scheduler.usage(), [(0, 0, 0)]);
    let cache = cache(&scheduler, 16 << 20);
    assert!(
        scheduler
            .charge_memory(0, resources.working_bytes())
            .is_err()
    );
    assert_eq!(scheduler.usage(), [(0, 0, 16 << 20)]);
    drop(cache);
    assert_eq!(scheduler.usage(), [(0, 0, 0)]);
}

#[test]
fn u01_exact_identity_and_sparse_key_index() {
    let scheduler = ResourceScheduler::new(vec![(0, resources())]).unwrap();
    let first = cache(&scheduler, 1 << 20);
    let second = cache(&scheduler, 1 << 20);
    let (table, file, batch) = fixture();
    let (key, allocation) = decoded(&first, &table, &file, &batch);
    let (_guard, permit) = FillGuard::new();
    let pin = first.publish(key, allocation, &permit).unwrap();
    assert_eq!(pin.row_count(), 2);
    assert_eq!(pin.payload_bytes() as u64, file.payload_bytes);
    assert_eq!(pin.batches().len(), 2);
    let (batch, index) = pin.find(&Key::Int64(2)).unwrap();
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let values = batch
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(ids.value(index), 2);
    assert_eq!(values.value(index), "é".repeat(1024));
    assert!(pin.find(&Key::Int64(0)).is_none());
    assert!(pin.find(&Key::Int64(3)).is_none());
    assert!(pin.find(&Key::Utf8("2".into())).is_none());

    let key = first.key(&table, &file, first.reserved_bytes()).unwrap();
    let wrong_binding = second.key(&table, &file, second.reserved_bytes()).unwrap();
    assert!(first.lookup(&wrong_binding).is_none());
    assert!(second.lookup(&key).is_none());

    let mut descriptor = table.clone();
    descriptor.schema.insert("text".into(), ColumnType::Bool);
    assert!(
        first
            .lookup(
                &first
                    .key(&descriptor, &file, first.reserved_bytes())
                    .unwrap()
            )
            .is_none()
    );
    let mut alias = file.clone();
    alias.range.lower = Some(Key::Int64(1));
    assert!(
        first
            .lookup(&first.key(&table, &alias, first.reserved_bytes()).unwrap())
            .is_none()
    );
    alias = file.clone();
    alias.byte_size += 1;
    assert!(
        first
            .lookup(&first.key(&table, &alias, first.reserved_bytes()).unwrap())
            .is_none()
    );

    alias.range.lower = Some(Key::Utf8("\n".repeat(4096)));
    assert!(first.key(&table, &alias, 512).is_none());
    assert!(first.key(&table, &file, 1).is_none());

    let (duplicate, allocation) = decoded(&first, &table, &file, &fixture().2);
    assert!(first.publish(duplicate, allocation, &permit).is_none());
    assert_eq!(first.state.lock().unwrap().entries.len(), 1);
}

#[test]
fn u01_utf8_index_handles_batch_boundaries() {
    let (mut table, mut file, _) = fixture();
    table.key = "text".into();
    file.payload_bytes = (2 * (8 + 8 + 2 + 8 + 8 + 4) + 1 + "élan".len()) as u64;
    let batch =
        arrow_array::record_batch!(("id", Int64, [1, 2]), ("text", Utf8, ["a", "élan"])).unwrap();
    let scheduler = ResourceScheduler::new(vec![(0, resources())]).unwrap();
    let cache = cache(&scheduler, 1 << 20);
    let (key, value) = decoded(&cache, &table, &file, &batch);
    let (_guard, permit) = FillGuard::new();
    let pin = cache.publish(key, value, &permit).unwrap();
    assert!(pin.find(&Key::Utf8("a".into())).is_some());
    assert!(pin.find(&Key::Utf8("élan".into())).is_some());
    assert!(pin.find(&Key::Utf8("b".into())).is_none());
}

#[tokio::test]
async fn f03_cpu_wait_keeps_hit_and_task_charged_until_future_drop() {
    let (pool, threads) =
        WorkerPool::start_with_resources(resources(), tokio::runtime::Handle::current()).unwrap();
    let scheduler = pool.scheduler();
    let cache = cache(scheduler, 10 << 10);
    let (table, file, batch) = fixture();
    let (key, value) = decoded(&cache, &table, &file, &batch);
    let (_guard, permit) = FillGuard::new();
    drop(cache.publish(key, value, &permit).unwrap());

    let cpu = scheduler.reserve_on(1, 1, 0, 0).await.unwrap();
    let charge = scheduler.reserve_memory(2, 0, 512).await.unwrap();
    let pin = cache
        .lookup(&cache.key(&table, &file, cache.reserved_bytes()).unwrap())
        .unwrap();
    let mut waiting = Box::pin(submit_charged(&pool, 2, charge, None, move || {
        drop(pin);
        Ok(())
    }));
    assert!(
        waiting
            .as_mut()
            .poll(&mut Context::from_waker(std::task::Waker::noop()))
            .is_pending()
    );
    assert_eq!(scheduler.usage(), [(0, 1, (10 << 10) + 512)]);

    let mut other = file.clone();
    other.object = ObjectKey::partition(table.id, Uuid::from_u128(3), 0)
        .as_str()
        .into();
    let (key, value) = decoded(&cache, &table, &other, &batch);
    assert!(cache.publish(key, value, &permit).is_none());
    assert!(
        cache
            .lookup(&cache.key(&table, &file, cache.reserved_bytes()).unwrap())
            .is_some()
    );

    drop(waiting);
    assert_eq!(scheduler.usage(), [(0, 1, 10 << 10)]);
    let (key, value) = decoded(&cache, &table, &other, &batch);
    let pin = cache.publish(key, value, &permit).unwrap();
    assert!(
        cache
            .lookup(&cache.key(&table, &file, cache.reserved_bytes()).unwrap())
            .is_none()
    );
    drop(cpu);
    drop(cache);
    assert_eq!(scheduler.usage(), [(0, 0, 10 << 10)]);
    drop(pin);
    assert_eq!(scheduler.usage(), [(0, 0, 0)]);
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn f03_dropped_receiver_fences_late_fill_and_executor_owns_charge() {
    let (pool, threads) =
        WorkerPool::start_with_resources(resources(), tokio::runtime::Handle::current()).unwrap();
    let scheduler = pool.scheduler();
    let cache = cache(scheduler, 10 << 10);
    let (table, file, batch) = fixture();
    let (key, value) = decoded(&cache, &table, &file, &batch);
    let (guard, permit) = FillGuard::new();
    let (entered, entered_rx) = tokio::sync::oneshot::channel();
    let (release, release_rx) = mpsc::channel();
    let (settled, settled_rx) = tokio::sync::oneshot::channel();
    let charge = scheduler.reserve_memory(1, 0, 12 << 10).await.unwrap();
    let worker_cache = cache.clone();
    let job = submit_charged(&pool, 1, charge, None, move || {
        entered.send(()).unwrap();
        release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        settled
            .send(worker_cache.publish(key, value, &permit).is_none())
            .unwrap();
        Ok(())
    })
    .await
    .unwrap();
    entered_rx.await.unwrap();
    drop(guard);
    drop(job);
    assert_eq!(scheduler.usage(), [(0, 1, 22 << 10)]);

    release.send(()).unwrap();
    assert!(settled_rx.await.unwrap());
    threads.shutdown().await.unwrap();
    assert!(
        cache
            .lookup(&cache.key(&table, &file, cache.reserved_bytes()).unwrap())
            .is_none()
    );
    assert_eq!(scheduler.usage(), [(0, 0, 10 << 10)]);
    drop(cache);
    assert_eq!(scheduler.usage(), [(0, 0, 0)]);
}

fn request(operation: &str, payload: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "request_id": nabedra_rt::ids::uuid_v4(),
        "operation": operation,
        "payload": payload
    }))
    .unwrap()
}

#[tokio::test]
async fn u01_u02_captured_get_bypasses_object_read_and_isolates_replacement() {
    let (pool, threads) =
        WorkerPool::start_with_resources(resources(), tokio::runtime::Handle::current()).unwrap();
    let storage = Storage::new(
        CountingStore::default(),
        Namespace::new("cache-test").unwrap(),
    );
    let mut engine = Engine::new(storage, pool, Default::default());
    let fence = crate::storage::CatalogFence {
        run_id: nabedra_rt::ids::uuid_v4(),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(fence, false)
        .await
        .unwrap();
    assert_eq!(engine.partition_cache_reserved_bytes(), 0);
    assert_eq!(
        engine
            .install_standalone_partition_cache(&ExecutionConfig::default())
            .unwrap(),
        16 << 20
    );
    assert!(engine.partition_cache().is_some());

    let create = engine
        .execute_identified(
            request(
                "table.create",
                json!({
                    "name": "items", "key": "id", "format": "parquet",
                    "schema": {"id": "int64", "text": "utf8"}
                }),
            ),
            fence,
            None,
        )
        .await
        .unwrap();
    assert_eq!(create.status, 200);
    let table_id = serde_json::from_slice::<Value>(&create.body).unwrap()["data"]["id"].clone();
    let write = |text| {
        request(
            "table.upsert",
            json!({
                "table_id": table_id, "row": {"id": 1, "text": text}
            }),
        )
    };
    assert_eq!(
        engine
            .execute_identified(write("old"), fence, None)
            .await
            .unwrap()
            .status,
        200
    );
    let get = || request("table.get", json!({"table_id": table_id, "key": 1}));
    let get_operation = crate::protocol::parse_request(&get()).unwrap().operation;
    let original = engine
        .pin_operation(&get_operation, fence, nabedra_rt::ids::uuid_v4())
        .await
        .unwrap()
        .unwrap();
    let read = |pin| {
        let engine = &engine;
        let body = get();
        async move {
            let response = engine
                .execute_table_request(&body, fence, Some(&pin))
                .await
                .unwrap();
            assert_eq!(response.status, 200);
            serde_json::from_slice::<Value>(&response.body).unwrap()["data"]["text"].clone()
        }
    };
    let gets = || engine.storage().backend().shard_gets();

    let cold = gets();
    assert_eq!(read(original.clone()).await, "old");
    assert_eq!(gets(), cold + 1);
    assert_eq!(read(original.clone()).await, "old");
    assert_eq!(gets(), cold + 1);

    let query = |operation, select, group_by, aggregates| {
        let input = request(
            operation,
            json!({
                "table_id": table_id,
                "query": {
                    "select": select,
                    "filter": {"op": "eq", "column": "text", "value": "old"},
                    "group_by": group_by,
                    "aggregates": aggregates,
                    "order_by": null, "limit": null
                }
            }),
        );
        let capture = original.clone();
        let engine = &engine;
        async move {
            let response = engine
                .execute_table_request(&input, fence, Some(&capture))
                .await
                .unwrap();
            assert_eq!(response.status, 200);
            serde_json::from_slice::<Value>(&response.body).unwrap()["data"].clone()
        }
    };
    assert_eq!(
        query("query.collect", json!(["text"]), Value::Null, Value::Null).await,
        json!([{"text": "old"}])
    );
    let aggregates = json!([{"name": "least", "fn": "min", "column": "text"}]);
    assert_eq!(
        query(
            "query.collect",
            Value::Null,
            json!(["id"]),
            aggregates.clone()
        )
        .await,
        json!([{"id": 1, "least": "old"}])
    );
    assert_eq!(
        query("query.count", Value::Null, json!(["id"]), aggregates).await,
        json!("1")
    );
    assert_eq!(gets(), cold + 1);
    assert_eq!(
        query("query.count", Value::Null, Value::Null, Value::Null).await,
        json!("1")
    );
    assert_eq!(gets(), cold + 2);

    assert_eq!(
        engine
            .execute_identified(write("replacement"), fence, None)
            .await
            .unwrap()
            .status,
        200
    );
    let replacement = engine
        .pin_operation(&get_operation, fence, nabedra_rt::ids::uuid_v4())
        .await
        .unwrap()
        .unwrap();
    let cold = gets();
    assert_eq!(read(replacement.clone()).await, "replacement");
    assert_eq!(gets(), cold + 1);
    assert_eq!(read(original.clone()).await, "old");
    assert_eq!(read(replacement.clone()).await, "replacement");
    assert_eq!(gets(), cold + 1);
    engine.release_operation_pin(Some(&original)).await.unwrap();
    engine
        .release_operation_pin(Some(&replacement))
        .await
        .unwrap();
    drop(engine);
    threads.shutdown().await.unwrap();
}
