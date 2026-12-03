#![allow(clippy::disallowed_methods)] // integration tests drive real processes and real time; the phase 7 seam covers server/src
use nabedra_database_server::{engine::Engine, protocol, snapshot, storage};
use nabedra_database_server::{
    partition_size::PartitionSize,
    worker_pool::{WorkerPool, WorkerThreads},
};
use std::num::NonZeroUsize;
#[path = "support/sharded.rs"]
mod sharded;
#[path = "support/storage.rs"]
mod support;

use protocol::*;
use std::sync::{Arc, Mutex};
use storage::{
    Download, IndexedShard, Namespace, ObjectHash, ObjectKey, ObjectStore, PartitionFile, Storage,
    StorageError, VersionCursor, VersionPage, WriteCondition,
};
use support::{Fake, ReadGate};

#[derive(Default)]
struct Backend {
    fake: Fake,
    keys: Mutex<Vec<String>>,
    partition_gates: Mutex<std::collections::BTreeMap<String, Arc<ReadGate>>>,
    threads: Mutex<Vec<(String, std::thread::ThreadId, String)>>,
}
impl ObjectStore for Backend {
    async fn get(&self, key: &str) -> Result<Download, StorageError> {
        self.keys.lock().unwrap().push(key.into());
        if key.ends_with(".parquet") {
            self.threads.lock().unwrap().push((
                key.into(),
                std::thread::current().id(),
                std::thread::current().name().unwrap_or("").into(),
            ));
        }
        let partition_gate = self.partition_gates.lock().unwrap().remove(key);
        if let Some(gate) = partition_gate {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
        }
        self.fake.get(key).await
    }
    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        self.fake.put(key, bytes, condition).await
    }
    async fn list_keys(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<storage::KeyPage, StorageError> {
        self.fake.list_keys(prefix, after, limit).await
    }
    async fn list_versions(
        &self,
        prefix: &str,
        cursor: Option<&VersionCursor>,
        limit: usize,
    ) -> Result<VersionPage, StorageError> {
        self.fake.list_versions(prefix, cursor, limit).await
    }
    async fn delete_version(&self, key: &str, version_id: &str) -> Result<(), StorageError> {
        self.fake.delete_version(key, version_id).await
    }
}
fn row(id: i64, text: &str, number: f64, flag: bool) -> Row {
    [
        ("id".into(), Scalar::Int64(id)),
        ("text".into(), Scalar::Utf8(text.into())),
        ("number".into(), Scalar::Float64(number)),
        ("flag".into(), Scalar::Bool(flag)),
    ]
    .into()
}
async fn fixture() -> (Engine<Backend>, TableDescriptor, Vec<Row>, WorkerThreads) {
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    fixture_with_pool(pool, workers).await
}

async fn fixture_with_pool(
    pool: WorkerPool,
    workers: WorkerThreads,
) -> (Engine<Backend>, TableDescriptor, Vec<Row>, WorkerThreads) {
    let storage = Storage::new(Backend::default(), Namespace::new("read/").unwrap());
    let engine = Engine::new(storage, pool, "1 B".parse().unwrap());
    sharded::initialize(&engine).await;
    let table = engine
        .create(CreatePayload {
            name: "mixed".into(),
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
        })
        .await
        .unwrap();
    let rows = vec![
        row(3, "three", 2.5, true),
        row(1, "one", 2.5, true),
        row(2, "two", -1.0, false),
    ];
    insert_many(&engine, &table, rows.clone()).await;
    (engine, table, rows, workers)
}

async fn insert_many(engine: &Engine<Backend>, table: &TableDescriptor, rows: Vec<Row>) {
    engine
        .mutate(Operation::InsertMany(BatchPayload {
            table_id: table.id,
            rows,
        }))
        .await
        .unwrap();
}

async fn delete_rows(engine: &Engine<Backend>, table: &TableDescriptor, ids: &[i64]) {
    for &id in ids {
        assert_eq!(
            engine
                .mutate(Operation::Delete(key(table, id)))
                .await
                .unwrap(),
            nabedra_database_server::engine::MutationResult::Found(true)
        );
    }
}

fn table_head_key(table: &TableDescriptor) -> String {
    format!("read/{}", ObjectKey::table_head(table.id).as_str())
}

async fn install_index(engine: &Engine<Backend>, table: &TableDescriptor, shards: &[IndexedShard]) {
    let store = engine.storage();
    let index = store
        .build_range_index(table.id, table.schema[&table.key], shards)
        .await
        .unwrap();
    let mut state = store.backend().fake.state.lock().unwrap();
    let (bytes, _) = state.objects.get_mut(&table_head_key(table)).unwrap();
    let mut head: serde_json::Value = serde_json::from_slice(bytes).unwrap();
    head["snapshot"]["index"] = serde_json::to_value(index).unwrap();
    *bytes = serde_json::to_vec(&head).unwrap();
}

fn all(table: &TableDescriptor) -> QueryPayload {
    QueryPayload {
        table_id: table.id,
        query: Query {
            select: None,
            filter: None,
            group_by: None,
            aggregates: None,
            order_by: None,
            limit: None,
        },
    }
}
fn nonempty_text(table: &TableDescriptor) -> QueryPayload {
    let mut payload = all(table);
    payload.query.filter = Some(Predicate::Comparison(Comparison {
        op: ComparisonOp::Ne,
        column: "text".into(),
        value: Scalar::Utf8(String::new()),
    }));
    payload
}
fn key(table: &TableDescriptor, id: i64) -> KeyPayload {
    KeyPayload {
        table_id: table.id,
        key: Key::Int64(id),
    }
}
fn take_keys(engine: &Engine<Backend>) -> Vec<String> {
    std::mem::take(&mut *engine.storage().backend().keys.lock().unwrap())
}
fn take_parquet_reads(engine: &Engine<Backend>) -> Vec<String> {
    take_keys(engine)
        .into_iter()
        .filter(|key| key.ends_with(".parquet"))
        .collect()
}

#[tokio::test]
async fn constrained_scan_releases_index_scratch_and_resumes_at_the_next_key() {
    let budget = 4 << 20;
    let (pool, workers) = WorkerPool::start_with_resources(
        nabedra_database_server::config::WorkerResources {
            max_threads: 1,
            memory_limit_bytes: budget + (1 << 20),
            task_memory_limit_bytes: budget,
            control_memory_reserve_bytes: 1 << 20,
        },
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let scheduler = pool.scheduler().clone();
    let (engine, table, rows, workers) = fixture_with_pool(pool, workers).await;
    assert_eq!(
        sharded::shards(engine.storage(), &table).await.len(),
        rows.len()
    );
    let held = scheduler.charge_memory(0, budget - (64 << 10)).unwrap();
    assert_eq!(
        engine.count(nonempty_text(&table)).await.unwrap_err().code,
        ErrorCode::Overloaded
    );
    assert_eq!(scheduler.usage(), vec![(0, 0, held.bytes())]);
    drop(held);

    let count = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        engine.count(nonempty_text(&table)),
    )
    .await
    .expect("index scratch must release before the next stage")
    .unwrap();
    assert_eq!(count.as_u64(), Some(rows.len() as u64));
    assert_eq!(scheduler.usage(), vec![(0, 0, 0)]);
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn mixed_get_composed_query_count_and_metadata_explain() {
    let (engine, table, rows, workers) = fixture().await;
    let shards = sharded::shards(engine.storage(), &table).await;
    assert_eq!(shards.len(), 3);
    take_keys(&engine);
    for (id, expected, shard) in [
        (1, Some(rows[1].clone()), &shards[0]),
        (99, None, &shards[2]),
        (3, Some(rows[0].clone()), &shards[2]),
    ] {
        assert_eq!(engine.get(key(&table, id)).await.unwrap(), expected);
        let reads = take_keys(&engine);
        assert!(reads.contains(&table_head_key(&table)));
        assert_eq!(
            reads
                .iter()
                .filter(|key| key.ends_with(".parquet"))
                .collect::<Vec<_>>(),
            [&format!("read/{}", shard.file.object)]
        );
    }
    // Object storage futures run on the network/coordinator runtime.
    assert!(
        !engine
            .storage()
            .backend()
            .threads
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .2
            .starts_with("nabedra-worker-")
    );
    let mut payload = all(&table);
    payload.query = serde_json::from_value(serde_json::json!({
        "filter": {"op":"and", "args":[{"op":"eq", "column":"flag", "value":true}, {"op":"gt", "column":"number", "value":0.0}]},
        "group_by":null,"aggregates":null,"order_by":{"column":"number", "desc":true}, "select":["text"], "limit":1
    })).unwrap();
    assert_eq!(
        engine.collect(payload.clone()).await.unwrap(),
        vec![[("text".into(), Scalar::Utf8("one".into()))].into()]
    );
    assert_eq!(
        engine.count(payload.clone()).await.unwrap().as_u64(),
        Some(1)
    );
    assert_eq!(engine.count(all(&table)).await.unwrap().as_u64(), Some(3));
    take_keys(&engine);
    assert_eq!(
        engine.explain(payload.clone()).await.unwrap(),
        format!(
            "scan mixed ({})\nfilter {}\nsort number DESC; tie-breaker id ASC\nlimit 1\nprojection text\npartitions 3; worker execution",
            table.id,
            serde_json::to_string(payload.query.filter.as_ref().unwrap()).unwrap()
        )
    );
    assert!(
        take_keys(&engine)
            .iter()
            .all(|key| !key.contains("/tables/"))
    );
    assert_eq!(
        engine.collect(all(&table)).await.unwrap(),
        vec![rows[1].clone(), rows[2].clone(), rows[0].clone()]
    );
    delete_rows(&engine, &table, &[1, 2, 3]).await;
    assert!(sharded::shards(engine.storage(), &table).await.is_empty());
    take_keys(&engine);
    assert_eq!(engine.get(key(&table, 1)).await.unwrap(), None);
    assert!(engine.collect(all(&table)).await.unwrap().is_empty());
    assert_eq!(engine.count(all(&table)).await.unwrap().as_u64(), Some(0));
    assert!(take_parquet_reads(&engine).is_empty());
    workers.shutdown().await.unwrap();
}
#[tokio::test]
async fn fresh_reads_validate_before_data_and_explain_needs_no_snapshot() {
    let (engine, table, original, workers) = fixture().await;
    let store = engine.storage();
    let good_shards = sharded::shards(store, &table).await;
    let good_objects = store.backend().fake.state.lock().unwrap().objects.clone();
    for corruption in 0..6 {
        let mut shards = good_shards.clone();
        let data_key = format!("read/{}", shards[0].file.object);
        store.backend().fake.state.lock().unwrap().objects = good_objects.clone();
        match corruption {
            0 => shards[0].file.byte_size += 1,
            1 => shards[0].file.payload_bytes += 1,
            2 => {
                shards[0].file.range.upper = Some(Key::Int64(1));
                shards[1].file.range.lower = Some(Key::Int64(1));
            }
            3 => shards[0].file.row_count += 1,
            4 => {
                store
                    .backend()
                    .fake
                    .state
                    .lock()
                    .unwrap()
                    .objects
                    .remove(&data_key)
                    .unwrap();
            }
            _ => {
                // The digest and metadata agree with this file. Only the
                // physical key-order validation can reject it.
                let descending = [original[1].clone(), row(0, "zero", 0.0, false)];
                let bytes = snapshot::encode(&table, &descending).unwrap();
                shards[0].file.row_count = 2;
                shards[0].file.byte_size = bytes.len() as u64;
                shards[0].file.payload_bytes =
                    snapshot::validate_rows(&table, &descending).unwrap() as u64;
                shards[0].object_sha256 = ObjectHash::digest(&bytes);
                store
                    .backend()
                    .fake
                    .state
                    .lock()
                    .unwrap()
                    .objects
                    .get_mut(&data_key)
                    .unwrap()
                    .0 = bytes;
            }
        }
        install_index(&engine, &table, &shards).await;
        let mut limited = all(&table);
        limited.query.limit = Some(1_u64.into());
        assert_eq!(
            engine.collect(limited.clone()).await.unwrap_err().code,
            ErrorCode::StorageUnavailable,
            "collect accepted corruption {corruption}"
        );
        let mut filtered = nonempty_text(&table);
        filtered.query.limit = limited.query.limit;
        assert_eq!(
            engine.count(filtered).await.unwrap_err().code,
            ErrorCode::StorageUnavailable,
            "count accepted corruption {corruption}"
        );
        assert_eq!(
            engine
                .get(key(&table, if corruption == 2 { 0 } else { 1 }))
                .await
                .unwrap_err()
                .code,
            ErrorCode::StorageUnavailable,
            "get accepted corruption {corruption}"
        );
    }
    store.backend().fake.state.lock().unwrap().objects = good_objects;
    delete_rows(&engine, &table, &[1, 2, 3]).await;
    insert_many(&engine, &table, vec![row(8, "new", 8.0, false)]).await;
    assert_eq!(engine.count(all(&table)).await.unwrap().as_u64(), Some(1));
    assert_eq!(engine.get(key(&table, 1)).await.unwrap(), None);
    let bad_key = KeyPayload {
        table_id: table.id,
        key: Key::Utf8("8".into()),
    };
    take_keys(&engine);
    assert_eq!(
        engine.get(bad_key).await.unwrap_err().code,
        ErrorCode::ValidationError
    );
    let mut bad = all(&table);
    bad.query.select = Some(vec!["missing".into()]);
    assert_eq!(
        engine.collect(bad.clone()).await.unwrap_err().code,
        ErrorCode::ValidationError
    );
    assert_eq!(
        engine.count(bad.clone()).await.unwrap_err().code,
        ErrorCode::ValidationError
    );
    assert_eq!(
        engine.explain(bad).await.unwrap_err().code,
        ErrorCode::ValidationError
    );
    assert!(
        take_keys(&engine)
            .iter()
            .all(|key| !key.contains("/tables/"))
    );
    let shard = sharded::shards(engine.storage(), &table).await.remove(0);
    let snapshot_key = format!("read/{}", shard.file.object);
    let object = engine
        .storage()
        .backend()
        .fake
        .state
        .lock()
        .unwrap()
        .objects
        .remove(&snapshot_key)
        .unwrap();
    assert!(engine.explain(all(&table)).await.is_ok());
    assert_eq!(
        engine.get(key(&table, 8)).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    assert_eq!(
        engine.collect(all(&table)).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    assert_eq!(
        engine.count(nonempty_text(&table)).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    take_keys(&engine);
    assert_eq!(engine.count(all(&table)).await.unwrap().as_u64(), Some(1));
    assert!(take_parquet_reads(&engine).is_empty());
    engine
        .storage()
        .backend()
        .fake
        .state
        .lock()
        .unwrap()
        .objects
        .insert(snapshot_key, (b"corrupt".to_vec(), object.1));
    let error = engine.collect(all(&table)).await.unwrap_err();
    assert_eq!(
        (error.code, error.outcome),
        (ErrorCode::StorageUnavailable, Outcome::NotApplied)
    );
    assert!(!error.message.contains("read/"));
    engine
        .storage()
        .backend()
        .fake
        .state
        .lock()
        .unwrap()
        .read_failure = true;
    assert_eq!(
        engine.explain(all(&table)).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    workers.shutdown().await.unwrap();
}
#[tokio::test]
async fn captured_snapshot_completes_across_update_drop_and_name_reuse() {
    let (engine, table, rows, workers) = fixture().await;
    let captured = sharded::shards(engine.storage(), &table).await;
    let gate = Arc::new(ReadGate::default());
    let captured_key = format!("read/{}", captured[0].file.object);
    engine
        .storage()
        .backend()
        .partition_gates
        .lock()
        .unwrap()
        .insert(captured_key.clone(), gate.clone());
    take_keys(&engine);
    let reader = engine.clone();
    let payload = all(&table);
    let task = tokio::spawn(async move { reader.collect(payload).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let head = engine.storage().load_table_head(table.id).await.unwrap();
    assert_eq!(head.reader_pins().count(), 1);
    assert!(take_parquet_reads(&engine).contains(&captured_key));
    let mut changed = row(1, "replacement", 9.0, true);
    changed.remove("id");
    engine
        .mutate(Operation::Update(UpdatePayload {
            table_id: table.id,
            key: Key::Int64(1),
            values: changed,
        }))
        .await
        .unwrap();
    assert_ne!(
        engine
            .storage()
            .load_table_head(table.id)
            .await
            .unwrap()
            .snapshot()
            .index,
        head.snapshot().index
    );
    engine.drop(table.id).await.unwrap();
    // A captured download does not prevent unrelated schema computation.
    let replacement = engine
        .create(CreatePayload {
            name: table.name.clone(),
            schema: table.schema.clone(),
            key: table.key.clone(),
            format: table.format,
            nullable_columns: table.nullable_columns.clone(),
        })
        .await
        .unwrap();
    assert!(
        !task.is_finished(),
        "captured storage request remains gated"
    );
    take_keys(&engine);
    gate.release.add_permits(1);
    assert_eq!(
        task.await.unwrap().unwrap(),
        vec![rows[1].clone(), rows[2].clone(), rows[0].clone()]
    );
    let old_prefix = format!("read/tables/{}/", table.id);
    assert!(
        take_parquet_reads(&engine)
            .iter()
            .all(|key| key.starts_with(&old_prefix))
    );
    assert_eq!(
        engine
            .storage()
            .load_table_head(table.id)
            .await
            .unwrap()
            .reader_pins()
            .count(),
        0
    );
    assert_ne!(replacement.id, table.id);
    assert!(engine.collect(all(&replacement)).await.unwrap().is_empty());
    assert_eq!(
        engine.get(key(&table, 1)).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert_eq!(
        engine.collect(all(&table)).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert_eq!(
        engine.count(all(&table)).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert_eq!(
        engine.explain(all(&table)).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    assert!(take_parquet_reads(&engine).is_empty());
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn partition_workers_capture_across_drop_and_drain_after_error() {
    for missing in [false, true] {
        let (engine, table, rows, workers) = fixture().await;
        let shards = sharded::shards(engine.storage(), &table).await;
        let files = [&shards[0].file, &shards[1].file];
        let gates: Vec<_> = files
            .iter()
            .map(|file| {
                let gate = Arc::new(ReadGate::default());
                engine
                    .storage()
                    .backend()
                    .partition_gates
                    .lock()
                    .unwrap()
                    .insert(format!("read/{}", file.object), gate.clone());
                gate
            })
            .collect();
        if missing {
            engine
                .storage()
                .backend()
                .fake
                .state
                .lock()
                .unwrap()
                .objects
                .remove(&format!("read/{}", files[0].object));
        }
        take_keys(&engine);
        engine.storage().backend().threads.lock().unwrap().clear();
        let reader = engine.clone();
        let payload = all(&table);
        let task = tokio::spawn(async move { reader.collect(payload).await });
        for gate in &gates {
            tokio::time::timeout(std::time::Duration::from_secs(5), gate.entered.acquire())
                .await
                .unwrap()
                .unwrap()
                .forget();
        }
        let threads = engine.storage().backend().threads.lock().unwrap().clone();
        assert_eq!(threads.len(), 2);
        assert!(
            threads
                .iter()
                .all(|(_, _, name)| !name.starts_with("nabedra-worker-"))
        );
        let usage = engine.worker_pool().scheduler().usage();
        assert_eq!(usage[0].1, 0, "downloads must not consume CPU slots");
        assert!(usage[0].2 > 0, "download buffers remain charged");
        // Both storage barriers entered before either opens. Independent CPU
        // work must also complete while both downloads remain gated.
        engine
            .worker_pool()
            .submit(99, |_, _| Ok(()))
            .await
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert_eq!(take_parquet_reads(&engine).len(), 2);
        engine.drop(table.id).await.unwrap();
        take_keys(&engine);
        gates[0].release.add_permits(1);
        engine
            .worker_pool()
            .submit(0, |_, _| Ok(()))
            .await
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert!(
            !task.is_finished(),
            "operation returned before all admitted jobs finished"
        );
        gates[1].release.add_permits(1);
        let result = task.await.unwrap();
        if missing {
            assert_eq!(result.unwrap_err().code, ErrorCode::StorageUnavailable);
        } else {
            assert_eq!(
                result.unwrap(),
                vec![rows[1].clone(), rows[2].clone(), rows[0].clone()]
            );
        }
        assert_eq!(
            take_parquet_reads(&engine),
            if missing {
                vec![]
            } else {
                vec![format!("read/{}", shards[2].file.object)]
            }
        );
        assert_eq!(
            engine
                .storage()
                .load_table_head(table.id)
                .await
                .unwrap()
                .reader_pins()
                .count(),
            0
        );
        workers.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn grouped_aggregates_match_a_reference_across_partitions() {
    use serde_json::{Value, json};
    use std::collections::BTreeMap;
    let (engine, table, _, workers) = fixture().await;
    let rows: Vec<_> = (0..16)
        .map(|id| {
            let text = ["ES", "FR", "JP"][id as usize % 3];
            row(id, text, (id * id % 7) as f64 - 2.0, id % 2 == 0)
        })
        .collect();
    delete_rows(&engine, &table, &[1, 2, 3]).await;
    insert_many(&engine, &table, rows.clone()).await;
    assert_eq!(sharded::shards(engine.storage(), &table).await.len(), 16);
    let mut payload = QueryPayload {
        table_id: table.id,
        query: serde_json::from_value(json!({
            "select": null,
            "filter": {"op":"gt", "column":"number", "value":-2.0},
            "group_by": ["text", "flag"],
            "aggregates": [
                {"name":"matched", "fn":"count", "column":null},
                {"name":"net", "fn":"sum", "column":"number"},
                {"name":"id_sum", "fn":"sum", "column":"id"},
                {"name":"average", "fn":"avg", "column":"number"},
                {"name":"first", "fn":"min", "column":"id"},
                {"name":"last", "fn":"max", "column":"id"}
            ],
            "order_by": {"column":"matched", "desc":true},
            "limit": null
        }))
        .unwrap(),
    };
    let mut groups = BTreeMap::<_, Vec<(i64, f64)>>::new();
    for row in &rows {
        let (Scalar::Int64(id), Scalar::Utf8(text), Scalar::Float64(number), Scalar::Bool(flag)) =
            (&row["id"], &row["text"], &row["number"], &row["flag"])
        else {
            unreachable!()
        };
        if *number > -2.0 {
            groups
                .entry((text, *flag))
                .or_default()
                .push((*id, *number));
        }
    }
    let mut groups: Vec<_> = groups.into_iter().collect();
    groups.sort_by_key(|(_, values)| std::cmp::Reverse(values.len()));
    let expected: Vec<Value> = groups
        .into_iter()
        .map(|((text, flag), values)| {
            let net = values.iter().map(|(_, number)| number).sum::<f64>();
            json!({
                "text": text, "flag": flag, "matched": values.len().to_string(), "net": net,
                "id_sum": values.iter().map(|(id, _)| id).sum::<i64>(),
                "average": net / values.len() as f64,
                "first": values.iter().map(|(id, _)| id).min().unwrap(),
                "last": values.iter().map(|(id, _)| id).max().unwrap(),
            })
        })
        .collect();
    assert!(expected.len() > 3);
    let result = engine
        .execute(Operation::Collect(payload.clone()))
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(result).unwrap(), json!(expected));
    assert_eq!(
        engine.count(payload.clone()).await.unwrap().as_u64(),
        Some(expected.len() as u64)
    );
    payload.query.limit = Some(3_u64.into());
    let result = engine
        .execute(Operation::Collect(payload.clone()))
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(result).unwrap(), json!(expected[..3]));
    assert_eq!(
        engine.count(payload.clone()).await.unwrap().as_u64(),
        Some(3)
    );
    take_keys(&engine);
    let explain = engine.explain(payload).await.unwrap();
    assert!(explain.contains("aggregate group by text, flag: matched=count(), net=sum(number)"));
    assert!(explain.contains("partitions 16; worker execution"));
    assert!(
        take_keys(&engine)
            .iter()
            .all(|key| !key.ends_with(".parquet"))
    );
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn dr10_top_n_across_shards_above_the_old_table_row_limit() {
    let (engine, _, _, workers) = fixture().await;
    let columns = ["id", "c0", "c1", "c2", "c3", "c4", "c5"];
    let table = engine
        .create(CreatePayload {
            name: "wide".into(),
            schema: columns
                .into_iter()
                .map(|name| (name.into(), ColumnType::Int64))
                .collect(),
            key: "id".into(),
            format: TableFormat::Parquet,
            nullable_columns: Default::default(),
        })
        .await
        .unwrap();
    let row_count = MAX_TABLE_ROWS as i64 + 1;
    let rows: Vec<Row> = (0..row_count)
        .map(|id| {
            columns
                .into_iter()
                .zip([id, id % 17, id * 2, id, id, id, id % 2])
                .map(|(name, value)| (name.into(), Scalar::Int64(value)))
                .collect()
        })
        .collect();
    // Build the deterministic large read fixture through the real shard and
    // index encoders, without replaying 100,001 rows through the mutation suite.
    let store = engine.storage();
    let generation = uuid::Uuid::new_v4();
    let chunks = rows.chunks(5_000);
    let chunk_count = chunks.len();
    let mut shards = Vec::new();
    for (ordinal, chunk) in chunks.enumerate() {
        let range = storage::KeyRange {
            lower: (ordinal > 0).then_some(Key::Int64((ordinal * 5_000) as i64)),
            upper: (ordinal + 1 < chunk_count)
                .then_some(Key::Int64(((ordinal + 1) * 5_000) as i64)),
        };
        let [part] = snapshot::encode_partition_range(
            &table,
            chunk.to_vec(),
            range,
            PartitionSize::default(),
        )
        .unwrap()
        .try_into()
        .unwrap();
        let key = ObjectKey::partition(table.id, generation, ordinal as u32);
        let shard = IndexedShard {
            object_sha256: ObjectHash::digest(&part.bytes),
            file: PartitionFile {
                object: key.as_str().into(),
                range: part.range,
                row_count: part.row_count,
                byte_size: part.bytes.len() as u64,
                payload_bytes: part.payload_bytes,
            },
        };
        store
            .put(&key, part.bytes, WriteCondition::Create)
            .await
            .unwrap();
        shards.push(shard);
    }
    install_index(&engine, &table, &shards).await;
    drop(rows);
    assert_eq!(
        engine.count(all(&table)).await.unwrap().as_u64(),
        Some(row_count as u64)
    );
    assert_eq!(
        engine.collect(all(&table)).await.unwrap_err().code,
        ErrorCode::LimitExceeded
    );

    let mut payload = all(&table);
    payload.query.select = Some(vec!["id".into()]);
    payload.query.limit = Some(100_u64.into());
    assert_eq!(
        engine.count(payload.clone()).await.unwrap().as_u64(),
        Some(100)
    );
    let result = engine
        .collect(payload.clone())
        .await
        .expect("the limited projection fits above the old table row limit");
    assert_eq!(
        result,
        (0..100)
            .map(|id| [("id".into(), Scalar::Int64(id))].into())
            .collect::<Vec<Row>>()
    );

    payload.query.select = Some(vec!["c1".into()]);
    payload.query.filter = Some(Predicate::Comparison(Comparison {
        op: ComparisonOp::Eq,
        column: "c5".into(),
        value: Scalar::Int64(0),
    }));
    payload.query.order_by = Some(OrderBy {
        column: "c0".into(),
        desc: true,
    });
    payload.query.limit = Some(10_u64.into());
    let expected: Vec<Row> = (0..row_count)
        .filter(|id| id % 17 == 16 && id % 2 == 0)
        .take(10)
        .map(|id| [("c1".into(), Scalar::Int64(id * 2))].into())
        .collect();
    assert_eq!(engine.collect(payload.clone()).await.unwrap(), expected);
    payload.query.limit = Some(0_u64.into());
    assert!(engine.collect(payload).await.unwrap().is_empty());
    workers.shutdown().await.unwrap();
}
