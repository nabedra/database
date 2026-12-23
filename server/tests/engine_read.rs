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
        .build_range_index(table.id, table.key_type(), shards)
        .await
        .unwrap();
    let mut state = store.backend().fake.state.lock().unwrap();
    let (bytes, _) = state.objects.get_mut(&table_head_key(table)).unwrap();
    let mut head: serde_json::Value = serde_json::from_slice(bytes).unwrap();
    head["snapshot"]["index"] = serde_json::to_value(index).unwrap();
    *bytes = serde_json::to_vec(&head).unwrap();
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
async fn a_row_by_its_key_reads_one_file() {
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
    delete_rows(&engine, &table, &[1, 2, 3]).await;
    assert!(sharded::shards(engine.storage(), &table).await.is_empty());
    take_keys(&engine);
    assert_eq!(engine.get(key(&table, 1)).await.unwrap(), None);
    assert!(take_parquet_reads(&engine).is_empty());
    workers.shutdown().await.unwrap();
}
#[tokio::test]
async fn a_damaged_file_is_an_error() {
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
    assert_eq!(
        engine.get(key(&table, 8)).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    engine
        .storage()
        .backend()
        .fake
        .state
        .lock()
        .unwrap()
        .objects
        .insert(snapshot_key, (b"corrupt".to_vec(), object.1));
    let error = engine.get(key(&table, 8)).await.unwrap_err();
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
        engine.get(key(&table, 8)).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    workers.shutdown().await.unwrap();
}
