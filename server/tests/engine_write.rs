#![allow(clippy::disallowed_methods)] // integration tests drive real processes and real time; the phase 7 seam covers server/src
use nabedra_database_server::worker_pool::{WorkerPool, WorkerThreads};
use nabedra_database_server::{engine::Engine, protocol, storage};
use std::num::NonZeroUsize;
#[path = "support/sharded.rs"]
mod sharded;
#[path = "support/storage.rs"]
mod support;

use nabedra_database_server::engine::MutationResult::{Count, Found, Null};
use protocol::*;
use std::sync::{Arc, Mutex};
use storage::{Download, Namespace, ObjectKey, ObjectStore, Storage, StorageError, WriteCondition};
use support::{Fake, ReadGate};

fn row(id: i64, text: &str, number: f64) -> Row {
    [
        ("id".into(), Scalar::Int64(id)),
        ("text".into(), Scalar::Utf8(text.into())),
        ("number".into(), Scalar::Float64(number)),
    ]
    .into()
}
async fn fixture() -> (Engine<Fake>, TableDescriptor, WorkerThreads) {
    let storage = Storage::new(Fake::default(), Namespace::new("write/").unwrap());
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, "1 B".parse().unwrap());
    sharded::initialize(&engine).await;
    let payload = CreatePayload {
        name: "items".into(),
        schema: [
            ("id".into(), ColumnType::Int64),
            ("text".into(), ColumnType::Utf8),
            ("number".into(), ColumnType::Float64),
        ]
        .into(),
        key: "id".into(),
        format: TableFormat::Parquet,
        nullable_columns: Default::default(),
    };
    let table = engine.create(payload).await.unwrap();
    (engine, table, workers)
}
async fn utf8_fence_fixture(
    fence_bytes: usize,
) -> (
    Engine<Fake>,
    TableDescriptor,
    storage::CatalogFence,
    WorkerThreads,
) {
    let resources = nabedra_database_server::config::WorkerResources {
        max_threads: 1,
        memory_limit_bytes: 32 << 20,
        task_memory_limit_bytes: 31 << 20,
        control_memory_reserve_bytes: 1 << 20,
    };
    let (pool, workers) =
        WorkerPool::start_with_resources(resources, tokio::runtime::Handle::current()).unwrap();
    let storage = Storage::new(Fake::default(), Namespace::new("write/").unwrap());
    let engine = Engine::new(storage, pool, "1 B".parse().unwrap());
    let fence = sharded::initialize(&engine).await;
    let table = seed_utf8_table(&engine, "items", fence_bytes).await;
    (engine, table, fence, workers)
}

async fn seed_utf8_table(engine: &Engine<Fake>, name: &str, fence_bytes: usize) -> TableDescriptor {
    let table = engine
        .create(CreatePayload {
            name: name.into(),
            schema: [("id".into(), ColumnType::Utf8)].into(),
            key: "id".into(),
            format: TableFormat::Parquet,
            nullable_columns: Default::default(),
        })
        .await
        .unwrap();
    let seeds = ["b", "d", "f"].map(|prefix| utf8_row(prefix.repeat(fence_bytes)));
    assert_eq!(
        engine.mutate(batch(&table, seeds.into())).await.unwrap(),
        Count(3)
    );
    let totals = engine
        .storage()
        .range_index_totals(
            table.id,
            &engine
                .storage()
                .load_table_head(table.id)
                .await
                .unwrap()
                .snapshot()
                .index,
        )
        .await
        .unwrap();
    assert_eq!(totals.shard_count.as_u64(), Some(3));
    table
}

fn utf8_row(key: impl Into<String>) -> Row {
    [("id".into(), Scalar::Utf8(key.into()))].into()
}

#[tokio::test]
async fn one_worker_rewrites_multiple_shards_without_holding_pending_fences() {
    let (engine, table, _, workers) = utf8_fence_fixture(256 << 10).await;
    let rows = ["c", "e", "g"].map(utf8_row);
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(4),
        engine.mutate(batch(&table, rows.clone().into())),
    )
    .await
    .expect("pending range fences must not block the first worker admission")
    .unwrap();
    assert_eq!(response, Count(3));
    for (key, row) in ["c", "e", "g"].into_iter().zip(rows) {
        assert_eq!(
            engine
                .get(KeyPayload {
                    table_id: table.id,
                    key: Key::Utf8(key.into())
                })
                .await
                .unwrap(),
            Some(row),
        );
    }
    assert_eq!(engine.worker_pool().scheduler().usage(), vec![(0, 0, 0)]);
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn endpoint_contention_leaves_identity_available_for_the_same_mutation() {
    let (engine, table, fence, workers) = utf8_fence_fixture(512 << 10).await;
    let pool = engine.worker_pool();
    let scheduler = pool.scheduler();
    // Metadata pages fit while the decoded pair of fences temporarily does not.
    let blocker = scheduler
        .charge_memory(0, pool.resources().working_bytes() - (768 << 10))
        .unwrap();
    let request = Request {
        request_id: uuid::Uuid::new_v4(),
        operation: batch(&table, vec![utf8_row("e")]),
    };
    let wire = serde_json::to_vec(&request).unwrap();
    let error = engine
        .execute_table_request(&wire, fence, None)
        .await
        .err()
        .expect("endpoint memory should be temporarily unavailable");
    assert_eq!(error.status_code(), 503);
    assert!(
        engine
            .table_decision(request.request_id, Some(&wire))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(scheduler.usage(), vec![(0, 0, blocker.bytes())]);
    drop(blocker);
    let reply = engine
        .execute_table_request(&wire, fence, None)
        .await
        .unwrap();
    assert_eq!(reply.status, 200);
    assert_eq!(
        engine
            .execute_table_request(&wire, fence, None)
            .await
            .unwrap()
            .body,
        reply.body
    );
    assert_eq!(scheduler.usage(), vec![(0, 0, 0)]);
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_writes_release_endpoint_dependencies_before_retrying() {
    use std::time::Duration;

    let (engine, left, fence, workers) = utf8_fence_fixture(256 << 10).await;
    let right = seed_utf8_table(&engine, "other", 256 << 10).await;
    let gate_endpoint = |table: &TableDescriptor| {
        let prefix = format!("write/tables/{}/index-keys/", table.id);
        let mut state = engine.storage().backend().state.lock().unwrap();
        // Routing compares the first chunk. Only materialization, after charging
        // the endpoint bytes, reads the short terminal chunk of this boundary.
        let key = state
            .objects
            .iter()
            .filter(|(key, (bytes, _))| key.starts_with(&prefix) && bytes.ends_with(b"d"))
            .min_by_key(|(_, (bytes, _))| bytes.len())
            .map(|(key, _)| key.clone())
            .expect("external right fence");
        let gate = Arc::new(ReadGate::default());
        state.read_gates.insert(key, gate.clone());
        gate
    };
    let left_gate = gate_endpoint(&left);
    let right_gate = gate_endpoint(&right);
    let wire = |table| {
        serde_json::to_vec(&Request {
            request_id: uuid::Uuid::new_v4(),
            operation: insert(table, utf8_row("a")),
        })
        .unwrap()
    };
    let left_body = wire(&left);
    let right_body = wire(&right);
    let left_request = parse_request(&left_body).unwrap().request_id;
    let submit = |body: Vec<u8>| {
        let engine = engine.clone();
        tokio::spawn(async move { engine.execute_table_request(&body, fence, None).await })
    };
    let left_task = submit(left_body.clone());
    let right_task = submit(right_body);
    let watchdog = Duration::from_secs(4);
    tokio::time::timeout(watchdog, async {
        left_gate.entered.acquire().await.unwrap().forget();
        right_gate.entered.acquire().await.unwrap().forget();
    })
    .await
    .expect("both endpoint charges reached their I/O barrier");

    left_gate.release.add_permits(1);
    let refused = tokio::time::timeout(watchdog, left_task)
        .await
        .expect("dependent work must release its endpoints without waiting for another operation")
        .unwrap()
        .err()
        .expect("right table still owns endpoint memory");
    assert_eq!(refused.status_code(), 503);
    assert!(
        engine
            .table_decision(left_request, Some(&left_body))
            .await
            .unwrap()
            .is_none()
    );

    right_gate.release.add_permits(1);
    assert_eq!(
        tokio::time::timeout(watchdog, right_task)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .status,
        200,
    );
    assert_eq!(
        engine
            .execute_table_request(&left_body, fence, None)
            .await
            .unwrap()
            .status,
        200,
    );
    assert_eq!(engine.worker_pool().scheduler().usage(), vec![(0, 0, 0)]);
    workers.shutdown().await.unwrap();
}

fn insert(table: &TableDescriptor, row: Row) -> Operation {
    Operation::Insert(RowPayload {
        table_id: table.id,
        row,
    })
}
fn batch(table: &TableDescriptor, rows: Vec<Row>) -> Operation {
    Operation::InsertMany(BatchPayload {
        table_id: table.id,
        rows,
    })
}
fn upsert(table: &TableDescriptor, row: Row) -> Operation {
    Operation::Upsert(RowPayload {
        table_id: table.id,
        row,
    })
}
fn update(table: &TableDescriptor, id: i64, values: Row) -> Operation {
    Operation::Update(UpdatePayload {
        table_id: table.id,
        key: Key::Int64(id),
        values,
    })
}
fn key(table: &TableDescriptor, id: i64) -> KeyPayload {
    KeyPayload {
        table_id: table.id,
        key: Key::Int64(id),
    }
}
fn data_objects(engine: &Engine<Fake>) -> std::collections::BTreeMap<String, (Vec<u8>, String)> {
    let store = engine.storage();
    store
        .backend()
        .state
        .lock()
        .unwrap()
        .objects
        .iter()
        .filter(|(key, _)| key.starts_with("write/tables/"))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

fn take_parquet_reads(engine: &Engine<Fake>) -> Vec<String> {
    let mut state = engine.storage().backend().state.lock().unwrap();
    std::mem::take(&mut state.get_keys)
        .into_iter()
        .filter(|key| key.ends_with(".parquet"))
        .collect()
}

fn head_key(table: &TableDescriptor) -> String {
    format!("write/{}", ObjectKey::table_head(table.id).as_str())
}

async fn table_head<B: ObjectStore>(
    engine: &Engine<B>,
    table: &TableDescriptor,
) -> storage::LoadedTableHead {
    engine.storage().load_table_head(table.id).await.unwrap()
}

async fn persisted(engine: &Engine<Fake>, table: &TableDescriptor) -> Vec<Row> {
    // The real reader reloads and decodes the published snapshot.
    engine
        .collect(QueryPayload {
            table_id: table.id,
            query: Query {
                select: None,
                filter: None,
                group_by: None,
                aggregates: None,
                order_by: None,
                limit: None,
            },
        })
        .await
        .unwrap()
}
async fn manifest(engine: &Engine<Fake>, table: &TableDescriptor) -> Vec<storage::PartitionFile> {
    sharded::shards(engine.storage(), table)
        .await
        .into_iter()
        .map(|shard| shard.file)
        .collect()
}
fn error(error: ProtocolError, code: ErrorCode, outcome: Outcome) {
    assert_eq!((error.code, error.outcome), (code, outcome));
}

#[tokio::test]
async fn sharded_capacity_exceeds_the_old_table_limits() {
    use nabedra_database_server::config::{Config, ServeOptions};

    let config = Config::from_lookup(ServeOptions::default(), |name| match name {
        "NABEDRA_S3_BUCKET" | "NABEDRA_TOKEN" => Ok("fixture".into()),
        _ => Err(std::env::VarError::NotPresent),
    })
    .unwrap();
    let storage = Storage::new(Fake::default(), Namespace::new("capacity/").unwrap());
    let (pool, workers) =
        WorkerPool::start_with_resources(config.resources(), tokio::runtime::Handle::current())
            .unwrap();
    let engine = Engine::new(storage, pool, config.options().partition_size);
    sharded::initialize(&engine).await;
    let flags: Vec<_> = (0..9).map(|i| format!("c{i}")).collect();
    let table = engine
        .create(CreatePayload {
            name: "items".into(),
            schema: [
                ("id".into(), ColumnType::Int64),
                ("note".into(), ColumnType::Utf8),
            ]
            .into_iter()
            .chain(flags.iter().map(|name| (name.clone(), ColumnType::Bool)))
            .collect(),
            key: "id".into(),
            format: TableFormat::Parquet,
            nullable_columns: Default::default(),
        })
        .await
        .unwrap();

    // Keep requests small enough for normal worker admission while crossing
    // both former table-wide limits with readable shards.
    let note = "x".repeat(534);
    let row_count = MAX_TABLE_ROWS + 1_000;
    let batch_size = 1_000;
    for start in (0..row_count).step_by(batch_size) {
        let rows = (start..start + batch_size)
            .map(|id| {
                let mut row = Row::from([
                    ("id".into(), Scalar::Int64(id as i64)),
                    ("note".into(), Scalar::Utf8(note.clone())),
                ]);
                row.extend(flags.iter().map(|name| (name.clone(), Scalar::Bool(true))));
                row
            })
            .collect();
        assert_eq!(
            engine.mutate(batch(&table, rows)).await.unwrap(),
            Count(batch_size)
        );
    }
    let files = manifest(&engine, &table).await;
    assert!(files.len() > 1);
    let payload_bytes: u64 = files.iter().map(|file| file.payload_bytes).sum();
    assert!(payload_bytes > MAX_DECODED_PAYLOAD_BYTES as u64);
    assert_eq!(
        files.iter().map(|file| file.row_count).sum::<u64>(),
        row_count as u64
    );
    let head = table_head(&engine, &table).await;
    let totals = engine
        .storage()
        .range_index_totals(table.id, &head.snapshot().index)
        .await
        .unwrap();
    assert_eq!(totals.row_count.as_u64(), Some(row_count as u64));
    assert_eq!(totals.payload_bytes.as_u64(), Some(payload_bytes));
    let mut query = QueryPayload {
        table_id: table.id,
        query: Query {
            select: None,
            filter: None,
            group_by: None,
            aggregates: None,
            order_by: None,
            limit: None,
        },
    };
    assert_eq!(
        engine.count(query.clone()).await.unwrap().as_u64(),
        Some(row_count as u64)
    );

    let last = row_count as i64 - 1;
    query.query.limit = Some(2_u64.into());
    query.query.order_by = Some(OrderBy {
        column: "id".into(),
        desc: true,
    });
    query.query.select = Some(vec!["id".into()]);
    assert_eq!(
        engine.collect(query).await.unwrap(),
        [last, last - 1].map(|id| Row::from([("id".into(), Scalar::Int64(id))]))
    );
    let note = Scalar::Utf8("y".repeat(note.len()));
    assert_eq!(
        engine
            .mutate(update(
                &table,
                last,
                Row::from([("note".into(), note.clone())])
            ))
            .await
            .unwrap(),
        Found(true)
    );
    assert_eq!(
        engine.get(key(&table, last)).await.unwrap().unwrap()["note"],
        note
    );
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn workflow_persists_rows_and_exact_results() {
    let (engine, table, workers) = fixture().await;
    assert_eq!(
        engine
            .mutate(insert(&table, row(1, "one", 0.0)))
            .await
            .unwrap(),
        Null
    );
    assert_eq!(
        engine
            .mutate(batch(
                &table,
                vec![row(2, "two", 2.0), row(3, "three", 3.0)]
            ))
            .await
            .unwrap(),
        Count(2)
    );
    let old_files = manifest(&engine, &table).await;
    assert_eq!(old_files.len(), 3);
    assert_eq!(
        engine
            .mutate(upsert(&table, row(2, "replacement", 2.0)))
            .await
            .unwrap(),
        Null
    );
    let changed_files = manifest(&engine, &table).await;
    assert_eq!(changed_files[0], old_files[0]);
    assert_eq!(changed_files[2], old_files[2]);
    assert_ne!(changed_files[1].object, old_files[1].object);
    assert_eq!(
        engine
            .mutate(upsert(&table, row(4, "four", 4.0)))
            .await
            .unwrap(),
        Null
    );
    assert_eq!(
        engine
            .mutate(update(
                &table,
                1,
                [("number".into(), Scalar::Float64(-0.0))].into()
            ))
            .await
            .unwrap(),
        Found(true)
    );
    let stored = engine.get(key(&table, 1)).await.unwrap().unwrap();
    let Scalar::Float64(number) = stored["number"] else {
        panic!("float expected")
    };
    assert_eq!(number.to_bits(), (-0.0_f64).to_bits());
    let before_delete = manifest(&engine, &table).await;
    assert_eq!(
        engine
            .mutate(Operation::Delete(key(&table, 3)))
            .await
            .unwrap(),
        Found(true)
    );
    assert_eq!(
        persisted(&engine, &table).await,
        vec![
            row(1, "one", -0.0),
            row(2, "replacement", 2.0),
            row(4, "four", 4.0)
        ]
    );
    let after_delete = manifest(&engine, &table).await;
    assert_eq!(after_delete[2].object, before_delete[3].object);
    assert_eq!(after_delete[2].byte_size, before_delete[3].byte_size);
    assert_eq!(
        after_delete[2].payload_bytes,
        before_delete[3].payload_bytes
    );
    assert_eq!(after_delete[2].range.lower, before_delete[2].range.lower);
    let head = table_head(&engine, &table).await;
    let totals = engine
        .storage()
        .range_index_totals(table.id, &head.snapshot().index)
        .await
        .unwrap();
    assert_eq!(totals.row_count.as_u64(), Some(3));
    assert_eq!(totals.shard_count.as_u64(), Some(3));
    for id in [1, 2, 4] {
        assert_eq!(
            engine
                .mutate(Operation::Delete(key(&table, id)))
                .await
                .unwrap(),
            Found(true)
        );
    }
    assert!(manifest(&engine, &table).await.is_empty());
    assert!(persisted(&engine, &table).await.is_empty());
    let before = table_head(&engine, &table).await;
    assert_eq!(
        engine
            .mutate(Operation::Delete(key(&table, -9)))
            .await
            .unwrap(),
        Found(false)
    );
    assert_eq!(
        engine.mutate(update(&table, -9, Row::new())).await.unwrap(),
        Found(false)
    );
    let after = table_head(&engine, &table).await;
    assert_eq!(after.snapshot(), before.snapshot());
    assert_eq!(after.revision(), before.revision() + 2);
    assert_eq!(
        engine
            .mutate(insert(&table, row(-9, "negative", 0.0)))
            .await
            .unwrap(),
        Null
    );
    assert_eq!(
        persisted(&engine, &table).await,
        vec![row(-9, "negative", 0.0)]
    );
    engine.drop(table.id).await.unwrap();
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
    assert_ne!(replacement.id, table.id);
    let before = table_head(&engine, &replacement).await;
    error(
        engine
            .mutate(insert(&table, row(8, "stale", 8.0)))
            .await
            .unwrap_err(),
        ErrorCode::NotFound,
        Outcome::NotApplied,
    );
    assert_eq!(table_head(&engine, &replacement).await, before);
    assert!(persisted(&engine, &replacement).await.is_empty());
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn rejected_batches_and_no_ops_keep_the_snapshot_while_recording_receipts() {
    let (engine, table, workers) = fixture().await;
    engine
        .mutate(insert(&table, row(1, "one", 1.0)))
        .await
        .unwrap();
    engine
        .mutate(insert(&table, row(10, "ten", 10.0)))
        .await
        .unwrap();
    let before = table_head(&engine, &table).await;
    take_parquet_reads(&engine);
    error(
        engine
            .mutate(batch(
                &table,
                vec![
                    row(-2, "new left", 2.0),
                    row(10, "late duplicate right", 9.0),
                ],
            ))
            .await
            .unwrap_err(),
        ErrorCode::Conflict,
        Outcome::NotApplied,
    );
    take_parquet_reads(&engine);
    error(
        engine
            .mutate(batch(&table, vec![row(-3, "a", 0.0), row(-3, "b", 0.0)]))
            .await
            .unwrap_err(),
        ErrorCode::Conflict,
        Outcome::NotApplied,
    );
    assert!(take_parquet_reads(&engine).is_empty());
    let mut invalid = row(3, "bad", 3.0);
    invalid.insert("text".into(), Scalar::Bool(false));
    take_parquet_reads(&engine);
    error(
        engine
            .mutate(batch(&table, vec![row(2, "two", 2.0), invalid]))
            .await
            .unwrap_err(),
        ErrorCode::ValidationError,
        Outcome::NotApplied,
    );
    assert!(
        take_parquet_reads(&engine).is_empty(),
        "invalid input must fail before shard GET"
    );
    assert_eq!(
        engine.mutate(batch(&table, vec![])).await.unwrap(),
        Count(0)
    );
    assert_eq!(
        engine.mutate(update(&table, 99, Row::new())).await.unwrap(),
        Found(false)
    );
    assert_eq!(
        engine
            .mutate(Operation::Delete(key(&table, 99)))
            .await
            .unwrap(),
        Found(false)
    );
    assert_eq!(
        engine.mutate(update(&table, 1, Row::new())).await.unwrap(),
        Found(true)
    );
    assert_eq!(
        engine
            .mutate(update(
                &table,
                1,
                [("text".into(), Scalar::Utf8("one".into()))].into()
            ))
            .await
            .unwrap(),
        Found(true)
    );
    assert_eq!(
        engine
            .mutate(upsert(&table, row(1, "one", 1.0)))
            .await
            .unwrap(),
        Null
    );
    error(
        engine
            .mutate(Operation::Drop(TablePayload { table_id: table.id }))
            .await
            .unwrap_err(),
        ErrorCode::UnsupportedOperation,
        Outcome::NotApplied,
    );
    let after = table_head(&engine, &table).await;
    assert_eq!(after.snapshot(), before.snapshot());
    assert_ne!(after.decision_head(), before.decision_head());
    assert_eq!(
        persisted(&engine, &table).await,
        vec![row(1, "one", 1.0), row(10, "ten", 10.0)]
    );
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_clones_rebase_on_the_winning_head_without_a_namespace_cas() {
    let (engine, table, workers) = fixture().await;
    engine
        .mutate(insert(&table, row(0, "base", 0.0)))
        .await
        .unwrap();
    let file = manifest(&engine, &table).await.remove(0);
    let other = engine
        .create(CreatePayload {
            name: "other".into(),
            schema: table.schema.clone(),
            key: table.key.clone(),
            format: table.format,
            nullable_columns: table.nullable_columns.clone(),
        })
        .await
        .unwrap();
    let store = engine.storage();
    let namespace = store.load_table_namespace().await.unwrap();
    let gate = Arc::new(ReadGate::default());
    store
        .backend()
        .state
        .lock()
        .unwrap()
        .read_gates
        .insert(format!("write/{}", file.object), gate.clone());
    let first = engine.clone();
    let op = insert(&table, row(1, "first", 1.0));
    let task = tokio::spawn(async move { first.mutate(op).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        assert_eq!(
            engine
                .mutate(insert(&other, row(1, "other", 1.0)))
                .await
                .unwrap(),
            Null
        );
        assert_eq!(
            engine
                .mutate(insert(&table, row(2, "second", 2.0)))
                .await
                .unwrap(),
            Null
        );
    })
    .await
    .unwrap();
    let winning_head = table_head(&engine, &table).await;
    let other_head = table_head(&engine, &other).await;
    gate.release.add_permits(1);
    assert_eq!(task.await.unwrap().unwrap(), Null);
    let rebased = table_head(&engine, &table).await;
    assert_eq!(rebased.revision(), winning_head.revision() + 1);
    assert_eq!(table_head(&engine, &other).await, other_head);
    assert_eq!(store.load_table_namespace().await.unwrap(), namespace);
    assert_eq!(
        persisted(&engine, &table).await,
        vec![
            row(0, "base", 0.0),
            row(1, "first", 1.0),
            row(2, "second", 2.0)
        ]
    );
    assert_eq!(persisted(&engine, &other).await, vec![row(1, "other", 1.0)]);
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn oversized_row_keeps_the_snapshot_and_uncertain_head_publication_propagates() {
    let (engine, table, workers) = fixture().await;
    let before = table_head(&engine, &table).await;
    let data = data_objects(&engine);
    // Fits the request body but exceeds the single-row decoded shard budget.
    let huge = row(1, &"x".repeat(MAX_BODY_BYTES - 4_096), 1.0);
    error(
        engine.mutate(insert(&table, huge)).await.unwrap_err(),
        ErrorCode::LimitExceeded,
        Outcome::NotApplied,
    );
    let rejected = table_head(&engine, &table).await;
    assert_eq!(rejected.snapshot(), before.snapshot());
    assert_eq!(rejected.revision(), before.revision() + 1);
    assert_eq!(data_objects(&engine), data);
    engine
        .storage()
        .backend()
        .state
        .lock()
        .unwrap()
        .put_faults
        .insert(head_key(&table), (StorageError::Ambiguous, false));
    error(
        engine
            .mutate(insert(&table, row(2, "unknown", 2.0)))
            .await
            .unwrap_err(),
        ErrorCode::OutcomeUnknown,
        Outcome::Unknown,
    );
    assert_eq!(table_head(&engine, &table).await, rejected);
    assert!(persisted(&engine, &table).await.is_empty());
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn schema_generations_preserve_shards_and_reject_a_queued_column_rebind() {
    let (engine, table, workers) = fixture().await;
    let store = engine.storage();
    let rows = [row(5, "five", 5.0), row(-1, "minus", 1.0)];
    engine.mutate(batch(&table, rows.to_vec())).await.unwrap();
    let before = table_head(&engine, &table).await;
    assert_eq!(
        engine
            .mutate(upsert(&table, rows[0].clone()))
            .await
            .unwrap(),
        Null
    );
    assert_eq!(
        table_head(&engine, &table).await.snapshot(),
        before.snapshot()
    );

    let fence = store.load_table_namespace().await.unwrap().fence();
    let stale_update = Request {
        request_id: uuid::Uuid::new_v4(),
        operation: update(
            &table,
            -1,
            [("text".into(), Scalar::Utf8("stale".into()))].into(),
        ),
    };
    let update_body = serde_json::to_vec(&stale_update).unwrap();
    store
        .bind_table_request(
            stale_update.request_id,
            table.id,
            &update_body,
            fence,
            Some(&before),
        )
        .await
        .unwrap();
    let add = Operation::AddColumn(AddColumnPayload {
        table_id: table.id,
        column: "text".into(),
        column_type: ColumnType::Utf8,
    });
    engine
        .execute(Operation::DropColumn(DropColumnPayload {
            table_id: table.id,
            column: "text".into(),
        }))
        .await
        .unwrap();
    engine.execute(add).await.unwrap();
    let current = engine.describe(table.name.clone()).await.unwrap();
    assert_eq!(current.id, table.id);
    assert!(current.column_ids["text"] > before.snapshot().last_column_id);
    assert_eq!(current.column_ids["id"], table.column_ids["id"]);
    assert_eq!(current.column_ids["number"], table.column_ids["number"]);
    assert!(current.nullable_columns.contains("text"));
    assert_eq!(
        table_head(&engine, &table).await.snapshot().index,
        before.snapshot().index
    );
    let result = engine
        .execute_table_mutation(&update_body, fence, Some(&table))
        .await
        .unwrap();
    assert_eq!(result.status, 409);
    let response: ErrorResponse = serde_json::from_slice(&result.body).unwrap();
    error(response.error, ErrorCode::Conflict, Outcome::NotApplied);
    let mut expected = rows.to_vec();
    expected.reverse();
    for row in &mut expected {
        row.insert("text".into(), Scalar::Null);
    }
    assert_eq!(persisted(&engine, &table).await, expected);
    let files = manifest(&engine, &table).await;
    assert_eq!(
        engine
            .mutate(update(
                &current,
                -1,
                [("text".into(), Scalar::Utf8("fresh".into()))].into()
            ))
            .await
            .unwrap(),
        Found(true)
    );
    let after = manifest(&engine, &table).await;
    assert_ne!(after[0].object, files[0].object);
    assert_eq!(after[1], files[1]);
    expected[0].insert("text".into(), Scalar::Utf8("fresh".into()));
    assert_eq!(persisted(&engine, &table).await, expected);
    workers.shutdown().await.unwrap();
}

#[derive(Default)]
struct GatedBackend {
    fake: Fake,
    gates: Mutex<std::collections::BTreeMap<String, Arc<ReadGate>>>,
    threads: Mutex<Vec<(std::thread::ThreadId, String)>>,
}
impl ObjectStore for GatedBackend {
    async fn get(&self, key: &str) -> Result<Download, StorageError> {
        let gate = self.gates.lock().unwrap().remove(key);
        if let Some(gate) = gate {
            self.threads.lock().unwrap().push((
                std::thread::current().id(),
                std::thread::current().name().unwrap_or("").into(),
            ));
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
}

#[tokio::test]
async fn mutation_workers_overlap_and_drain_without_publication_on_error() {
    for missing in [false, true] {
        let storage = Storage::new(GatedBackend::default(), Namespace::new("gated/").unwrap());
        let (pool, workers) = WorkerPool::start(
            NonZeroUsize::new(2).unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let engine = Engine::new(storage, pool, "1 B".parse().unwrap());
        sharded::initialize(&engine).await;
        let table = engine
            .create(CreatePayload {
                name: "items".into(),
                schema: [
                    ("id".into(), ColumnType::Int64),
                    ("text".into(), ColumnType::Utf8),
                    ("number".into(), ColumnType::Float64),
                ]
                .into(),
                key: "id".into(),
                format: TableFormat::Parquet,
                nullable_columns: Default::default(),
            })
            .await
            .unwrap();
        engine
            .mutate(batch(
                &table,
                vec![row(-10, "left", 0.0), row(10, "right", 0.0)],
            ))
            .await
            .unwrap();
        let shards = sharded::shards(engine.storage(), &table).await;
        let files = [&shards[0].file, &shards[1].file];
        let gates: Vec<_> = files
            .iter()
            .map(|file| {
                let gate = Arc::new(ReadGate::default());
                engine
                    .storage()
                    .backend()
                    .gates
                    .lock()
                    .unwrap()
                    .insert(format!("gated/{}", file.object), gate.clone());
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
                .remove(&format!("gated/{}", files[0].object));
        }
        let before = table_head(&engine, &table).await;
        let writer = engine.clone();
        // Both new keys route to different original file ordinals.
        let op = batch(
            &table,
            vec![row(-9, "new left", 1.0), row(11, "new right", 1.0)],
        );
        let task = tokio::spawn(async move { writer.mutate(op).await });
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
                .all(|(_, name)| !name.starts_with("nabedra-worker-"))
        );
        let usage = engine.worker_pool().scheduler().usage();
        assert_eq!(usage[0].1, 0, "storage waits must release CPU capacity");
        assert!(usage[0].2 > 0, "private candidate input bytes stay charged");
        engine
            .worker_pool()
            .submit(99, |_, _| Ok(()))
            .await
            .unwrap()
            .receive()
            .await
            .unwrap();
        gates[0].release.add_permits(1);
        engine
            .worker_pool()
            .submit(0, |_, _| Ok(()))
            .await
            .unwrap()
            .receive()
            .await
            .unwrap();
        assert!(!task.is_finished(), "must drain the second admitted worker");
        assert_eq!(table_head(&engine, &table).await, before);
        gates[1].release.add_permits(1);
        let result = task.await.unwrap();
        if missing {
            error(
                result.unwrap_err(),
                ErrorCode::OutcomeUnknown,
                Outcome::Unknown,
            );
            assert_eq!(table_head(&engine, &table).await, before);
        } else {
            assert_eq!(result.unwrap(), Count(2));
            assert_eq!(
                engine
                    .collect(QueryPayload {
                        table_id: table.id,
                        query: Query {
                            select: None,
                            filter: None,
                            group_by: None,
                            aggregates: None,
                            order_by: None,
                            limit: None
                        }
                    })
                    .await
                    .unwrap(),
                vec![
                    row(-10, "left", 0.0),
                    row(-9, "new left", 1.0),
                    row(10, "right", 0.0),
                    row(11, "new right", 1.0)
                ]
            );
        }
        workers.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn utf8_keys_route_by_typed_order_and_reuse_adjacent_files() {
    let (engine, _, workers) = fixture().await;
    let table = engine
        .create(CreatePayload {
            name: "strings".into(),
            schema: [
                ("id".into(), ColumnType::Utf8),
                ("flag".into(), ColumnType::Bool),
            ]
            .into(),
            key: "id".into(),
            format: TableFormat::Parquet,
            nullable_columns: Default::default(),
        })
        .await
        .unwrap();
    let row = |id: &str, flag| {
        [
            ("id".into(), Scalar::Utf8(id.into())),
            ("flag".into(), Scalar::Bool(flag)),
        ]
        .into()
    };
    assert_eq!(
        engine
            .mutate(batch(
                &table,
                vec![
                    row("é", true),
                    row("", false),
                    row("10", true),
                    row("2", false)
                ]
            ))
            .await
            .unwrap(),
        Count(4)
    );
    let old = manifest(&engine, &table).await;
    assert_eq!(old.len(), 4);
    take_parquet_reads(&engine);
    assert_eq!(
        engine.mutate(upsert(&table, row("2", true))).await.unwrap(),
        Null
    );
    assert_eq!(
        take_parquet_reads(&engine),
        [format!("write/{}", old[2].object)],
        "keyed mutation must fetch only the owning shard"
    );
    let changed = manifest(&engine, &table).await;
    assert_eq!(old[0], changed[0]);
    assert_eq!(old[1], changed[1]);
    assert_eq!(old[3], changed[3]);
    assert_eq!(
        engine
            .mutate(Operation::Delete(KeyPayload {
                table_id: table.id,
                key: Key::Utf8("10".into())
            }))
            .await
            .unwrap(),
        Found(true)
    );
    assert_eq!(
        engine
            .mutate(insert(&table, row("11", false)))
            .await
            .unwrap(),
        Null
    );
    assert_eq!(
        persisted(&engine, &table).await,
        vec![
            row("", false),
            row("11", false),
            row("2", true),
            row("é", true)
        ]
    );
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn retained_neighbor_metadata_can_exceed_the_old_table_limits() {
    let (engine, table, workers) = fixture().await;
    let store = engine.storage();
    engine
        .mutate(batch(
            &table,
            vec![row(-1, "left", 0.0), row(1, "right", 0.0)],
        ))
        .await
        .unwrap();
    let mut shards = sharded::shards(store, &table).await;
    let neighbor = shards.pop().unwrap();
    // Model a large retained suffix with realistic per-shard accounting. Only
    // the left shard needs physical data for this keyed mutation.
    let neighbors = 16;
    let rows = MAX_TABLE_ROWS as u64 / neighbors + 1;
    let payload = MAX_DECODED_PAYLOAD_BYTES as u64 / neighbors + 1;
    let generation = uuid::Uuid::new_v4();
    for n in 0..neighbors {
        let start = 1 + (n * rows) as i64;
        let mut shard = neighbor.clone();
        shard.file.range = storage::KeyRange {
            lower: Some(Key::Int64(start)),
            upper: (n + 1 < neighbors).then_some(Key::Int64(start + rows as i64)),
        };
        shard.file.object = ObjectKey::partition(table.id, generation, n as u32)
            .as_str()
            .into();
        shard.file.row_count = rows;
        shard.file.byte_size = payload;
        shard.file.payload_bytes = payload;
        shards.push(shard);
    }
    let index = store
        .build_range_index(table.id, protocol::KeyType::Int64, &shards)
        .await
        .unwrap();
    {
        let mut state = store.backend().state.lock().unwrap();
        let (bytes, _) = state.objects.get_mut(&head_key(&table)).unwrap();
        let mut head: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        head["snapshot"]["index"] = serde_json::to_value(&index).unwrap();
        *bytes = serde_json::to_vec(&head).unwrap();
    }
    take_parquet_reads(&engine);
    assert_eq!(
        engine
            .mutate(insert(&table, row(-2, "new", 0.0)))
            .await
            .unwrap(),
        Null
    );
    assert_eq!(
        take_parquet_reads(&engine),
        [format!("write/{}", shards[0].file.object)]
    );
    let after = table_head(&engine, &table).await;
    let old_totals = store.range_index_totals(table.id, &index).await.unwrap();
    let new_totals = store
        .range_index_totals(table.id, &after.snapshot().index)
        .await
        .unwrap();
    let mut expected = old_totals.row_count;
    expected += 1;
    assert_eq!(new_totals.row_count, expected);
    assert!(new_totals.payload_bytes > old_totals.payload_bytes);
    let after_shards = sharded::shards(store, &table).await;
    assert_eq!(
        &after_shards[after_shards.len() - neighbors as usize..],
        &shards[1..]
    );
    assert_eq!(
        engine.get(key(&table, -2)).await.unwrap(),
        Some(row(-2, "new", 0.0))
    );
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn alter_keeps_an_old_wide_shard_readable_and_rewritable() {
    let store = Storage::new(Fake::default(), Namespace::new("wide-alter/").unwrap());
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(store, pool, Default::default());
    sharded::initialize(&engine).await;
    let table = engine
        .create(CreatePayload {
            name: "items".into(),
            schema: [("id".into(), ColumnType::Int64)].into(),
            key: "id".into(),
            format: TableFormat::Parquet,
            nullable_columns: Default::default(),
        })
        .await
        .unwrap();
    let item = |id| Row::from([("id".into(), Scalar::Int64(id))]);
    for start in [0, 10_000, 20_000, 30_000] {
        let rows = (start..start + 10_000).map(item).collect();
        assert_eq!(
            engine.mutate(batch(&table, rows)).await.unwrap(),
            Count(10_000)
        );
    }
    let old = manifest(&engine, &table).await;
    assert_eq!(old.len(), 1);
    assert_eq!(old[0].row_count, 40_000);

    engine
        .execute(Operation::AddColumn(AddColumnPayload {
            table_id: table.id,
            column: "extra".into(),
            column_type: ColumnType::Int64,
        }))
        .await
        .unwrap();
    assert_eq!(manifest(&engine, &table).await, old);
    let mut last = item(39_999);
    last.insert("extra".into(), Scalar::Null);
    assert_eq!(engine.get(key(&table, 39_999)).await.unwrap(), Some(last));

    let mut query = QueryPayload {
        table_id: table.id,
        query: Query {
            select: Some(vec!["extra".into()]),
            filter: Some(
                serde_json::from_value(serde_json::json!({
                    "op": "is_null", "column": "extra"
                }))
                .unwrap(),
            ),
            group_by: None,
            aggregates: None,
            order_by: None,
            limit: None,
        },
    };
    assert_eq!(
        engine.count(query.clone()).await.unwrap().as_u64(),
        Some(40_000)
    );
    query.query.limit = Some(2_u64.into());
    assert_eq!(
        engine.collect(query.clone()).await.unwrap(),
        vec![Row::from([("extra".into(), Scalar::Null)]); 2]
    );

    // The conflict is discovered after earlier segments could have staged.
    let before = table_head(&engine, &table).await;
    let conflict = engine
        .mutate(batch(&table, vec![item(-1), item(39_999)]))
        .await
        .unwrap_err();
    error(conflict, ErrorCode::Conflict, Outcome::NotApplied);
    assert_eq!(
        table_head(&engine, &table).await.snapshot(),
        before.snapshot()
    );
    assert_eq!(engine.get(key(&table, -1)).await.unwrap(), None);

    assert_eq!(
        engine
            .mutate(update(
                &table,
                39_999,
                Row::from([("extra".into(), Scalar::Int64(7))])
            ))
            .await
            .unwrap(),
        Found(true)
    );
    let after = manifest(&engine, &table).await;
    assert!(after.len() > 1);
    assert_eq!(after.first().unwrap().range.lower, old[0].range.lower);
    assert_eq!(after.last().unwrap().range.upper, old[0].range.upper);
    for pair in after.windows(2) {
        assert_eq!(pair[0].range.upper, pair[1].range.lower);
        let Some(Key::Int64(separator)) = pair[1].range.lower else {
            panic!("missing separator")
        };
        for id in [separator - 1, separator] {
            assert_eq!(
                engine.get(key(&table, id)).await.unwrap().unwrap()["id"],
                Scalar::Int64(id)
            );
        }
    }
    assert_eq!(
        engine.get(key(&table, 39_999)).await.unwrap().unwrap()["extra"],
        Scalar::Int64(7)
    );
    query.query.limit = None;
    assert_eq!(engine.count(query).await.unwrap().as_u64(), Some(39_999));
    workers.shutdown().await.unwrap();
}
