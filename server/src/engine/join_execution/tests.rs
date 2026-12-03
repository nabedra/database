use super::*;
use crate::{
    engine::Engine,
    protocol::{BatchPayload, ColumnType, CreatePayload, ErrorCode, Operation, TableFormat},
    storage::{
        CatalogFence, Namespace,
        join_pins::JoinPinOwner,
        sim::{Fault, Rule, SimObjectStore},
    },
};
use std::num::NonZeroUsize;
use uuid::Uuid;

fn join_owner(fence: CatalogFence) -> JoinPinOwner {
    JoinPinOwner {
        request: Uuid::from_u128(2),
        incarnation: Uuid::from_u128(3),
        fence,
    }
}

async fn authorize_owner(
    store: &Storage<SimObjectStore>,
    expected: JoinPinOwner,
    actual: JoinPinOwner,
) -> Result<(), StorageError> {
    if actual != expected {
        return Err(StorageError::Conflict);
    }
    let namespace = store.load_table_namespace().await?;
    if namespace.is_frozen() || namespace.fence() != expected.fence {
        return Err(StorageError::Conflict);
    }
    Ok(())
}
async fn join_driver(
    engine: &Engine<SimObjectStore>,
    left: Uuid,
    right: Uuid,
    fence: CatalogFence,
) -> Result<JoinedRows, JoinError> {
    let store = engine.storage();
    let owner = join_owner(fence);
    let authorize = |actual| authorize_owner(store, owner, actual);
    let pins = store
        .capture_join_pins(left, right, owner, authorize)
        .await
        .map_err(storage_failure)?;
    let result = execute(
        store,
        engine.worker_pool(),
        &pins,
        ProjectedJoin {
            left_key: "k",
            right_key: "k",
            left_columns: &["id"],
            right_columns: &["value", "id"],
        },
        || authorize(owner),
    )
    .await;
    // The test driver owns both holds and has awaited all submitted decoder
    // work. Even the disrupted-read exit settles before returning to its caller.
    store
        .settle_join_pin_intent(pins.attempt(), authorize)
        .await
        .map_err(storage_failure)?;
    result
}

async fn insert_shards(engine: &Engine<SimObjectStore>, name: &str, keys: &[Option<i64>]) -> Uuid {
    let table = engine
        .create(CreatePayload {
            name: name.into(),
            schema: [
                ("id".into(), ColumnType::Int64),
                ("k".into(), ColumnType::Int64),
                ("value".into(), ColumnType::Utf8),
            ]
            .into(),
            key: "id".into(),
            format: TableFormat::Parquet,
            nullable_columns: ["k".into()].into(),
        })
        .await
        .unwrap();
    let rows = keys
        .iter()
        .enumerate()
        .map(|(index, key)| {
            [
                ("id".into(), Scalar::Int64(index as i64)),
                ("k".into(), key.map_or(Scalar::Null, Scalar::Int64)),
                ("value".into(), Scalar::Utf8(format!("{name}{index}"))),
            ]
            .into()
        })
        .collect();
    engine
        .execute(Operation::InsertMany(BatchPayload {
            table_id: table.id,
            rows,
        }))
        .await
        .unwrap();
    let storage = engine.storage();
    let head = storage.load_table_head(table.id).await.unwrap();
    let totals = storage
        .range_index_totals(table.id, &head.snapshot().index)
        .await
        .unwrap();
    assert_eq!(totals.shard_count.as_u64(), Some(keys.len() as u64));
    table.id
}

#[tokio::test]
async fn committed_shards_preserve_duplicate_bags_and_release_both_pins_after_failed_reads() {
    let backend = SimObjectStore::new();
    let storage = Storage::new(backend.clone(), Namespace::new("join_execution/").unwrap());
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    // A one-byte target makes this small fixture commit one real Parquet
    // object per input row, keeping equal join keys in distinct shards.
    let engine = Engine::new(storage, pool, "1 B".parse().unwrap());
    let fence = CatalogFence {
        run_id: Uuid::from_u128(1),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(fence, false)
        .await
        .unwrap();
    let left = insert_shards(&engine, "a", &[Some(7), Some(7), None]).await;
    let right = insert_shards(&engine, "b", &[Some(7), None, Some(7), Some(9)]).await;
    let store = engine.storage();
    let before = engine.worker_pool().scheduler().usage();

    let mut result = join_driver(&engine, left, right, fence).await.unwrap();
    let mut expected = Vec::new();
    for left_id in [0, 1] {
        for right_id in [0, 2] {
            expected.push(JoinedRow {
                left: vec![Scalar::Int64(left_id)],
                right: vec![
                    Scalar::Utf8(format!("b{right_id}")),
                    Scalar::Int64(right_id),
                ],
            });
        }
    }
    result
        .rows
        .sort_by_key(|row| match (&row.left[0], &row.right[1]) {
            (Scalar::Int64(left), Scalar::Int64(right)) => (*left, *right),
            _ => panic!("unexpected projection"),
        });
    assert_eq!(result.rows(), expected);
    assert!(engine.worker_pool().scheduler().usage()[0].2 > before[0].2);
    drop(result);
    assert_eq!(engine.worker_pool().scheduler().usage(), before);

    let owner = join_owner(fence);
    let authorize = |actual| authorize_owner(store, owner, actual);
    let pins = store
        .capture_join_pins(left, right, owner, authorize)
        .await
        .unwrap();
    let mut batch_counts = Vec::new();
    let mut seen = Vec::new();
    let result = execute_batches(
        store,
        engine.worker_pool(),
        &pins,
        ProjectedJoin {
            left_key: "k",
            right_key: "k",
            left_columns: &["id"],
            right_columns: &["id"],
        },
        JoinBatchBudget {
            rows: NonZeroUsize::new(1).unwrap(),
            bytes: NonZeroUsize::new(1024).unwrap(),
        },
        || authorize(owner),
        |rows| {
            batch_counts.push(rows.len());
            for row in rows {
                if let (Scalar::Int64(left), Scalar::Int64(right)) = (&row.left[0], &row.right[0]) {
                    seen.push((*left, *right));
                } else {
                    panic!("invalid projected scalar types");
                }
            }
            Ok(())
        },
    )
    .await;
    store
        .settle_join_pin_intent(pins.attempt(), authorize)
        .await
        .unwrap();
    result.unwrap();
    assert_eq!(batch_counts, [1, 1, 1, 1]);
    seen.sort_unstable();
    assert_eq!(seen, [(0, 0), (0, 2), (1, 0), (1, 2)]);
    assert_eq!(engine.worker_pool().scheduler().usage(), before);
    // All three build shards and the first probe shard can be read before
    // faulting. A later shard failure cannot return the staged matching pairs.
    backend.inject(Rule::get(".parquet", Fault::Status(503)).after(4));
    let failure = join_driver(&engine, left, right, fence).await;
    assert!(
        matches!(failure, Err(JoinError::Operation(error)) if error.code == ErrorCode::StorageUnavailable)
    );
    assert_eq!(backend.fired().len(), 1);
    assert!(
        store
            .list_join_pin_intents(None, 1)
            .await
            .unwrap()
            .attempts
            .is_empty()
    );
    assert!(
        store
            .load_table_head(left)
            .await
            .unwrap()
            .reader_pins()
            .next()
            .is_none()
    );
    assert!(
        store
            .load_table_head(right)
            .await
            .unwrap()
            .reader_pins()
            .next()
            .is_none()
    );
    assert_eq!(engine.worker_pool().scheduler().usage(), before);
    workers.shutdown().await.unwrap();
}

/// Hosted scale acceptance. The data generator uses ordinary committed batch
/// writes and reports load, join and pin settlement timing separately.
#[tokio::test]
#[ignore = "hosted Parquet join scale fixture"]
async fn grouped_join_reads_over_one_million_committed_fact_rows() {
    use crate::{
        engine::equijoin::{GroupKeyValue, GroupValue},
        protocol::MAX_BATCH_ROWS,
    };
    const FACT_ROWS: i64 = 1_000_001;
    let backend = SimObjectStore::new();
    let storage = Storage::new(backend, Namespace::new("join_execution_scale/").unwrap());
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, "256 KiB".parse().unwrap());
    let fence = CatalogFence {
        run_id: Uuid::from_u128(1),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(fence, false)
        .await
        .unwrap();
    let load_start = nabedra_rt::time::now_std();
    let dimension = insert_shards(&engine, "region", &[Some(7)]).await;
    let fact = engine
        .create(CreatePayload {
            name: "fact".into(),
            schema: [
                ("id".into(), ColumnType::Int64),
                ("k".into(), ColumnType::Int64),
                ("amount".into(), ColumnType::Int64),
            ]
            .into(),
            key: "id".into(),
            format: TableFormat::Parquet,
            nullable_columns: ["amount".into()].into(),
        })
        .await
        .unwrap();
    for start in (0..FACT_ROWS).step_by(MAX_BATCH_ROWS) {
        let end = (start + MAX_BATCH_ROWS as i64).min(FACT_ROWS);
        let rows = (start..end)
            .map(|id| {
                [
                    ("id".into(), Scalar::Int64(id)),
                    ("k".into(), Scalar::Int64(7)),
                    (
                        "amount".into(),
                        if id % 2 == 0 {
                            Scalar::Null
                        } else {
                            Scalar::Int64(2)
                        },
                    ),
                ]
                .into()
            })
            .collect();
        engine
            .execute(Operation::InsertMany(BatchPayload {
                table_id: fact.id,
                rows,
            }))
            .await
            .unwrap();
    }
    let load_ms = nabedra_rt::time::elapsed(load_start).as_millis();
    let store = engine.storage();
    let head = store.load_table_head(fact.id).await.unwrap();
    let totals = store
        .range_index_totals(fact.id, &head.snapshot().index)
        .await
        .unwrap();
    assert_eq!(totals.row_count.as_u64(), Some(FACT_ROWS as u64));
    assert!(totals.shard_count.as_u64().unwrap() > 1);
    let memory_before = engine.worker_pool().scheduler().usage();
    let owner = join_owner(fence);
    let authorize = |actual| authorize_owner(store, owner, actual);
    let capture_start = nabedra_rt::time::now_std();
    let pins = store
        .capture_join_pins(fact.id, dimension, owner, authorize)
        .await
        .unwrap();
    let capture_ms = nabedra_rt::time::elapsed(capture_start).as_millis();
    let group_columns = [QualifiedColumn {
        side: Side::Right,
        name: "value",
    }];
    let aggregates = [
        GroupAggregate::Count { label: "matched" },
        GroupAggregate::Sum {
            label: "amount",
            column: QualifiedColumn {
                side: Side::Left,
                name: "amount",
            },
        },
    ];
    let run_start = nabedra_rt::time::now_std();
    let result = execute_grouped(
        store,
        engine.worker_pool(),
        &pins,
        GroupedJoin {
            left_key: "k",
            right_key: "k",
            columns: &group_columns,
            aggregates: &aggregates,
        },
        || authorize(owner),
    )
    .await;
    let run_ms = nabedra_rt::time::elapsed(run_start).as_millis();
    let settle_start = nabedra_rt::time::now_std();
    store
        .settle_join_pin_intent(pins.attempt(), authorize)
        .await
        .unwrap();
    let settle_ms = nabedra_rt::time::elapsed(settle_start).as_millis();

    let result = result.unwrap();
    {
        let mut rows = result.result().rows();
        let group = rows.next().unwrap();
        assert!(matches!(
            group.key().next(),
            Some(GroupKeyValue::Text("region0"))
        ));
        let mut values = group.values();
        assert!(
            matches!(values.next(), Some(("matched", GroupValue::Count(count))) if count == FACT_ROWS as u128)
        );
        assert!(
            matches!(values.next(), Some(("amount", GroupValue::Sum(Some(sum)))) if sum == FACT_ROWS - 1)
        );
        assert!(rows.next().is_none());
    }
    drop(result);
    assert_eq!(engine.worker_pool().scheduler().usage(), memory_before);
    assert!(
        store
            .list_join_pin_intents(None, 1)
            .await
            .unwrap()
            .attempts
            .is_empty()
    );
    println!(
        "native_grouped_join fact_rows={FACT_ROWS} fact_shards={} payload_bytes={} load_ms={load_ms} capture_ms={capture_ms} join_ms={run_ms} settle_ms={settle_ms}",
        totals.shard_count, totals.payload_bytes,
    );
    workers.shutdown().await.unwrap();
}
