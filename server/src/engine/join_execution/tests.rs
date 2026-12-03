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

async fn join_driver(
    engine: &Engine<SimObjectStore>,
    left: Uuid,
    right: Uuid,
    fence: CatalogFence,
) -> Result<JoinedRows, JoinError> {
    let store = engine.storage();
    let owner = JoinPinOwner {
        request: Uuid::from_u128(2),
        incarnation: Uuid::from_u128(3),
        fence,
    };
    let authorize = |actual| async move {
        if actual != owner {
            return Err(StorageError::Conflict);
        }
        let namespace = store.load_table_namespace().await?;
        if namespace.is_frozen() || namespace.fence() != owner.fence {
            return Err(StorageError::Conflict);
        }
        Ok(())
    };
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
