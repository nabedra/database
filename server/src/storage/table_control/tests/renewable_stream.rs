use super::*;
use crate::storage::table_control::pins::{ProtectionEpoch, StreamProtectionOwner};

#[tokio::test]
async fn renewable_stream_holds_retired_snapshot_until_all_owner_reads_drain() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    let old_fence = fence(1);
    let new_fence = fence(2);
    store
        .initialize_table_namespace(old_fence, None)
        .await
        .unwrap();
    let table = id(10);
    reserve(&store, old_fence, table, "renewable", 100).await;
    store
        .finish_table_create(old_fence, table, "renewable")
        .await
        .unwrap();
    let pin = id(310);
    let first = ProtectionEpoch {
        owner: StreamProtectionOwner {
            run: old_fence.run_id,
            term: old_fence.scheduler_term,
            incarnation: id(80),
            session: id(81),
        },
        generation: 1,
        deadline_ms: crate::node::queue_runtime::now_ms() + 120_000,
    };
    let original = store
        .admit_renewable_stream_pin(table, pin, first)
        .await
        .unwrap();
    let old_reader = id(410);
    store
        .begin_renewable_stream_pin_read(table, pin, first, old_reader)
        .await
        .unwrap();
    let renewed = ProtectionEpoch {
        generation: 2,
        deadline_ms: first.deadline_ms + 120_000,
        ..first
    };
    backend.inject(Rule::put(
        &key(ObjectKey::stream_pin_activity(table, pin)),
        Fault::LostResponse,
    ));
    store
        .advance_renewable_stream_pin(table, pin, first, renewed)
        .await
        .unwrap();
    store
        .advance_renewable_stream_pin(table, pin, first, renewed)
        .await
        .unwrap();
    let file = ObjectKey::partition(table, id(420), 0);
    store
        .put(&file, vec![1], WriteCondition::Create)
        .await
        .unwrap();
    store
        .freeze_table_namespace(old_fence, new_fence, FenceTransition::Takeover)
        .await
        .unwrap();
    store.recover_table_namespace(new_fence).await.unwrap();
    let adopted = ProtectionEpoch {
        owner: StreamProtectionOwner {
            run: new_fence.run_id,
            term: new_fence.scheduler_term,
            incarnation: id(82),
            session: id(83),
        },
        generation: 3,
        ..renewed
    };
    store
        .advance_renewable_stream_pin(table, pin, renewed, adopted)
        .await
        .unwrap();
    assert_eq!(
        store
            .begin_renewable_stream_pin_read(table, pin, renewed, id(411))
            .await,
        Err(StorageError::Conflict)
    );
    assert_eq!(
        store.seal_renewable_stream_pin(table, pin, renewed).await,
        Err(StorageError::Conflict)
    );
    let successor_reader = id(412);
    store
        .begin_renewable_stream_pin_read(table, pin, adopted, successor_reader)
        .await
        .unwrap();
    drop_table(&store, store.load_table_head(table).await.unwrap()).await;
    store.finish_table_drop(new_fence, table).await.unwrap();
    assert!(
        !store
            .expire_stream_pin_at(table, pin, first.deadline_ms + 4_000)
            .await
            .unwrap()
    );
    store
        .confirm_renewable_stream_pin(table, pin, adopted)
        .await
        .unwrap();
    assert!(
        !store
            .expire_stream_pin_at(table, pin, adopted.deadline_ms + 4_000)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .confirm_renewable_stream_pin(table, pin, adopted)
            .await,
        Err(StorageError::Conflict)
    );
    store
        .seal_renewable_stream_pin(table, pin, adopted)
        .await
        .unwrap();
    store
        .finish_stream_pin_read(table, pin, successor_reader)
        .await
        .unwrap();
    assert_eq!(store.load_reader_pin(table, pin).await.unwrap(), original);
    assert_eq!(
        store.sweep_retired_table(table, 16).await.unwrap(),
        SweepOutcome::Pinned
    );
    assert_eq!(store.read(&file, 1).await.unwrap().bytes, vec![1]);
    store
        .finish_stream_pin_read(table, pin, old_reader)
        .await
        .unwrap();
    assert!(matches!(
        store.load_reader_pin(table, pin).await,
        Err(StorageError::NotFound)
    ));
    assert!(matches!(
        store.sweep_retired_table(table, 16).await.unwrap(),
        SweepOutcome::Deleted(count) if count > 0
    ));
    assert!(matches!(
        store.read(&file, 1).await,
        Err(StorageError::NotFound)
    ));
}
