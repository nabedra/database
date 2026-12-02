use nabedra_database_server::{
    engine::Engine,
    protocol::TableDescriptor,
    storage::{CatalogFence, IndexedShard, ObjectStore, Storage},
};
use uuid::Uuid;

pub async fn initialize<B: ObjectStore + 'static>(engine: &Engine<B>) -> CatalogFence {
    let fence = CatalogFence {
        run_id: Uuid::new_v4(),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(fence, false)
        .await
        .unwrap()
}

#[allow(dead_code)]
pub async fn shards<B: ObjectStore>(
    store: &Storage<B>,
    table: &TableDescriptor,
) -> Vec<IndexedShard> {
    let head = store.load_table_head(table.id).await.unwrap();
    let index = store
        .open_range_index(table.id, &head.snapshot().index, table.schema[&table.key])
        .await
        .unwrap();
    let mut shards = Vec::new();
    for ordinal in 0..index.head().shard_count {
        shards.push(index.shard_at(ordinal).await.unwrap().unwrap().shard);
    }
    shards
}
