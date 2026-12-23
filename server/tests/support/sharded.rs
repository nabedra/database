use nabedra_database_server::{
    engine::Engine,
    protocol::{Operation, Row, TableDescriptor},
    storage::{CatalogFence, IndexedShard, KeyRange, ObjectStore, Storage},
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
/// The table as it is stored, with the ids of its columns. Clients don't get those.
pub async fn stored<B: ObjectStore>(
    engine: &Engine<B>,
    table: &TableDescriptor,
) -> TableDescriptor {
    let head = engine.storage().load_table_head(table.id).await.unwrap();
    head.snapshot().descriptor.clone()
}

#[allow(dead_code)]
pub async fn shards<B: ObjectStore>(
    store: &Storage<B>,
    table: &TableDescriptor,
) -> Vec<IndexedShard> {
    let head = store.load_table_head(table.id).await.unwrap();
    let index = store
        .open_range_index(table.id, &head.snapshot().index, table.key_type())
        .await
        .unwrap();
    let mut shards = Vec::new();
    let mut cursor = index
        .cursor(&KeyRange {
            lower: None,
            upper: None,
        })
        .unwrap();
    while let Some(located) = cursor.next().await.unwrap() {
        shards.push(located.shard);
    }
    shards
}

/// `table.insert_many` of these rows, which goes by column.
#[allow(dead_code)]
pub fn insert_many(table: &TableDescriptor, rows: &[Row]) -> Operation {
    let values = table
        .schema
        .keys()
        .map(|name| rows.iter().map(|row| row.get(name)).collect::<Vec<_>>());
    let payload = serde_json::json!({
        "table_id": table.id,
        "columns": table.schema.keys().collect::<Vec<_>>(),
        "values": values.collect::<Vec<_>>(),
    });
    Operation::InsertMany(serde_json::from_value(payload).unwrap())
}
