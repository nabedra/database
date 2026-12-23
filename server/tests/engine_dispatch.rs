#![allow(clippy::disallowed_methods)] // integration tests drive real processes and real time; the phase 7 seam covers server/src
use nabedra_database_server::{
    engine::Engine,
    protocol::{ErrorCode, Operation, Outcome, ProtocolError, parse_request},
    storage::{Namespace, ObjectKey, Storage, StorageError},
};
use nabedra_database_server::{
    partition_size::PartitionSize,
    worker_pool::{WorkerPool, WorkerThreads},
};
use serde_json::{Value, json};
use std::num::NonZeroUsize;
#[path = "support/sharded.rs"]
mod sharded;
#[path = "support/storage.rs"]
mod support;
use support::Fake;

fn operation(name: &str, payload: Value) -> Operation {
    let operation = parse_request(
        &serde_json::to_vec(&json!({
            "request_id": "11111111-1111-4111-8111-111111111111",
            "operation": name,
            "payload": payload,
        }))
        .unwrap(),
    )
    .unwrap()
    .operation;
    assert_eq!(operation.name(), name);
    assert_eq!(
        operation.is_mutation(),
        matches!(
            name,
            "table.create"
                | "table.drop"
                | "table.add_column"
                | "table.drop_column"
                | "table.insert"
                | "table.insert_many"
                | "table.update"
                | "table.upsert"
                | "table.delete"
        )
    );
    operation
}
async fn fixture() -> (Engine<Fake>, WorkerThreads) {
    let storage = Storage::new(Fake::default(), Namespace::new("dispatch/").unwrap());
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    sharded::initialize(&engine).await;
    (engine, workers)
}
fn create(name: &str) -> Value {
    json!({"name":name,"columns":[["id", "int"], ["text", "text"]],"key":"id","format":"parquet"})
}
async fn data(engine: &Engine<Fake>, name: &str, payload: Value) -> Value {
    serde_json::to_value(engine.execute(operation(name, payload)).await.unwrap()).unwrap()
}

#[tokio::test]
async fn parsed_workflow_dispatches_every_table_operation() {
    let (engine, workers) = fixture().await;
    let table = data(&engine, "table.create", create("items")).await;
    assert_eq!(table["name"], "items");
    assert_eq!(table["columns"], create("items")["columns"]);
    assert_eq!(table["key"], "id");
    assert_eq!(table["format"], "parquet");
    let id = &table["id"];
    assert!(uuid::Uuid::parse_str(id.as_str().unwrap()).is_ok());
    assert_eq!(
        data(&engine, "table.get", json!({"table_id":id,"key":1})).await,
        Value::Null
    );
    let alpha = data(&engine, "table.create", create("alpha")).await;
    assert_eq!(
        data(&engine, "table.describe", json!({"name":"items"})).await,
        table
    );
    assert_eq!(
        data(&engine, "table.list", json!({})).await,
        json!([alpha, table])
    );
    let evolved = data(
        &engine,
        "table.add_column",
        json!({"table_id":id,"column": ["extra", "bool?"]}),
    )
    .await;
    assert_eq!(evolved["columns"][2], json!(["extra", "bool?"]));
    assert_eq!(evolved["column_ids"]["id"], table["column_ids"]["id"]);
    let evolved = data(
        &engine,
        "table.drop_column",
        json!({"table_id":id,"column":"extra"}),
    )
    .await;
    assert_eq!(evolved, table);
    let row = json!({"id":1,"text":"one"});
    assert_eq!(
        data(&engine, "table.insert", json!({"table_id":id,"row":row})).await,
        Value::Null
    );
    assert_eq!(
        data(
            &engine,
            "table.insert_many",
            json!({"table_id":id,"columns": ["id", "text"], "values": [[2, 3], ["two", "three"]]})
        )
        .await,
        json!(2)
    );
    assert_eq!(
        data(
            &engine,
            "table.upsert",
            json!({"table_id":id,"row":{"id":1,"text":"replacement"}})
        )
        .await,
        Value::Null
    );
    assert_eq!(
        data(
            &engine,
            "table.update",
            json!({"table_id":id,"key":1,"values":{"text":"updated"}})
        )
        .await,
        json!(true)
    );
    assert_eq!(
        data(&engine, "table.get", json!({"table_id":id,"key":1})).await,
        json!({"id":1,"text":"updated"})
    );
    assert_eq!(
        data(&engine, "table.get", json!({"table_id":id,"key":9})).await,
        Value::Null
    );
    assert_eq!(
        data(&engine, "table.delete", json!({"table_id":id,"key":3})).await,
        json!(true)
    );
    assert_eq!(
        data(&engine, "table.delete", json!({"table_id":id,"key":3})).await,
        json!(false)
    );
    assert_eq!(
        data(&engine, "table.drop", json!({"table_id":id})).await,
        Value::Null
    );
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn dispatch_preserves_errors_and_uncertain_publication() {
    let (engine, workers) = fixture().await;
    let table = data(&engine, "table.create", create("items")).await;
    let id = &table["id"];
    let duplicate = operation("table.create", create("items"));
    let expected = engine
        .create(match duplicate.clone() {
            Operation::Create(p) => p,
            _ => unreachable!(),
        })
        .await
        .unwrap_err();
    assert_eq!(engine.execute(duplicate).await.unwrap_err(), expected);
    assert_eq!(
        expected,
        ProtocolError::new(
            ErrorCode::Conflict,
            "table name already exists",
            Outcome::NotApplied
        )
    );
    let missing = operation("table.describe", json!({"name":"missing"}));
    assert!(!missing.is_mutation());
    assert_eq!(
        engine.execute(missing).await.unwrap_err(),
        ProtocolError::new(ErrorCode::NotFound, "table not found", Outcome::NotApplied)
    );
    let invalid = operation("table.get", json!({"table_id":id,"key":"wrong_type"}));
    let Operation::Get(payload) = invalid.clone() else {
        unreachable!()
    };
    let expected = engine.get(payload).await.unwrap_err();
    assert_eq!(expected.code, ErrorCode::ValidationError);
    assert_eq!(engine.execute(invalid).await.unwrap_err(), expected);
    engine
        .storage()
        .backend()
        .state
        .lock()
        .unwrap()
        .put_faults
        .insert(
            format!(
                "dispatch/{}",
                ObjectKey::table_head(serde_json::from_value(id.clone()).unwrap()).as_str()
            ),
            (StorageError::Ambiguous, false),
        );
    let insert = operation(
        "table.insert",
        json!({"table_id":id,"row":{"id":1,"text":"one"}}),
    );
    assert!(insert.is_mutation());
    let error = engine.execute(insert).await.unwrap_err();
    assert_eq!(
        error,
        ProtocolError::new(
            ErrorCode::OutcomeUnknown,
            "request outcome requires reconciliation",
            Outcome::Unknown
        )
    );
    workers.shutdown().await.unwrap();
}
