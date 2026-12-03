use super::*;
use crate::{
    config::ExecutionConfig,
    executor::Executor,
    protocol::{BatchPayload, ColumnType, CreatePayload, Operation, Scalar, TableFormat},
    storage::{
        Namespace, ObjectKey,
        sim::{Fault, Rule, SimObjectStore},
    },
    worker_pool::WorkerPool,
};
use axum::http::{StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::num::NonZeroUsize;

async fn request(
    client: &mut http1::SendRequest<Full<Bytes>>,
    token: &str,
    json: &Value,
) -> (StatusCode, Value) {
    let request = axum::http::Request::builder()
        .method("POST")
        .uri(PATH)
        .header(header::HOST, "localhost")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(json.to_string())))
        .unwrap();
    let reply = client.send_request(request).await.unwrap();
    let (parts, body) = reply.into_parts();
    let bytes = body.collect().await.unwrap().to_bytes();
    (parts.status, serde_json::from_slice(&bytes).unwrap())
}

async fn table(engine: &Engine<SimObjectStore>, name: &str) -> Uuid {
    let owner = engine
        .create(CreatePayload {
            name: name.into(),
            schema: [
                ("id".into(), ColumnType::Int64),
                ("k".into(), ColumnType::Int64),
            ]
            .into(),
            key: "id".into(),
            format: TableFormat::Parquet,
            nullable_columns: Default::default(),
        })
        .await
        .unwrap();
    engine
        .execute(Operation::InsertMany(BatchPayload {
            table_id: owner.id,
            rows: (1..=2)
                .map(|id| {
                    [
                        ("id".into(), Scalar::Int64(id)),
                        ("k".into(), Scalar::Int64(7)),
                    ]
                    .into()
                })
                .collect(),
        }))
        .await
        .unwrap();
    owner.id
}

#[tokio::test]
async fn bearer_collect_returns_complete_raw_and_grouped_joins_through_http() {
    let backend = SimObjectStore::new();
    let store = Storage::new(backend.clone(), Namespace::new("join_http/").unwrap());
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(store, pool, "1 B".parse().unwrap());
    let executor = Executor::new(2, 1).unwrap();
    let frontend = Arc::new(crate::api::stream::Frontend::new().unwrap());
    let (app, queue_executor, queue) = crate::api::router_with_queue_startup(
        engine.clone(),
        executor.clone(),
        "join-test".into(),
        ExecutionConfig::default(),
        false,
        frontend,
    )
    .unwrap();
    queue.initialize(&engine).await.unwrap();
    let left = table(&engine, "a").await;
    let right = table(&engine, "b").await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = nabedra_rt::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let (mut client, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
    let connection = nabedra_rt::task::spawn(connection);

    let id = Uuid::from_u128(77);
    let mut body = json!({
        "version": 1,
        "request_id": id,
        "left": {"table_id": left, "key": "k"},
        "right": {"table_id": right, "key": "k"},
        "output": {"kind": "rows", "left_columns": ["id"], "right_columns": ["id"]},
    });
    let (status, _) = request(&mut client, "wrong", &body).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, result) = request(&mut client, "join-test", &body).await;
    assert_eq!(status, StatusCode::OK);
    let mut actual = result["data"]["rows"].as_array().unwrap().clone();
    actual.sort_by_key(|row| row.to_string());
    assert_eq!(
        actual,
        [
            json!([[1], [1]]),
            json!([[1], [2]]),
            json!([[2], [1]]),
            json!([[2], [2]]),
        ]
    );

    body["limit"] = json!(1);
    let (status, result) = request(&mut client, "join-test", &body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["data"]["rows"].as_array().unwrap().len(), 1);
    body["output"] = json!({
        "kind": "grouped", "columns": [{"side": "right", "column": "k"}],
        "aggregates": [
            {"fn": "count", "label": "count"},
            {"fn": "sum", "label": "total", "column": {"side": "left", "column": "id"}},
        ],
    });
    let (status, result) = request(&mut client, "join-test", &body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        result["data"]["groups"],
        json!([{"key":[7],"values":{"count":"4","total":6}}])
    );

    body["right"]["table_id"] = json!(Uuid::from_u128(500));
    let (status, result) = request(&mut client, "join-test", &body).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(result["error"]["code"], "not_found");

    assert!(
        engine
            .storage()
            .list_join_pin_intents(None, 1)
            .await
            .unwrap()
            .attempts
            .is_empty()
    );
    // Disconnect a real HTTP socket while the admitted owner has a durable
    // intent and a pin PUT in flight. Executor drain must wait for settlement.
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let witness = ObjectKey::table_head(left.min(right));
    backend.inject(Rule::put(
        &format!("join_http/{}", witness.as_str()),
        Fault::Hold(gate.clone()),
    ));
    body["right"]["table_id"] = json!(right);
    let pending = nabedra_rt::task::spawn(async move {
        let request = axum::http::Request::builder()
            .method("POST")
            .uri(PATH)
            .header(header::HOST, "localhost")
            .header(header::AUTHORIZATION, "Bearer join-test")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(body.to_string())))
            .unwrap();
        client.send_request(request).await
    });
    nabedra_rt::time::timeout(Duration::from_secs(5), async {
        while backend.fired().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        engine
            .storage()
            .list_join_pin_intents(None, 1)
            .await
            .unwrap()
            .attempts
            .len(),
        1
    );
    connection.abort();
    assert!(pending.await.unwrap().is_err());
    let drain = executor.drain();
    tokio::pin!(drain);
    assert!(
        nabedra_rt::time::timeout(Duration::from_millis(50), drain.as_mut())
            .await
            .is_err()
    );
    gate.add_permits(1);
    nabedra_rt::time::timeout(Duration::from_secs(5), drain.as_mut())
        .await
        .unwrap();
    assert!(
        engine
            .storage()
            .list_join_pin_intents(None, 1)
            .await
            .unwrap()
            .attempts
            .is_empty()
    );
    queue_executor.drain().await;
    server.abort();
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn cold_recovery_settles_only_older_run_intents() {
    let store = Storage::new(SimObjectStore::new(), Namespace::new("join_cold/").unwrap());
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(store, pool, "1 MiB".parse().unwrap());
    let old = CatalogFence {
        run_id: Uuid::from_u128(9),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(old, false)
        .await
        .unwrap();
    let left = table(&engine, "a").await;
    let right = table(&engine, "b").await;
    let store = engine.storage();
    let old_owner = JoinPinOwner {
        request: Uuid::from_u128(3),
        incarnation: Uuid::from_u128(4),
        fence: old,
    };
    let old_pair = store
        .capture_join_pins(left, right, old_owner, |_| standalone_fence(store, old))
        .await
        .unwrap();

    // The test owns the prior run, has never dispatched work with the old
    // pair, and can positively establish that the prior run cannot read it.
    let new = CatalogFence {
        run_id: Uuid::from_u128(10),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(new, true)
        .await
        .unwrap();
    let new_owner = JoinPinOwner {
        incarnation: Uuid::from_u128(5),
        fence: new,
        ..old_owner
    };
    let live_pair = store
        .capture_join_pins(left, right, new_owner, |_| standalone_fence(store, new))
        .await
        .unwrap();
    assert_eq!(recover_page(store, new, None).await.unwrap(), None);
    assert!(matches!(
        store.load_reader_pin(left, old_pair.left().pin_id()).await,
        Err(StorageError::NotFound)
    ));
    assert!(matches!(
        store
            .load_reader_pin(right, old_pair.right().pin_id())
            .await,
        Err(StorageError::NotFound)
    ));
    assert_eq!(
        store
            .list_join_pin_intents(None, 16)
            .await
            .unwrap()
            .attempts,
        [live_pair.attempt()]
    );
    assert!(
        store
            .load_reader_pin(left, live_pair.left().pin_id())
            .await
            .is_ok()
    );
    store
        .settle_join_pin_intent(live_pair.attempt(), |_| standalone_fence(store, new))
        .await
        .unwrap();
    workers.shutdown().await.unwrap();
}
