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
    // Hosted SDK qualification can opt in without requiring Python for every
    // cargo test. It exercises the real Python SDK over this live TCP listener.
    if let Some(python) = std::env::var_os("NABEDRA_JOIN_SDK_PYTHON") {
        let endpoint = format!("http://{address}");
        let sdk = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../orm/python/src");
        let output = nabedra_rt::task::spawn_blocking(move || {
            std::process::Command::new(python)
                .env("PYTHONPATH", sdk)
                .arg("-c")
                .arg(
                    r#"
import sys
from nabedra import Database
with Database(sys.argv[1], token="join-test", mode="olap") as db:
    left, right = db.table("a"), db.table("b")
    query = left.inner_join(right, left_on="k", right_on="k",
                            left_columns=["id"], right_columns=["id"])
    assert sorted(query.collect()) == [((1,), (1,)), ((1,), (2,)),
                                       ((2,), (1,)), ((2,), (2,))]
    assert len(query.limit(1).collect()) == 1
    grouped = left.inner_join(right, left_on="k", right_on="k",
                              group_by=[("right", "k")],
                              aggregates={"count": ("count",), "total": ("sum", "left", "id")})
    assert grouped.collect() == [{"key": [7], "values": {"count": 4, "total": 6}}]
"#,
                )
                .arg(endpoint)
                .output()
        })
        .await
        .unwrap()
        .unwrap();
        assert!(
            output.status.success(),
            "SDK over TCP failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    // Uncertain Create refusals that never reach storage must leave enough
    // admission capacity for the next healthy request in this process.
    body["right"]["table_id"] = json!(right);
    for _ in 0..40 {
        backend.inject(Rule::put(
            "table-control/join-pin-intents/",
            Fault::EmbeddedError,
        ));
        let (status, _) = request(&mut client, "join-test", &body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }
    let (status, result) = request(&mut client, "join-test", &body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        result["data"]["groups"],
        json!([{"key":[7],"values":{"count":"4","total":6}}])
    );

    // Fail the first release marker after the result owner has drained.
    // The healthy service must retry it without inferring an old owner died.
    body["right"]["table_id"] = json!(right);
    backend.inject(Rule::put(
        "table-control/pin-releases/",
        Fault::EmbeddedError,
    ));
    let (status, _) = request(&mut client, "join-test", &body).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    nabedra_rt::time::timeout(Duration::from_secs(8), async {
        while !engine
            .storage()
            .list_join_pin_intents(None, 1)
            .await
            .unwrap()
            .attempts
            .is_empty()
        {
            nabedra_rt::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let fired = backend.fired().len();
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
        while backend.fired().len() == fired {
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
async fn live_recovery_reaps_unconfirmed_join_intents() {
    const INTENTS: &str = "table-control/join-pin-intents/";
    let backend = SimObjectStore::new();
    let store = Storage::new(backend.clone(), Namespace::new("join_live_retry/").unwrap());
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(store, pool, "1 MiB".parse().unwrap());
    let fence = CatalogFence {
        run_id: Uuid::from_u128(17),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(fence, false)
        .await
        .unwrap();
    let left = table(&engine, "a").await;
    let right = table(&engine, "b").await;
    let store = engine.storage();
    let cleanup = JoinPinActivity::new();
    let owner = JoinPinOwner {
        request: Uuid::from_u128(3),
        incarnation: Uuid::from_u128(4),
        fence,
    };
    let request = serde_json::from_value(json!({
        "version": 1,
        "request_id": owner.request,
        "left": {"table_id": left, "key": "k"},
        "right": {"table_id": right, "key": "k"},
        "output": {"kind": "rows", "left_columns": ["id"], "right_columns": ["id"]},
    }))
    .unwrap();

    // Keep an unrelated live attempt even with identical owner metadata.
    let live_operation = cleanup.admit().unwrap();
    let live_pair = store
        .capture_join_pins_recorded(
            left,
            right,
            owner,
            |_| standalone_fence(store, fence),
            |attempt| live_operation.record(attempt),
        )
        .await
        .unwrap();
    let sweep = |after| recover_live_page(store, fence, owner.incarnation, &cleanup, after);
    for fault in [
        Fault::Status(404),
        Fault::LostResponse,
        Fault::DelayApply { steps: 1000 },
    ] {
        let lost = matches!(fault, Fault::LostResponse);
        let delayed = matches!(fault, Fault::DelayApply { .. });
        backend.inject(Rule::put(INTENTS, fault));
        if lost {
            backend.inject(Rule::get(INTENTS, Fault::Status(503)));
        }
        let operation = cleanup.admit().unwrap();
        assert!(
            run_scoped_recorded(
                store,
                engine.worker_pool(),
                owner,
                &request,
                None,
                |_| standalone_fence(store, fence),
                |attempt| operation.record(attempt),
            )
            .await
            .is_err()
        );
        assert!(operation.finish().is_empty());

        if delayed {
            for _ in 0..3 {
                assert_eq!(
                    store.list_join_pin_intents(None, 4).await.unwrap().attempts,
                    [live_pair.attempt()]
                );
                assert_eq!(sweep(None).await.unwrap(), None);
            }
            assert_eq!(backend.delayed_len(), 1);
            backend.apply_delayed();
        }
        if lost || delayed {
            let visible = store.list_join_pin_intents(None, 4).await.unwrap();
            assert_eq!(visible.attempts.len(), 2);
            assert_eq!(sweep(None).await.unwrap(), None);
        }
        assert_eq!(
            store.list_join_pin_intents(None, 4).await.unwrap().attempts,
            [live_pair.attempt()],
            "live retry must remove the failed request's exact intent; lost response: {lost}"
        );
        for (table, pin) in [(left, live_pair.left()), (right, live_pair.right())] {
            let head = store.load_table_head(table).await.unwrap();
            assert_eq!(head.reader_pins().collect::<Vec<_>>(), [pin.pin_id()]);
        }
    }

    let operation = cleanup.admit().unwrap();
    let result = run_scoped_recorded(
        store,
        engine.worker_pool(),
        owner,
        &request,
        None,
        |_| standalone_fence(store, fence),
        |attempt| operation.record(attempt),
    )
    .await
    .unwrap();
    assert_eq!(operation.finish().len(), 1);
    assert_eq!(result.status, StatusCode::OK);
    let response: Value = serde_json::from_slice(&result.body).unwrap();
    assert_eq!(response["data"]["rows"].as_array().unwrap().len(), 4);
    assert_eq!(live_operation.finish(), [live_pair.attempt()]);
    store
        .settle_join_pin_intent(live_pair.attempt(), |_| standalone_fence(store, fence))
        .await
        .unwrap();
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

#[tokio::test]
async fn full_collect_spills_an_oversized_build_without_smuggling_in_a_page() {
    use crate::config::WorkerResources;
    let store = Storage::new(
        SimObjectStore::new(),
        Namespace::new("join_spill_collect/").unwrap(),
    );
    let resources = WorkerResources {
        task_memory_limit_bytes: 16 << 20,
        max_threads: 2,
        ..WorkerResources::default()
    };
    let (pool, workers) =
        WorkerPool::start_with_resources(resources, tokio::runtime::Handle::current()).unwrap();
    let engine = Engine::new(store, pool, "32 KiB".parse().unwrap());
    let fence = CatalogFence {
        run_id: Uuid::from_u128(101),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(fence, false)
        .await
        .unwrap();
    let mut ids = Vec::new();
    let payload = "payload!".repeat(512);
    for (name, right) in [("spill_a", false), ("spill_b", true)] {
        let table = engine
            .create(CreatePayload {
                name: name.into(),
                schema: [
                    ("id".into(), ColumnType::Int64),
                    ("k".into(), ColumnType::Int64),
                    ("payload".into(), ColumnType::Utf8),
                ]
                .into(),
                key: "id".into(),
                format: TableFormat::Parquet,
                nullable_columns: Default::default(),
            })
            .await
            .unwrap();
        for start in (0..400).step_by(32) {
            let rows = (start..(start + 32).min(400))
                .map(|id: i64| {
                    let key = if right && id != 0 { id + 1000 } else { id };
                    [
                        ("id".into(), Scalar::Int64(id)),
                        ("k".into(), Scalar::Int64(key)),
                        ("payload".into(), Scalar::Utf8(payload.clone())),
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
        }
        ids.push(table.id);
    }

    let mut request = json!({
        "version": 1,
        "request_id": Uuid::from_u128(102),
        "left": {"table_id": ids[0], "key": "k"},
        "right": {"table_id": ids[1], "key": "k"},
        "output": {"kind":"rows", "left_columns":["payload"], "right_columns":["payload"]},
    });
    let parent =
        std::env::temp_dir().join(format!("join-spill-fixture-{}", nabedra_rt::ids::uuid_v4()));
    std::fs::create_dir(&parent).unwrap();
    let scratch = Scratch::new(&parent).unwrap();
    let store = engine.storage();
    let owner = JoinPinOwner {
        request: Uuid::from_u128(102),
        incarnation: Uuid::from_u128(103),
        fence,
    };
    let authorize = |_| standalone_fence(store, fence);
    let parsed = |value: &Value| parse_request(&serde_json::to_vec(value).unwrap()).unwrap();
    let no_scratch = run_scoped(
        store,
        engine.worker_pool(),
        owner,
        &parsed(&request),
        authorize,
    )
    .await
    .err()
    .expect("build exceeds memory without scratch");
    assert_eq!(no_scratch.code, ErrorCode::UnsupportedOperation);

    let result = run_scoped_with_spill(
        store,
        engine.worker_pool(),
        owner,
        &parsed(&request),
        Some(scratch.operation()),
        authorize,
    )
    .await
    .unwrap();
    assert_eq!(result.status, 200);
    let data: Value = serde_json::from_slice(&result.body).unwrap();
    assert_eq!(data["data"], json!({"rows":[[[payload],[payload]]]}));

    request["output"] = json!({
        "kind":"grouped",
        "columns":[{"side":"left","column":"payload"},{"side":"right","column":"payload"}],
        "aggregates":[{"fn":"count","label":"matched"}],
    });
    let result = run_scoped_with_spill(
        store,
        engine.worker_pool(),
        owner,
        &parsed(&request),
        Some(scratch.operation()),
        authorize,
    )
    .await
    .unwrap();
    assert_eq!(result.status, 200);
    let data: Value = serde_json::from_slice(&result.body).unwrap();
    assert_eq!(
        data["data"],
        json!({"groups":[{"key":[payload,payload],"values":{"matched":"1"}}]})
    );
    assert!(
        store
            .list_join_pin_intents(None, 1)
            .await
            .unwrap()
            .attempts
            .is_empty()
    );
    drop(scratch);
    remove_fixture_scratch(&parent);
    workers.shutdown().await.unwrap();
}

fn remove_fixture_scratch(parent: &std::path::Path) {
    let owned = parent.join(super::scratch::DIRECTORY);
    std::fs::remove_file(owned.join(super::scratch::LOCK)).unwrap();
    std::fs::remove_dir(&owned).unwrap();
    std::fs::remove_dir(parent).unwrap();
}

#[test]
fn local_scratch_recovery_requires_the_live_lock_and_preserves_unrelated_paths() {
    use std::{
        fs,
        io::Write,
        os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    };
    let parent = std::env::temp_dir().join(format!(
        "join-spill-lock-fixture-{}",
        nabedra_rt::ids::uuid_v4()
    ));
    fs::create_dir(&parent).unwrap();
    let unrelated = parent.join("unrelated");
    fs::write(&unrelated, b"preserve").unwrap();
    let first = super::scratch::ProcessScratch::acquire(&parent, 4).unwrap();
    let stale = first
        .path()
        .join(format!("nabedra-spool-{}", Uuid::from_u128(22)));
    fs::DirBuilder::new().mode(0o700).create(&stale).unwrap();
    let file = stale.join(Uuid::from_u128(23).to_string());
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&file)
        .unwrap()
        .write_all(b"old run")
        .unwrap();

    let blocked = super::scratch::ProcessScratch::acquire(&parent, 4)
        .err()
        .unwrap();
    assert_eq!(blocked.code, ErrorCode::Overloaded);
    assert_eq!(fs::read(&file).unwrap(), b"old run");
    let unexpected = stale.join("foreign");
    fs::write(&unexpected, b"never delete").unwrap();
    drop(first);
    assert!(super::scratch::ProcessScratch::acquire(&parent, 4).is_err());
    assert_eq!(fs::read(&file).unwrap(), b"old run");
    assert_eq!(fs::read(&unexpected).unwrap(), b"never delete");

    fs::remove_file(&unexpected).unwrap();
    let recovered = super::scratch::ProcessScratch::acquire(&parent, 4).unwrap();
    assert!(!stale.exists());
    assert_eq!(fs::read(&unrelated).unwrap(), b"preserve");
    drop(recovered);
    let manager = Scratch::new(&parent).unwrap();
    let operation = manager.operation();
    drop(manager);
    assert!(matches!(
        super::scratch::ProcessScratch::acquire(&parent, 4),
        Err(error) if error.code == ErrorCode::Overloaded
    ));
    drop(operation);
    drop(super::scratch::ProcessScratch::acquire(&parent, 4).unwrap());
    fs::remove_file(unrelated).unwrap();
    remove_fixture_scratch(&parent);
}
