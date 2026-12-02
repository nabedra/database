//! U01/U02 and Q04-Q06 exercise the public queue routes with gated work.
#![allow(clippy::disallowed_methods)] // integration tests drive real processes and real time; the phase 7 seam covers server/src
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use http_body_util::BodyExt;
use nabedra_database_server::{
    api,
    config::ExecutionConfig,
    engine::Engine,
    executor::Executor,
    partition_size::PartitionSize,
    storage::{Namespace, ObjectKey, Storage},
    worker_pool::WorkerPool,
};
use serde_json::{Value, json};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use tower::ServiceExt;
use uuid::Uuid;
#[path = "support/storage.rs"]
mod support;
use support::{Fake, ReadGate};
async fn send(app: Router, path: &str, body: Option<Value>, token: &str) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(if body.is_some() { "POST" } else { "GET" })
        .uri(path)
        .header("authorization", format!("Bearer {token}"));
    let body = if let Some(value) = body {
        request = request.header("content-type", "application/json");
        Body::from(value.to_string())
    } else {
        Body::empty()
    };
    let response = app.oneshot(request.body(body).unwrap()).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}
fn create(id: Uuid, name: &str) -> Value {
    json!({"request_id":id,"operation":"table.create","payload":{"name":name,"schema":{"id":"int64"},"key":"id","format":"parquet"}})
}
fn gate_read(storage: &Storage<Fake>, namespace: &str, key: ObjectKey) -> Arc<ReadGate> {
    let gate = Arc::new(ReadGate::default());
    storage
        .backend()
        .state
        .lock()
        .unwrap()
        .read_gates
        .insert(format!("{namespace}{}", key.as_str()), gate.clone());
    gate
}
async fn wait_for_read(gate: &ReadGate) {
    tokio::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .expect("gated storage read must start")
        .unwrap()
        .forget();
}
async fn submit_paused_create(
    app: Router,
    storage: &Storage<Fake>,
    namespace: &str,
    id: Uuid,
    body: Value,
) -> (Value, Arc<ReadGate>) {
    // Admission checks for a binding before writing it. Pause that check
    // briefly to install a separate gate for the actor's read of the binding.
    let admission = gate_read(storage, namespace, ObjectKey::table_request(id));
    let submit = tokio::spawn(send(app, "/v1/requests", Some(body), "test-token"));
    wait_for_read(&admission).await;
    let actor = gate_read(storage, namespace, ObjectKey::table_request(id));
    admission.release.add_permits(1);
    let (status, receipt) = tokio::time::timeout(Duration::from_secs(5), submit)
        .await
        .expect("submission must finish while the actor is paused")
        .unwrap();
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    wait_for_read(&actor).await;
    (receipt, actor)
}
async fn terminal(app: Router, path: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (status, value) = send(app.clone(), path, None, "test-token").await;
            assert_eq!(status, 200);
            if matches!(
                value["state"].as_str(),
                Some("succeeded" | "failed" | "abandoned")
            ) {
                break value;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn q02_q04_f03_task_admission_precedes_acceptance_and_actor_memory_survives_disconnect() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let namespace = "actor-admission/";
        let storage = Storage::new(Fake::default(), Namespace::new(namespace).unwrap());
        let (pool, threads) = WorkerPool::start(
            NonZeroUsize::new(1).unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let engine = Engine::new(storage, pool.clone(), PartitionSize::default());
        let mut config = ExecutionConfig::default();
        config.max_pending_requests = 1;
        let ingress = Executor::new(1, 0).unwrap();
        let (app, tasks) = api::router_configured(
            engine.clone(),
            ingress.clone(),
            "test-token".into(),
            config,
            false,
        )
        .unwrap();
        let base = pool.scheduler().usage()[0].2;
        // Hold the same internal admission that a just-settled task retains
        // before Executor releases its guard. CPU and queue count are free.
        let settlement = tasks.try_admit().unwrap();
        let id = Uuid::new_v4();
        let body = create(id, "exactly_once");
        let (status, rejected) = send(
            app.clone(),
            "/v1/requests",
            Some(body.clone()),
            "test-token",
        )
        .await;
        assert_eq!(status, 429);
        assert_eq!(rejected["error"]["code"], "overloaded");
        let run = engine
            .storage()
            .load_table_namespace()
            .await
            .unwrap()
            .fence()
            .run_id;
        let path = format!("/v1/requests/{run}/{id}");
        assert_eq!(
            send(app.clone(), &path, None, "test-token").await.0,
            404,
            "no unowned accepted/proposed identity may remain"
        );
        assert_eq!(pool.scheduler().usage()[0].2, base);
        drop(settlement);
        let pending_base = pool.scheduler().usage()[0].2;
        let (accepted, actor) = submit_paused_create(
            app.clone(),
            engine.storage(),
            namespace,
            id,
            body.clone(),
        )
        .await;
        assert_eq!(accepted["run_id"], run.to_string());
        drop(accepted);
        assert!(
            pool.scheduler().usage()[0].2 > pending_base,
            "pending actor request/catalog/result buffers need their own charge"
        );
        let transport = tokio::spawn(send(
            app.clone(),
            "/v1/operations",
            Some(body),
            "test-token",
        ));
        while ingress.try_admit().is_ok() {
            tokio::task::yield_now().await;
        }
        transport.abort();
        assert!(transport.await.unwrap_err().is_cancelled());
        assert!(
            pool.scheduler().usage()[0].2 > pending_base,
            "disconnect must retain actor ownership"
        );
        actor.release.add_permits(1);
        assert_eq!(terminal(app.clone(), &path).await["state"], "succeeded");
        tasks.drain().await;
        ingress.drain().await;
        assert_eq!(engine.list().await.unwrap().len(), 1);
        assert_eq!(pool.scheduler().usage(), vec![(0, 0, base)]);
        threads.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn q04_q05_u01_accepted_work_outlives_its_transport_and_deduplicates() {
    let namespace = "queued-api/";
    let storage = Storage::new(Fake::default(), Namespace::new(namespace).unwrap());
    let (pool, threads) = WorkerPool::start(
        NonZeroUsize::new(1).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    let (app, tasks) = api::router_configured(
        engine.clone(),
        Executor::new(4, 4).unwrap(),
        "test-token".into(),
        ExecutionConfig::default(),
        false,
    )
    .unwrap();
    let id = Uuid::new_v4();
    let body = create(id, "items");
    let (receipt, actor) = submit_paused_create(
        app.clone(),
        engine.storage(),
        namespace,
        id,
        body.clone(),
    )
    .await;
    let path = format!(
        "/v1/requests/{}/{}",
        receipt["run_id"].as_str().unwrap(),
        id
    );
    let (status, pending) = send(app.clone(), &path, None, "test-token").await;
    assert_eq!(status, 200);
    assert!(matches!(
        pending["state"].as_str(),
        Some("queued" | "running")
    ));
    let (status, duplicate) = send(app.clone(), "/v1/requests", Some(body), "test-token").await;
    assert_eq!(status, 202);
    assert_eq!(duplicate["run_id"], receipt["run_id"]);
    let (status, conflict) = send(
        app.clone(),
        "/v1/requests",
        Some(create(id, "other")),
        "test-token",
    )
    .await;
    assert_eq!(status, 409);
    assert_eq!(conflict["error"]["code"], "conflict");
    let (status, _) = send(app.clone(), &path, None, "different-scope").await;
    assert_eq!(status, 401);
    actor.release.add_permits(1);
    let done = terminal(app, &path).await;
    assert_eq!(done["state"], "succeeded");
    assert_eq!(done["result"]["name"], "items");
    let tables = engine.list().await.unwrap();
    assert_eq!(tables.len(), 1);
    assert_eq!(tables[0].name, "items");
    let head = engine
        .storage()
        .load_table_head(tables[0].id)
        .await
        .unwrap();
    let decision = engine.table_decision(id, None).await.unwrap().unwrap();
    assert_eq!(head.decision_head(), Some(decision.id));
    tasks.stop_accepting();
    tasks.drain().await;
    threads.shutdown().await.unwrap();
}
#[tokio::test]
async fn q06_r04_receipts_reconcile_commits_and_expired_reads_are_explicit() {
    let storage = Storage::new(Fake::default(), Namespace::new("cold-queue/").unwrap());
    let (pool, threads) = WorkerPool::start(
        NonZeroUsize::new(1).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    let mut execution = ExecutionConfig::default();
    execution.result_retention_ms = 100;
    let (app, tasks) = api::router_configured(
        engine.clone(),
        Executor::new(4, 4).unwrap(),
        "test-token".into(),
        execution.clone(),
        false,
    )
    .unwrap();
    let mutation = Uuid::new_v4();
    let (_, receipt) = send(
        app.clone(),
        "/v1/requests",
        Some(create(mutation, "durable")),
        "test-token",
    )
    .await;
    let run = receipt["run_id"].as_str().unwrap();
    let path = format!("/v1/requests/{run}/{mutation}");
    assert_eq!(terminal(app.clone(), &path).await["state"], "succeeded");
    let read = Uuid::new_v4();
    let (_, r) = send(
        app.clone(),
        "/v1/requests",
        Some(json!({"request_id":read,"operation":"table.list","payload":{}})),
        "test-token",
    )
    .await;
    let read_path = format!("/v1/requests/{}/{read}", r["run_id"].as_str().unwrap());
    assert_eq!(
        terminal(app.clone(), &read_path).await["state"],
        "succeeded"
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    let (status, value) = send(app, &read_path, None, "test-token").await;
    assert_eq!(status, 404);
    assert!(
        value["error"]["message"]
            .as_str()
            .unwrap()
            .contains("expired")
    );
    tasks.stop_accepting();
    tasks.drain().await;
    let (new, tasks) = api::router_configured(
        engine.clone(),
        Executor::new(4, 4).unwrap(),
        "test-token".into(),
        execution,
        true,
    )
    .unwrap();
    let (status, committed) = send(new.clone(), &path, None, "test-token").await;
    assert_eq!(status, 200);
    assert_eq!(committed["state"], "succeeded");
    let (status, abandoned) = send(new, &read_path, None, "test-token").await;
    assert_eq!(status, 200);
    assert_eq!(abandoned["state"], "abandoned");
    assert!(abandoned["result"].is_null());
    assert_eq!(engine.list().await.unwrap().len(), 1);
    tasks.stop_accepting();
    tasks.drain().await;
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn t06_replays_create_conflict_and_drop_after_standalone_cold_start() {
    let storage = Storage::new(Fake::default(), Namespace::new("create-replay/").unwrap());
    let (pool, threads) = WorkerPool::start(
        NonZeroUsize::new(1).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    let start = |cold_start| {
        api::router_configured(
            engine.clone(),
            Executor::new(4, 4).unwrap(),
            "test-token".into(),
            ExecutionConfig::default(),
            cold_start,
        )
        .unwrap()
    };
    let (app, tasks) = start(false);
    let first = create(Uuid::new_v4(), "replay_name");
    let rejected = create(Uuid::new_v4(), "replay_name");
    let operation = "/v1/operations";
    let (status, created) = send(app.clone(), operation, Some(first.clone()), "test-token").await;
    assert_eq!(status, 200);
    let original_table = created["data"]["id"].clone();
    let (status, conflict) =
        send(app.clone(), operation, Some(rejected.clone()), "test-token").await;
    assert_eq!(status, 409);
    let drop = json!({"request_id":Uuid::new_v4(),"operation":"table.drop",
                      "payload":{"table_id":original_table}});
    let (status, dropped) = send(app, operation, Some(drop.clone()), "test-token").await;
    assert_eq!(status, 200);
    let fence = engine
        .storage()
        .load_table_namespace()
        .await
        .unwrap()
        .fence();
    tasks.stop_accepting();
    tasks.drain().await;

    let (app, tasks) = start(true);
    let receipt_path = format!(
        "/v1/requests/{}/{}",
        fence.run_id,
        rejected["request_id"].as_str().unwrap()
    );
    let (status, receipt) = send(app.clone(), &receipt_path, None, "test-token").await;
    assert_eq!(status, 200);
    assert_eq!(receipt["state"], "failed");
    assert_eq!(receipt["error"], conflict["error"]);
    assert_eq!(
        send(app.clone(), operation, Some(rejected), "test-token").await,
        (StatusCode::CONFLICT, conflict)
    );

    let (status, replacement) = send(
        app.clone(),
        operation,
        Some(create(Uuid::new_v4(), "replay_name")),
        "test-token",
    )
    .await;
    assert_eq!(status, 200);
    assert_ne!(replacement["data"]["id"], original_table);
    assert_eq!(
        send(app.clone(), operation, Some(first), "test-token").await,
        (StatusCode::OK, created)
    );
    assert_eq!(
        send(app, operation, Some(drop), "test-token").await,
        (StatusCode::OK, dropped)
    );
    assert_eq!(
        engine.list().await.unwrap()[0].id.to_string(),
        replacement["data"]["id"]
    );
    tasks.stop_accepting();
    tasks.drain().await;
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn r05_cold_fence_prevents_a_paused_local_read_from_settling_as_success() {
    let namespace = "fenced-read/";
    let storage = Storage::new(Fake::default(), Namespace::new(namespace).unwrap());
    let (pool, threads) = WorkerPool::start(
        NonZeroUsize::new(1).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    let (app, tasks) = api::router_configured(
        engine.clone(),
        Executor::new(4, 4).unwrap(),
        "test-token".into(),
        ExecutionConfig::default(),
        false,
    )
    .unwrap();
    let (status, created) = send(
        app.clone(),
        "/v1/operations",
        Some(create(Uuid::new_v4(), "items")),
        "test-token",
    )
    .await;
    assert_eq!(status, 200);
    let table: Uuid = serde_json::from_value(created["data"]["id"].clone()).unwrap();
    let (status, _) = send(
        app.clone(),
        "/v1/operations",
        Some(json!({
            "request_id": Uuid::new_v4(), "operation": "table.insert",
            "payload": {"table_id": table, "row": {"id": 1}}
        })),
        "test-token",
    )
    .await;
    assert_eq!(status, 200);
    let head = engine
        .storage()
        .load_table_head(table)
        .await
        .unwrap();
    let read = gate_read(
        engine.storage(),
        namespace,
        ObjectKey::range_index_page(table, head.snapshot().index.root.as_bytes()),
    );
    let id = Uuid::new_v4();
    let (status, receipt) = send(
        app.clone(),
        "/v1/requests",
        Some(json!({"request_id":id,"operation":"table.get","payload":{"table_id":table,"key":1}})),
        "test-token",
    )
    .await;
    assert_eq!(status, 202);
    let path = format!("/v1/requests/{}/{id}", receipt["run_id"].as_str().unwrap());
    wait_for_read(&read).await;
    let (status, running) = send(app.clone(), &path, None, "test-token").await;
    assert_eq!(status, 200);
    assert_eq!(running["state"], "running");
    let (new, new_tasks) = api::router_configured(
        engine.clone(),
        Executor::new(4, 4).unwrap(),
        "test-token".into(),
        ExecutionConfig::default(),
        true,
    )
    .unwrap();
    let (status, abandoned) = send(new, &path, None, "test-token").await;
    assert_eq!(status, 200);
    assert_eq!(abandoned["state"], "abandoned");
    assert!(abandoned["result"].is_null());
    let (status, _) = send(app.clone(), &path, None, "test-token").await;
    assert_eq!(status, 503);
    read.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5), tasks.drain())
        .await
        .expect("fenced read must settle after release");
    let old = terminal(app, &path).await;
    assert_eq!(old["state"], "failed");
    assert_eq!(old["error"]["code"], "outcome_unknown");
    assert_eq!(old["error"]["outcome"], "unknown");
    assert!(old["result"].is_null());
    new_tasks.stop_accepting();
    new_tasks.drain().await;
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn a01_local_fixed_worker_explicitly_rejects_provisioning_without_changing_work() {
    let storage = Storage::new(
        Fake::default(),
        Namespace::new("manual-capability/").unwrap(),
    );
    let (pool, threads) = WorkerPool::start(
        NonZeroUsize::new(1).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    let (app, tasks) = api::router_configured(
        engine,
        Executor::new(2, 0).unwrap(),
        "test-token".into(),
        ExecutionConfig::default(),
        false,
    )
    .unwrap();
    let body = json!({"request_id":Uuid::new_v4(),"operation":"cluster.autoscale","payload":{"min_nodes":1,"max_nodes":2}});
    let (status, error) = send(
        app.clone(),
        "/v1/cluster/operations",
        Some(body.clone()),
        "invalid",
    )
    .await;
    assert_eq!(status, 401);
    assert_eq!(error["error"]["code"], "unauthorized");
    let (status, error) = send(
        app.clone(),
        "/v1/cluster/operations",
        Some(body),
        "test-token",
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(error["error"]["code"], "unsupported_capability");
    assert_eq!(error["error"]["outcome"], "not_applied");
    let id = Uuid::new_v4();
    let (status, receipt) = send(
        app.clone(),
        "/v1/requests",
        Some(create(id, "after_unsupported")),
        "test-token",
    )
    .await;
    assert_eq!(status, 202);
    let path = format!(
        "/v1/requests/{}/{}",
        receipt["run_id"].as_str().unwrap(),
        id
    );
    assert_eq!(terminal(app, &path).await["state"], "succeeded");
    tasks.stop_accepting();
    tasks.drain().await;
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn q06_collect_must_fit_the_same_receipt_budget_on_both_routes() {
    use nabedra_database_server::protocol::MAX_BODY_BYTES;

    let storage = Storage::new(Fake::default(), Namespace::new("receipt-budget/").unwrap());
    let (pool, threads) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    let (app, tasks) = api::router_configured(
        engine,
        Executor::new(4, 4).unwrap(),
        "test-token".into(),
        ExecutionConfig::default(),
        false,
    )
    .unwrap();
    let operations = "/v1/operations";
    let receipts = "/v1/requests";
    let token = "test-token";
    let (status, created) = send(
        app.clone(),
        operations,
        Some(
            json!({"request_id":Uuid::new_v4(),"operation":"table.create",
            "payload":{"name":"items","schema":{"id":"int64","payload":"utf8"},
                       "key":"id","format":"parquet"}}),
        ),
        token,
    )
    .await;
    assert_eq!(status, 200, "{created}");
    let table_id = &created["data"]["id"];
    let id = Uuid::new_v4();
    let run = Uuid::new_v4();
    let data = json!([{"payload":""},{"payload":""}]);
    let response_bytes = serde_json::to_vec(&json!({"request_id":id,"data":data}))
        .unwrap()
        .len();
    let receipt_bytes = serde_json::to_vec(&json!({"request_id":id,"run_id":run,
        "state":"succeeded","result":data,"error":null}))
    .unwrap()
    .len();
    let query = |request_id| {
        json!({"request_id":request_id,"operation":"query.collect",
        "payload":{"table_id":table_id,"query":{"select":["payload"],"filter":null,
                                               "group_by":null,"aggregates":null,
                                               "order_by":null,"limit":null}}})
    };
    let write = |operation, row, bytes| {
        json!({"request_id":Uuid::new_v4(),"operation":operation,
        "payload":{"table_id":table_id,"row":{"id":row,"payload":"x".repeat(bytes)}}})
    };
    let half = MAX_BODY_BYTES / 2;
    assert_eq!(
        send(
            app.clone(),
            operations,
            Some(write("table.insert", 1, half)),
            token
        )
        .await
        .0,
        200,
    );
    assert_eq!(
        send(
            app.clone(),
            operations,
            Some(write("table.insert", 2, half - receipt_bytes)),
            token
        )
        .await
        .0,
        200,
    );

    for (path, receipt) in [(operations, false), (receipts, true)] {
        let (status, value) = send(app.clone(), path, Some(query(Uuid::new_v4())), token).await;
        if receipt {
            assert_eq!(status, 202);
            let path = format!(
                "/v1/requests/{}/{}",
                value["run_id"].as_str().unwrap(),
                value["request_id"].as_str().unwrap()
            );
            let value = terminal(app.clone(), &path).await;
            assert_eq!(value["state"], "succeeded");
            assert_eq!(serde_json::to_vec(&value).unwrap().len(), MAX_BODY_BYTES);
        } else {
            assert_eq!(status, 200);
            assert_eq!(
                serde_json::to_vec(&value).unwrap().len(),
                MAX_BODY_BYTES - (receipt_bytes - response_bytes)
            );
        }
    }

    assert_eq!(
        send(
            app.clone(),
            operations,
            Some(write("table.upsert", 2, half - response_bytes)),
            token
        )
        .await
        .0,
        200,
    );
    let (status, error) = send(app.clone(), operations, Some(query(Uuid::new_v4())), token).await;
    assert_eq!(status, 413);
    assert_eq!(error["error"]["code"], "limit_exceeded");
    let (status, value) = send(app.clone(), receipts, Some(query(Uuid::new_v4())), token).await;
    assert_eq!(status, 202);
    let path = format!(
        "/v1/requests/{}/{}",
        value["run_id"].as_str().unwrap(),
        value["request_id"].as_str().unwrap()
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (status, value) = send(app.clone(), &path, None, token).await;
            if status == 200 && matches!(value["state"].as_str(), Some("queued" | "running")) {
                tokio::time::sleep(Duration::from_millis(10)).await;
                continue;
            }
            assert_eq!(status, 413);
            assert_eq!(value["error"]["code"], "limit_exceeded");
            assert_eq!(value["error"]["outcome"], "not_applied");
            break;
        }
    })
    .await
    .unwrap();
    tasks.drain().await;
    threads.shutdown().await.unwrap();
}
