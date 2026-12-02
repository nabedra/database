#![allow(clippy::disallowed_methods)] // integration tests drive real processes and real time; the phase 7 seam covers server/src
use axum::{Router, body::Body, http::Request};
use http_body_util::BodyExt;
use nabedra_database_server::{
    api::health,
    engine::Engine,
    storage::{Catalog, Namespace, Storage},
};
use nabedra_database_server::{
    partition_size::PartitionSize,
    worker_pool::{WorkerPool, WorkerThreads},
};
use std::num::NonZeroUsize;
use std::{sync::Arc, time::Duration};
use tower::ServiceExt;

#[path = "support/storage.rs"]
mod support;
use support::{Fake, ReadGate};

fn fixture() -> (Router, Engine<Fake>, WorkerThreads) {
    let storage = Storage::new(Fake::default(), Namespace::new("health/").unwrap());
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    (health::router(engine.clone()), engine, workers)
}

async fn status(app: Router, path: &str) -> u16 {
    let response = app
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status().as_u16();
    assert!(
        response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .is_empty()
    );
    status
}

#[tokio::test]
async fn live_needs_no_authentication_or_storage_access() {
    let (app, engine, workers) = fixture();
    engine.storage().backend().state.lock().unwrap().denied = true;
    assert_eq!(status(app, "/health/live").await, 200);
    {
        let state = engine.storage().backend().state.lock().unwrap();
        assert_eq!(state.gets, 0);
        assert_eq!(state.puts, 0);
    }
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn readiness_reads_fresh_validated_catalogs_without_writes() {
    let (app, engine, workers) = fixture();
    let fence = nabedra_database_server::storage::CatalogFence {
        run_id: uuid::Uuid::new_v4(),
        scheduler_term: 1,
    };
    let seed = Storage::new(Fake::default(), Namespace::new("health-seed/").unwrap());
    seed.initialize_table_namespace(fence, None).await.unwrap();
    let valid = seed.backend().state.lock().unwrap().objects["health-seed/catalog.json"]
        .0
        .clone();
    engine
        .storage()
        .backend()
        .state
        .lock()
        .unwrap()
        .objects
        .insert(
            "health/catalog.json".into(),
            (valid.clone(), "opaque".into()),
        );
    assert_eq!(status(app.clone(), "/health/ready").await, 200);
    // A valid older storage format is refused before serving.
    for bytes in [
        Catalog::empty().encode().unwrap(),
        nabedra_database_server::storage::ClusterCatalog::empty(fence, None)
            .unwrap()
            .encode()
            .unwrap(),
    ] {
        engine
            .storage()
            .backend()
            .state
            .lock()
            .unwrap()
            .objects
            .insert("health/catalog.json".into(), (bytes, "opaque".into()));
        assert_eq!(status(app.clone(), "/health/ready").await, 503);
    }
    engine
        .storage()
        .backend()
        .state
        .lock()
        .unwrap()
        .objects
        .insert(
            "health/catalog.json".into(),
            (valid.clone(), "opaque".into()),
        );
    engine
        .storage()
        .backend()
        .state
        .lock()
        .unwrap()
        .read_failure = true;
    assert_eq!(status(app.clone(), "/health/ready").await, 503);
    engine
        .storage()
        .backend()
        .state
        .lock()
        .unwrap()
        .read_failure = false;

    let mut unsupported: serde_json::Value = serde_json::from_slice(&valid).unwrap();
    unsupported["format_version"] = 3.into();
    for bytes in [serde_json::to_vec(&unsupported).unwrap(), b"{}".to_vec()] {
        engine
            .storage()
            .backend()
            .state
            .lock()
            .unwrap()
            .objects
            .insert("health/catalog.json".into(), (bytes, "opaque".into()));
        assert_eq!(status(app.clone(), "/health/ready").await, 503);
    }
    engine
        .storage()
        .backend()
        .state
        .lock()
        .unwrap()
        .objects
        .clear();
    assert_eq!(status(app.clone(), "/health/ready").await, 503);
    engine
        .storage()
        .backend()
        .state
        .lock()
        .unwrap()
        .objects
        .insert("health/catalog.json".into(), (valid, "opaque".into()));
    assert_eq!(status(app, "/health/ready").await, 200);
    {
        let state = engine.storage().backend().state.lock().unwrap();
        assert_eq!(state.gets, 8);
        assert_eq!(state.puts, 0);
        assert!(state.put_keys.is_empty());
    }
    workers.shutdown().await.unwrap();
}

#[tokio::test]
async fn readiness_times_out_a_gated_read_while_live_stays_available() {
    tokio::time::timeout(Duration::from_secs(7), async {
        let (app, engine, workers) = fixture();
        let gate = Arc::new(ReadGate::default());
        engine.storage().backend().state.lock().unwrap().read_gate = Some(gate.clone());
        let started = tokio::time::Instant::now();
        let ready = tokio::spawn(status(app.clone(), "/health/ready"));
        gate.entered.acquire().await.unwrap().forget();
        assert_eq!(status(app, "/health/live").await, 200);
        assert!(!ready.is_finished());
        assert_eq!(ready.await.unwrap(), 503);
        assert!(started.elapsed() >= Duration::from_secs(5));
        {
            let state = engine.storage().backend().state.lock().unwrap();
            assert_eq!(state.gets, 0);
            assert_eq!(state.puts, 0);
        }
        workers.shutdown().await.unwrap();
    })
    .await
    .expect("health read must finish within seven seconds");
}

#[allow(dead_code)]
fn test_fence() -> nabedra_database_server::storage::CatalogFence {
    nabedra_database_server::storage::CatalogFence {
        run_id: uuid::Uuid::from_u128(0xf3),
        scheduler_term: 1,
    }
}
/// A format 6 root holding a legacy-shaped table set, fenced by `test_fence`.
#[allow(dead_code)]
fn test_root(
    catalog: &nabedra_database_server::storage::Catalog,
) -> Result<
    nabedra_database_server::storage::ClusterCatalog,
    nabedra_database_server::storage::StorageError,
> {
    let mut root = nabedra_database_server::storage::ClusterCatalog::empty(test_fence(), None)?;
    root.revision = catalog.revision;
    root.commit_id = catalog.commit_id;
    root.tables = catalog.tables.clone();
    Ok(root)
}
/// Prepare under the base's own fence (every root is fenced).
#[allow(dead_code)]
fn prepare_test(
    base: nabedra_database_server::storage::LoadedClusterCatalog,
    tables: std::collections::BTreeMap<String, nabedra_database_server::storage::CatalogEntry>,
    decision: nabedra_database_server::storage::Decision,
) -> Result<
    nabedra_database_server::storage::PreparedPublication,
    nabedra_database_server::storage::StorageError,
> {
    let fence = base
        .catalog()
        .fence
        .ok_or(nabedra_database_server::storage::StorageError::InvalidCatalog)?;
    nabedra_database_server::storage::PreparedPublication::prepare_fenced(
        base, tables, decision, fence,
    )
}
