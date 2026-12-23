//! Measure ready frames and reservations at worker-state barriers.
use super::*;
use crate::{
    config::WorkerResources,
    partition_size::PartitionSize,
    storage::{
        CatalogFence, Download, FenceTransition, Namespace, ObjectAccessError, StorageError,
        SweepOutcome, VersionCursor, VersionPage, WriteCondition,
    },
    test_storage::{Fake, ReadGate},
    worker_pool::WorkerThreads,
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, AtomicU64};

const MIB: u64 = 1 << 20;

#[derive(Default)]
struct Store {
    inner: Fake,
    next_partition: std::sync::Mutex<Option<Arc<ReadGate>>>,
    denied: AtomicBool,
    unavailable: AtomicBool,
    lose_close_ack: AtomicBool,
    clock: AtomicU64,
    next_commit_ack: std::sync::Mutex<Option<Arc<ReadGate>>>,
}
impl ObjectStore for Store {
    async fn get(&self, key: &str) -> Result<Download, StorageError> {
        if key.ends_with(".parquet") {
            if self.denied.load(Ordering::Acquire) || self.unavailable.load(Ordering::Acquire) {
                return Err(StorageError::Unavailable);
            }
            let gate = self.next_partition.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
        }
        self.inner.get(key).await
    }

    async fn authorize_get(&self, key: &str) -> Result<(), ObjectAccessError> {
        if self.denied.load(Ordering::Acquire) {
            return Err(ObjectAccessError::Denied);
        }
        if self.unavailable.load(Ordering::Acquire) {
            return Err(ObjectAccessError::Storage(StorageError::Unavailable));
        }
        self.get(key)
            .await
            .map(drop)
            .map_err(ObjectAccessError::Storage)
    }

    async fn put(
        &self,
        key: &str,
        body: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        self.inner.put(key, body, condition).await
    }

    async fn list_versions(
        &self,
        prefix: &str,
        cursor: Option<&VersionCursor>,
        limit: usize,
    ) -> Result<VersionPage, StorageError> {
        self.inner.list_versions(prefix, cursor, limit).await
    }

    async fn delete_version(&self, key: &str, version: &str) -> Result<(), StorageError> {
        self.inner.delete_version(key, version).await
    }
}

async fn seeded() -> (Engine<Store>, WorkerThreads, Uuid, Uuid) {
    let storage = Storage::new(
        Store::default(),
        Namespace::new("stream-worker-test/").unwrap(),
    );
    let run = nabedra_rt::ids::uuid_v4();
    storage
        .initialize_table_namespace(
            CatalogFence {
                run_id: run,
                scheduler_term: 1,
            },
            None,
        )
        .await
        .unwrap();
    let resources = WorkerResources {
        max_threads: 1,
        memory_limit_bytes: 128 * MIB,
        task_memory_limit_bytes: 32 * MIB,
        control_memory_reserve_bytes: 16 * MIB,
    };
    let (pool, threads) =
        WorkerPool::start_with_resources(resources, tokio::runtime::Handle::current()).unwrap();
    let engine = Engine::new(storage, pool, PartitionSize::default());
    let table = operation(
        &engine,
        "table.create",
        json!({
            "name": "items", "columns": [["id", "int"], ["text", "text"]],
            "key": "id", "format": "parquet"
        }),
    )
    .await;
    let id = serde_json::from_value(table["id"].clone()).unwrap();
    let ids: Vec<_> = (0..16).collect();
    let texts: Vec<_> = ids.iter().map(|id| format!("row-{id}")).collect();
    operation(
        &engine,
        "table.insert_many",
        json!({"table_id": id, "columns": ["id", "text"], "values": [ids, texts]}),
    )
    .await;
    (engine, threads, run, id)
}

async fn operation(engine: &Engine<Store>, name: &str, payload: Value) -> Value {
    let request =
        json!({"request_id": nabedra_rt::ids::uuid_v4(), "operation": name, "payload": payload});
    let bytes = serde_json::to_vec(&request).unwrap();
    let namespace = engine.storage().load_table_namespace().await.unwrap();
    let result = engine
        .execute_table_request(&bytes, namespace.fence(), None)
        .await
        .unwrap();
    let value: Value = serde_json::from_slice(&result.body).unwrap();
    assert_eq!(result.status, 200, "{value}");
    value["data"].clone()
}

fn open(run: Uuid, table_id: Uuid, depth: u8) -> Open {
    Open {
        request_id: nabedra_rt::ids::uuid_v4(),
        expected_run_id: run,
        plan: serde_json::from_value(
            json!({"version": 2, "from": {"table": table_id, "columns": ["id", "text"]}, "steps": []}),
        )
        .unwrap(),
        batch_rows: 3,
        prefetch_batches: depth,
        format: wire::Format::Rows,
        drop_last: false,
        snapshot_id: None,
        shard: 0,
    }
}

#[tokio::test]
async fn renewable_stream_read_rechecks_protection_on_same_sequence_replay() {
    let (engine, _threads, run, table) = seeded().await;
    let local = Local::new();
    local.registry.set_run(run, false).unwrap();
    let driver = LocalDriver {
        registry: local.registry.clone(),
        changes: local.changes.clone(),
        engine: engine.clone(),
        run,
    };
    let authority = driver.authority().await.unwrap();
    let owner = driver.protection_owner(authority).unwrap();
    let open = open(run, table, 0);
    let pin = nabedra_rt::ids::uuid_v4();
    let initial = crate::storage::ProtectionEpoch {
        owner,
        generation: 1,
        deadline_ms: now_ms() + 120_000,
    };
    let captured = engine
        .storage()
        .admit_renewable_stream_pin(table, pin, initial)
        .await
        .unwrap();
    let scan = Arc::new(PinnedPlan {
        plan: open.plan.clone(),
        pins: vec![captured],
    });
    let (digest, body) = accepted_body(&open).unwrap();
    let id = nabedra_rt::ids::uuid_v4();
    let stream = Stream {
        opened: Opened {
            stream_id: id,
            run_id: run,
            prefetch_batches: 0,
            expires_at: u64::MAX,
        },
        batch_rows: open.batch_rows,
        format: open.format,
        drop_last: open.drop_last,
        first: Place::start(0, 1),
        checkpoint: None,
        configured_idle_ms: std::num::NonZeroU64::new(3_600_000),
        continued: false,
    };
    let entry = Entry {
        key: Key {
            scope: Scope::from_context(None).unwrap(),
            id: open.request_id,
        },
        run,
        version: Version::advance(None, authority.term).unwrap(),
        identity: digest,
        accepted_request: Some(body),
        context: None,
        scan: Some(scan),
        idle_at: stream.idle_deadline(now_ms()).unwrap(),
        kind: Kind::Stream(stream),
        closed_at: None,
    };
    commit_open(driver.clone(), authority, entry, None)
        .await
        .unwrap();
    let batch = || Request::Batch {
        run_id: run,
        stream_id: id,
        sequence: 0,
    };
    let Reply::Batch(first) = call(driver.clone(), batch(), None).await.unwrap() else {
        panic!("initial renewable demand did not return data");
    };
    let bytes = first.bytes.to_vec();
    drop(first);
    let renewed = crate::storage::ProtectionEpoch {
        generation: 2,
        deadline_ms: initial.deadline_ms + 120_000,
        ..initial
    };
    engine
        .storage()
        .advance_renewable_stream_pin(table, pin, initial, renewed)
        .await
        .unwrap();
    let Reply::Batch(replayed) = call(driver.clone(), batch(), None).await.unwrap() else {
        panic!("renewal changed replay framing");
    };
    assert_eq!(replayed.bytes.as_ref(), bytes);
    drop(replayed);
    let advanced = crate::storage::ProtectionEpoch {
        owner: crate::storage::StreamProtectionOwner {
            term: owner.term + 1,
            incarnation: nabedra_rt::ids::uuid_v4(),
            session: nabedra_rt::ids::uuid_v4(),
            ..owner
        },
        generation: 3,
        ..renewed
    };
    engine
        .storage()
        .advance_renewable_stream_pin(table, pin, renewed, advanced)
        .await
        .unwrap();
    assert!(matches!(
        call(driver, batch(), None).await,
        Err(Error::Protocol(error)) if error.code == ErrorCode::StorageUnavailable
    ));
}

async fn opened(local: &Local, engine: &Engine<Store>, run: Uuid, body: Open) -> Opened {
    let Reply::Opened(opened) = local.call(engine, run, Request::Open(body)).await.unwrap() else {
        panic!("stream did not open");
    };
    opened
}

fn request(opened: &Opened, sequence: u64) -> Request {
    Request::Batch {
        run_id: opened.run_id,
        stream_id: opened.stream_id,
        sequence,
    }
}

async fn settled(activity: &Activity) {
    nabedra_rt::time::timeout(Duration::from_secs(5), async {
        while activity.speculative.load(Ordering::Acquire) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("speculation did not settle");
}

fn ready(activity: &Activity) -> Vec<u64> {
    let cache = activity.cache.lock().unwrap();
    for ahead in cache.ahead.values() {
        assert!(
            ahead
                .output
                .bytes
                .as_ref()
                .is_some_and(|data| !data.is_empty())
        );
    }
    cache.ahead.keys().copied().collect()
}

fn code(error: Error) -> ErrorCode {
    match error {
        Error::Protocol(error) => error.code,
        Error::Stream(other) => panic!("unexpected stream error {other:?}"),
    }
}

#[tokio::test]
async fn st04_invalid_sequences_conflict_during_delivery() {
    let (engine, threads, run, table) = seeded().await;
    let local = Local::new();
    let opened = opened(&local, &engine, run, open(run, table, 0)).await;
    assert!(matches!(
        local.call(&engine, run, request(&opened, 0)).await.unwrap(),
        Reply::Batch(_)
    ));
    let Reply::Batch(delivery) = local.call(&engine, run, request(&opened, 1)).await.unwrap()
    else {
        panic!("second demand did not return a batch");
    };
    for sequence in [0, 3] {
        let error = local
            .call(&engine, run, request(&opened, sequence))
            .await
            .unwrap_err();
        assert_eq!(code(error), ErrorCode::Conflict, "sequence {sequence}");
    }
    let overlap = local
        .call(&engine, run, request(&opened, 1))
        .await
        .unwrap_err();
    assert_eq!(code(overlap), ErrorCode::Overloaded);
    let expected = delivery.bytes.to_vec();
    drop(delivery);
    let Reply::Batch(replay) = local.call(&engine, run, request(&opened, 1)).await.unwrap() else {
        panic!("retry did not return a batch");
    };
    assert_eq!(replay.bytes.as_ref(), expected.as_slice());
    drop(replay);
    drop(local);
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn st03_prefetch_window_and_egress_lifetime() {
    let (engine, threads, run, table) = seeded().await;
    let pool = engine.worker_pool();
    let baseline = pool.scheduler().usage()[0].2;
    let local = Local::new();
    let total_outputs = local.registry.outputs.available_permits();
    let total_speculative = local.registry.speculative_outputs.available_permits();
    for depth in 0..=2 {
        let body = open(run, table, depth);
        let key = Key {
            scope: Scope::from_context(None).unwrap(),
            id: body.request_id,
        };
        let opened = opened(&local, &engine, run, body).await;
        assert_eq!(opened.prefetch_batches, depth);
        let record = local.registry.get(&key).unwrap();
        let activity = record.activity.clone();
        drop(record);
        settled(&activity).await;
        let before_demand = ready(&activity);
        assert_eq!(before_demand, (0..u64::from(depth)).collect::<Vec<_>>());
        assert_eq!(
            total_speculative - local.registry.speculative_outputs.available_permits(),
            depth as usize
        );
        let Reply::Batch(delivery) = local.call(&engine, run, request(&opened, 0)).await.unwrap()
        else {
            panic!("first demand did not return a batch");
        };
        assert_eq!(
            serde_json::from_slice::<Value>(&delivery.bytes).unwrap(),
            json!({
                "columns": [["id", "int"], ["text", "text"]],
                "values": [[0, 1, 2], ["row-0", "row-1", "row-2"]]
            })
        );
        settled(&activity).await;
        assert_eq!(ready(&activity), (1..=u64::from(depth)).collect::<Vec<_>>());
        let (id, active_cpu, ready_bytes) = pool.scheduler().usage()[0];
        assert_eq!((id, active_cpu), (0, 0), "held transport must release CPU");
        assert!(ready_bytes > baseline && ready_bytes <= pool.resources().working_bytes());
        assert_eq!(
            total_outputs - local.registry.outputs.available_permits(),
            depth as usize + 1,
            "there can be one unacknowledged output and only the granted window"
        );
        let overlap = local
            .call(&engine, run, request(&opened, 0))
            .await
            .unwrap_err();
        assert_eq!(code(overlap), ErrorCode::Overloaded);
        assert_eq!(
            operation(&engine, "table.get", json!({"table_id": table, "key": 9})).await,
            json!({"id": 9, "text": "row-9"})
        );

        assert!(matches!(
            local
                .call(
                    &engine,
                    run,
                    Request::Close {
                        run_id: run,
                        stream_id: opened.stream_id
                    }
                )
                .await
                .unwrap(),
            Reply::Closed
        ));
        assert_eq!(
            local.registry.outputs.available_permits(),
            total_outputs - 1
        );
        assert!(ready(&activity).is_empty());
        drop(delivery);
        assert_eq!(local.registry.outputs.available_permits(), total_outputs);
        assert_eq!(
            local.registry.speculative_outputs.available_permits(),
            total_speculative
        );
        let tombstone = pool.scheduler().usage()[0].2 - baseline;
        assert!(tombstone > 0 && tombstone < ready_bytes - baseline);
        local.registry.reap(u64::MAX);
        assert_eq!(pool.scheduler().usage(), vec![(0, 0, baseline)]);
        eprintln!(
            "ST03 depth {depth}, ready memory {ready_bytes} bytes, tombstone {tombstone} bytes"
        );
    }
    drop(local);
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn st03_close_releases_in_progress_prefetch() {
    let (engine, threads, run, table) = seeded().await;
    let pool = engine.worker_pool();
    let baseline = pool.scheduler().usage()[0].2;
    let local = Local::new();
    let total_outputs = local.registry.outputs.available_permits();
    let gate = Arc::new(ReadGate::default());
    *engine.storage().backend().next_partition.lock().unwrap() = Some(gate.clone());
    let body = open(run, table, 2);
    let key = Key {
        scope: Scope::from_context(None).unwrap(),
        id: body.request_id,
    };
    let opened = opened(&local, &engine, run, body).await;
    let activity = local.registry.get(&key).unwrap().activity.clone();
    nabedra_rt::time::timeout(Duration::from_secs(5), gate.entered.acquire())
        .await
        .expect("open did not start lookahead before demand")
        .unwrap()
        .forget();
    assert!(ready(&activity).is_empty());
    let (_, cpu, in_progress) = pool.scheduler().usage()[0];
    assert_eq!(cpu, 0, "partition I/O held a compute slot");
    assert!(in_progress > baseline && in_progress <= pool.resources().working_bytes());
    assert_eq!(
        local.registry.outputs.available_permits(),
        total_outputs - 1
    );
    assert_eq!(
        operation(&engine, "table.get", json!({"table_id": table, "key": 9})).await,
        json!({"id": 9, "text": "row-9"})
    );
    let closed = {
        let closing = local.call(
            &engine,
            run,
            Request::Close {
                run_id: run,
                stream_id: opened.stream_id,
            },
        );
        tokio::pin!(closing);
        // Draining a local object read precedes release of the table pin.
        // Let the store finish the read once close has reached that barrier.
        tokio::select! {
            biased;
            _ = &mut closing => panic!("close released the active reader"),
            _ = std::future::ready(()) => {}
        }
        gate.release.add_permits(1);
        nabedra_rt::time::timeout(Duration::from_secs(5), closing)
            .await
            .expect("close did not finish after the active prefetch drained")
            .unwrap()
    };
    assert!(matches!(closed, Reply::Closed));
    settled(&activity).await;
    assert!(ready(&activity).is_empty());
    assert_eq!(local.registry.outputs.available_permits(), total_outputs);
    let expired = local
        .call(&engine, run, request(&opened, 0))
        .await
        .unwrap_err();
    assert_eq!(expired, Error::expired());
    local.registry.reap(u64::MAX);
    assert_eq!(pool.scheduler().usage(), vec![(0, 0, baseline)]);
    eprintln!("ST03 in-progress reserved {in_progress} bytes from {baseline} baseline");
    drop(local);
    threads.shutdown().await.unwrap();
}

fn managed(prefix: &str, secret: &str) -> RequestContext {
    serde_json::from_value(json!({
        "version": 1, "bucket": "test-streaming", "region": "us-east-1", "prefix": prefix,
        "credentials": {
            "access_key_id": "synthetic-key", "secret_access_key": secret,
            "session_token": null, "expires_at": null
        }
    }))
    .unwrap()
}

#[derive(Clone)]
struct GrantDriver(LocalDriver<Store>);
impl Driver for GrantDriver {
    type Store = Store;

    fn registry(&self) -> &Arc<Registry> {
        self.0.registry()
    }

    fn pool(&self) -> &WorkerPool {
        self.0.pool()
    }

    fn now(&self) -> u64 {
        let now = self
            .0
            .engine
            .storage()
            .backend()
            .clock
            .load(Ordering::Acquire);
        if now == 0 { now_ms() } else { now }
    }

    async fn authority(&self) -> Result<Authority, ProtocolError> {
        self.0.authority().await
    }

    async fn source(
        &self,
        context: Option<RequestContext>,
    ) -> Result<Source<Store>, ProtocolError> {
        context
            .ok_or_else(wire::unauthorized)?
            .validate(now_ms() / 1000)
            .map_err(|_| wire::unauthorized())?;
        self.0.source(None).await
    }

    async fn namespace(
        &self,
        source: &Source<Store>,
    ) -> Result<LoadedTableNamespace, ProtocolError> {
        self.0.namespace(source).await
    }

    async fn commit(
        &self,
        authority: Authority,
        entry: Entry,
        previous: Option<Version>,
        dependency: Option<Dependency>,
    ) -> Result<Arc<Stored>, Error> {
        let closing = entry.closed_at.is_some();
        let stored = self
            .0
            .commit(authority, entry, previous, dependency)
            .await?;
        let gate = self
            .0
            .engine
            .storage()
            .backend()
            .next_commit_ack
            .lock()
            .unwrap()
            .take();
        if let Some(gate) = gate {
            gate.entered.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
        }
        if closing
            && self
                .0
                .engine
                .storage()
                .backend()
                .lose_close_ack
                .swap(false, Ordering::AcqRel)
        {
            return Err(wire::unavailable().into());
        }
        Ok(stored)
    }
}

/// Waits until a thread of the worker asks the bucket for a file, with the answer still open.
async fn until_read_begins<T>(
    gate: &ReadGate,
    answer: std::pin::Pin<&mut impl Future<Output = T>>,
) {
    let begun = nabedra_rt::time::timeout(Duration::from_secs(5), gate.entered.acquire());
    tokio::select! {
        begun = begun => begun.expect("the file was not asked for").unwrap().forget(),
        _ = answer => panic!("the answer came without its file"),
    }
}

#[tokio::test]
async fn st04_blocked_stream_cannot_publish_after_hard_expiry() {
    let (engine, threads, run, table) = seeded().await;
    let local = Local::new();
    local.registry.set_run(run, false).unwrap();
    let driver = GrantDriver(LocalDriver {
        registry: local.registry.clone(),
        changes: local.changes.clone(),
        engine: engine.clone(),
        run,
    });
    let context = managed("stream-worker-test", "synthetic-secret");
    let ask = |request| call(driver.clone(), request, Some(context.clone()));
    let mut body = open(run, table, 0);
    let Reply::SnapshotOpened(snapshot) = ask(Request::OpenSnapshot(OpenSnapshot {
        request_id: nabedra_rt::ids::uuid_v4(),
        expected_run_id: run,
        plan: body.plan.clone(),
        shards: 1,
    }))
    .await
    .unwrap() else {
        panic!("snapshot did not open")
    };
    body.snapshot_id = Some(snapshot.snapshot_id);
    let Reply::Opened(opened) = ask(Request::Open(body.clone())).await.unwrap() else {
        panic!("stream did not attach")
    };
    assert_eq!(opened.expires_at, snapshot.expires_at);
    let Reply::Opened(reopened) = ask(Request::Open(body.clone())).await.unwrap() else {
        panic!("stream did not reopen")
    };
    assert_eq!(opened, reopened);
    let key = Key {
        scope: Scope::from_context(Some(&context)).unwrap(),
        id: body.request_id,
    };
    let record = local.registry.get(&key).unwrap();
    let pin = record.entry.scan.as_ref().unwrap().pins[0].pin_id();

    let storage = engine.storage();
    operation(&engine, "table.drop", json!({"table_id": table})).await;
    let gate = Arc::new(ReadGate::default());
    *storage.backend().next_partition.lock().unwrap() = Some(gate.clone());
    let batch = ask(request(&opened, 0));
    tokio::pin!(batch);
    until_read_begins(&gate, batch.as_mut()).await;

    storage
        .backend()
        .clock
        .store(opened.expires_at, Ordering::Release);
    assert_eq!(
        storage
            .sweep_retired_table_at(table, 128, opened.expires_at + 3_999)
            .await
            .unwrap(),
        SweepOutcome::Pinned
    );
    assert!(matches!(
        storage
            .sweep_retired_table_at(table, 128, opened.expires_at + 4_000)
            .await
            .unwrap(),
        SweepOutcome::Deleted(_)
    ));
    assert!(storage.stream_pin_is_sealed(table, pin).await.unwrap());
    assert_eq!(
        storage
            .begin_stream_pin_read(table, pin, 1, nabedra_rt::ids::uuid_v4())
            .await,
        Err(StorageError::NotFound)
    );
    gate.release.add_permits(1);
    assert_eq!(
        nabedra_rt::time::timeout(Duration::from_secs(5), &mut batch)
            .await
            .unwrap()
            .unwrap_err(),
        Error::expired()
    );
    assert!(local.registry.get(&key).unwrap().entry.version == record.entry.version);
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn st04_open_reply_rechecks_deadline_after_replica_wait() {
    let (engine, threads, run, table) = seeded().await;
    let local = Local::new();
    local.registry.set_run(run, false).unwrap();
    let driver = GrantDriver(LocalDriver {
        registry: local.registry.clone(),
        changes: local.changes.clone(),
        engine: engine.clone(),
        run,
    });
    let context = managed("stream-worker-test", "synthetic-secret");
    let body = OpenSnapshot {
        request_id: nabedra_rt::ids::uuid_v4(),
        expected_run_id: run,
        plan: open(run, table, 0).plan,
        shards: 1,
    };
    let key = Key {
        scope: Scope::from_context(Some(&context)).unwrap(),
        id: body.request_id,
    };
    let gate = Arc::new(ReadGate::default());
    let backend = engine.storage().backend();
    *backend.next_commit_ack.lock().unwrap() = Some(gate.clone());
    let reply = call(
        driver.clone(),
        Request::OpenSnapshot(body.clone()),
        Some(context.clone()),
    );
    tokio::pin!(reply);
    assert!(futures_util::poll!(&mut reply).is_pending());
    gate.entered
        .try_acquire()
        .expect("open did not reach replica wait")
        .forget();
    let record = local.registry.get(&key).unwrap();
    backend
        .clock
        .store(record.entry.hard_expires_at(), Ordering::Release);
    gate.release.add_permits(1);
    assert_eq!(reply.await.unwrap_err(), Error::expired());
    let pin = &record.entry.scan.as_ref().unwrap().pins[0];
    reclaim_expired(&driver, record.clone()).await.unwrap();
    // Closing on the faster clock must honor the same grace as expiry.
    let authority = driver.authority().await.unwrap();
    assert!(
        !release_stream_pin(&driver, authority, &record, pin, Some(&key))
            .await
            .unwrap()
    );
    assert!(
        !engine
            .storage()
            .stream_pin_is_sealed(table, pin.pin_id())
            .await
            .unwrap()
    );
    assert_eq!(
        call(driver, Request::OpenSnapshot(body), Some(context))
            .await
            .unwrap_err(),
        Error::expired()
    );
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn st04_retry_close_after_lost_replica_ack() {
    let (engine, threads, run, table) = seeded().await;
    let local = Local::new();
    local.registry.set_run(run, false).unwrap();
    let driver = GrantDriver(LocalDriver {
        registry: local.registry.clone(),
        changes: local.changes.clone(),
        engine: engine.clone(),
        run,
    });
    let context = managed("stream-worker-test", "synthetic-secret");
    let ask = |request| call(driver.clone(), request, Some(context.clone()));
    let Reply::Opened(opened) = ask(Request::Open(open(run, table, 0))).await.unwrap() else {
        panic!("stream did not open")
    };
    let close = || Request::Close {
        run_id: run,
        stream_id: opened.stream_id,
    };
    engine
        .storage()
        .backend()
        .lose_close_ack
        .store(true, Ordering::Release);
    assert!(
        matches!(ask(close()).await, Err(Error::Protocol(error)) if error.outcome == crate::protocol::Outcome::Unknown)
    );
    assert_eq!(
        ask(request(&opened, 0)).await.unwrap_err(),
        Error::expired()
    );
    assert!(matches!(ask(close()).await.unwrap(), Reply::Closed));
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn st04_managed_stream_rechecks_revoked_object_access() {
    let (engine, threads, run, table) = seeded().await;
    let local = Local::new();
    local.registry.set_run(run, false).unwrap();
    let driver = GrantDriver(LocalDriver {
        registry: local.registry.clone(),
        changes: local.changes.clone(),
        engine: engine.clone(),
        run,
    });
    let context = managed("stream-worker-test", "synthetic-secret");
    let ask = |request| call(driver.clone(), request, Some(context.clone()));
    let backend = engine.storage().backend();
    let denied = &backend.denied;
    let unavailable = &backend.unavailable;
    let scope = Scope::from_context(Some(&context)).unwrap();

    let mut body = open(run, table, 1);
    let Reply::SnapshotOpened(snapshot) = ask(Request::OpenSnapshot(OpenSnapshot {
        request_id: nabedra_rt::ids::uuid_v4(),
        expected_run_id: run,
        plan: body.plan.clone(),
        shards: 1,
    }))
    .await
    .unwrap() else {
        panic!("shared snapshot did not open");
    };
    body.snapshot_id = Some(snapshot.snapshot_id);
    let key = Key {
        scope: scope.clone(),
        id: body.request_id,
    };
    let Reply::Opened(prefetched) = ask(Request::Open(body)).await.unwrap() else {
        panic!("prefetched stream did not open");
    };
    let before = local.registry.get(&key).unwrap();
    settled(&before.activity).await;
    assert_eq!(ready(&before.activity), vec![0]);
    denied.store(true, Ordering::Release);
    assert_eq!(
        code(ask(request(&prefetched, 0)).await.unwrap_err()),
        ErrorCode::Unauthorized
    );
    assert!(local.registry.get(&key).unwrap().entry.eq(&before.entry));

    denied.store(false, Ordering::Release);
    let Reply::Batch(delivered) = ask(request(&prefetched, 0)).await.unwrap() else {
        panic!("first authorized batch was unavailable");
    };
    let original = delivered.bytes.to_vec();
    drop(delivered);
    let delivered_record = local.registry.get(&key).unwrap();
    settled(&delivered_record.activity).await;
    assert!(
        delivered_record
            .activity
            .cache
            .lock()
            .unwrap()
            .last
            .is_some()
    );
    unavailable.store(true, Ordering::Release);
    let failure = ask(request(&prefetched, 0)).await.unwrap_err();
    assert!(matches!(
        &failure,
        Error::Protocol(error) if retryable(error)
    ));
    assert_eq!(code(failure), ErrorCode::StorageUnavailable);
    assert!(
        local
            .registry
            .get(&key)
            .unwrap()
            .entry
            .eq(&delivered_record.entry)
    );
    unavailable.store(false, Ordering::Release);
    denied.store(true, Ordering::Release);
    assert_eq!(
        code(ask(request(&prefetched, 0)).await.unwrap_err()),
        ErrorCode::Unauthorized
    );
    assert!(
        local
            .registry
            .get(&key)
            .unwrap()
            .entry
            .eq(&delivered_record.entry)
    );
    denied.store(false, Ordering::Release);
    let Reply::Batch(replayed) = ask(request(&prefetched, 0)).await.unwrap() else {
        panic!("authorized replay was unavailable");
    };
    assert_eq!(replayed.bytes.as_ref(), original.as_slice());
    drop(replayed);

    let body = open(run, table, 0);
    let key = Key {
        scope,
        id: body.request_id,
    };
    let Reply::Opened(on_demand) = ask(Request::Open(body)).await.unwrap() else {
        panic!("on-demand stream did not open");
    };
    drop(ask(request(&on_demand, 0)).await.unwrap());
    let before = local.registry.get(&key).unwrap();
    assert!(before.activity.reader.lock().unwrap().is_some());
    denied.store(true, Ordering::Release);
    assert_eq!(
        code(ask(request(&on_demand, 1)).await.unwrap_err()),
        ErrorCode::Unauthorized
    );
    assert!(local.registry.get(&key).unwrap().entry.eq(&before.entry));
    denied.store(false, Ordering::Release);
    let Reply::Batch(successor) = ask(request(&on_demand, 1)).await.unwrap() else {
        panic!("authorized successor batch was unavailable");
    };
    let frame: Value = serde_json::from_slice(&successor.bytes).unwrap();
    assert_eq!(frame["values"][0][0], 3);
    drop(successor);
    drop(local);
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn st03_replica_byte_ceiling_and_expiry_release() {
    let (engine, threads, run, table) = seeded().await;
    let local = Local::new();
    let pool = engine.worker_pool();
    let body = open(run, table, 0);
    let key = Key {
        scope: Scope::from_context(None).unwrap(),
        id: body.request_id,
    };
    let _opened = opened(&local, &engine, run, body).await;
    let mut entry = local.registry.get(&key).unwrap().entry.clone();
    drop(local);
    let baseline = pool.scheduler().usage()[0].2;
    let registry = Registry::new();
    registry.set_run(run, false).unwrap();
    let context = managed("first/", "correct-secret");
    entry.key.scope = Scope::from_context(Some(&context)).unwrap();
    entry.context = Some(context);
    let expiry = entry.active_until();
    let now = expiry.saturating_sub(1);
    let id = match &entry.kind {
        Kind::Stream(stream) => stream.opened.stream_id,
        Kind::Snapshot(_) => unreachable!(),
    };
    let holder = registry
        .install(entry.clone(), Some(None), 9 * MIB, pool.scheduler(), now)
        .unwrap()
        .unwrap();
    assert!((pool.scheduler().usage()[0].2 - baseline) >= 9 * MIB);
    for other in [
        managed("other/", "correct-secret"),
        managed("first/", "different-secret"),
    ] {
        let foreign = Key {
            id,
            scope: Scope::from_context(Some(&other)).unwrap(),
        };
        match registry.handle(&foreign) {
            Err(error) => assert_eq!(code(error), ErrorCode::Unauthorized),
            Ok(_) => panic!("cross-scope handle was accepted"),
        }
    }
    let charged = pool.scheduler().usage()[0].2;
    let mut second = entry.clone();
    second.key.id = nabedra_rt::ids::uuid_v4();
    if let Kind::Stream(stream) = &mut second.kind {
        stream.opened.stream_id = nabedra_rt::ids::uuid_v4();
    }
    assert!(matches!(
        registry.install(second.clone(), Some(None), 8 * MIB, pool.scheduler(), now),
        Err(error) if error.code == ErrorCode::Overloaded
    ));
    assert!(registry.get(&second.key).is_none());
    assert_eq!(pool.scheduler().usage()[0].2, charged);

    drop(holder);
    registry.reap(expiry);
    // Expiration alone cannot free the replica's snapshot. Complete the
    // scheduler's durable release before compacting this replica.
    let pending = registry.expired_pin(None, expiry).unwrap();
    let pin = &pending.entry.scan.as_ref().unwrap().pins[0];
    engine
        .storage()
        .release_reader_pin(table, pin.pin_id())
        .await
        .unwrap();
    registry.forget_expired_pin(&pending.entry.key.scope, pin, expiry);
    drop(pending);
    let expired = registry.get(&entry.key).unwrap();
    assert!(expired.entry.scan.is_none() && !expired.entry.active(expiry));
    let tombstone = pool.scheduler().usage()[0].2 - baseline;
    assert!(tombstone > 0 && tombstone < MIB);
    drop(expired);
    second.idle_at = expiry + state::IDLE_MS;
    assert!(
        registry
            .install(second, Some(None), 8 * MIB, pool.scheduler(), expiry)
            .unwrap()
            .is_some()
    );
    registry.forget_expired_pin(
        &entry.key.scope,
        &entry.scan.as_ref().unwrap().pins[0],
        u64::MAX,
    );
    registry.reap(u64::MAX);
    assert_eq!(pool.scheduler().usage(), vec![(0, 0, baseline)]);
    threads.shutdown().await.unwrap();
}

#[tokio::test]
async fn st04_old_term_pin_release_waits_for_reads_and_resumes_after_failure() {
    old_term_pin_release(false).await;
}

#[tokio::test]
async fn st04_old_term_expiry_waits_for_reads_and_resumes_after_failure() {
    old_term_pin_release(true).await;
}

async fn old_term_pin_release(expire: bool) {
    let (engine, threads, run, table) = seeded().await;
    let old = Local::new();
    let new = Local::new();
    let body = open(run, table, 0);
    let key = Key {
        scope: Scope::from_context(None).unwrap(),
        id: body.request_id,
    };
    let opened = opened(&old, &engine, run, body).await;
    assert!(matches!(
        old.call(&engine, run, request(&opened, 0)).await.unwrap(),
        Reply::Batch(_)
    ));
    let checkpoint = old.registry.get(&key).unwrap();
    checkpoint.activity.reader.lock().unwrap().take();
    let pin = &checkpoint.entry.scan.as_ref().unwrap().pins[0];
    new.registry.set_run(run, false).unwrap();
    let mut recovered = checkpoint.entry.clone();
    if expire {
        recovered.idle_at = now_ms();
    }
    new.registry
        .install(
            recovered,
            None,
            record_bytes(&checkpoint.entry).unwrap(),
            engine.worker_pool().scheduler(),
            now_ms(),
        )
        .unwrap()
        .unwrap();

    let storage = engine.storage();
    operation(&engine, "table.drop", json!({"table_id": table})).await;
    let gate = Arc::new(ReadGate::default());
    *storage.backend().next_partition.lock().unwrap() = Some(gate.clone());
    let demand = old.call(&engine, run, request(&opened, 1));
    tokio::pin!(demand);
    until_read_begins(&gate, demand.as_mut()).await;

    let next = CatalogFence {
        run_id: run,
        scheduler_term: 2,
    };
    storage
        .freeze_table_namespace(pin.fence(), next, FenceTransition::Takeover)
        .await
        .unwrap();
    storage.recover_table_namespace(next).await.unwrap();
    if expire {
        let driver = LocalDriver {
            registry: new.registry.clone(),
            changes: new.changes.clone(),
            engine: engine.clone(),
            run,
        };
        let expired = new.registry.expired_pin(None, now_ms()).unwrap();
        reclaim_expired(&driver, expired).await.unwrap();
    } else {
        assert!(matches!(
            new.call(
                &engine,
                run,
                Request::Close {
                    run_id: run,
                    stream_id: opened.stream_id
                }
            )
            .await
            .unwrap(),
            Reply::Closed
        ));
    }
    assert_eq!(
        storage.sweep_retired_table(table, 128).await.unwrap(),
        SweepOutcome::Pinned
    );
    assert_eq!(
        storage
            .begin_stream_pin_read(table, pin.pin_id(), 1, nabedra_rt::ids::uuid_v4())
            .await,
        Err(StorageError::NotFound)
    );
    assert!(
        !storage
            .resume_reader_pin_release(table, pin.pin_id())
            .await
            .unwrap()
    );

    // Fail the first physical release after the reader drains. A fresh
    // maintenance pass must find the terminal fence and finish the release.
    let marker = format!(
        "stream-worker-test/table-control/pin-releases/{table}/{}.json",
        pin.pin_id()
    );
    storage
        .backend()
        .inner
        .state
        .lock()
        .unwrap()
        .put_faults
        .insert(marker, (StorageError::Unavailable, false));
    gate.release.add_permits(1);
    assert!(
        nabedra_rt::time::timeout(Duration::from_secs(5), &mut demand)
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(
        storage.sweep_retired_table(table, 128).await.unwrap(),
        SweepOutcome::Pinned
    );
    assert!(
        storage
            .resume_reader_pin_release(table, pin.pin_id())
            .await
            .unwrap()
    );
    assert!(
        matches!(storage.sweep_retired_table(table, 128).await.unwrap(), SweepOutcome::Deleted(n) if n > 0)
    );
    assert_eq!(
        storage.sweep_retired_table(table, 128).await.unwrap(),
        SweepOutcome::Empty
    );
    threads.shutdown().await.unwrap();
}
