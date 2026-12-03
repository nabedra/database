use super::*;
use crate::storage::{Download, KeyPage, VersionCursor, VersionPage, join_pins::JoinPinOwner};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Semaphore;

fn owner() -> JoinPinOwner {
    JoinPinOwner {
        request: id(300),
        incarnation: id(301),
        fence: fence(1),
    }
}

async fn authorize(recorded: JoinPinOwner) -> Result<(), StorageError> {
    assert_eq!(recorded, owner());
    Ok(())
}

async fn tables(store: &Storage<SimObjectStore>) -> (Uuid, Uuid) {
    let a = id(10);
    let b = id(11);
    store
        .initialize_table_namespace(fence(1), None)
        .await
        .unwrap();
    reserve(store, fence(1), a, "a", 100).await;
    reserve(store, fence(1), b, "b", 101).await;
    store.finish_table_create(fence(1), a, "a").await.unwrap();
    store.finish_table_create(fence(1), b, "b").await.unwrap();
    (a, b)
}

async fn add_column(store: &Storage<SimObjectStore>, table: Uuid, request: u128) -> TableSnapshot {
    let head = store.load_table_head(table).await.unwrap();
    let mut snapshot = head.snapshot().clone();
    snapshot
        .descriptor
        .schema
        .insert("v".into(), ColumnType::Int64);
    snapshot.descriptor.nullable_columns.insert("v".into());
    snapshot.descriptor.column_ids.insert("v".into(), 2);
    snapshot.last_column_id = 2;
    let add = decision(
        request + 500,
        request,
        Some(&head),
        "table.add_column",
        json!({"table_id": table, "column": "v", "type": "int64"}),
    );
    alter(store, head, add, snapshot.clone()).await;
    snapshot
}

/// Schedule a writer exactly between the first witness observation and the
/// other table's pin. All operations still use Storage and its real CAS paths.
struct HoldSecondHeadRead {
    backend: SimObjectStore,
    target: String,
    reads: AtomicUsize,
    waiting: Arc<Semaphore>,
    resume: Arc<Semaphore>,
}

impl ObjectStore for HoldSecondHeadRead {
    async fn get(&self, path: &str) -> Result<Download, StorageError> {
        if path == self.target && self.reads.fetch_add(1, Ordering::Relaxed) == 1 {
            self.waiting.add_permits(1);
            self.resume.acquire().await.unwrap().forget();
        }
        self.backend.get(path).await
    }

    async fn put(
        &self,
        path: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        self.backend.put(path, bytes, condition).await
    }

    async fn list_keys(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<KeyPage, StorageError> {
        self.backend.list_keys(prefix, after, limit).await
    }

    async fn list_versions(
        &self,
        prefix: &str,
        cursor: Option<&VersionCursor>,
        limit: usize,
    ) -> Result<VersionPage, StorageError> {
        self.backend.list_versions(prefix, cursor, limit).await
    }

    async fn delete_version(&self, path: &str, version: &str) -> Result<(), StorageError> {
        self.backend.delete_version(path, version).await
    }
}

#[tokio::test]
async fn rejects_impossible_cut_and_retries_with_fresh_pins_in_request_order() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    let (a, b) = tables(&store).await;
    let waiting = Arc::new(Semaphore::new(0));
    let resume = Arc::new(Semaphore::new(0));
    let reader = Storage::new(
        HoldSecondHeadRead {
            backend: backend.clone(),
            target: key(ObjectKey::table_head(b)),
            reads: AtomicUsize::new(0),
            waiting: waiting.clone(),
            resume: resume.clone(),
        },
        Namespace::new(NS).unwrap(),
    );
    let acquire = nabedra_rt::task::spawn(async move {
        // Canonical witness is A even though B is the request's left input.
        reader.capture_join_pins(b, a, owner(), authorize).await
    });
    nabedra_rt::time::timeout(Duration::from_secs(5), waiting.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();

    let page = store.list_join_pin_intents(None, 1).await.unwrap();
    assert_eq!(page.attempts.len(), 1);
    let first_attempt = page.attempts[0];
    let first_a_pin = store
        .load_table_head(a)
        .await
        .unwrap()
        .reader_pins()
        .next()
        .unwrap();
    // The publications overlap the acquisition. Publish A before B, so the
    // old A and new B cannot have coexisted. B's first CAS can still succeed.
    let a_new = add_column(&store, a, 400).await;
    let b_new = add_column(&store, b, 401).await;
    resume.add_permits(1);

    let pair = acquire.await.unwrap().unwrap();
    assert_ne!(pair.attempt(), first_attempt);
    assert_ne!(pair.right().pin_id(), first_a_pin);
    assert_eq!(pair.left().snapshot(), &b_new);
    assert_eq!(pair.right().snapshot(), &a_new);
    assert_eq!(
        store.load_reader_pin(a, first_a_pin).await,
        Err(StorageError::NotFound)
    );
    assert_eq!(
        store.list_join_pin_intents(None, 1).await.unwrap().attempts,
        [pair.attempt()]
    );
    store
        .settle_join_pin_intent(pair.attempt(), authorize)
        .await
        .unwrap();
    assert!(
        store
            .load_table_head(a)
            .await
            .unwrap()
            .reader_pins()
            .next()
            .is_none()
    );
    assert!(
        store
            .load_table_head(b)
            .await
            .unwrap()
            .reader_pins()
            .next()
            .is_none()
    );
}

#[tokio::test]
async fn retirement_mid_capture_never_rebinds_generation_and_self_join_pins_once() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    let (a, b) = tables(&store).await;
    let gate = Arc::new(Semaphore::new(0));
    backend.inject(Rule::put(
        &key(ObjectKey::table_head(b)),
        Fault::Hold(gate.clone()),
    ));
    let reader = storage(backend.clone());
    let acquire =
        nabedra_rt::task::spawn(
            async move { reader.capture_join_pins(a, b, owner(), authorize).await },
        );
    wait_for_namespace_fault(&backend).await;
    drop_table(&store, store.load_table_head(a).await.unwrap()).await;
    store.finish_table_drop(fence(1), a).await.unwrap();
    let replacement = id(12);
    reserve(&store, fence(1), replacement, "a", 102).await;
    store
        .finish_table_create(fence(1), replacement, "a")
        .await
        .unwrap();
    gate.add_permits(1);

    assert_eq!(acquire.await.unwrap().unwrap_err(), StorageError::NotFound);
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
            .load_table_head(a)
            .await
            .unwrap()
            .reader_pins()
            .next()
            .is_none()
    );
    assert!(
        store
            .load_table_head(b)
            .await
            .unwrap()
            .reader_pins()
            .next()
            .is_none()
    );
    assert!(
        store
            .load_table_head(replacement)
            .await
            .unwrap()
            .reader_pins()
            .next()
            .is_none()
    );

    backend.inject(Rule::put(
        &key(ObjectKey::table_head(replacement)),
        Fault::LostResponse,
    ));
    let pair = store
        .capture_join_pins(replacement, replacement, owner(), authorize)
        .await
        .unwrap();
    assert_eq!(pair.left(), pair.right());
    let head = store.load_table_head(replacement).await.unwrap();
    assert_eq!(
        head.reader_pins().collect::<Vec<_>>(),
        [pair.left().pin_id()]
    );
    store
        .settle_join_pin_intent(pair.attempt(), authorize)
        .await
        .unwrap();
    assert_eq!(
        store
            .load_reader_pin(replacement, pair.left().pin_id())
            .await,
        Err(StorageError::NotFound)
    );
}

#[tokio::test]
async fn late_intent_never_admits_pins_and_discovery_stays_within_the_grant() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    let (a, b) = tables(&store).await;
    backend.inject(Rule::put(
        "table-control/join-pin-intents/",
        Fault::DelayApply { steps: 1000 },
    ));
    let error = store
        .capture_join_pins(a, b, owner(), authorize)
        .await
        .unwrap_err();
    assert_eq!(error, StorageError::Ambiguous);
    assert_eq!(backend.delayed_len(), 1);
    assert!(
        store
            .load_table_head(a)
            .await
            .unwrap()
            .reader_pins()
            .next()
            .is_none()
    );
    assert!(
        store
            .load_table_head(b)
            .await
            .unwrap()
            .reader_pins()
            .next()
            .is_none()
    );
    backend.apply_delayed();
    let pair = store
        .capture_join_pins(a, b, owner(), authorize)
        .await
        .unwrap();

    let first = store.list_join_pin_intents(None, 1).await.unwrap();
    let second = store.list_join_pin_intents(first.next, 1).await.unwrap();
    assert_eq!(first.next, first.attempts.first().copied());
    assert_eq!(second.attempts.len(), 1);
    assert_ne!(first.attempts, second.attempts);
    assert_eq!(second.next, None);
    assert_eq!(
        store.list_table_controls(None, 5).await.unwrap().table_ids,
        [a, b]
    );

    let other = Storage::new(backend.clone(), Namespace::new("other/").unwrap());
    assert!(
        other
            .list_join_pin_intents(None, 1)
            .await
            .unwrap()
            .attempts
            .is_empty()
    );
    other
        .settle_join_pin_intent(pair.attempt(), |_| async {
            panic!("another tenant's intent must never authorize settlement")
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .load_reader_pin(a, pair.left().pin_id())
            .await
            .unwrap(),
        *pair.left()
    );

    for attempt in first.attempts.into_iter().chain(second.attempts) {
        store
            .settle_join_pin_intent(attempt, authorize)
            .await
            .unwrap();
    }
    assert!(
        store
            .list_join_pin_intents(None, 2)
            .await
            .unwrap()
            .attempts
            .is_empty()
    );
}

#[tokio::test]
async fn failed_partial_release_stays_owned_and_recovery_fences_delayed_admission() {
    let backend = SimObjectStore::new();
    let store = storage(backend.clone());
    let (a, b) = tables(&store).await;
    let b_head = key(ObjectKey::table_head(b));
    backend.inject(Rule::put(
        "table-control/join-pin-intents/",
        Fault::LostResponse,
    ));
    backend.inject(Rule::put(&b_head, Fault::DelayApply { steps: 1000 }));
    // Pass B's live preflight and pin's first load, then interrupt the retry
    // after the ambiguous admission. The pin PUT is still queued remotely.
    backend.inject(Rule::get(&b_head, Fault::Status(503)).after(2));
    backend.inject(Rule::put(
        "table-control/pin-releases/",
        Fault::EmbeddedError,
    ));
    assert_eq!(
        store
            .capture_join_pins(a, b, owner(), authorize)
            .await
            .unwrap_err(),
        StorageError::Ambiguous
    );
    let attempt = store.list_join_pin_intents(None, 1).await.unwrap().attempts[0];
    let a_pin = store
        .load_table_head(a)
        .await
        .unwrap()
        .reader_pins()
        .next()
        .unwrap();
    assert_eq!(
        store
            .settle_join_pin_intent(attempt, |_| async { Err(StorageError::Conflict) })
            .await,
        Err(StorageError::Conflict)
    );
    assert!(store.load_reader_pin(a, a_pin).await.is_ok());

    // The failed caller above has completed without dispatching readers.
    // Recovery can positively establish drain and settle both IDs again.
    store
        .settle_join_pin_intent(attempt, authorize)
        .await
        .unwrap();
    assert_eq!(backend.delayed_len(), 1);
    backend.apply_delayed();
    assert_eq!(backend.delayed_len(), 0);
    assert_eq!(
        store.load_reader_pin(a, a_pin).await,
        Err(StorageError::NotFound)
    );
    assert!(
        store
            .load_table_head(b)
            .await
            .unwrap()
            .reader_pins()
            .next()
            .is_none()
    );
    assert!(
        store
            .list_join_pin_intents(None, 1)
            .await
            .unwrap()
            .attempts
            .is_empty()
    );
    store
        .settle_join_pin_intent(attempt, authorize)
        .await
        .unwrap();
}
