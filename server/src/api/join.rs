//! Opt-in standalone collect transport. Each accepted operation owns its holds
//! through execution, encoding and settlement, independent of its HTTP client.
use super::{
    ApiState, Body, Request, Response, State, authenticated, complete_body, failure,
    json_content_type, not_applied, read_bounded_body, response::EncodedResponse,
};
use crate::node::spool::SpoolOperation;
use crate::{
    engine::{
        Engine,
        equijoin::{
            GroupAggregate, GroupKeyValue, GroupResult, GroupValue, JoinError, QualifiedColumn,
            Side,
        },
        join_execution::{self, GroupedJoin, JoinedRow, ProjectedJoin},
    },
    protocol::{ErrorCode, MAX_BODY_BYTES, ProtocolError, QueryLimit},
    scheduling::MemoryCharge,
    storage::{
        CatalogFence, ObjectStore, Storage, StorageError,
        join_pins::{JoinPinActivity, JoinPinEvent, JoinPinOwner},
    },
};
use bytes::Bytes;
mod scratch;
mod spill;
use serde::{Deserialize, Serialize, Serializer, ser::SerializeSeq};
pub(super) use spill::Scratch;
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use uuid::Uuid;

#[cfg(test)]
mod tests;

pub(crate) const PATH: &str = "/v1/joins";
const OPERATION: Option<&str> = Some("table.join");
pub(crate) const REQUEST_BYTES: usize = 32 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JoinRequest {
    version: u32,
    request_id: Uuid,
    left: Input,
    right: Input,
    output: Output,
    limit: Option<QueryLimit>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    table_id: Uuid,
    key: String,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Output {
    Rows {
        left_columns: Vec<String>,
        right_columns: Vec<String>,
    },
    Grouped {
        columns: Vec<Column>,
        aggregates: Vec<Aggregate>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Role {
    Left,
    Right,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Column {
    side: Role,
    column: String,
}

impl Column {
    fn qualified(&self) -> QualifiedColumn<'_> {
        QualifiedColumn {
            side: match self.side {
                Role::Left => Side::Left,
                Role::Right => Side::Right,
            },
            name: &self.column,
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "fn", rename_all = "snake_case", deny_unknown_fields)]
enum Aggregate {
    Count { label: String },
    Sum { label: String, column: Column },
}

impl Aggregate {
    fn normalized(&self) -> GroupAggregate<'_> {
        match self {
            Self::Count { label } => GroupAggregate::Count { label },
            Self::Sum { label, column } => GroupAggregate::Sum {
                label,
                column: column.qualified(),
            },
        }
    }
}

pub(super) async fn collect<B: ObjectStore + 'static>(
    State(state): State<Arc<ApiState<B>>>,
    request: Request,
) -> Response {
    let started = nabedra_rt::time::now_std();
    if request.headers().contains_key("x-nabedra-storage")
        || !authenticated(request.headers(), &state.token)
    {
        return failure(
            None,
            OPERATION,
            started,
            not_applied(ErrorCode::Unauthorized, "unauthorized"),
        );
    }
    let task = state.executor.try_admit().and_then(|admission| {
        admission.spawn(move || async move { Ok(process(state, request, started).await) })
    });
    let result = match task {
        Ok(operation) => operation.receive().await,
        Err(error) => Err(error),
    };
    result.unwrap_or_else(|error| failure(None, OPERATION, started, error))
}

async fn process<B: ObjectStore + 'static>(
    state: Arc<ApiState<B>>,
    request: Request,
    started: Instant,
) -> Response {
    let mut request_id = None;
    let result = async {
        if !json_content_type(request.headers()) {
            return Err(not_applied(
                ErrorCode::ValidationError,
                "Content-Type must be application/json",
            ));
        }
        let scheduler = state.engine.worker_pool().scheduler();
        let _request_memory = scheduler.charge_memory(0, (16 * REQUEST_BYTES) as u64)?;
        let bytes = read_bounded_body(
            request.into_body(),
            REQUEST_BYTES,
            "join request exceeds 32 KiB",
        )
        .await?;
        let request = parse_request(&bytes)?;
        drop(bytes);
        request_id = Some(request.request_id());
        let fence = state.queue.initialize(&state.engine).await?;
        let _slot = state.queue.join_read_slot().await?;
        // Reserve bounded encoding independently of compute and retained result.
        let mut charge = scheduler.charge_memory(0, (3 * MAX_BODY_BYTES + 128) as u64)?;
        let owner = JoinPinOwner {
            request: request.request_id,
            incarnation: state.queue.join_incarnation(),
            fence,
        };
        let cleanup = state.queue.join_cleanup();
        let lease = cleanup.reserve()?;
        let operation = cleanup
            .activity
            .admit()
            .ok_or_else(|| not_applied(ErrorCode::Overloaded, "join cleanup admission is full"))?;
        let store = state.engine.storage();
        let result = run_scoped_recorded(
            store,
            state.engine.worker_pool(),
            owner,
            &request,
            state.join_scratch.as_ref().map(Scratch::operation),
            |actual| async move {
                if actual != owner {
                    return Err(StorageError::Conflict);
                }
                standalone_fence(store, owner.fence).await
            },
            |attempt| operation.record(attempt),
        )
        .await;
        let confirmed = operation.finish();
        if result.is_err() {
            cleanup.defer(lease, owner, confirmed);
        }
        let encoded = result?;
        charge.shrink_to(encoded.body.capacity() as u64 + 128)?;
        Ok((
            encoded.status,
            Body::from(Bytes::from_owner(Charged {
                body: encoded.body,
                _charge: charge,
            })),
        ))
    }
    .await;
    match result {
        Ok((status, body)) => complete_body(status, body, request_id, OPERATION, started, None),
        Err(error) => failure(request_id, OPERATION, started, error),
    }
}

struct Charged {
    body: Vec<u8>,
    _charge: MemoryCharge,
}

impl AsRef<[u8]> for Charged {
    fn as_ref(&self) -> &[u8] {
        &self.body
    }
}

impl JoinRequest {
    pub(crate) fn request_id(&self) -> Uuid {
        self.request_id
    }
}

pub(crate) fn parse_request(bytes: &[u8]) -> Result<JoinRequest, ProtocolError> {
    if bytes.len() > REQUEST_BYTES {
        return Err(not_applied(
            ErrorCode::LimitExceeded,
            "join request exceeds 32 KiB",
        ));
    }
    let request: JoinRequest = serde_json::from_slice(bytes)
        .map_err(|_| not_applied(ErrorCode::ValidationError, "invalid versioned join request"))?;
    if request.request_id.is_nil()
        || request.left.table_id.is_nil()
        || request.right.table_id.is_nil()
    {
        return Err(not_applied(
            ErrorCode::ValidationError,
            "join requires non-nil request and table UUIDs",
        ));
    }
    if request.version != 1 {
        return Err(not_applied(
            ErrorCode::UnsupportedOperation,
            "join version is unsupported",
        ));
    }
    Ok(request)
}

/// The caller retains the scoped storage grant and bounded response
/// reservation, and independently owns and drains this operation.
#[cfg(test)]
pub(crate) async fn run_scoped<B, F, Fut>(
    store: &Storage<B>,
    pool: &crate::worker_pool::WorkerPool,
    owner: JoinPinOwner,
    request: &JoinRequest,
    authorize: F,
) -> Result<EncodedResponse, ProtocolError>
where
    B: ObjectStore,
    F: Fn(JoinPinOwner) -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), StorageError>> + Send,
{
    run_scoped_with_spill(store, pool, owner, request, None, authorize).await
}

#[cfg(test)]
pub(crate) async fn run_scoped_with_spill<B, F, Fut>(
    store: &Storage<B>,
    pool: &crate::worker_pool::WorkerPool,
    owner: JoinPinOwner,
    request: &JoinRequest,
    scratch: Option<Arc<SpoolOperation>>,
    authorize: F,
) -> Result<EncodedResponse, ProtocolError>
where
    B: ObjectStore,
    F: Fn(JoinPinOwner) -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), StorageError>> + Send,
{
    run_scoped_recorded(store, pool, owner, request, scratch, authorize, |_| {}).await
}

pub(crate) async fn run_scoped_recorded<B, F, Fut>(
    store: &Storage<B>,
    pool: &crate::worker_pool::WorkerPool,
    owner: JoinPinOwner,
    request: &JoinRequest,
    scratch: Option<Arc<SpoolOperation>>,
    authorize: F,
    on_intent: impl Fn(JoinPinEvent) + Send + Sync,
) -> Result<EncodedResponse, ProtocolError>
where
    B: ObjectStore,
    F: Fn(JoinPinOwner) -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), StorageError>> + Send,
{
    if owner.request != request.request_id() {
        return Err(storage_error(StorageError::Conflict));
    }
    let pins = store
        .capture_join_pins_recorded(
            request.left.table_id,
            request.right.table_id,
            owner,
            &authorize,
            on_intent,
        )
        .await
        .map_err(storage_error)?;
    let limit = request
        .limit
        .as_ref()
        .and_then(QueryLimit::as_u64)
        .and_then(|limit| usize::try_from(limit).ok());
    let execute = async {
        let encoded = match &request.output {
            Output::Rows {
                left_columns,
                right_columns,
            } => {
                let left: Vec<_> = left_columns.iter().map(String::as_str).collect();
                let right: Vec<_> = right_columns.iter().map(String::as_str).collect();
                let rows = join_execution::execute_limited(
                    store,
                    pool,
                    &pins,
                    ProjectedJoin {
                        left_key: &request.left.key,
                        right_key: &request.right.key,
                        left_columns: &left,
                        right_columns: &right,
                    },
                    limit,
                    || authorize(owner),
                )
                .await?;
                super::response::encode_success(
                    request.request_id,
                    &RowsData {
                        rows: RawRows(rows.rows()),
                    },
                    false,
                )
            }
            Output::Grouped {
                columns,
                aggregates,
            } => {
                let columns: Vec<_> = columns.iter().map(Column::qualified).collect();
                let aggregates: Vec<_> = aggregates.iter().map(Aggregate::normalized).collect();
                let groups = join_execution::execute_grouped(
                    store,
                    pool,
                    &pins,
                    GroupedJoin {
                        left_key: &request.left.key,
                        right_key: &request.right.key,
                        columns: &columns,
                        aggregates: &aggregates,
                    },
                    || authorize(owner),
                )
                .await?;
                super::response::encode_success(
                    request.request_id,
                    &GroupsData {
                        groups: Groups {
                            groups: groups.result(),
                            limit: limit.unwrap_or(usize::MAX),
                        },
                    },
                    false,
                )
            }
        };
        Ok::<_, JoinError>(encoded)
    };
    let execute = async {
        match (execute.await, scratch) {
            (Err(JoinError::NeedsSpill), Some(scratch)) => {
                spill::collect(store, pool, &pins, request, limit, scratch, || {
                    authorize(owner)
                })
                .await
            }
            (result, _) => result,
        }
    };
    let held = [pins.left().held(), pins.right().held()];
    let execute = store
        .while_pinned(held.into_iter().flatten(), execute)
        .await
        .unwrap_or_else(|_| Err(JoinError::Operation(crate::storage::pin_ended())));
    // Storage and blocking decoder work have completed. Both releases settle
    // before any result is made visible, even when execution failed.
    store
        .settle_join_pin_intent(pins.attempt(), &authorize)
        .await
        .map_err(storage_error)?;
    authorize(owner).await.map_err(storage_error)?;
    execute.map_err(|error| match error {
        JoinError::Operation(error) => error,
        JoinError::NeedsSpill => not_applied(
            ErrorCode::UnsupportedOperation,
            "join requires external execution on this endpoint",
        ),
    })
}

fn storage_error(error: StorageError) -> ProtocolError {
    match error {
        StorageError::NotFound => {
            not_applied(ErrorCode::NotFound, "join table generation not found")
        }
        StorageError::Conflict => {
            not_applied(ErrorCode::Conflict, "join snapshot or authority changed")
        }
        _ => not_applied(ErrorCode::StorageUnavailable, "join storage is unavailable"),
    }
}

async fn standalone_fence<B: ObjectStore>(
    store: &Storage<B>,
    fence: CatalogFence,
) -> Result<(), StorageError> {
    let ns = store.load_table_namespace().await?;
    if ns.is_frozen() || ns.fence() != fence || ns.owner_cluster().is_some() {
        return Err(StorageError::Conflict);
    }
    Ok(())
}

const RECOVERY_SLOTS: usize = 32;

pub(super) struct JoinCleanup {
    slots: Arc<tokio::sync::Semaphore>,
    activity: JoinPinActivity,
    pending: Mutex<VecDeque<Drained>>,
}

struct Drained {
    _slot: tokio::sync::OwnedSemaphorePermit,
    owner: JoinPinOwner,
    attempts: Vec<Uuid>,
}

impl JoinCleanup {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            slots: Arc::new(tokio::sync::Semaphore::new(RECOVERY_SLOTS)),
            activity: JoinPinActivity::new(),
            pending: Mutex::new(VecDeque::new()),
        })
    }

    fn reserve(&self) -> Result<tokio::sync::OwnedSemaphorePermit, ProtocolError> {
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| not_applied(ErrorCode::Overloaded, "join cleanup admission is full"))
    }

    fn defer(
        &self,
        slot: tokio::sync::OwnedSemaphorePermit,
        owner: JoinPinOwner,
        attempts: Vec<Uuid>,
    ) {
        if !attempts.is_empty() {
            self.pending.lock().unwrap().push_back(Drained {
                _slot: slot,
                owner,
                attempts,
            });
        }
    }

    async fn reap<B: ObjectStore>(
        &self,
        store: &Storage<B>,
        fence: CatalogFence,
    ) -> Result<(), StorageError> {
        let entry = self.pending.lock().unwrap().pop_front();
        let Some(mut entry) = entry else {
            return Ok(());
        };
        while let Some(&attempt) = entry.attempts.last() {
            let expected = entry.owner;
            let result = store
                .settle_join_pin_intent(attempt, |actual| async move {
                    if actual != expected || actual.fence != fence {
                        return Err(StorageError::Conflict);
                    }
                    standalone_fence(store, fence).await
                })
                .await;
            if let Err(error) = result {
                self.pending.lock().unwrap().push_back(entry);
                return Err(error);
            }
            entry.attempts.pop();
        }
        Ok(())
    }
}

pub(super) fn spawn_recovery<B: ObjectStore + 'static>(
    engine: Engine<B>,
    mut stop: tokio::sync::watch::Receiver<bool>,
    fence: CatalogFence,
    cold_start: bool,
    incarnation: Uuid,
    cleanup: Arc<JoinCleanup>,
) {
    nabedra_rt::task::spawn(async move {
        let mut after = None;
        let mut live_after = None;
        loop {
            let result = tokio::select! {
                _ = stop.changed() => break,
                result = async {
                    let confirmed = cleanup.reap(engine.storage(), fence).await;
                    if cleanup.activity.started() {
                        live_after = recover_live_page(
                            engine.storage(),
                            fence,
                            incarnation,
                            &cleanup.activity,
                            live_after,
                        )
                        .await?;
                    }
                    if cold_start {
                        after = recover_page(engine.storage(), fence, after).await?;
                    }
                    confirmed
                } => result,
            };
            match result {
                Ok(()) => {}
                Err(StorageError::Conflict) => break,
                Err(error) => eprintln!("nabedra-db: standalone join cleanup will retry ({error})"),
            }
            tokio::select! {
                _ = stop.changed() => break,
                _ = nabedra_rt::time::sleep(Duration::from_secs(2)) => {},
            }
        }
    });
}

async fn recover_live_page<B: ObjectStore>(
    store: &Storage<B>,
    fence: CatalogFence,
    incarnation: Uuid,
    activity: &JoinPinActivity,
    after: Option<Uuid>,
) -> Result<Option<Uuid>, StorageError> {
    standalone_fence(store, fence).await?;
    store
        .sweep_live_join_pin_intents(after, activity, incarnation, |owner| async move {
            if owner.fence != fence {
                return Err(StorageError::NotFound);
            }
            standalone_fence(store, fence).await
        })
        .await
}

/// Only invoked after the explicit standalone cold-start contract, where the
/// operator has confirmed the former serving process or processes have exited.
/// Fencing by itself does not prove death. Skip intents still in the live run.
async fn recover_page<B: ObjectStore>(
    store: &Storage<B>,
    fence: CatalogFence,
    after: Option<Uuid>,
) -> Result<Option<Uuid>, StorageError> {
    standalone_fence(store, fence).await?;
    let page = store.list_join_pin_intents(after, 16).await?;
    for attempt in page.attempts {
        match store
            .settle_join_pin_intent(attempt, |owner| async move {
                standalone_fence(store, fence).await?;
                if owner.fence.run_id == fence.run_id {
                    return Err(StorageError::NotFound);
                }
                Ok(())
            })
            .await
        {
            Ok(()) | Err(StorageError::NotFound) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(page.next)
}

#[derive(Serialize)]
struct RowsData<'a> {
    rows: RawRows<'a>,
}

struct RawRows<'a>(&'a [JoinedRow]);

impl Serialize for RawRows<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(|row| (&row.left, &row.right)))
    }
}

#[derive(Serialize)]
struct GroupsData<'a, 'request> {
    groups: Groups<'a, 'request>,
}

struct Groups<'a, 'request> {
    groups: &'a GroupResult<'request>,
    limit: usize,
}

#[derive(Serialize)]
struct WireGroup<'a> {
    key: Vec<WireKey<'a>>,
    values: BTreeMap<&'a str, WireAggregate>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum WireKey<'a> {
    Null(()),
    Integer(i64),
    Boolean(bool),
    Float(f64),
    Text(&'a str),
}

#[derive(Serialize)]
#[serde(untagged)]
enum WireAggregate {
    Count(String),
    Sum(Option<i64>),
}

impl Serialize for Groups<'_, '_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(None)?;
        for row in self.groups.rows().take(self.limit) {
            let key = row
                .key()
                .map(|value| match value {
                    GroupKeyValue::Null => WireKey::Null(()),
                    GroupKeyValue::Integer(value) => WireKey::Integer(value),
                    GroupKeyValue::Boolean(value) => WireKey::Boolean(value),
                    GroupKeyValue::Float(value) => WireKey::Float(value),
                    GroupKeyValue::Text(value) => WireKey::Text(value),
                })
                .collect();
            let values = row
                .values()
                .map(|(label, value)| {
                    (
                        label,
                        match value {
                            GroupValue::Count(value) => WireAggregate::Count(value.to_string()),
                            GroupValue::Sum(value) => WireAggregate::Sum(value),
                        },
                    )
                })
                .collect();
            sequence.serialize_element(&WireGroup { key, values })?;
        }
        sequence.end()
    }
}
