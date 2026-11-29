//! Data-leader embedding RPCs. Lease claims live in memory. A lease can
//! propose a terminal failure for a source that exceeds its size limits.
use super::*;
use crate::oltp::{
    mvcc::{
        store::{
            Fault, ParticipantCommand, ParticipantEpochs, ParticipantHandle, ParticipantReply,
            direct::LeaderToken,
            embed::{
                EmbedFailed, EmbedItem, LEASE_READ_BYTES, LEASE_READ_LIMIT_REASON,
                LEASE_REPLY_ENVELOPE, LEASE_REPLY_LIMIT_REASON, RequeueEmbedding,
            },
            row::SearchRow,
            search::SearchReply,
        },
        vector::{MAX_SEARCH_COLUMNS, VectorKind, VectorValue},
    },
    pool::{ByteClass, WorkerSharedResources},
};
use crate::oltp_replication::owned::OwnedCommand;
use nabedra_resources::memory::CountingWriter;
use nabedra_rt::time::{self, Duration, Instant};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Mutex, Weak},
};

pub use crate::oltp::mvcc::store::embed::EmbedCounts;

const REQUEST_BYTES: u32 = 2 << 20;
const SMALL_REQUEST_BYTES: u32 = 16 << 10;
const VECTOR_BYTES: u32 = 4096 * 4;
/// Allows a full-sized row's source text plus the lease envelope.
pub use crate::oltp::mvcc::store::embed::LEASE_REPLY_BYTES;
const PAGE: u16 = 128;
const MAX_LEASES: usize = 4096;
const MAX_DEADLINE: Duration = Duration::from_secs(30);

/// The executor supplies its Catalog schema and conditional SetVector path.
pub trait EmbedExecutor: Send + Sync + 'static {
    fn columns<'a>(
        &'a self,
        handle: &'a ParticipantHandle,
        epochs: &'a ParticipantEpochs,
    ) -> EndpointFuture<'a, Vec<EmbedColumn>>;

    fn set<'a>(
        &'a self,
        handle: &'a ParticipantHandle,
        request: SetRequest,
        value: VectorValue,
    ) -> EndpointFuture<'a, SearchReply>;
}

use crate::oltp::mvcc::planner::{ResolveFuture, search_ddl::EmbedModelDimensions};
use crate::oltp_replication::authority::control::{ControlClient, ControlHandle, search::SearchRequest};

/// Read the registry through the same Control barrier as the embedder.
pub struct ModelRegistry {
    pub local: Option<Arc<ControlHandle>>,
    pub remote: Arc<ControlClient>,
    pub resources: Arc<WorkerSharedResources>,
}

impl EmbedModelDimensions for ModelRegistry {
    fn dimensions(&self) -> ResolveFuture<'_, BTreeMap<String, u32>> {
        Box::pin(async move {
            let models = if let Some(local) = &self.local
                && let Ok(bytes) = local.search_read(SearchRead::Models).await
            {
                serde_json::from_slice::<Vec<EmbedModel>>(bytes.as_slice()).map_err(|_| unavailable())?
            } else {
                let reply = self.remote.search(SearchRequest::Read(SearchRead::Models)).await?;
                let bytes = reply.sections[0].as_ref().ok_or_else(unavailable)?;
                let budget = crate::oltp::mvcc::json_decode_budget(bytes.as_slice())?;
                let reply = reply.reserve_reply_decode(&self.resources, budget).await?;
                (*reply.decode_section::<Vec<EmbedModel>>(0)?).clone()
            };
            Ok(models.into_iter().map(|model| (model.name.as_str().to_owned(), model.dim)).collect())
        })
    }
}

pub struct EmbedColumn {
    pub name: Text<128>,
    pub id: ColumnId,
    pub source: Text<128>,
    pub model: Text<128>,
}

struct Worker {
    resources: Weak<WorkerSharedResources>,
    executor: Arc<dyn EmbedExecutor>,
    ranges: Mutex<HashMap<Uuid, Range>>,
}

struct Range {
    replica: Weak<ParticipantHandle>,
    leases: Arc<tokio::sync::Mutex<Leases>>,
}

type Registry = Mutex<Option<HashMap<Uuid, Arc<Worker>>>>;
static WORKERS: Registry = Mutex::new(None);

/// Register the worker's executor after direct capability activation.
/// The adapter must hold the executor weakly.
pub fn install(resources: &Arc<WorkerSharedResources>, executor: Arc<dyn EmbedExecutor>) {
    let Some(id) = resources.worker_id() else {
        return;
    };
    let mut workers = WORKERS.lock().unwrap_or_else(|e| e.into_inner());
    let workers = workers.get_or_insert_with(HashMap::new);
    workers.retain(|_, worker| worker.resources.strong_count() != 0);
    workers.insert(
        id,
        Arc::new(Worker {
            resources: Arc::downgrade(resources),
            executor,
            ranges: Mutex::default(),
        }),
    );
}

fn worker(id: Uuid) -> Option<Arc<Worker>> {
    WORKERS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()?
        .get(&id)
        .cloned()
}

impl Worker {
    fn leases(&self, handle: &Arc<ParticipantHandle>) -> Arc<tokio::sync::Mutex<Leases>> {
        let mut ranges = self.ranges.lock().unwrap_or_else(|e| e.into_inner());
        ranges.retain(|_, range| range.replica.strong_count() != 0);
        let replica = Arc::downgrade(handle);
        let range = ranges
            .entry(handle.identity().group_id)
            .or_insert_with(|| Range {
                replica: replica.clone(),
                leases: Arc::default(),
            });
        if !range.replica.ptr_eq(&replica) {
            *range = Range {
                replica,
                leases: Arc::default(),
            };
        }
        range.leases.clone()
    }
}

type Cursor = (MvccKey, ColumnId);
type Claim = (
    crate::oltp_replication::types::Digest,
    ColumnId,
    CommitTs,
    CommitTs,
    u32,
    u32,
);
#[derive(Default)]
struct Leases {
    leader: Option<LeaderToken>,
    cursor: Option<Cursor>,
    column_cursors: HashMap<ColumnId, Cursor>,
    until: HashMap<Claim, Instant>,
}

impl Leases {
    fn refresh(&mut self, leader: Option<LeaderToken>, now: Instant) {
        if self.leader != leader {
            *self = Self {
                leader,
                ..Self::default()
            };
        }
        self.until.retain(|_, expires| *expires > now);
    }

    fn available(&self, claim: &Claim) -> bool {
        self.until.len() < MAX_LEASES && !self.until.contains_key(claim)
    }
}

fn claim(item: &EmbedItem) -> Result<Claim, ProtocolError> {
    let key = nabedra_oltp_types::owned::serialized_digest(&item.key)?;
    Ok((
        key,
        item.column,
        item.record.source_version,
        item.record.id,
        item.record.attempts,
        item.record.generation,
    ))
}

pub(super) fn plan(
    _endpoint: &SearchRpcEndpoint,
    _session: &AuthenticatedSession,
    prologue: &SearchPrologue,
    default: ReceivePlan,
) -> Result<ReceivePlan, ProtocolError> {
    bounds(prologue)?;
    Ok(default)
}

fn bounds(prologue: &SearchPrologue) -> Result<(), ProtocolError> {
    let request_bytes = match prologue.method {
        MethodName::EmbedLeader | MethodName::EmbedCounts => SMALL_REQUEST_BYTES,
        _ => REQUEST_BYTES,
    };
    let vector = prologue.vector_bytes;
    let valid_vector = if prologue.method == MethodName::EmbedSet {
        (4..=VECTOR_BYTES).contains(&vector) && vector.is_multiple_of(4)
    } else {
        vector == 0
    };
    if !(1..=request_bytes).contains(&prologue.body_bytes) || !valid_vector {
        return Err(invalid());
    }
    Ok(())
}

pub(super) async fn handle(
    endpoint: &SearchRpcEndpoint,
    session: AuthenticatedSession,
    prologue: SearchPrologue,
    sections: ChargedSections,
) -> Result<ChargedReply, ProtocolError> {
    bounds(&prologue)?;
    if sections.section(2).is_some() {
        return Err(invalid());
    }
    let body = sections.section(0).ok_or_else(invalid)?;
    let header = SearchHeader::decode(&prologue, body.as_slice())?;
    let worker = worker(session.local().worker_id).ok_or_else(unavailable)?;
    let resources = worker.resources.upgrade().ok_or_else(unavailable)?;
    let replicas = crate::oltp_replication::service_rpc::direct::registered_replicas(&resources);
    let handle = replicas
        .iter()
        .find(|handle| handle.identity() == endpoint.group());
    let vector = sections
        .section(1)
        .map_or(&[][..], |bytes| bytes.as_slice());
    if vector.len() != prologue.vector_bytes as usize {
        return Err(invalid());
    }
    let wait = Duration::from_millis(u64::from(header.deadline_ms)).min(MAX_DEADLINE);
    let answer = time::timeout(
        wait,
        dispatch(endpoint.group(), &worker, handle, header.method, vector),
    )
    .await
    .map_err(|_| {
        after_reply(
            prologue.method,
            ProtocolError::new(
                ErrorCode::SearchUnavailable,
                "embedding RPC deadline expired",
                Outcome::NotApplied,
            ),
        )
    })??;
    let reply = || {
        let body = resources.encode_in(
            ByteClass::Data,
            &SearchReplyFrame {
                call: header.call,
                answer,
            },
            LEASE_REPLY_BYTES,
        )?;
        let prologue = SearchPrologue {
            version: SEARCH_VERSION,
            method: prologue.method,
            body_bytes: u32::try_from(body.len()).map_err(|_| invalid())?,
            vector_bytes: 0,
        };
        Ok(ChargedReply {
            header: resources.encode_in(ByteClass::Progress, &prologue, MAX_PROLOGUE_BYTES)?,
            sections: [Some(body), None, None],
        })
    };
    reply().map_err(|error| after_reply(prologue.method, error))
}

fn after_reply(method: MethodName, mut error: ProtocolError) -> ProtocolError {
    if matches!(
        method,
        MethodName::EmbedSet | MethodName::EmbedFail | MethodName::Requeue
    ) {
        error.outcome = Outcome::Unknown;
    }
    error
}

async fn dispatch(
    group: &GroupIdentity,
    worker: &Worker,
    handle: Option<&Arc<ParticipantHandle>>,
    method: SearchMethod,
    vector: &[u8],
) -> Result<SearchAnswer, ProtocolError> {
    let requested = match &method {
        SearchMethod::EmbedLease(r) => &r.group,
        SearchMethod::EmbedSet(r) => &r.group,
        SearchMethod::EmbedFail(r) => &r.group,
        SearchMethod::Requeue(r) => &r.group,
        SearchMethod::EmbedLeader(r) => &r.group,
        SearchMethod::EmbedCounts(r) => &r.range.group,
        SearchMethod::FailedPage(r) => &r.range.group,
        _ => return Err(invalid()),
    };
    if requested != group {
        return Err(invalid());
    }
    let hint = handle.and_then(|handle| {
        let (leader, local) = handle.direct_leadership();
        leader.filter(|node| Some(*node) != local)
    });
    let Some(handle) = handle.filter(|handle| token(handle).is_some()) else {
        return Ok(match method {
            SearchMethod::EmbedLease(_) => SearchAnswer::EmbedLease(LeaseReply::NotLeader { hint }),
            SearchMethod::EmbedSet(_) => SearchAnswer::EmbedSet(SetReply::NotLeader { hint }),
            SearchMethod::EmbedFail(_) => SearchAnswer::EmbedFail(FailReply::NotLeader { hint }),
            SearchMethod::Requeue(_) => SearchAnswer::Requeue(RequeueReply::NotLeader { hint }),
            SearchMethod::EmbedLeader(_) => SearchAnswer::EmbedLeader(false),
            SearchMethod::EmbedCounts(_) | SearchMethod::FailedPage(_) => {
                return Err(unavailable());
            }
            _ => return Err(invalid()),
        });
    };
    let epochs = handle.direct_epochs().await?;
    match method {
        SearchMethod::EmbedLease(request) => {
            let reply = lease(worker, handle, &epochs, request).await?;
            Ok(SearchAnswer::EmbedLease(reply))
        }
        SearchMethod::EmbedSet(request) => {
            let _ = row(group, &request.key)?;
            if request.routing_epoch != epochs.routing_epoch {
                return Ok(SearchAnswer::EmbedSet(SetReply::Retry));
            }
            let value = dense(handle.resources(), request.value, vector)?;
            let reply = match worker.executor.set(handle, request, value).await? {
                SearchReply::Set { commit_ts } => SetReply::Set { commit_ts },
                SearchReply::AlreadySet => SetReply::AlreadySet,
                SearchReply::Obsolete => SetReply::Obsolete,
                SearchReply::Rejected(Fault::InvalidBinding) => SetReply::InvalidBinding {
                    reason: Text::try_from("embedding vector does not match the column binding")
                        .map_err(|_| invalid())?,
                },
                SearchReply::Rejected(_) => SetReply::Retry,
                _ => return Err(unavailable()),
            };
            Ok(SearchAnswer::EmbedSet(reply))
        }
        SearchMethod::EmbedFail(request) => {
            let (table_id, primary_key) = row(group, &request.key)?;
            if request.routing_epoch != epochs.routing_epoch {
                return Err(unavailable());
            }
            let command = EmbedFailed {
                authority: epochs.authority,
                table_id,
                primary_key,
                column: request.column,
                source_version: request.source_version,
                id: request.id,
                attempt: request.attempt,
                generation: request.generation,
                terminal: request.terminal,
                reason: request.reason,
            };
            let reply = match propose(handle, ParticipantCommand::EmbedFailed(command)).await? {
                SearchReply::Counted { attempts } => FailReply::Counted { attempts },
                SearchReply::EmbedFailed { attempts } => FailReply::Failed { attempts },
                SearchReply::Unmatched => FailReply::Unmatched,
                _ => return Err(unavailable()),
            };
            Ok(SearchAnswer::EmbedFail(reply))
        }
        SearchMethod::Requeue(request) => {
            let (table_id, primary_key) = row(group, &request.key)?;
            let command = RequeueEmbedding {
                authority: epochs.authority,
                table_id,
                primary_key,
                column: request.column,
                source_version: request.source_version,
                id: request.id,
                generation: request.generation,
            };
            let reply = match propose(handle, ParticipantCommand::RequeueEmbedding(command)).await?
            {
                SearchReply::Requeued { attempts, limit } => {
                    RequeueReply::Requeued { attempts, limit }
                }
                SearchReply::Unmatched => RequeueReply::Unmatched,
                _ => return Err(unavailable()),
            };
            Ok(SearchAnswer::Requeue(reply))
        }
        SearchMethod::EmbedLeader(request) => {
            let accessible = read_current(handle, &epochs, request.routing_epoch, async || {
                handle.direct_barrier().await
            })
            .await
            .is_ok();
            Ok(SearchAnswer::EmbedLeader(accessible))
        }
        SearchMethod::EmbedCounts(request) => {
            if !(1..=MAX_SEARCH_COLUMNS).contains(&request.columns.len()) {
                return Err(invalid());
            }
            let counts = read_current(handle, &epochs, request.range.routing_epoch, async || {
                count_records(handle, |id| request.columns.contains(&id)).await
            })
            .await?;
            Ok(SearchAnswer::EmbedCounts(counts))
        }
        SearchMethod::FailedPage(request) => {
            if let Some((key, _)) = &request.after {
                let _ = row(group, key)?;
            }
            let page = read_current(handle, &epochs, request.range.routing_epoch, async || {
                failed_page(handle, request.after).await
            })
            .await?;
            Ok(SearchAnswer::FailedPage(page))
        }
        _ => Err(invalid()),
    }
}

async fn read_current<T>(
    handle: &ParticipantHandle,
    epochs: &ParticipantEpochs,
    routing_epoch: u64,
    read: impl AsyncFnOnce() -> Result<T, ProtocolError>,
) -> Result<T, ProtocolError> {
    let leader = token(handle).ok_or_else(unavailable)?;
    if epochs.routing_epoch != routing_epoch {
        return Err(unavailable());
    }
    let result = read().await?;
    let current = handle.direct_epochs().await?;
    if token(handle) != Some(leader) || current.routing_epoch != routing_epoch {
        return Err(unavailable());
    }
    Ok(result)
}

fn token(handle: &ParticipantHandle) -> Option<LeaderToken> {
    handle.direct_clock().ok()?.leader_token()
}

fn row(group: &GroupIdentity, key: &MvccKey) -> Result<(Uuid, Key), ProtocolError> {
    match (&group.kind, key) {
        (
            GroupKind::Data { table_id, .. },
            MvccKey::Row {
                table_id: table,
                primary_key,
            },
        ) if table_id == table => Ok((*table, primary_key.clone())),
        _ => Err(invalid()),
    }
}

fn dense(
    resources: &WorkerSharedResources,
    value: VecRef,
    vector: &[u8],
) -> Result<VectorValue, ProtocolError> {
    let bytes = value.bytes(vector)?;
    if bytes.is_empty()
        || bytes.len() != vector.len()
        || bytes.len() > VECTOR_BYTES as usize
        || bytes
            .chunks_exact(4)
            .any(|b| !f32::from_le_bytes([b[0], b[1], b[2], b[3]]).is_finite())
    {
        return Err(invalid());
    }
    VectorValue::new(resources, VectorKind::Dense, bytes)
}

async fn propose(
    handle: &ParticipantHandle,
    command: ParticipantCommand,
) -> Result<SearchReply, ProtocolError> {
    let command = OwnedCommand::new_owned(command, handle.resources(), ByteClass::Data)?;
    match handle.propose(command).await?.reply {
        ParticipantReply::Search(reply) => Ok(reply),
        _ => Err(unavailable()),
    }
}

// u64::MAX reads the latest applied version and its 'e' records in one
// snapshot. The lease caller has already taken the range's read barrier.
async fn latest(
    handle: &ParticipantHandle,
    key: MvccKey,
) -> Result<OwnedCommand<SearchRow>, ProtocolError> {
    let latest = CommitTs::new(u64::MAX).map_err(|_| unavailable())?;
    handle.search_row_local(latest, key, LEASE_READ_BYTES).await
}

async fn fail_lease_item(
    handle: &ParticipantHandle,
    epochs: &ParticipantEpochs,
    item: EmbedItem,
    reason: &str,
) -> Result<(), ProtocolError> {
    let (table_id, primary_key) = row(handle.identity(), &item.key)?;
    let command = EmbedFailed {
        authority: epochs.authority,
        table_id,
        primary_key,
        column: item.column,
        source_version: item.record.source_version,
        id: item.record.id,
        attempt: item.record.attempts,
        generation: item.record.generation,
        terminal: true,
        reason: Text::try_from(reason).map_err(|_| invalid())?,
    };
    match propose(handle, ParticipantCommand::EmbedFailed(command)).await? {
        SearchReply::EmbedFailed { .. } | SearchReply::Unmatched => Ok(()),
        _ => Err(unavailable()),
    }
}

async fn lease(
    worker: &Worker,
    handle: &Arc<ParticipantHandle>,
    epochs: &ParticipantEpochs,
    request: LeaseRequest,
) -> Result<LeaseReply, ProtocolError> {
    if request.routing_epoch != epochs.routing_epoch {
        return Ok(LeaseReply::StaleRoute {
            routing_epoch: epochs.routing_epoch,
        });
    }
    if !(1..=PAGE).contains(&request.max_items)
        || !(1..=60_000).contains(&request.lease_ms)
        || request.columns.is_empty()
        || request.columns.len() > MAX_SEARCH_COLUMNS
    {
        return Err(invalid());
    }
    let leases = worker.leases(handle);
    let mut leases = leases.lock().await;
    let leader = token(handle);
    leases.refresh(leader, time::now());
    if leader.is_none() {
        return Ok(LeaseReply::NotLeader {
            hint: handle.direct_leadership().0,
        });
    }
    let columns = worker.executor.columns(handle, epochs).await?;
    if columns.is_empty() {
        return Ok(LeaseReply::Inactive);
    }
    let one_column = match request.columns.as_slice() {
        [id] if columns.iter().any(|column| column.id == *id) => Some(*id),
        [_] => return Ok(LeaseReply::Inactive),
        _ => None,
    };
    leases.column_cursors.retain(|id, _| columns.iter().any(|column| column.id == *id));
    let mut cursor = match one_column {
        Some(id) => leases.column_cursors.get(&id).cloned(),
        None => leases.cursor.clone(),
    };
    let page = handle.embed_records_local(cursor.clone(), PAGE).await?;
    #[cfg(test)]
    tests::after_page(handle.identity().group_id).await;
    let mut items = Vec::new();
    let mut bytes = LEASE_REPLY_ENVELOPE;
    let more = !page.is_empty();
    let mut claims = Vec::new();
    for item in page {
        let next = Some((item.key.clone(), item.column));
        let claim = claim(&item)?;
        if item.record.failed.is_some()
            || !request.columns.contains(&item.column)
            || !leases.available(&claim)
        {
            cursor = next;
            continue;
        }
        let Some(column) = columns.iter().find(|col| col.id == item.column) else {
            cursor = next;
            continue;
        };
        let image = match latest(handle, item.key.clone()).await {
            Err(error)
                if error.code == ErrorCode::LimitExceeded
                    && error.message == LEASE_READ_LIMIT_REASON =>
            {
                fail_lease_item(handle, epochs, item, LEASE_READ_LIMIT_REASON).await?;
                cursor = next;
                continue;
            }
            result => result?,
        };
        let SearchRow::Row {
            value: Some(row),
            search: Some(image),
            ..
        } = image.payload()?
        else {
            cursor = next;
            continue;
        };
        // The page can cross a write. Match against the record in the
        // same snapshot as the text before returning it to the embedder.
        if !image
            .records
            .iter()
            .any(|entry| entry.column == item.column && entry.record == item.record)
        {
            cursor = next;
            continue;
        }
        let row: HashMap<&str, &serde_json::value::RawValue> =
            serde_json::from_str(row.as_str()).map_err(|_| unavailable())?;
        let Some(value) = row.get(column.source.as_str()) else {
            return Err(unavailable());
        };
        let text: String = serde_json::from_str(value.get()).map_err(|_| unavailable())?;
        let reply_item = LeasedItem {
            key: item.key.clone(),
            column: item.column,
            model: column.model.clone(),
            source_version: item.record.source_version,
            id: item.record.id,
            attempt: item.record.attempts,
            generation: item.record.generation,
            text,
        };
        let size = serde_json::to_vec(&reply_item)
            .map_err(|_| unavailable())?
            .len()
            + 1;
        if size > LEASE_REPLY_BYTES - LEASE_REPLY_ENVELOPE {
            fail_lease_item(handle, epochs, item, LEASE_REPLY_LIMIT_REASON).await?;
            cursor = next;
            continue;
        }
        if size > LEASE_REPLY_BYTES - bytes {
            break;
        }
        bytes += size;
        cursor = next;
        claims.push(claim);
        items.push(reply_item);
        if items.len() == usize::from(request.max_items)
            || leases.until.len() + claims.len() == MAX_LEASES
        {
            break;
        }
    }
    let current = handle.direct_epochs().await?;
    if leader != token(handle) {
        return Ok(LeaseReply::NotLeader {
            hint: handle.direct_leadership().0,
        });
    }
    if current.routing_epoch != epochs.routing_epoch {
        return Ok(LeaseReply::StaleRoute {
            routing_epoch: current.routing_epoch,
        });
    }
    if current.direct_schema != epochs.direct_schema || current.schema_epoch != epochs.schema_epoch
    {
        return Ok(LeaseReply::Inactive);
    }
    if !more {
        // Start another pass so rows inserted before our cursor get a turn.
        cursor = None;
    }
    let expires = time::now() + Duration::from_millis(u64::from(request.lease_ms));
    leases
        .until
        .extend(claims.into_iter().map(|key| (key, expires)));
    if let Some(id) = one_column {
        if let Some(cursor) = cursor {
            leases.column_cursors.insert(id, cursor);
        } else {
            leases.column_cursors.remove(&id);
        }
    } else {
        leases.cursor = cursor;
    }
    Ok(LeaseReply::Items { items, more })
}

/// Pending and failed records by column on this range's current leader.
/// The caller can select the current Catalog incarnations from these counts.
pub async fn embed_counts(
    range: &ParticipantHandle,
) -> Result<BTreeMap<ColumnId, EmbedCounts>, ProtocolError> {
    count_records(range, |_| true).await
}

async fn count_records(
    range: &ParticipantHandle,
    include: impl Fn(ColumnId) -> bool,
) -> Result<BTreeMap<ColumnId, EmbedCounts>, ProtocolError> {
    let leader = token(range).ok_or_else(unavailable)?;
    let mut after = None;
    let mut counts: BTreeMap<ColumnId, EmbedCounts> = BTreeMap::new();
    loop {
        let page = range.embed_records_local(after, PAGE).await?;
        let Some(last) = page.last() else { break };
        after = Some((last.key.clone(), last.column));
        for item in page {
            if !include(item.column) {
                continue;
            }
            let counts = counts.entry(item.column).or_default();
            let count = if item.record.failed.is_some() {
                &mut counts.failed
            } else {
                &mut counts.pending
            };
            *count = count.checked_add(1).ok_or_else(unavailable)?;
        }
    }
    if token(range) != Some(leader) {
        return Err(unavailable());
    }
    Ok(counts)
}

fn unavailable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::SearchUnavailable,
        "embedding leader unavailable",
        Outcome::NotApplied,
    )
}

/// One key's current status, in the column order supplied by the SDK.
#[derive(Debug, Default, serde::Serialize)]
pub struct KeyStatus {
    pub pending: Vec<String>,
    pub failed: Vec<String>,
}

/// Read a key on its current leader. Only 'e' records for the current Catalog
/// incarnations can answer the request.
pub async fn key_status(
    range: &ParticipantHandle,
    routing_epoch: u64,
    key: MvccKey,
    columns: &[String],
) -> Result<KeyStatus, ProtocolError> {
    let leader = token(range).ok_or_else(unavailable)?;
    let worker = range
        .resources()
        .worker_id()
        .and_then(worker)
        .ok_or_else(unavailable)?;
    let epochs = range.direct_epochs().await?;
    if routing_epoch != epochs.routing_epoch {
        return Err(unavailable());
    }
    let definitions = worker.executor.columns(range, &epochs).await?;
    let _ = row(range.identity(), &key)?;
    range.direct_barrier().await?;
    let image = latest(range, key).await?;
    let SearchRow::Row { search, .. } = image.payload()? else {
        return Err(unavailable());
    };
    let mut status = KeyStatus::default();
    for name in columns {
        let column = definitions
            .iter()
            .find(|col| col.name.as_str() == name)
            .ok_or_else(|| {
                ProtocolError::new(
                    ErrorCode::ValidationError,
                    "unknown embedded column",
                    Outcome::NotApplied,
                )
            })?;
        let record = search
            .as_ref()
            .and_then(|image| image.records.iter().find(|item| item.column == column.id));
        if let Some(item) = record {
            if item.record.failed.is_some() {
                status.failed.push(name.clone());
            } else {
                status.pending.push(name.clone());
            }
        }
    }
    let current = range.direct_epochs().await?;
    if token(range) != Some(leader)
        || current.schema_epoch != epochs.schema_epoch
        || current.direct_schema != epochs.direct_schema
        || current.routing_epoch != routing_epoch
    {
        return Err(unavailable());
    }
    Ok(status)
}

/// One physical page for the operator. A page can have no failed records and
/// still have a continuation, since pending records share the same index.
pub async fn failed_page(
    range: &ParticipantHandle,
    after: Option<Cursor>,
) -> Result<FailedPageReply, ProtocolError> {
    let leader = token(range).ok_or_else(unavailable)?;
    let page = range.embed_records_local(after, PAGE).await?;
    if token(range) != Some(leader) {
        return Err(unavailable());
    }
    pack_failed_page(range.identity(), page)
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailedPageReply {
    pub requests: Vec<RequeueRequest>,
    pub next: FailedPageNext,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum FailedPageNext {
    Done,
    /// The last physical record is already in the request list.
    LastRequest,
    /// The last physical record was pending and has no requeue request.
    After(Cursor),
}

impl FailedPageNext {
    pub fn resolve(self, requests: &[RequeueRequest]) -> Result<Option<Cursor>, ProtocolError> {
        match self {
            Self::Done => Ok(None),
            Self::LastRequest => {
                let last = requests.last().ok_or_else(invalid)?;
                Ok(Some((last.key.clone(), last.column)))
            }
            Self::After(cursor) => Ok(Some(cursor)),
        }
    }
}

fn pack_failed_page(
    group: &GroupIdentity,
    records: Vec<EmbedItem>,
) -> Result<FailedPageReply, ProtocolError> {
    let mut page = FailedPageReply {
        requests: Vec::new(),
        next: FailedPageNext::Done,
    };
    let had_records = !records.is_empty();
    // Reserve the fixed reply frame, page fields and the unit continuation.
    let mut bytes = 1024usize;
    for item in records {
        if item.record.failed.is_some() {
            let request = RequeueRequest {
                group: group.clone(),
                key: item.key,
                column: item.column,
                source_version: item.record.source_version,
                id: item.record.id,
                generation: item.record.generation,
            };
            let next_bytes = bytes
                .saturating_add(encoded_size(&request)?)
                .saturating_add(1);
            if next_bytes > LEASE_REPLY_BYTES {
                break;
            }
            bytes = next_bytes;
            page.requests.push(request);
            page.next = FailedPageNext::LastRequest;
        } else {
            let next = FailedPageNext::After((item.key, item.column));
            if bytes.saturating_add(encoded_size(&next)?) > LEASE_REPLY_BYTES {
                break;
            }
            page.next = next;
        }
    }
    if had_records && page.next == FailedPageNext::Done {
        return Err(ProtocolError::new(
            ErrorCode::LimitExceeded,
            "an embedding record cannot fit in a failed page reply",
            Outcome::NotApplied,
        ));
    }
    Ok(page)
}

fn encoded_size(value: &impl Serialize) -> Result<usize, ProtocolError> {
    let mut size = CountingWriter {
        bytes: 0,
        limit: usize::MAX,
    };
    serde_json::to_writer(&mut size, value).map_err(|_| invalid())?;
    Ok(size.bytes)
}

#[cfg(test)]
mod tests;
