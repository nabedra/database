//! Replicated request records live only in worker RAM. Transport owns authenticated
//! installation and must replicate each returned record before exposing its state.
#[cfg(feature = "olap")]
pub(crate) mod admission;
pub(crate) mod text;
use crate::protocol::{self, ProtocolError};
use crate::storage::context::{RequestContext, StorageKey};
use serde::{Deserialize, Serialize};
#[cfg(feature = "olap")]
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use uuid::Uuid;

const SMALL_RESULT_BYTES: usize = 4 << 10;
const MIN_VARIABLE_RESULT_BYTES: usize = 16 << 10;
const ESTIMATED_CELL_BYTES: u64 = 64;
const UNPROJECTED_COLUMNS: u64 = 8;
const ESTIMATED_UNLIMITED_COLLECT_ROWS: u64 = 256;

#[derive(Debug, Clone, Copy)]
pub struct QueueLimits {
    pub max_pending_requests: usize,
    pub max_queue_bytes_per_replica: usize,
    pub max_retained_result_bytes_per_worker: usize,
    pub result_retention_ms: u64,
}
impl QueueLimits {
    fn validate(self) -> Result<(), QueueError> {
        if self.max_pending_requests == 0
            || self.max_queue_bytes_per_replica == 0
            || self.max_retained_result_bytes_per_worker == 0
            || self.result_retention_ms == 0
        {
            return Err(QueueError::Invalid);
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestState {
    Queued,
    Running,
    Committing,
    Reconciling,
    Succeeded,
    Failed,
    Abandoned,
}
impl RequestState {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Abandoned)
    }
}
/// Internal identity leaves the public operation UUID and exact bytes intact.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestKey {
    pub storage: Option<StorageKey>,
    pub request_id: Uuid,
}
impl RequestKey {
    pub fn new(
        request_id: Uuid,
        context: Option<&RequestContext>,
    ) -> Result<Self, crate::storage::StorageError> {
        Ok(Self {
            request_id,
            storage: context.map(RequestContext::storage_key).transpose()?,
        })
    }
}
impl From<Uuid> for RequestKey {
    fn from(request_id: Uuid) -> Self {
        Self {
            storage: None,
            request_id,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<RequestContext>,
    pub run_id: Uuid,
    pub scheduler_term: u64,
    pub membership_revision: u64,
    pub request_id: Uuid,
    pub digest: String,
    pub sequence: u64,
    pub version: u64,
    #[serde(with = "text")]
    pub body: Vec<u8>,
    pub accepted: bool,
    pub state: RequestState,
    #[serde(with = "text::option")]
    pub pinned_catalog: Option<Vec<u8>>,
    /// The scheduler grows an accepted read's charge before sending its output.
    #[cfg(feature = "olap")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_result_reservation: Option<u32>,
    pub response_status: Option<u16>,
    #[serde(with = "text::option")]
    pub response_body: Option<Vec<u8>>,
    pub completed_at_ms: Option<u64>,
    pub result_expired: bool,
    pub replicas: BTreeSet<Uuid>,
}
#[cfg(any(feature = "olap", test))]
type BindingDigests = (Option<[u8; 32]>, Option<[u8; 32]>);

impl RequestRecord {
    pub fn identity(&self) -> RequestKey {
        RequestKey {
            storage: self.context.as_ref().and_then(|c| c.storage_key().ok()),
            request_id: self.request_id,
        }
    }
    pub(crate) fn context_bytes(&self) -> Result<usize, QueueError> {
        self.context
            .as_ref()
            .map(|c| {
                serde_json::to_vec(c)
                    .map(|v| v.len())
                    .map_err(|_| QueueError::Invalid)
            })
            .transpose()
            .map(|n| n.unwrap_or(0))
    }

    fn queue_bytes(&self) -> Result<usize, QueueError> {
        // Include allocator/tree/record metadata, all request and pinned snapshot
        // bytes, the serialized context plus its separate composite-key copy.
        // Replication evidence and results are charged separately.
        1024usize
            .checked_add(self.body.len())
            .and_then(|n| n.checked_add(self.context_bytes().ok()?.checked_mul(2)?))
            .and_then(|n| n.checked_add(self.pinned_catalog.as_ref().map_or(0, Vec::len)))
            .ok_or(QueueError::Overloaded)
    }
    #[cfg(any(feature = "olap", test))]
    pub(crate) fn binding_digests(&self) -> Result<BindingDigests, QueueError> {
        match &self.context {
            None => Ok((None, None)),
            Some(c) => {
                let key = c.storage_key().map_err(|_| QueueError::Invalid)?;
                let bytes = serde_json::to_vec(c).map_err(|_| QueueError::Invalid)?;
                Ok((
                    Some(Sha256::digest(key.digest().as_bytes()).into()),
                    Some(Sha256::digest(&bytes).into()),
                ))
            }
        }
    }
    /// Names the content of an accepted record, without who else has it. The body is named by its
    /// own digest, which every member checked when it installed the record.
    #[cfg(feature = "olap")]
    pub(crate) fn copy_digest(&self) -> Result<String, QueueError> {
        let bytes = serde_json::to_vec(&(
            (self.run_id, self.scheduler_term, self.membership_revision),
            (self.request_id, self.sequence, self.version),
            (self.accepted, self.state, &self.digest, self.body.len()),
            (
                &self.context,
                &self.pinned_catalog,
                self.read_result_reservation,
            ),
            (self.response_status, &self.response_body),
            (self.completed_at_ms, self.result_expired),
        ))
        .map_err(|_| QueueError::Invalid)?;
        Ok(digest(&bytes))
    }
    fn result_bytes(&self) -> usize {
        self.response_body.as_ref().map_or(0, Vec::len)
    }

    fn grown_result_reservation(&self) -> Option<usize> {
        #[cfg(feature = "olap")]
        {
            self.read_result_reservation.map(|n| n as usize)
        }
        #[cfg(not(feature = "olap"))]
        {
            None
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueSnapshot {
    pub run_id: Uuid,
    pub scheduler_term: u64,
    pub membership_revision: u64,
    pub members: BTreeSet<Uuid>,
    pub records: Vec<RequestRecord>,
}
/// The JSON data payload of an observed result.
#[cfg(feature = "olap")]
pub type ReceiptData = Box<RawValue>;
#[cfg(not(feature = "olap"))]
pub type ReceiptData = serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(not(feature = "olap"), derive(PartialEq))]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub request_id: Uuid,
    pub run_id: Uuid,
    pub state: RequestState,
    // Preserve result field order across receipt observation and forwarding.
    pub result: Option<ReceiptData>,
    pub error: Option<ProtocolError>,
}
#[cfg(feature = "olap")]
impl PartialEq for Receipt {
    fn eq(&self, other: &Self) -> bool {
        self.request_id == other.request_id
            && self.run_id == other.run_id
            && self.state == other.state
            && self.result.as_deref().map(RawValue::get)
                == other.result.as_deref().map(RawValue::get)
            && self.error == other.error
    }
}
impl Receipt {
    pub(crate) fn from_response(
        run_id: Uuid,
        request_id: Uuid,
        state: RequestState,
        body: &[u8],
    ) -> Result<Self, QueueError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Response {
            request_id: Uuid,
            data: Option<ReceiptData>,
            error: Option<ProtocolError>,
        }
        let response: Response = serde_json::from_slice(body).map_err(|_| QueueError::Invalid)?;
        if response.request_id != request_id {
            return Err(QueueError::Invalid);
        }
        Ok(Self {
            run_id,
            request_id,
            state,
            result: response.data,
            error: response.error,
        })
    }
}
pub use nabedra_protocol::QueueError;
/// Lock this only for short state transitions; never hold a queue lock during I/O.
pub struct RequestQueue {
    run_id: Uuid,
    scheduler_term: u64,
    /// The member change that running attempts are bound to.
    membership_revision: u64,
    members: BTreeSet<Uuid>,
    /// The control root that `members` came from. Later than `membership_revision` when members
    /// were only added, because that leaves the running attempts alone.
    members_revision: u64,
    limits: QueueLimits,
    metadata_bytes_per_record: usize,
    reserve_read_results: bool,
    estimate_unlimited_collects: bool,
    next_sequence: u64,
    records: BTreeMap<Arc<RequestKey>, StoredRecord>,
    sequences: BTreeSet<u64>,
    expiry: BTreeSet<(u64, Arc<RequestKey>)>,
    #[cfg(feature = "olap")]
    retirement: BTreeSet<(u64, Arc<RequestKey>)>,
    pending_by_scope: BTreeMap<StorageKey, usize>,
    pending: usize,
    queue_bytes: usize,
    result_charge: usize,
    acknowledgments: usize,
}
struct StoredRecord {
    record: RequestRecord,
    queue_bytes: usize,
    result_charge: usize,
    initial_read_reservation: Option<usize>,
    awaiting_terminal_copies: bool,
}
impl StoredRecord {
    fn pending(&self) -> usize {
        usize::from(!self.record.state.terminal() || self.awaiting_terminal_copies)
    }

    #[cfg(feature = "olap")]
    fn can_retire(&self) -> bool {
        // These are the statuses of indexed mutation decisions. Other
        // mutation outcomes (or legacy records whose kind is unknown) keep
        // their identity in RAM. Reads may run again after their receipt TTL.
        self.record.accepted
            && (self.initial_read_reservation.is_some()
                || matches!(
                    self.record.response_status,
                    Some(200 | 400 | 404 | 409 | 413)
                ))
    }
}
/// Fully decoded/hashed input, prepared under an execution memory/CPU owner
/// before taking the short queue-state lock. Its contents cannot be modified.
pub struct ValidatedRecord {
    record: RequestRecord,
    initial_read_reservation: Option<usize>,
}
impl ValidatedRecord {
    pub fn prepare(record: RequestRecord) -> Result<Self, QueueError> {
        Self::prepare_for_queue(record, false)
    }

    fn prepare_for_queue(
        record: RequestRecord,
        estimate_unlimited_collects: bool,
    ) -> Result<Self, QueueError> {
        let initial_read_reservation =
            validate_record_contents(&record, estimate_unlimited_collects)?;
        Ok(Self {
            record,
            initial_read_reservation,
        })
    }
    pub fn record(&self) -> &RequestRecord {
        &self.record
    }
}

/// An exact response validated under its caller's execution owner before the
/// queue mutex is acquired. It cannot be constructed by a wire deserializer.
pub struct ValidatedResponse {
    request_id: Uuid,
    status: u16,
    body: Vec<u8>,
}
impl ValidatedResponse {
    pub fn prepare(request_id: Uuid, status: u16, body: Vec<u8>) -> Result<Self, QueueError> {
        validate_response(request_id, status, &body)?;
        Ok(Self {
            request_id,
            status,
            body,
        })
    }
    pub fn status(&self) -> u16 {
        self.status
    }
    pub fn body(&self) -> &[u8] {
        &self.body
    }
}

fn initial_read_reservation(
    operation: &protocol::Operation,
    estimate_unlimited_collects: bool,
) -> Option<usize> {
    match operation {
        protocol::Operation::Count(_) | protocol::Operation::Explain(_) => Some(SMALL_RESULT_BYTES),
        protocol::Operation::Collect(payload) => {
            // Column count and row limit estimate the typical size. Variable
            // values can exceed this estimate and must obtain more capacity.
            // An aggregate row has its group keys and aggregates as columns.
            // A global aggregate returns at most one row. For other local
            // collects without a limit, reserve for a dashboard-sized result.
            // Settlement charges the encoded size before it reports success.
            let query = &payload.query;
            let rows = match (&query.aggregates, &query.group_by) {
                (Some(_), None) => Some(query.limit_u64().unwrap_or(1).min(1)),
                _ => query
                    .limit
                    .as_ref()
                    .map(|limit| limit.as_u64().unwrap_or(u64::MAX))
                    .or(estimate_unlimited_collects.then_some(ESTIMATED_UNLIMITED_COLLECT_ROWS)),
            };
            Some(rows.map_or(protocol::MAX_BODY_BYTES, |rows| {
                let columns = match &query.aggregates {
                    Some(aggregates) => {
                        (aggregates.len() + query.group_by.as_ref().map_or(0, Vec::len)) as u64
                    }
                    None => query
                        .select
                        .as_ref()
                        .map_or(UNPROJECTED_COLUMNS, |fields| fields.len() as u64),
                };
                (rows
                    .saturating_mul(columns)
                    .saturating_mul(ESTIMATED_CELL_BYTES)
                    .clamp(
                        MIN_VARIABLE_RESULT_BYTES as u64,
                        protocol::MAX_BODY_BYTES as u64,
                    )) as usize
            }))
        }
        operation if !operation.is_mutation() => Some(MIN_VARIABLE_RESULT_BYTES),
        _ => None,
    }
}

#[derive(Default)]
struct FinishOptions {
    retain_on_overload: bool,
    prevalidated: bool,
    replicate_read: bool,
}

fn validate_record_contents(
    record: &RequestRecord,
    estimate_unlimited_collects: bool,
) -> Result<Option<usize>, QueueError> {
    // Recovery validates accepted credentials at their original epoch.
    if let Some(c) = &record.context {
        c.validate(0).map_err(|_| QueueError::Invalid)?;
        if record.context_bytes()? > crate::storage::context::MAX_CONTEXT_BYTES {
            return Err(QueueError::Invalid);
        }
    }
    let expired_identity =
        record.result_expired && record.state.terminal() && record.body.is_empty();
    let initial_read_reservation = if expired_identity {
        None
    } else {
        let request = protocol::parse_request(&record.body).map_err(|_| QueueError::Invalid)?;
        if record.digest != digest(&record.body) || request.request_id != record.request_id {
            return Err(QueueError::Invalid);
        }
        initial_read_reservation(&request.operation, estimate_unlimited_collects)
    };
    if record.grown_result_reservation().is_some_and(|bytes| {
        !record.accepted
            || record.state.terminal()
            || bytes > protocol::MAX_BODY_BYTES
            || initial_read_reservation.is_none_or(|initial| bytes <= initial)
    }) {
        return Err(QueueError::Invalid);
    }
    if record.sequence == 0
        || record.version == 0
        || record.version == u64::MAX
        || record.digest.len() != 64
        || !record.digest.bytes().all(|b| b.is_ascii_hexdigit())
        || record
            .pinned_catalog
            .as_ref()
            .is_some_and(|v| v.len() > protocol::MAX_CATALOG_BYTES + 4100)
        || record
            .response_body
            .as_ref()
            .is_some_and(|v| v.len() > protocol::MAX_BODY_BYTES)
        || (record.state.terminal() != record.completed_at_ms.is_some())
        || (!record.state.terminal()
            && (record.response_status.is_some()
                || record.response_body.is_some()
                || record.result_expired))
        || (!record.accepted && record.state != RequestState::Queued)
        || (record.result_expired && record.response_body.is_some())
        || (record.state.terminal() && record.response_status.is_none())
    {
        return Err(QueueError::Invalid);
    }
    if let Some(body) = &record.response_body {
        validate_response(
            record.request_id,
            record.response_status.ok_or(QueueError::Invalid)?,
            body,
        )?;
    }
    if record.state.terminal() && !record.result_expired && record.response_body.is_none() {
        return Err(QueueError::Invalid);
    }
    Ok(initial_read_reservation)
}
impl RequestQueue {
    pub fn new(
        run_id: Uuid,
        scheduler_term: u64,
        membership_revision: u64,
        limits: QueueLimits,
        members: BTreeSet<Uuid>,
    ) -> Result<Self, QueueError> {
        Self::new_with_metadata_overhead(
            run_id,
            scheduler_term,
            membership_revision,
            limits,
            members,
            0,
        )
    }
    /// Reserve an initial receipt slot on every copy before admitting a read.
    /// This policy belongs to the OLAP queue. Other queue callers retain their
    /// existing accounting and can provide their own execution reservations.
    #[cfg(feature = "olap")]
    pub(crate) fn new_olap(
        run_id: Uuid,
        scheduler_term: u64,
        membership_revision: u64,
        limits: QueueLimits,
        members: BTreeSet<Uuid>,
    ) -> Result<Self, QueueError> {
        let mut queue = Self::new(run_id, scheduler_term, membership_revision, limits, members)?;
        queue.reserve_read_results = true;
        Ok(queue)
    }

    #[cfg(feature = "olap")]
    pub(crate) fn new_standalone_olap(
        run_id: Uuid,
        scheduler_term: u64,
        limits: QueueLimits,
        member: Uuid,
    ) -> Result<Self, QueueError> {
        let mut queue = Self::new_olap(run_id, scheduler_term, 1, limits, [member].into())?;
        // Standalone can grow its reservation atomically at settlement.
        // Replicated queues keep their existing estimate and wire validation.
        queue.estimate_unlimited_collects = true;
        Ok(queue)
    }

    /// Additional fixed worker metadata shares the queue-byte ceiling. Existing
    /// runtimes use zero; callers reserve each slot before installing a record.
    pub(crate) fn new_with_metadata_overhead(
        run_id: Uuid,
        scheduler_term: u64,
        membership_revision: u64,
        limits: QueueLimits,
        members: BTreeSet<Uuid>,
        metadata_bytes_per_record: usize,
    ) -> Result<Self, QueueError> {
        limits.validate()?;
        if run_id.is_nil()
            || scheduler_term == 0
            || members.is_empty()
            || members.iter().any(Uuid::is_nil)
        {
            return Err(QueueError::Invalid);
        }
        Ok(Self {
            run_id,
            scheduler_term,
            membership_revision,
            members,
            members_revision: membership_revision,
            limits,
            metadata_bytes_per_record,
            reserve_read_results: false,
            estimate_unlimited_collects: false,
            next_sequence: 1,
            records: BTreeMap::new(),
            sequences: BTreeSet::new(),
            expiry: BTreeSet::new(),
            #[cfg(feature = "olap")]
            retirement: BTreeSet::new(),
            pending_by_scope: BTreeMap::new(),
            pending: 0,
            queue_bytes: 0,
            result_charge: 0,
            acknowledgments: 0,
        })
    }
    pub fn run_id(&self) -> Uuid {
        self.run_id
    }
    pub fn membership_revision(&self) -> u64 {
        self.membership_revision
    }
    pub fn scheduler_term(&self) -> u64 {
        self.scheduler_term
    }
    pub fn members(&self) -> &BTreeSet<Uuid> {
        &self.members
    }
    #[cfg(feature = "olap")]
    pub(crate) fn members_revision(&self) -> u64 {
        self.members_revision
    }
    pub fn record(&self, id: impl Into<RequestKey>) -> Option<&RequestRecord> {
        let id = id.into();
        self.records.get(&id).map(|entry| &entry.record)
    }
    /// Roll back only an exact proposal that has never been accepted. Accepted
    /// records retain their logical identity through every execution outcome.
    #[cfg(feature = "olap")]
    pub(crate) fn discard_unaccepted(
        &mut self,
        id: impl Into<RequestKey>,
        version: u64,
    ) -> Result<(), QueueError> {
        let id = id.into();
        let record = &self.records.get(&id).ok_or(QueueError::NotFound)?.record;
        if record.accepted || record.version != version || record.state != RequestState::Queued {
            return Err(QueueError::Conflict);
        }
        self.take_record(&id);
        Ok(())
    }
    /// The caller must already hold a durable, non-executable terminal identity
    /// proof. This removes RAM only and never creates a reusable identity.
    #[cfg(feature = "oltp")]
    pub(crate) fn retire_terminal(
        &mut self,
        id: impl Into<RequestKey>,
        version: u64,
    ) -> Result<(), QueueError> {
        let id = id.into();
        let record = &self.records.get(&id).ok_or(QueueError::NotFound)?.record;
        if !record.accepted || !record.state.terminal() || record.version != version {
            return Err(QueueError::Conflict);
        }
        self.take_record(&id);
        Ok(())
    }
    pub fn pending(&self) -> usize {
        self.pending
    }
    pub fn charged_bytes(&self) -> (usize, usize) {
        (
            self.queue_bytes + self.acknowledgments * 32,
            self.result_charge,
        )
    }
    pub fn propose(&mut self, body: Vec<u8>, now_ms: u64) -> Result<RequestRecord, QueueError> {
        self.propose_with_context(body, None, now_ms)
    }
    pub fn propose_with_context(
        &mut self,
        body: Vec<u8>,
        context: Option<RequestContext>,
        now_ms: u64,
    ) -> Result<RequestRecord, QueueError> {
        self.propose_with_metadata(body, context, None, now_ms)
    }
    /// Install immutable snapshot/authorization bytes in the initial version,
    /// before any replica can acknowledge its payload.
    pub fn propose_pinned(
        &mut self,
        body: Vec<u8>,
        pinned_metadata: Vec<u8>,
        now_ms: u64,
    ) -> Result<RequestRecord, QueueError> {
        self.propose_with_metadata(body, None, Some(pinned_metadata), now_ms)
    }
    fn propose_with_metadata(
        &mut self,
        body: Vec<u8>,
        context: Option<RequestContext>,
        pinned_catalog: Option<Vec<u8>>,
        now_ms: u64,
    ) -> Result<RequestRecord, QueueError> {
        if let Some(c) = &context {
            c.validate(now_ms / 1000).map_err(|_| QueueError::Invalid)?;
        }
        let request = protocol::parse_request(&body).map_err(|_| QueueError::Invalid)?;
        if let Some(record) = self.record(RequestKey {
            storage: context
                .as_ref()
                .map(|c| c.storage_key())
                .transpose()
                .map_err(|_| QueueError::Invalid)?,
            request_id: request.request_id,
        }) {
            return if record.digest == digest(&body)
                && (record.body.is_empty() || record.body == body)
            {
                Ok(record.clone())
            } else {
                Err(QueueError::Conflict)
            };
        }
        self.expire(now_ms);
        let sequence = self.next_sequence;
        let next = sequence.checked_add(1).ok_or(QueueError::Overloaded)?;
        let record = RequestRecord {
            context,
            run_id: self.run_id,
            scheduler_term: self.scheduler_term,
            membership_revision: self.membership_revision,
            request_id: request.request_id,
            digest: digest(&body),
            sequence,
            version: 1,
            body,
            accepted: false,
            state: RequestState::Queued,
            pinned_catalog,
            #[cfg(feature = "olap")]
            read_result_reservation: None,
            response_status: None,
            response_body: None,
            completed_at_ms: None,
            result_expired: false,
            replicas: BTreeSet::new(),
        };
        self.install(record.clone())?;
        self.next_sequence = next;
        Ok(record)
    }
    fn validate_record(&self, record: &RequestRecord) -> Result<(), QueueError> {
        if record.run_id != self.run_id
            || record.scheduler_term != self.scheduler_term
            || record.membership_revision != self.membership_revision
        {
            return Err(QueueError::Stale);
        }
        if !record.replicas.is_subset(&self.members) {
            return Err(QueueError::Invalid);
        }
        Ok(())
    }
    pub fn install(&mut self, record: RequestRecord) -> Result<(), QueueError> {
        self.install_validated(ValidatedRecord::prepare_for_queue(
            record,
            self.estimate_unlimited_collects,
        )?)
    }
    #[cfg(feature = "oltp")]
    pub(crate) fn reconcile_validated(
        &mut self,
        prepared: ValidatedRecord,
    ) -> Result<bool, QueueError> {
        let incoming = prepared.record();
        self.validate_record(incoming)?;
        if !incoming.replicas.is_empty() {
            return Err(QueueError::Invalid);
        }
        if let Some(local) = self.record(incoming.identity()) {
            Self::check_identity(local, incoming)?;
            if local.pinned_catalog != incoming.pinned_catalog
                || local.state.terminal()
                    && incoming.state.terminal()
                    && local.completed_at_ms != incoming.completed_at_ms
            {
                return Err(QueueError::Conflict);
            }
            if incoming.version < local.version {
                Self::check_successor(incoming, local)?;
                return Ok(false);
            }
            if incoming.version == local.version {
                Self::check_successor(local, incoming)?;
                if local.state != incoming.state
                    || local.accepted != incoming.accepted
                    || local.completed_at_ms != incoming.completed_at_ms
                    || local.response_status != incoming.response_status
                    || local.response_body != incoming.response_body
                    || local.result_expired != incoming.result_expired
                {
                    return Err(QueueError::Conflict);
                }
                return Ok(false);
            }
        }
        self.install_validated(prepared)?;
        Ok(true)
    }

    fn check_identity(old: &RequestRecord, new: &RequestRecord) -> Result<(), QueueError> {
        if old.context != new.context
            || old.digest != new.digest
            || (!old.body.is_empty() && !new.body.is_empty() && old.body != new.body)
            || old.sequence != new.sequence
        {
            return Err(QueueError::Conflict);
        }
        Ok(())
    }

    fn check_successor(old: &RequestRecord, new: &RequestRecord) -> Result<(), QueueError> {
        if old.accepted && !new.accepted
            || !new.state.terminal()
                && new.grown_result_reservation() < old.grown_result_reservation()
            || old.state.terminal()
                && (old.state != new.state
                    || old.response_status != new.response_status
                    || old.result_expired && !new.result_expired
                    || !new.result_expired && old.response_body != new.response_body)
            || old.pinned_catalog.is_some()
                && old.pinned_catalog != new.pinned_catalog
                && !new.result_expired
        {
            return Err(QueueError::Conflict);
        }
        Ok(())
    }
    pub fn install_validated(&mut self, prepared: ValidatedRecord) -> Result<(), QueueError> {
        self.install_with_reservation(prepared, None)
    }

    fn install_with_reservation(
        &mut self,
        prepared: ValidatedRecord,
        terminal_reservation: Option<usize>,
    ) -> Result<(), QueueError> {
        let ValidatedRecord {
            mut record,
            initial_read_reservation,
        } = prepared;
        self.validate_record(&record)?;
        let key = record.identity();
        if let Some(old) = self.records.get(&key) {
            Self::check_identity(&old.record, &record)?;
            if record.version < old.record.version {
                return Err(QueueError::Stale);
            }
            Self::check_successor(&old.record, &record)?;
            if record.version == old.record.version {
                let mut merged = old.record.clone();
                merged.replicas.extend(record.replicas.iter().copied());
                record.replicas = merged.replicas.clone();
                if merged != record {
                    return Err(QueueError::Conflict);
                }
            }
        } else if self.sequences.contains(&record.sequence) {
            return Err(QueueError::Conflict);
        }
        let queue_bytes = self.record_queue_bytes(&record)?;
        let result_charge = terminal_reservation.unwrap_or_else(|| {
            if !record.state.terminal() && self.reserve_read_results {
                record
                    .grown_result_reservation()
                    .or(initial_read_reservation)
                    .unwrap_or(0)
            } else {
                record.result_bytes()
            }
        });
        let pending = !record.state.terminal() || terminal_reservation.is_some();
        self.check_capacity(&key, queue_bytes, result_charge, pending)?;
        self.next_sequence = self.next_sequence.max(
            record
                .sequence
                .checked_add(1)
                .ok_or(QueueError::Overloaded)?,
        );
        let key = self
            .take_record(&key)
            .map_or_else(|| Arc::new(key), |(key, _)| key);
        self.insert_record(
            key,
            StoredRecord {
                record,
                queue_bytes,
                result_charge,
                initial_read_reservation,
                awaiting_terminal_copies: terminal_reservation.is_some(),
            },
        );
        Ok(())
    }

    fn record_queue_bytes(&self, record: &RequestRecord) -> Result<usize, QueueError> {
        record
            .queue_bytes()?
            .checked_add(self.metadata_bytes_per_record)
            .ok_or(QueueError::Overloaded)
    }

    fn check_capacity(
        &self,
        key: &RequestKey,
        queue_bytes: usize,
        result_charge: usize,
        pending: bool,
    ) -> Result<(), QueueError> {
        let old = self.records.get(key);
        let old_pending = old.map_or(0, StoredRecord::pending);
        let pending = usize::from(pending);
        // Reserve one ACK per ready member from initial installation.
        let count = self.records.len() + usize::from(old.is_none());
        let ack_bytes = count
            .checked_mul(self.members.len())
            .and_then(|n| n.checked_mul(32))
            .ok_or(QueueError::Overloaded)?;
        let bytes = (self.queue_bytes - old.map_or(0, |entry| entry.queue_bytes))
            .checked_add(queue_bytes)
            .and_then(|n| n.checked_add(ack_bytes))
            .ok_or(QueueError::Overloaded)?;
        let results = (self.result_charge - old.map_or(0, |entry| entry.result_charge))
            .checked_add(result_charge)
            .ok_or(QueueError::Overloaded)?;
        // Credential rotation leaves the same stable scope per storage target.
        let per_scope = self.limits.max_pending_requests.div_ceil(4).max(1);
        if key.storage.as_ref().is_some_and(|scope| {
            self.pending_by_scope.get(scope).copied().unwrap_or(0) - old_pending + pending
                > per_scope
        }) || self.pending - old_pending + pending > self.limits.max_pending_requests
            || bytes > self.limits.max_queue_bytes_per_replica
            || results > self.limits.max_retained_result_bytes_per_worker
        {
            return Err(QueueError::Overloaded);
        }
        Ok(())
    }

    fn insert_record(&mut self, key: Arc<RequestKey>, entry: StoredRecord) {
        let record = &entry.record;
        self.sequences.insert(record.sequence);
        self.queue_bytes += entry.queue_bytes;
        self.result_charge += entry.result_charge;
        self.acknowledgments += record.replicas.len();
        if entry.pending() != 0 {
            self.pending += 1;
            if let Some(scope) = &key.storage {
                *self.pending_by_scope.entry(scope.clone()).or_default() += 1;
            }
        }
        if !entry.awaiting_terminal_copies
            && let Some(time) = record.completed_at_ms
        {
            if !record.result_expired {
                self.expiry.insert((time, key.clone()));
            }
            #[cfg(feature = "olap")]
            if entry.can_retire() {
                self.retirement.insert((time, key.clone()));
            }
        }
        self.records.insert(key, entry);
    }

    fn take_record(&mut self, key: &RequestKey) -> Option<(Arc<RequestKey>, StoredRecord)> {
        let (key, entry) = self.records.remove_entry(key)?;
        let record = &entry.record;
        self.sequences.remove(&record.sequence);
        self.queue_bytes -= entry.queue_bytes;
        self.result_charge -= entry.result_charge;
        self.acknowledgments -= record.replicas.len();
        if entry.pending() != 0 {
            self.pending -= 1;
            if let Some(scope) = &key.storage {
                let pending = self.pending_by_scope.get_mut(scope).expect("pending scope");
                *pending -= 1;
                if *pending == 0 {
                    self.pending_by_scope.remove(scope);
                }
            }
        }
        if let Some(time) = record.completed_at_ms {
            self.expiry.remove(&(time, key.clone()));
            #[cfg(feature = "olap")]
            self.retirement.remove(&(time, key.clone()));
        }
        Some((key, entry))
    }

    /// Call only after this member authenticated installation of this exact version.
    pub fn acknowledge(
        &mut self,
        id: impl Into<RequestKey>,
        member: Uuid,
    ) -> Result<RequestRecord, QueueError> {
        let id = id.into();
        let version = self.record(id.clone()).ok_or(QueueError::NotFound)?.version;
        self.acknowledge_version(id, version, member)
    }
    pub fn acknowledge_version(
        &mut self,
        id: impl Into<RequestKey>,
        version: u64,
        member: Uuid,
    ) -> Result<RequestRecord, QueueError> {
        self.acknowledge_copy(id, version, member, true).cloned()
    }
    /// Admission reserves space for all ready-set ACKs before copying a body.
    /// Recording one of those ACKs leaves that reservation unchanged.
    /// Tentative bodies can record ACKs without promoting to executable work.
    pub(crate) fn acknowledge_copy(
        &mut self,
        id: impl Into<RequestKey>,
        version: u64,
        member: Uuid,
        promote: bool,
    ) -> Result<&RequestRecord, QueueError> {
        if !self.members.contains(&member) {
            return Err(QueueError::Stale);
        }
        let record = &mut self
            .records
            .get_mut(&id.into())
            .ok_or(QueueError::Stale)?
            .record;
        if record.version != version {
            return Err(QueueError::Stale);
        }
        let copied = record.replicas.len() + usize::from(!record.replicas.contains(&member));
        let next = if promote && !record.accepted && copied == self.members.len() {
            Some(version.checked_add(1).ok_or(QueueError::Invalid)?)
        } else {
            None
        };
        self.acknowledgments += usize::from(record.replicas.insert(member));
        if let Some(next) = next {
            record.accepted = true;
            record.version = next;
        }
        Ok(record)
    }
    #[cfg(feature = "oltp")]
    pub(crate) fn accept_payload(&mut self, id: Uuid) -> Result<(), QueueError> {
        let record = &mut self
            .records
            .get_mut(&RequestKey::from(id))
            .ok_or(QueueError::NotFound)?
            .record;
        if record.accepted {
            return Ok(());
        }
        if record.replicas != self.members || record.state != RequestState::Queued {
            return Err(QueueError::Unavailable);
        }
        record.accepted = true;
        record.version = record
            .version
            .checked_add(1)
            .ok_or(QueueError::Overloaded)?;
        Ok(())
    }
    pub fn ready(&self, id: impl Into<RequestKey>) -> bool {
        let id = id.into();
        self.record(id)
            .is_some_and(|r| r.accepted && r.replicas == self.members)
    }
    pub fn start(
        &mut self,
        id: impl Into<RequestKey>,
        pinned_catalog: Option<Vec<u8>>,
    ) -> Result<RequestRecord, QueueError> {
        let id = id.into();
        if !self.ready(id.clone()) {
            return Err(QueueError::Unavailable);
        }
        let mut record = self.record(id.clone()).ok_or(QueueError::NotFound)?.clone();
        if !matches!(
            record.state,
            RequestState::Queued | RequestState::Reconciling
        ) {
            return Err(QueueError::Conflict);
        }
        let mutation = protocol::parse_request(&record.body)
            .map_err(|_| QueueError::Invalid)?
            .operation
            .is_mutation();
        if !mutation && record.pinned_catalog.is_none() && pinned_catalog.is_none() {
            return Err(QueueError::Invalid);
        }
        if let Some(pin) = pinned_catalog {
            if record
                .pinned_catalog
                .as_ref()
                .is_some_and(|old| old != &pin)
            {
                return Err(QueueError::Conflict);
            }
            record.pinned_catalog = Some(pin);
        }
        record.state = RequestState::Running;
        self.changed(record, None)
    }
    fn changed(
        &mut self,
        mut record: RequestRecord,
        terminal_reservation: Option<usize>,
    ) -> Result<RequestRecord, QueueError> {
        record.version = record.version.checked_add(1).ok_or(QueueError::Invalid)?;
        record.replicas.clear();
        self.install_with_reservation(
            ValidatedRecord::prepare_for_queue(record.clone(), self.estimate_unlimited_collects)?,
            terminal_reservation,
        )?;
        Ok(record)
    }
    pub fn transition(
        &mut self,
        id: impl Into<RequestKey>,
        state: RequestState,
    ) -> Result<RequestRecord, QueueError> {
        let id = id.into();
        let mut record = self.record(id.clone()).ok_or(QueueError::NotFound)?.clone();
        if !record.accepted
            || record.state.terminal()
            || !matches!(state, RequestState::Committing | RequestState::Reconciling)
        {
            return Err(QueueError::Conflict);
        }
        record.state = state;
        self.changed(record, None)
    }

    /// Enlarge a pending read's reservation without publishing a result.
    /// The scheduler must install this version on every ready copy before it
    /// can use the additional capacity for a terminal response.
    #[cfg(feature = "olap")]
    pub(crate) fn grow_read_reservation(
        &mut self,
        id: &RequestKey,
        encoded_size: usize,
        now_ms: u64,
    ) -> Result<Option<RequestRecord>, QueueError> {
        let entry = self.records.get(id).ok_or(QueueError::NotFound)?;
        if !self.reserve_read_results
            || entry.initial_read_reservation.is_none()
            || encoded_size <= entry.result_charge
        {
            return Ok(None);
        }
        if !entry.record.accepted
            || entry.record.state.terminal()
            || encoded_size > protocol::MAX_BODY_BYTES
        {
            return Err(QueueError::Invalid);
        }
        let mut record = entry.record.clone();
        record.read_result_reservation = Some(encoded_size as u32);
        self.expire(now_ms);
        self.changed(record, None).map(Some)
    }

    #[cfg(feature = "olap")]
    pub(crate) fn finish_for_replication(
        &mut self,
        id: RequestKey,
        status: u16,
        body: Vec<u8>,
        now_ms: u64,
    ) -> Result<RequestRecord, QueueError> {
        self.finish_inner(
            id,
            status,
            body,
            now_ms,
            FinishOptions {
                replicate_read: true,
                ..Default::default()
            },
        )
    }

    /// Every required peer has installed the terminal version and released its
    /// previous reservation. The scheduler can now release the same capacity.
    #[cfg(feature = "olap")]
    pub(crate) fn release_terminal_reservation(&mut self, key: &RequestKey, version: u64) {
        if self.records.get(key).is_some_and(|entry| {
            entry.awaiting_terminal_copies
                && entry.record.version == version
                && entry.record.replicas == self.members
        }) {
            let (key, mut entry) = self.take_record(key).expect("held terminal record");
            entry.awaiting_terminal_copies = false;
            entry.result_charge = entry.record.result_bytes();
            self.insert_record(key, entry);
        }
    }

    pub fn finish(
        &mut self,
        id: impl Into<RequestKey>,
        status: u16,
        body: Vec<u8>,
        now_ms: u64,
    ) -> Result<RequestRecord, QueueError> {
        self.finish_inner(id.into(), status, body, now_ms, FinishOptions::default())
    }
    /// Distributed readers must keep their pinned input and terminal bytes until
    /// all required copies exist. Capacity failure leaves the original record
    /// intact so the owner can wait for retention capacity without losing a pin.
    pub fn finish_retained(
        &mut self,
        id: impl Into<RequestKey>,
        status: u16,
        body: Vec<u8>,
        now_ms: u64,
    ) -> Result<RequestRecord, QueueError> {
        self.finish_inner(
            id.into(),
            status,
            body,
            now_ms,
            FinishOptions {
                retain_on_overload: true,
                ..Default::default()
            },
        )
    }
    pub fn finish_retained_validated(
        &mut self,
        id: impl Into<RequestKey>,
        response: ValidatedResponse,
        now_ms: u64,
    ) -> Result<RequestRecord, QueueError> {
        let id = id.into();
        if id.request_id != response.request_id {
            return Err(QueueError::Invalid);
        }
        self.finish_inner(
            id,
            response.status,
            response.body,
            now_ms,
            FinishOptions {
                retain_on_overload: true,
                prevalidated: true,
                ..Default::default()
            },
        )
    }
    fn finish_inner(
        &mut self,
        id: RequestKey,
        mut status: u16,
        mut body: Vec<u8>,
        now_ms: u64,
        options: FinishOptions,
    ) -> Result<RequestRecord, QueueError> {
        if !options.retain_on_overload {
            self.expire(now_ms);
        }
        let entry = self.records.get(&id).ok_or(QueueError::NotFound)?;
        let mut record = entry.record.clone();
        if !record.accepted || record.state.terminal() || !(200..600).contains(&status) {
            return Err(QueueError::Conflict);
        }
        if !options.prevalidated {
            validate_response(id.request_id, status, &body)?;
        }
        let read = self.reserve_read_results && entry.initial_read_reservation.is_some();
        let held = (read && options.replicate_read).then_some(entry.result_charge);
        // A partially installed expansion cannot authorize a larger result.
        let replicated_limit = held.map(|bytes| {
            if entry.record.replicas == self.members {
                bytes
            } else {
                entry
                    .initial_read_reservation
                    .expect("held read reservation")
            }
        });
        if read && status != 200 && body.len() > replicated_limit.unwrap_or(entry.result_charge) {
            // Keep the original error code and certainty in the reserved slot.
            let mut response: protocol::ErrorResponse =
                serde_json::from_slice(&body).map_err(|_| QueueError::Invalid)?;
            response.error.message =
                "read failed; error detail exceeds its receipt reservation".into();
            body = serde_json::to_vec(&response).map_err(|_| QueueError::Invalid)?;
        }
        let capacity = self.check_capacity(
            &id,
            entry.queue_bytes,
            held.unwrap_or(body.len()),
            held.is_some(),
        );
        if read
            && (replicated_limit.is_some_and(|bytes| body.len() > bytes)
                || capacity == Err(QueueError::Overloaded))
        {
            if options.retain_on_overload {
                return Err(QueueError::Overloaded);
            }
            // The read has no publication side effects. Keep a definite retryable
            // error in its guaranteed slot instead of publishing a lost success.
            let error = QueueError::Overloaded.protocol();
            status = error.status_code();
            body = serde_json::to_vec(&protocol::ErrorResponse {
                request_id: Some(id.request_id),
                error,
            })
            .map_err(|_| QueueError::Invalid)?;
        }
        record.state = if status == 200 {
            RequestState::Succeeded
        } else {
            RequestState::Failed
        };
        record.response_status = Some(status);
        record.response_body = Some(body);
        record.completed_at_ms = Some(now_ms);
        #[cfg(feature = "olap")]
        {
            record.read_result_reservation = None;
        }
        // A committed mutation may need durable history when its RAM budget fills.
        if !read && capacity == Err(QueueError::Overloaded) {
            if options.retain_on_overload {
                return Err(QueueError::Overloaded);
            }
            record.response_body = None;
            record.result_expired = true;
            if !cfg!(feature = "olap") || entry.initial_read_reservation.is_none() {
                record.body = Vec::new();
            }
            record.pinned_catalog = None;
        }
        self.changed(record, held)
    }
    pub fn lookup(
        &self,
        run_id: Uuid,
        id: impl Into<RequestKey>,
        now_ms: u64,
    ) -> Result<Receipt, QueueError> {
        let id = id.into();
        if run_id != self.run_id {
            return Err(QueueError::Abandoned);
        }
        let record = &self.records.get(&id).ok_or(QueueError::NotFound)?.record;
        if !record.accepted {
            return Err(QueueError::Unavailable);
        }
        if record.result_expired
            || record
                .completed_at_ms
                .is_some_and(|t| now_ms.saturating_sub(t) >= self.limits.result_retention_ms)
        {
            return Err(QueueError::NotFound);
        }
        if let Some(response) = &record.response_body {
            return Receipt::from_response(run_id, id.request_id, record.state, response);
        }
        Ok(Receipt {
            request_id: id.request_id,
            run_id,
            state: record.state,
            result: None,
            error: None,
        })
    }
    pub fn expire(&mut self, now_ms: u64) {
        let Some(cutoff) = now_ms.checked_sub(self.limits.result_retention_ms) else {
            return;
        };
        while let Some((_, key)) = self.expiry.first().filter(|(time, _)| *time <= cutoff) {
            let key = key.clone();
            let (key, mut entry) = self.take_record(&key).expect("indexed result");
            let record = &mut entry.record;
            record.response_body = None;
            entry.result_charge = 0;
            // An expired failed read may still be copied before the pump
            // retires it. Keep its original operation so a fresh receiver
            // can distinguish it from a non-durable mutation tombstone.
            if !cfg!(feature = "olap")
                || entry.initial_read_reservation.is_none()
                || matches!(record.response_status, Some(200 | 400 | 404 | 409 | 413))
            {
                entry.queue_bytes -= record.body.len();
                record.body = Vec::new();
            }
            entry.queue_bytes -= record.pinned_catalog.as_ref().map_or(0, Vec::len);
            record.pinned_catalog = None;
            record.result_expired = true;
            record.version = record.version.saturating_add(1);
            record.replicas.clear();
            self.insert_record(key, entry);
        }
    }

    /// OLAP's completed reads and indexed mutation decisions can leave RAM
    /// after their receipt TTL. Walk the due prefix, even if their results
    /// were already expired by another admission, settlement, or replica.
    #[cfg(feature = "olap")]
    pub(crate) fn retire_expired(
        &mut self,
        now_ms: u64,
        is_active: impl Fn(&RequestKey) -> bool,
    ) -> Vec<Arc<RequestKey>> {
        let Some(cutoff) = now_ms.checked_sub(self.limits.result_retention_ms) else {
            return Vec::new();
        };
        let due: Vec<_> = self
            .retirement
            .iter()
            .take_while(|(time, _)| *time <= cutoff)
            .filter(|(_, key)| !is_active(key))
            .map(|(_, key)| key.clone())
            .collect();
        for key in &due {
            self.take_record(key);
        }
        due
    }

    pub fn records(&self) -> impl Iterator<Item = &RequestRecord> {
        self.records.values().map(|entry| &entry.record)
    }
    #[cfg(feature = "oltp")]
    pub(crate) fn record_after(&self, after: Option<Uuid>) -> Option<Uuid> {
        use std::ops::Bound::{Excluded, Unbounded};
        // OLTP stores the accepted context in pinned_catalog and keys RAM
        // records solely by the operation UUID.
        let start = after.map_or(Unbounded, |id| Excluded(RequestKey::from(id)));
        self.records
            .range::<RequestKey, _>((start, Unbounded))
            .next()
            .map(|(key, _)| key.request_id)
    }
    pub fn snapshot_page(&self, after_sequence: Option<u64>) -> (QueueSnapshot, bool) {
        let next = self
            .records()
            .filter(|r| after_sequence.is_none_or(|after| r.sequence > after))
            .min_by_key(|r| r.sequence);
        let more = next.is_some_and(|next| {
            self.sequences
                .last()
                .is_some_and(|last| *last > next.sequence)
        });
        (
            QueueSnapshot {
                run_id: self.run_id,
                scheduler_term: self.scheduler_term,
                membership_revision: self.membership_revision,
                members: self.members.clone(),
                records: next.into_iter().cloned().collect(),
            },
            !more,
        )
    }
    pub fn snapshot(&self) -> QueueSnapshot {
        QueueSnapshot {
            run_id: self.run_id,
            scheduler_term: self.scheduler_term,
            membership_revision: self.membership_revision,
            members: self.members.clone(),
            records: self.records().cloned().collect(),
        }
    }
    /// Atomic preflight: a too-small joining replica installs no partial queue.
    pub fn install_snapshot(&mut self, snapshot: QueueSnapshot) -> Result<(), QueueError> {
        if snapshot.run_id != self.run_id
            || snapshot.scheduler_term != self.scheduler_term
            || snapshot.membership_revision != self.membership_revision
            || snapshot.members != self.members
        {
            return Err(QueueError::Stale);
        }
        let mut replacement = Self::new_with_metadata_overhead(
            self.run_id,
            self.scheduler_term,
            self.membership_revision,
            self.limits,
            self.members.clone(),
            self.metadata_bytes_per_record,
        )?;
        replacement.reserve_read_results = self.reserve_read_results;
        replacement.estimate_unlimited_collects = self.estimate_unlimited_collects;
        for record in snapshot.records {
            replacement.install(record)?;
        }
        for old in self.records() {
            let incoming = replacement
                .record(old.identity())
                .ok_or(QueueError::Conflict)?;
            if incoming.version < old.version
                || incoming.digest != old.digest
                || incoming.sequence != old.sequence
                || old.accepted && !incoming.accepted
                || old.state.terminal() && old.state != incoming.state
            {
                return Err(QueueError::Conflict);
            }
        }
        *self = replacement;
        Ok(())
    }
    /// The caller MUST commit the catalog fence before takeover, then replicate
    /// this snapshot to every new ready member before new work or admissions.
    pub fn takeover(
        &mut self,
        term: u64,
        membership_revision: u64,
        members: BTreeSet<Uuid>,
    ) -> Result<QueueSnapshot, QueueError> {
        self.takeover_in_place(term, membership_revision, members)?;
        Ok(self.snapshot())
    }
    /// Rebase a complete RAM copy without cloning every queued payload. The
    /// caller has already committed the run/owner/membership fence. All failure
    /// checks precede mutation, including the larger ready set's ACK reserve.
    pub fn takeover_in_place(
        &mut self,
        term: u64,
        membership_revision: u64,
        members: BTreeSet<Uuid>,
    ) -> Result<(), QueueError> {
        if term < self.scheduler_term
            || membership_revision < self.members_revision
            || term == self.scheduler_term && membership_revision == self.membership_revision
            || members.is_empty()
            || members.iter().any(Uuid::is_nil)
        {
            return Err(QueueError::Stale);
        }
        if self
            .records()
            .any(|record| record.version.checked_add(1).is_none_or(|v| v == u64::MAX))
        {
            return Err(QueueError::Invalid);
        }
        self.check_member_count(members.len())?;
        // Within a term every member derives the same rebased record from the copy it has. So a
        // copy that all of them had is still one that all of them have.
        #[cfg(feature = "olap")]
        let keep = self.reserve_read_results && term == self.scheduler_term;
        #[cfg(not(feature = "olap"))]
        let keep = false;
        self.acknowledgments = 0;
        for entry in self.records.values_mut() {
            let record = &mut entry.record;
            // A new execution attempt grows capacity from the initial estimate
            // again. No accepted success depends on a pending expansion.
            #[cfg(feature = "olap")]
            if record.read_result_reservation.take().is_some() && self.reserve_read_results {
                let initial = entry.initial_read_reservation.expect("expanded read");
                self.result_charge -= entry.result_charge - initial;
                entry.result_charge = initial;
            }
            record.scheduler_term = term;
            record.membership_revision = membership_revision;
            if keep
                && record.accepted
                && record.replicas == self.members
                && !entry.awaiting_terminal_copies
            {
                record.replicas.retain(|member| members.contains(member));
                self.acknowledgments += record.replicas.len();
            } else {
                record.replicas.clear();
            }
            if matches!(
                record.state,
                RequestState::Running | RequestState::Committing
            ) {
                record.state = RequestState::Reconciling;
            }
            record.version = record.version.checked_add(1).ok_or(QueueError::Invalid)?;
        }
        self.scheduler_term = term;
        self.membership_revision = membership_revision;
        self.members_revision = membership_revision;
        self.members = members;
        Ok(())
    }

    /// Whether every accepted record leaves room for the acknowledgment of `members` members.
    pub(crate) fn check_member_count(&self, members: usize) -> Result<(), QueueError> {
        let queue_bytes = self
            .records
            .len()
            .checked_mul(members)
            .and_then(|n| n.checked_mul(32))
            .and_then(|n| n.checked_add(self.queue_bytes))
            .ok_or(QueueError::Overloaded)?;
        if queue_bytes > self.limits.max_queue_bytes_per_replica {
            return Err(QueueError::Overloaded);
        }
        Ok(())
    }

    /// Add members without a new attempt for anybody: a request that runs keeps running, and a
    /// record keeps its version. `copied` has the version of each record that all new members
    /// have. A record that they lack is no longer ready, so the scheduler sends it, and only to
    /// them. A member that is not the scheduler leaves that to the scheduler and passes nothing:
    /// what everybody had, everybody has.
    #[cfg(feature = "olap")]
    pub(crate) fn admit_members(
        &mut self,
        revision: u64,
        members: BTreeSet<Uuid>,
        copied: Option<&BTreeMap<RequestKey, u64>>,
    ) -> Result<(), QueueError> {
        if revision < self.members_revision || !members.is_superset(&self.members) {
            return Err(QueueError::Stale);
        }
        self.check_member_count(members.len())?;
        let added: Vec<Uuid> = members.difference(&self.members).copied().collect();
        for (key, entry) in &mut self.records {
            let record = &mut entry.record;
            if match copied {
                Some(copied) => copied.get(key.as_ref()) == Some(&record.version),
                None => record.replicas == self.members,
            } {
                record.replicas.extend(&added);
                self.acknowledgments += added.len();
            }
        }
        self.members = members;
        self.members_revision = revision;
        Ok(())
    }

    /// Keep of a copy made earlier what the scheduler has as well, and return its sequences. The
    /// scheduler lists only records that all `members` have.
    #[cfg(feature = "olap")]
    pub(crate) fn keep_copies(
        &mut self,
        members: BTreeSet<Uuid>,
        held: &BTreeMap<u64, &str>,
    ) -> Vec<u64> {
        let (kept, dropped): (Vec<_>, Vec<_>) = self
            .records
            .iter()
            .map(|(key, entry)| (key.clone(), &entry.record))
            .partition(|(_, record)| {
                held.get(&record.sequence)
                    .is_some_and(|digest| record.copy_digest().as_deref() == Ok(*digest))
            });
        let kept: Vec<_> = kept
            .into_iter()
            .map(|(key, record)| (key, record.sequence))
            .collect();
        let dropped: Vec<_> = dropped.into_iter().map(|(key, _)| key).collect();
        for key in dropped {
            self.take_record(&key);
        }
        self.acknowledgments = kept.len() * members.len();
        for (key, _) in &kept {
            let entry = self.records.get_mut(key.as_ref()).expect("kept record");
            entry.record.replicas = members.clone();
        }
        self.members = members;
        self.members_revision = self.membership_revision;
        kept.into_iter().map(|(_, sequence)| sequence).collect()
    }

    /// Note who has a copy of each record, after a takeover for which the new owner read the
    /// copies of all the others. A copy counts when it is the same as the owner's. If a member
    /// has a later version, this one gets a version after it, which that member can accept.
    #[cfg(feature = "olap")]
    pub(crate) fn note_copies(&mut self, own: Uuid, copies: &BTreeMap<RequestKey, PeerCopies>) {
        for (key, entry) in &mut self.records {
            let record = &mut entry.record;
            if !record.accepted {
                continue;
            }
            let copies = copies.get(key.as_ref());
            // The takeover added one to the version here, and does the same at each member.
            let before = record.version - 1;
            let highest = copies.map_or(0, |copies| copies.highest);
            self.acknowledgments -= record.replicas.len();
            record.replicas.clear();
            if copies.is_some_and(|copies| highest > before || copies.different == Some(before))
                && let Some(version) = highest.checked_add(2).filter(|v| *v != u64::MAX)
            {
                record.version = version;
            } else if let Some(copies) = copies {
                record.replicas.extend(
                    copies
                        .same
                        .iter()
                        .filter(|(member, version)| {
                            *version == before && self.members.contains(member)
                        })
                        .map(|(member, _)| *member),
                );
            }
            record.replicas.insert(own);
            self.acknowledgments += record.replicas.len();
        }
    }
}
/// The copies of one record that a new owner found at the other members.
#[cfg(feature = "olap")]
#[derive(Default)]
pub(crate) struct PeerCopies {
    /// The latest version that a member has.
    pub(crate) highest: u64,
    /// The members whose copy is the same as the owner's, and its version.
    pub(crate) same: Vec<(Uuid, u64)>,
    /// The version of a copy that differs from the owner's.
    pub(crate) different: Option<u64>,
}
fn validate_response(id: Uuid, status: u16, body: &[u8]) -> Result<(), QueueError> {
    if body.len() > protocol::MAX_BODY_BYTES {
        return Err(QueueError::Invalid);
    }
    if status == 200 {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Success {
            request_id: Uuid,
            data: Box<serde_json::value::RawValue>,
        }
        let response: Success = serde_json::from_slice(body).map_err(|_| QueueError::Invalid)?;
        let _ = response.data;
        if response.request_id != id {
            return Err(QueueError::Invalid);
        }
    } else {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Error {
            request_id: Uuid,
            error: ProtocolError,
        }
        let response: Error = serde_json::from_slice(body).map_err(|_| QueueError::Invalid)?;
        if response.request_id != id || response.error.status_code() != status {
            return Err(QueueError::Invalid);
        }
    }
    Ok(())
}
fn digest(body: &[u8]) -> String {
    Sha256::digest(body)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[cfg(test)]
mod tests;
