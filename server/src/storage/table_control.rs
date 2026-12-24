//! One conditional publication head per table UUID. Namespace changes use a
//! separate root, and retirement keeps all replay records outside the data prefix.
use super::{
    CatalogFence, Decision, FenceTransition, HistoryBudget, HistoryLookup, Object, ObjectHash,
    ObjectKey, ObjectStore, PublicationOutcome, RangeIndexHead, Storage, StorageError,
    WriteCondition,
    decision::{bounded, object},
    decision_index::{PageHash, Reads, hex, page_hash, parse_hex},
};
use crate::protocol::{
    MAX_BODY_BYTES, MAX_CATALOG_BYTES, Operation, SaveMode, SavePayload, TableDescriptor,
    parse_request,
};
use nabedra_rt::time::{Instant, timeout_at};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use uuid::Uuid;

mod namespace;
mod namespace_index;
mod namespace_snapshot;
mod pins;
pub use namespace::{
    LoadedTableNamespace, NamespaceBinding, NamespaceBindingPage, TABLE_NAMESPACE_FORMAT,
    TableCreateReservation,
};
pub(super) use namespace_index::NameStageWitnesses;
pub use namespace_snapshot::{NamespaceMembershipPage, NamespaceSweepCursor};
#[cfg(test)]
pub(crate) use pins::ProtectionEpoch;
pub(crate) use pins::StreamProtectionOwner;
pub(crate) use pins::{EXTEND_BELOW_MS, HeldPin, PinLeases};
pub use pins::{ReaderPin, SweepOutcome};

const CONTROL_FORMAT: u32 = 1;
const TABLE_HEAD_FORMAT: u32 = 2;
const SMALL_CONTROL_BYTES: usize = 4096;
/// How long a head is written again while readers come and go.
const HEAD_WRITE: std::time::Duration = std::time::Duration::from_secs(30);
const MAX_REQUEST_BINDING_BYTES: usize = 64 * 1024;
/// The largest answer that a binding keeps for a change that was refused.
const MAX_REFUSAL_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableSnapshot {
    pub descriptor: TableDescriptor,
    pub index: RangeIndexHead,
    /// High-water mark, including IDs of dropped columns.
    pub last_column_id: u64,
    /// The files that `table.load` read into it, in lists that grow so that there are few.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub loaded: Vec<LoadedFiles>,
}

/// A list of loaded files in the bucket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoadedFiles {
    pub list: ObjectHash,
    pub files: u64,
}

impl TableSnapshot {
    pub fn validate(&self) -> Result<(), StorageError> {
        let table = &self.descriptor;
        table.validate().map_err(|_| StorageError::InvalidCatalog)?;
        if table.id.is_nil()
            || table.column_ids.len() != table.schema.len()
            || table
                .column_ids
                .values()
                .any(|id| *id == 0 || *id > self.last_column_id)
        {
            return Err(StorageError::InvalidCatalog);
        }
        self.index.validate(table.key_type())
    }

    fn validate_change(&self, next: &Self, operation: &Operation) -> Result<(), StorageError> {
        next.validate()?;
        if let Operation::Save(payload) = operation {
            // The rows of a query can be another table under the same name. All else keeps its columns.
            let same = self.descriptor.id == next.descriptor.id
                && self.descriptor.name == next.descriptor.name
                && self.descriptor.name == payload.name
                && self.last_column_id <= next.last_column_id;
            let kept = self.descriptor == next.descriptor
                && self.last_column_id == next.last_column_id
                && self.loaded == next.loaded;
            return if same && (kept || payload.mode == SaveMode::Replace) {
                Ok(())
            } else {
                Err(StorageError::InvalidCatalog)
            };
        }
        if self.loaded != next.loaded && !matches!(operation, Operation::Load(_)) {
            return Err(StorageError::InvalidCatalog);
        }
        let mut descriptor = self.descriptor.clone();
        let mut last_column_id = self.last_column_id;
        match operation {
            Operation::AddColumn(payload) => {
                last_column_id = last_column_id
                    .checked_add(1)
                    .ok_or(StorageError::LimitExceeded)?;
                if descriptor
                    .schema
                    .insert(payload.column.clone(), payload.column_type.clone())
                    .is_some()
                {
                    return Err(StorageError::InvalidCatalog);
                }
                descriptor
                    .column_ids
                    .insert(payload.column.clone(), last_column_id);
                descriptor.nullable_columns.insert(payload.column.clone());
            }
            Operation::DropColumn(payload) => {
                if payload.column == descriptor.key
                    || descriptor.schema.remove(&payload.column).is_none()
                {
                    return Err(StorageError::InvalidCatalog);
                }
                descriptor.column_ids.remove(&payload.column);
                descriptor.nullable_columns.remove(&payload.column);
            }
            _ => {}
        }
        if next.descriptor != descriptor
            || next.last_column_id != last_column_id
            || (matches!(
                operation,
                Operation::AddColumn(_) | Operation::DropColumn(_)
            ) && self.index != next.index)
        {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableHeadState {
    Live,
    /// Terminal head, including the DROP decision. This is the permanent sweep record.
    Retired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableHead {
    format_version: u32,
    epoch: u64,
    fence: CatalogFence,
    // The sequence is advisory. The nonce keeps the ETag unique even when
    // the sequence saturates or a reader pin is added and removed.
    revision: u64,
    publication_nonce: Uuid,
    state: TableHeadState,
    snapshot: TableSnapshot,
    decision_head: Uuid,
    decision_index: String,
    pins: BTreeSet<Uuid>,
}

impl TableHead {
    fn validate(&self, table: Uuid) -> Result<(), StorageError> {
        if self.format_version != TABLE_HEAD_FORMAT {
            return Err(StorageError::UnsupportedCatalog);
        }
        self.fence.validate()?;
        self.snapshot.validate()?;
        self.index_root()?;
        if self.snapshot.descriptor.id != table
            || self.epoch == 0
            || self.revision == 0
            || self.publication_nonce.is_nil()
            || self.decision_head.is_nil()
            || self.pins.contains(&Uuid::nil())
            || self.pins.len() > pins::MAX_READER_PINS
        {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(())
    }

    fn index_root(&self) -> Result<PageHash, StorageError> {
        parse_hex(&self.decision_index).ok_or(StorageError::InvalidCatalog)
    }

    /// Whether only readers came and went between the two.
    fn same_but_pins(&self, other: &Self) -> bool {
        let without = |head: &Self| Self {
            revision: 0,
            publication_nonce: Uuid::nil(),
            pins: BTreeSet::new(),
            ..head.clone()
        };
        without(self) == without(other)
    }

    fn advance(&mut self) {
        self.revision = self.revision.saturating_add(1);
        self.publication_nonce = nabedra_rt::ids::uuid_v4();
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedTableHead {
    head: TableHead,
    etag: String,
}

impl LoadedTableHead {
    pub fn snapshot(&self) -> &TableSnapshot {
        &self.head.snapshot
    }
    pub fn table_id(&self) -> Uuid {
        self.snapshot().descriptor.id
    }
    /// Advisory sequence. The ETag, fence and decision identity govern publication.
    pub fn revision(&self) -> u64 {
        self.head.revision
    }
    pub fn fence(&self) -> CatalogFence {
        self.head.fence
    }
    pub fn state(&self) -> TableHeadState {
        self.head.state
    }
    pub fn decision_head(&self) -> Option<Uuid> {
        Some(self.head.decision_head)
    }
    /// The durable IDs a recovery owner may inspect and release once its readers drain.
    pub fn reader_pins(&self) -> impl Iterator<Item = Uuid> + '_ {
        self.head.pins.iter().copied()
    }
}

/// A request ID permanently selects the exact body, generation, and admission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableRequestBinding {
    format_version: u32,
    request_id: Uuid,
    table_id: Uuid,
    body_sha256: String,
    // Older bindings can resolve committed results but cannot authorize new work.
    admission: Option<RequestAdmission>,
    /// The answer to a change that was refused and that no table can remember. Without it a copy of
    /// the request that turns up later could still make the change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    refusal: Option<Refusal>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Refusal {
    pub status: u16,
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestAdmission {
    fence: CatalogFence,
    target: RequestTarget,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RequestTarget {
    Create(String),
    Mutation(TableDescriptor),
}

impl TableRequestBinding {
    pub fn request_id(&self) -> Uuid {
        self.request_id
    }
    pub fn table_id(&self) -> Uuid {
        self.table_id
    }
    pub fn matches_body(&self, bytes: &[u8]) -> bool {
        self.body_sha256 == hex(&page_hash(bytes))
    }

    pub fn admitted_fence(&self) -> Option<CatalogFence> {
        self.admission.as_ref().map(|admission| admission.fence)
    }

    fn is_same_request(&self, other: &Self) -> bool {
        self.request_id == other.request_id
            && self.table_id == other.table_id
            && self.body_sha256 == other.body_sha256
    }

    pub fn refusal(&self) -> Option<&Refusal> {
        self.refusal.as_ref()
    }

    /// The digest of the request, in hexadecimal.
    pub fn body_digest(&self) -> &str {
        &self.body_sha256
    }

    pub fn admitted_schema(&self) -> Option<&TableDescriptor> {
        match &self.admission.as_ref()?.target {
            RequestTarget::Mutation(schema) => Some(schema),
            RequestTarget::Create(_) => None,
        }
    }

    fn create_name(&self) -> Option<&str> {
        match &self.admission.as_ref()?.target {
            RequestTarget::Create(name) => Some(name),
            RequestTarget::Mutation(_) => None,
        }
    }

    /// Compare the IDs of all columns selected by the original operation.
    /// Missing names are also bound, so a later ADD cannot make them usable.
    pub fn check_columns(
        &self,
        operation: &Operation,
        current: &TableDescriptor,
    ) -> Result<(), StorageError> {
        let conflict = StorageError::Conflict;
        let original = self.admitted_schema().ok_or(conflict)?;
        // It compares the columns of its rows with those of the table as it is.
        if let Operation::Save(payload) = operation {
            return if original.id == current.id && payload.name == current.name {
                Ok(())
            } else {
                Err(conflict)
            };
        }
        if table_target(operation)? != Some(current.id)
            || original.id != current.id
            || original.key != current.key
        {
            return Err(conflict);
        }
        let same = |name: &str| {
            original.column_ids.get(name) == current.column_ids.get(name)
                && original.schema.get(name) == current.schema.get(name)
        };
        let complete = || original.schema.keys().all(|name| same(name));
        let stable = same(&original.key)
            && match operation {
                Operation::AddColumn(p) => same(&p.column),
                Operation::DropColumn(p) => same(&p.column),
                Operation::Update(p) => p.values.keys().all(|name| same(name)),
                Operation::Insert(p) | Operation::Upsert(p) => {
                    complete() && p.row.keys().all(|name| same(name))
                }
                Operation::InsertMany(p) => complete() && p.columns.iter().all(|name| same(name)),
                Operation::Load(_) => complete(),
                _ => true,
            };
        if stable { Ok(()) } else { Err(conflict) }
    }

    fn validate(&self, request_id: Uuid) -> Result<(), StorageError> {
        if self.format_version != CONTROL_FORMAT {
            return Err(StorageError::UnsupportedCatalog);
        }
        if self.request_id != request_id
            || self.request_id.is_nil()
            || self.table_id.is_nil()
            || parse_hex(&self.body_sha256).is_none()
            || (self.refusal.as_ref()).is_some_and(|refusal| !(400..500).contains(&refusal.status))
        {
            return Err(StorageError::InvalidCatalog);
        }
        if let Some(admission) = &self.admission {
            admission.fence.validate()?;
            match &admission.target {
                RequestTarget::Create(name) => crate::protocol::validate_identifier(name)
                    .map_err(|_| StorageError::InvalidCatalog)?,
                RequestTarget::Mutation(schema) => {
                    schema
                        .validate()
                        .map_err(|_| StorageError::InvalidCatalog)?;
                    if schema.id != self.table_id || schema.column_ids.len() != schema.schema.len()
                    {
                        return Err(StorageError::InvalidCatalog);
                    }
                }
            }
        }
        Ok(())
    }
}

fn table_target(operation: &Operation) -> Result<Option<Uuid>, StorageError> {
    Ok(Some(match operation {
        // The name of a save can have a table or not.
        Operation::Create(_) | Operation::Save(_) => return Ok(None),
        Operation::Load(p) => p.table_id,
        Operation::Drop(p) => p.table_id,
        Operation::AddColumn(p) => p.table_id,
        Operation::DropColumn(p) => p.table_id,
        Operation::Insert(p) | Operation::Upsert(p) => p.table_id,
        Operation::InsertMany(p) => p.table_id,
        Operation::Update(p) => p.table_id,
        Operation::Delete(p) => p.table_id,
        _ => return Err(StorageError::InvalidCatalog),
    }))
}

impl<B: ObjectStore> Storage<B> {
    /// Names other files with the same rows, which is no change that a request asks for.
    pub(crate) async fn publish_same_rows(
        &self,
        base: &LoadedTableHead,
        index: RangeIndexHead,
    ) -> Result<(), StorageError> {
        if base.state() != TableHeadState::Live {
            return Err(StorageError::Conflict);
        }
        let mut head = base.head.clone();
        head.advance();
        head.snapshot.index = index;
        head.validate(base.table_id())?;
        let deadline = nabedra_rt::time::now() + HEAD_WRITE;
        self.write_over_pins(base, head, deadline).await
    }

    /// Writes the head that was made from `base`. Readers put their pins into the head and take them out all
    /// the time, and that changes nothing of the table, so the next head gets their pins and is written again.
    /// Without this, somebody who asks for `count()` over and over keeps every write out.
    async fn write_over_pins(
        &self,
        base: &LoadedTableHead,
        mut head: TableHead,
        deadline: Instant,
    ) -> Result<(), StorageError> {
        let mut etag = base.etag.clone();
        for attempt in 1.. {
            let wrote = timeout_at(
                deadline,
                self.write_table_head(&head, WriteCondition::Match(&etag)),
            );
            match wrote.await.map_err(|_| StorageError::Ambiguous)? {
                Err(StorageError::Conflict) => {}
                done => return done.map(drop),
            }
            let now = match deadline_read(deadline, self.load_table_head(base.table_id())).await {
                Ok(now) if now.head.same_but_pins(&base.head) => now,
                // Nothing of this was written, so the caller looks at the table again.
                _ => return Err(StorageError::Conflict),
            };
            head.pins = now.head.pins;
            head.revision = now.head.revision;
            head.advance();
            etag = now.etag;
            if attempt > 2 {
                // The readers don't wait either, so this doesn't get slower and slower.
                nabedra_rt::time::sleep(super::cas_retry_delay(1)).await;
            }
        }
        unreachable!("it ends with the deadline")
    }

    pub async fn load_table_head(&self, table: Uuid) -> Result<LoadedTableHead, StorageError> {
        if table.is_nil() {
            return Err(StorageError::InvalidPath);
        }
        let stored = self
            .read(&ObjectKey::table_head(table), MAX_CATALOG_BYTES)
            .await?;
        let head: TableHead = object(&stored.bytes, MAX_CATALOG_BYTES)?;
        head.validate(table)?;
        Ok(LoadedTableHead {
            head,
            etag: nonempty(stored.etag, StorageError::Unavailable)?,
        })
    }

    pub async fn load_table_request(
        &self,
        request_id: Uuid,
    ) -> Result<TableRequestBinding, StorageError> {
        Ok(self.load_table_request_version(request_id).await?.0)
    }

    async fn load_table_request_version(
        &self,
        request_id: Uuid,
    ) -> Result<(TableRequestBinding, String), StorageError> {
        let stored = self
            .read(
                &ObjectKey::table_request(request_id),
                MAX_REQUEST_BINDING_BYTES,
            )
            .await?;
        let binding: TableRequestBinding = object(&stored.bytes, MAX_REQUEST_BINDING_BYTES)?;
        binding.validate(request_id)?;
        Ok((binding, nonempty(stored.etag, StorageError::Unavailable)?))
    }

    /// Lets a change that was accepted under an earlier leader go on under this one. The caller has
    /// seen that the namespace is thawed under `fence` and, after that, that the change was not made.
    /// From there on the earlier leader can't make it: every head it could write has moved on.
    pub(crate) async fn readmit_table_request(
        &self,
        request_id: Uuid,
        fence: CatalogFence,
    ) -> Result<TableRequestBinding, StorageError> {
        self.change_table_request(request_id, |binding| {
            let admission = binding.admission.as_mut().ok_or(StorageError::Conflict)?;
            let later = admission.fence.run_id == fence.run_id
                && admission.fence.scheduler_term > fence.scheduler_term;
            if later || binding.refusal.is_some() {
                return Err(StorageError::Conflict);
            }
            admission.fence = fence;
            Ok(())
        })
        .await
    }

    /// Remembers that a change was refused, before anybody is told.
    pub(crate) async fn refuse_table_request(
        &self,
        request_id: Uuid,
        fence: CatalogFence,
        status: u16,
        body: &str,
    ) -> Result<Refusal, StorageError> {
        if body.len() > MAX_REFUSAL_BYTES {
            return Err(StorageError::LimitExceeded);
        }
        let binding = self
            .change_table_request(request_id, |binding| {
                if binding.refusal.is_some() {
                    return Ok(());
                }
                // Another leader may be making the change now.
                if binding.admitted_fence() != Some(fence) {
                    return Err(StorageError::Conflict);
                }
                binding.refusal = Some(Refusal {
                    status,
                    body: body.into(),
                });
                Ok(())
            })
            .await?;
        binding.refusal.ok_or(StorageError::Conflict)
    }

    async fn change_table_request(
        &self,
        request_id: Uuid,
        change: impl Fn(&mut TableRequestBinding) -> Result<(), StorageError>,
    ) -> Result<TableRequestBinding, StorageError> {
        let mut outcome = Err(StorageError::Conflict);
        for _ in 0..4 {
            let (binding, etag) = self.load_table_request_version(request_id).await?;
            let mut next = binding.clone();
            change(&mut next)?;
            if next == binding {
                return Ok(binding);
            }
            next.validate(request_id)?;
            outcome = self
                .put(
                    &ObjectKey::table_request(request_id),
                    bounded(&next, MAX_REQUEST_BINDING_BYTES)?,
                    WriteCondition::Match(&etag),
                )
                .await;
            match outcome {
                Ok(_) => return Ok(next),
                // Somebody else changed it, or this change arrived and its answer did not.
                Err(StorageError::Conflict | StorageError::Ambiguous) => {}
                Err(error) => return Err(error),
            }
        }
        Err(outcome.err().unwrap_or(StorageError::Conflict))
    }

    /// Bind one exact validated mutation body before admitting durable work.
    /// Concurrent CREATE submissions with the same body adopt the winning UUID.
    pub async fn bind_table_request(
        &self,
        request_id: Uuid,
        table_id: Uuid,
        request_body: &[u8],
        fence: CatalogFence,
        head: Option<&LoadedTableHead>,
    ) -> Result<TableRequestBinding, StorageError> {
        if request_body.len() > MAX_BODY_BYTES {
            return Err(StorageError::LimitExceeded);
        }
        let request = parse_request(request_body).map_err(|_| StorageError::InvalidCatalog)?;
        let target = table_target(&request.operation)?;
        if request.request_id != request_id || target.is_some_and(|id| id != table_id) {
            return Err(StorageError::Conflict);
        }
        let target_proof = match (&request.operation, head) {
            (Operation::Create(payload), None) => RequestTarget::Create(payload.name.clone()),
            (Operation::Save(payload), None) => RequestTarget::Create(payload.name.clone()),
            (Operation::Save(payload), Some(head))
                if payload.name == head.snapshot().descriptor.name
                    && head.table_id() == table_id
                    && head.fence() == fence
                    && head.state() == TableHeadState::Live =>
            {
                RequestTarget::Mutation(head.snapshot().descriptor.clone())
            }
            (_, Some(head))
                if target == Some(head.table_id())
                    && head.fence() == fence
                    && head.state() == TableHeadState::Live =>
            {
                RequestTarget::Mutation(head.snapshot().descriptor.clone())
            }
            _ => return Err(StorageError::Conflict),
        };
        let binding = TableRequestBinding {
            format_version: CONTROL_FORMAT,
            request_id,
            table_id,
            body_sha256: hex(&page_hash(request_body)),
            admission: Some(RequestAdmission {
                fence,
                target: target_proof,
            }),
            refusal: None,
        };
        binding.validate(request_id)?;
        match self
            .put(
                &ObjectKey::table_request(request_id),
                bounded(&binding, MAX_REQUEST_BINDING_BYTES)?,
                WriteCondition::Create,
            )
            .await
        {
            Ok(etag) if !etag.is_empty() => Ok(binding),
            Ok(_) | Err(StorageError::Conflict | StorageError::Ambiguous) => {
                let found = self
                    .load_table_request(request_id)
                    .await
                    .map_err(uncertain_absence)?;
                if found.body_sha256 != binding.body_sha256
                    || target.is_some_and(|id| id != found.table_id)
                {
                    return Err(StorageError::Conflict);
                }
                Ok(found)
            }
            Err(error) => Err(error),
        }
    }

    pub async fn lookup_table_decision(
        &self,
        head: &LoadedTableHead,
        binding: &TableRequestBinding,
        budget: HistoryBudget,
    ) -> Result<HistoryLookup, StorageError> {
        let mut reads = Reads {
            records: 0,
            bytes: 0,
        };
        let found = self
            .lookup_table_history(head, binding, budget, &mut reads)
            .await?;
        if let HistoryLookup::Found(decision) = &found
            && decision.parent.is_none()
        {
            self.prove_create_publication(head, binding, decision, budget, &mut reads, false)
                .await?;
        }
        Ok(found)
    }

    async fn lookup_table_history(
        &self,
        head: &LoadedTableHead,
        binding: &TableRequestBinding,
        budget: HistoryBudget,
        reads: &mut Reads,
    ) -> Result<HistoryLookup, StorageError> {
        budget.check_deadline()?;
        if binding.table_id != head.table_id() {
            return Ok(HistoryLookup::IdentityConflict);
        }
        let Some(id) = self
            .index_find_scoped(
                Some(head.table_id()),
                &head.head.index_root()?,
                binding.request_id,
                budget.deadline(),
                reads,
                budget.caps(),
            )
            .await?
        else {
            budget.check_deadline()?;
            return Ok(HistoryLookup::Absent);
        };
        let key = ObjectKey::table_decision(head.table_id(), id);
        let object = self
            .read_table_history_object(&key, super::MAX_DECISION_BYTES, budget, reads)
            .await?;
        let decision = Decision::decode(&object.bytes)?;
        if decision.version != Decision::TABLE_FORMAT
            || decision.id != id
            || decision.request_id != binding.request_id
            || decision.revision > head.revision()
            || !binding.matches_body(decision.request_body.as_bytes())
        {
            return Err(StorageError::InvalidCatalog);
        }
        budget.check_deadline()?;
        Ok(HistoryLookup::Found(decision))
    }

    async fn read_table_history_object(
        &self,
        key: &ObjectKey,
        limit: usize,
        budget: HistoryBudget,
        reads: &mut Reads,
    ) -> Result<Object, StorageError> {
        let (max_records, max_bytes) = budget.caps();
        let remaining = max_bytes
            .checked_sub(reads.bytes)
            .ok_or(StorageError::LimitExceeded)?;
        if reads.records >= max_records || remaining == 0 {
            return Err(StorageError::LimitExceeded);
        }
        let object = deadline_read(budget.deadline(), self.read(key, remaining.min(limit)))
            .await
            .map_err(referenced)?;
        reads.records += 1;
        reads.bytes += object.bytes.len();
        Ok(object)
    }

    async fn write_table_head(
        &self,
        head: &TableHead,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        let table = head.snapshot.descriptor.id;
        head.validate(table)?;
        let etag = self
            .put(
                &ObjectKey::table_head(table),
                bounded(head, MAX_CATALOG_BYTES)?,
                condition,
            )
            .await?;
        nonempty(etag, StorageError::Ambiguous)
    }

    async fn write_immutable(
        &self,
        key: &ObjectKey,
        bytes: Vec<u8>,
        limit: usize,
    ) -> Result<(), StorageError> {
        match self.put(key, bytes.clone(), WriteCondition::Create).await {
            Ok(etag) if !etag.is_empty() => Ok(()),
            Ok(_) | Err(StorageError::Conflict | StorageError::Ambiguous) => {
                let found = self.read(key, limit).await.map_err(uncertain_absence)?;
                if found.bytes == bytes {
                    Ok(())
                } else {
                    Err(StorageError::Conflict)
                }
            }
            Err(error) => Err(error),
        }
    }
}

impl<B: ObjectStore> Storage<B> {
    /// The answer that a finished job of `query.save` gave for this table.
    pub(crate) async fn finished_job(
        &self,
        head: &LoadedTableHead,
        job: &str,
        budget: HistoryBudget,
    ) -> Result<Option<Decision>, StorageError> {
        let mut reads = Reads {
            records: 0,
            bytes: 0,
        };
        let table = head.table_id();
        let root = head.head.index_root()?;
        let found = self
            .index_find_scoped(
                Some(table),
                &root,
                job_id(job),
                budget.deadline(),
                &mut reads,
                budget.caps(),
            )
            .await?;
        let Some(id) = found else {
            return Ok(None);
        };
        let key = ObjectKey::table_decision(table, id);
        let object = self
            .read_table_history_object(&key, super::MAX_DECISION_BYTES, budget, &mut reads)
            .await?;
        let decision = Decision::decode(&object.bytes)?;
        if decision.id != id || decision.response_status != 200 {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(Some(decision))
    }

    /// Makes the job of a save that succeeds known with the save itself.
    async fn index_job(
        &self,
        decision: &Decision,
        table: Uuid,
        root: PageHash,
        deadline: Instant,
    ) -> Result<PageHash, StorageError> {
        let request = parse_request(decision.request_body.as_bytes())
            .map_err(|_| StorageError::InvalidCatalog)?;
        let Operation::Save(SavePayload { job: Some(job), .. }) = &request.operation else {
            return Ok(root);
        };
        let (job, mut reads) = (
            job_id(job),
            Reads {
                records: 0,
                bytes: 0,
            },
        );
        let caps = (64, 64 * super::MAX_INDEX_PAGE_BYTES);
        if decision.response_status != 200
            || self
                .index_find_scoped(Some(table), &root, job, deadline, &mut reads, caps)
                .await?
                .is_some()
        {
            return Ok(root);
        }
        let (root, pages) = self
            .index_insert_scoped(Some(table), Some(root), job, decision.id, deadline)
            .await?;
        self.put_index_pages_scoped(Some(table), pages, deadline)
            .await?;
        Ok(root)
    }
}

/// The place of a job among the requests of its table.
fn job_id(job: &str) -> Uuid {
    let hash = page_hash(format!("job {job}").as_bytes());
    uuid::Builder::from_custom_bytes(hash[..16].try_into().expect("16 bytes")).into_uuid()
}

fn referenced(error: StorageError) -> StorageError {
    if error == StorageError::NotFound {
        StorageError::InvalidCatalog
    } else {
        error
    }
}

fn uncertain_absence(error: StorageError) -> StorageError {
    if error == StorageError::NotFound {
        StorageError::Ambiguous
    } else {
        error
    }
}

fn nonempty(etag: String, error: StorageError) -> Result<String, StorageError> {
    if etag.is_empty() {
        Err(error)
    } else {
        Ok(etag)
    }
}

async fn deadline_read<T>(
    deadline: Instant,
    work: impl Future<Output = Result<T, StorageError>>,
) -> Result<T, StorageError> {
    timeout_at(deadline, work)
        .await
        .map_err(|_| StorageError::Unavailable)?
}

#[must_use]
pub struct PreparedTablePublication {
    base: LoadedTableHead,
    binding: TableRequestBinding,
    head: TableHead,
    decision: Decision,
    decision_bytes: Vec<u8>,
}

impl PreparedTablePublication {
    pub fn prepare(
        base: LoadedTableHead,
        expected: CatalogFence,
        binding: TableRequestBinding,
        snapshot: TableSnapshot,
        decision: Decision,
    ) -> Result<Self, StorageError> {
        Self::prepare_inner(base, expected, binding, snapshot, decision, false)
    }

    pub fn prepare_drop(
        base: LoadedTableHead,
        expected: CatalogFence,
        binding: TableRequestBinding,
        decision: Decision,
    ) -> Result<Self, StorageError> {
        let snapshot = base.snapshot().clone();
        Self::prepare_inner(base, expected, binding, snapshot, decision, true)
    }

    fn prepare_inner(
        base: LoadedTableHead,
        expected: CatalogFence,
        binding: TableRequestBinding,
        snapshot: TableSnapshot,
        decision: Decision,
        drop: bool,
    ) -> Result<Self, StorageError> {
        if base.fence() != expected
            || binding.admitted_fence() != Some(expected)
            || base.state() != TableHeadState::Live
        {
            return Err(StorageError::Conflict);
        }
        let invalid = StorageError::InvalidCatalog;
        let request = parse_request(decision.request_body.as_bytes()).map_err(|_| invalid)?;
        let target = table_target(&request.operation)?;
        let drop_success =
            matches!(&request.operation, Operation::Drop(_)) && decision.response_status == 200;
        if drop != drop_success
            || target.is_some_and(|target| target != base.table_id())
            || matches!(&request.operation, Operation::Create(_))
            || binding.table_id != base.table_id()
            || binding.request_id != decision.request_id
            || !binding.matches_body(decision.request_body.as_bytes())
            || decision.version != Decision::TABLE_FORMAT
            || decision.id.is_nil()
            || decision.parent != base.decision_head()
            || decision.base_revision != base.revision()
        {
            return Err(invalid);
        }
        let mut head = base.head.clone();
        head.advance();
        if decision.revision != head.revision {
            return Err(invalid);
        }
        if decision.response_status == 200 {
            binding.check_columns(&request.operation, &base.snapshot().descriptor)?;
            base.snapshot()
                .validate_change(&snapshot, &request.operation)?;
        } else if &snapshot != base.snapshot() {
            return Err(invalid);
        }
        head.snapshot = snapshot;
        head.decision_head = decision.id;
        if drop {
            head.state = TableHeadState::Retired;
        }
        head.validate(base.table_id())?;
        bounded(&head, MAX_CATALOG_BYTES)?;
        let decision_bytes = decision.encode()?;
        Ok(Self {
            base,
            binding,
            head,
            decision,
            decision_bytes,
        })
    }

    pub fn commit_id(&self) -> Uuid {
        self.decision.id
    }

    /// The caller stages and checks the immutable data objects before calling this.
    /// An uncertain final CAS is resolved only by the durable reachable history.
    pub async fn publish<B: ObjectStore>(
        self,
        storage: &Storage<B>,
        budget: HistoryBudget,
    ) -> Result<PublicationOutcome, StorageError> {
        let deadline = budget.deadline();
        let binding = deadline_read(
            deadline,
            storage.load_table_request(self.binding.request_id),
        )
        .await?;
        if binding != self.binding {
            // Another leader has the request now, or refused it. It says how it ended.
            return Ok(if binding.is_same_request(&self.binding) {
                PublicationOutcome::Unknown
            } else {
                PublicationOutcome::IdentityConflict
            });
        }
        let table = binding.table_id;
        match storage
            .lookup_table_decision(&self.base, &binding, budget)
            .await?
        {
            HistoryLookup::Found(d) => return Ok(PublicationOutcome::Terminal(d)),
            HistoryLookup::IdentityConflict => return Ok(PublicationOutcome::IdentityConflict),
            HistoryLookup::Absent => {}
        }
        if self.head.snapshot.index != self.base.snapshot().index {
            let index = &self.head.snapshot.index;
            deadline_read(
                deadline,
                storage.open_range_index(table, index, index.key_type),
            )
            .await
            .map_err(referenced)?;
        }
        let (root, pages) = storage
            .index_insert_scoped(
                Some(table),
                Some(self.base.head.index_root()?),
                binding.request_id,
                self.decision.id,
                deadline,
            )
            .await?;
        storage
            .put_index_pages_scoped(Some(table), pages, deadline)
            .await?;
        let root = storage
            .index_job(&self.decision, table, root, deadline)
            .await?;
        let mut head = self.head;
        head.decision_index = hex(&root);
        deadline_read(
            deadline,
            storage.write_immutable(
                &ObjectKey::table_decision(table, self.decision.id),
                self.decision_bytes,
                super::MAX_DECISION_BYTES,
            ),
        )
        .await?;
        budget.check_deadline()?;
        let result = storage.write_over_pins(&self.base, head, deadline).await;
        let conflict = match result {
            Ok(()) => return Ok(PublicationOutcome::Terminal(self.decision)),
            Err(error) => error == StorageError::Conflict,
        };
        let recovered = async {
            let fresh = deadline_read(deadline, storage.load_table_head(table)).await?;
            storage
                .lookup_table_decision(&fresh, &binding, budget)
                .await
        }
        .await;
        Ok(match recovered {
            Ok(HistoryLookup::Found(d)) => PublicationOutcome::Terminal(d),
            Ok(HistoryLookup::IdentityConflict) => PublicationOutcome::IdentityConflict,
            Ok(HistoryLookup::Absent) if conflict => PublicationOutcome::NeedsRecompute,
            _ => PublicationOutcome::Unknown,
        })
    }
}

#[cfg(test)]
mod tests;
