//! Name reservation and takeover. A frozen namespace is one stable enumeration;
//! the final CAS publishes recovered names and reopens admission together.
use super::*;
use crate::protocol::{ErrorCode, ErrorResponse, Outcome, ProtocolError};
use serde::ser::SerializeMap;

pub const TABLE_NAMESPACE_FORMAT: u32 = 7;
const MAX_CREATE_BYTES: usize = 2 * super::super::MAX_DECISION_BYTES + MAX_CATALOG_BYTES;
const CAS_ATTEMPTS: usize = 8;
const REJECTION_POINTER_BYTES: usize = r#","create_rejections":""#.len() + 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceBinding {
    pub table_id: Uuid,
    pub request_id: Uuid,
    pub visible: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableCreateReservation {
    Reserved(NamespaceBinding),
    Rejected(Decision),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableNamespace {
    format_version: u32,
    owner_cluster: Option<Uuid>,
    revision: u64,
    epoch: u64,
    fence: CatalogFence,
    frozen: bool,
    #[serde(serialize_with = "serialize_namespace_bindings")]
    names: BTreeMap<String, NamespaceBinding>,
    /// Radix index from rejected request IDs to immutable rejection records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    create_rejections: Option<String>,
}

fn serialize_namespace_bindings<S: serde::Serializer>(
    names: &BTreeMap<String, NamespaceBinding>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    // The existing binding decoder accepts both struct fields and positional
    // tuples. Compact writes also make room in a previously full namespace.
    let mut map = serializer.serialize_map(Some(names.len()))?;
    for (name, binding) in names {
        map.serialize_entry(
            name,
            &(binding.table_id, binding.request_id, binding.visible),
        )?;
    }
    map.end()
}

impl TableNamespace {
    fn validate(&self) -> Result<(), StorageError> {
        if self.format_version != TABLE_NAMESPACE_FORMAT {
            return Err(StorageError::UnsupportedCatalog);
        }
        self.fence.validate()?;
        self.rejection_root()?;
        if self.owner_cluster.is_some_and(|id| id.is_nil())
            || self.epoch == 0
            || self.revision < self.epoch
        {
            return Err(StorageError::InvalidCatalog);
        }
        let mut ids = BTreeSet::new();
        for (name, binding) in &self.names {
            if crate::protocol::validate_identifier(name).is_err()
                || binding.request_id.is_nil()
                || binding.table_id.is_nil()
                || !ids.insert(binding.table_id)
            {
                return Err(StorageError::InvalidCatalog);
            }
        }
        Ok(())
    }

    fn advance(&mut self) -> Result<(), StorageError> {
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or(StorageError::LimitExceeded)?;
        Ok(())
    }

    fn rejection_root(&self) -> Result<Option<PageHash>, StorageError> {
        self.create_rejections
            .as_deref()
            .map(|hash| parse_hex(hash).ok_or(StorageError::InvalidCatalog))
            .transpose()
    }

    fn fits_name_reservation(&self) -> bool {
        // Name admission must leave space for the first rejection pointer
        // and for decimal growth of the counters during later root writes.
        // At admission the root is unfrozen and the new binding is hidden.
        // Both booleans already use the longer spelling (false).
        let counter_growth = [self.revision, self.epoch, self.fence.scheduler_term]
            .into_iter()
            .map(|value| (u64::MAX.ilog10() - value.ilog10()) as usize)
            .sum::<usize>();
        let pointer_growth = if self.create_rejections.is_none() {
            REJECTION_POINTER_BYTES
        } else {
            0
        };
        bounded(self, MAX_CATALOG_BYTES - counter_growth - pointer_growth).is_ok()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedTableNamespace {
    root: TableNamespace,
    etag: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceBindingPage<'a> {
    pub bindings: Vec<(&'a str, NamespaceBinding)>,
    pub next: Option<&'a str>,
}

impl LoadedTableNamespace {
    pub fn fence(&self) -> CatalogFence {
        self.root.fence
    }
    pub fn owner_cluster(&self) -> Option<Uuid> {
        self.root.owner_cluster
    }
    pub fn is_frozen(&self) -> bool {
        self.root.frozen
    }
    pub fn binding(&self, name: &str) -> Option<NamespaceBinding> {
        self.root.names.get(name).copied()
    }
    pub fn resolve(&self, name: &str) -> Option<Uuid> {
        self.binding(name)
            .filter(|binding| binding.visible)
            .map(|binding| binding.table_id)
    }
    /// Page an immutable namespace snapshot. Each cursor is the preceding name.
    pub fn binding_page(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<NamespaceBindingPage<'_>, StorageError> {
        use std::ops::Bound::{Excluded, Unbounded};
        super::super::listing::validate_limit(limit)?;
        let start = after.map_or(Unbounded, Excluded);
        let mut entries = self.root.names.range::<str, _>((start, Unbounded));
        let bindings: Vec<_> = entries
            .by_ref()
            .take(limit)
            .map(|(name, binding)| (name.as_str(), *binding))
            .collect();
        let next = entries
            .next()
            .and_then(|_| bindings.last().map(|(name, _)| *name));
        Ok(NamespaceBindingPage { bindings, next })
    }

    pub fn bindings(&self) -> impl Iterator<Item = (&str, NamespaceBinding)> {
        self.root
            .names
            .iter()
            .map(|(name, binding)| (name.as_str(), *binding))
    }

    fn check(&self, fence: CatalogFence, frozen: bool) -> Result<(), StorageError> {
        if self.fence() != fence || self.is_frozen() != frozen {
            return Err(StorageError::Conflict);
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateIntent {
    format_version: u32,
    snapshot: TableSnapshot,
    decision: Decision,
    #[serde(skip_serializing_if = "Option::is_none")]
    name_conflict_body: Option<String>,
}

impl CreateIntent {
    fn new(snapshot: TableSnapshot, decision: Decision) -> Result<Self, StorageError> {
        let body = create_rejection_body(
            decision.request_id,
            ErrorCode::Conflict,
            "table name already exists",
        )?;
        Ok(Self {
            format_version: CONTROL_FORMAT,
            snapshot,
            decision,
            name_conflict_body: Some(body),
        })
    }

    fn validate(&self, binding: &TableRequestBinding, name: &str) -> Result<(), StorageError> {
        if self.format_version != CONTROL_FORMAT {
            return Err(StorageError::UnsupportedCatalog);
        }
        self.snapshot.validate()?;
        self.decision.validate()?;
        let descriptor = &self.snapshot.descriptor;
        let decision = &self.decision;
        let request = parse_request(decision.request_body.as_bytes())
            .map_err(|_| StorageError::InvalidCatalog)?;
        let Operation::Create(payload) = request.operation else {
            return Err(StorageError::InvalidCatalog);
        };
        if decision.response_status != 200
            || decision.id.is_nil()
            || decision.base_revision != 0
            || decision.parent.is_some()
            || decision.request_id != binding.request_id
            || descriptor.id != binding.table_id
            || name != descriptor.name
            || descriptor.name != payload.name
            || binding.admission.is_some() && binding.create_name() != Some(name)
            || descriptor.schema != payload.schema
            || descriptor.format != payload.format
            || descriptor.key != payload.key
            || descriptor.nullable_columns != payload.nullable_columns
            || self.snapshot.index.shard_count != 0
            || !binding.matches_body(decision.request_body.as_bytes())
        {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(())
    }

    fn reject(self) -> Result<Decision, StorageError> {
        let mut decision = self.decision;
        decision.response_status = ErrorCode::Conflict.status_code();
        decision.response_body = self
            .name_conflict_body
            .ok_or(StorageError::InvalidCatalog)?;
        decision.validate()?;
        Ok(decision)
    }
}

fn create_rejection_body(
    request_id: Uuid,
    code: ErrorCode,
    message: &str,
) -> Result<String, StorageError> {
    serde_json::to_string(&ErrorResponse {
        request_id: Some(request_id),
        error: ProtocolError::new(code, message, Outcome::NotApplied),
    })
    .map_err(|_| StorageError::InvalidCatalog)
}

impl<B: ObjectStore> Storage<B> {
    pub async fn load_table_namespace(&self) -> Result<LoadedTableNamespace, StorageError> {
        let stored = self
            .read(&ObjectKey::table_namespace(), MAX_CATALOG_BYTES)
            .await?;
        // Recognize an incompatible catalog before decoding its fields.
        #[derive(Deserialize)]
        struct Version {
            format_version: u32,
        }
        if object::<Version>(&stored.bytes, MAX_CATALOG_BYTES)?.format_version
            != TABLE_NAMESPACE_FORMAT
        {
            return Err(StorageError::UnsupportedCatalog);
        }
        let root: TableNamespace = object(&stored.bytes, MAX_CATALOG_BYTES)?;
        root.validate()?;
        Ok(LoadedTableNamespace {
            root,
            etag: nonempty(stored.etag, StorageError::Unavailable)?,
        })
    }

    /// Resolve only durable terminal results. Callers with a request body must
    /// verify its exact bytes against the binding before invoking this method.
    pub async fn replay_table_request(
        &self,
        binding: &TableRequestBinding,
        budget: HistoryBudget,
    ) -> Result<Option<Decision>, StorageError> {
        let deadline = budget.deadline();
        let mut reads = Reads {
            records: 0,
            bytes: 0,
        };
        if binding.create_name().is_some() {
            let ns = deadline_read(deadline, self.load_table_namespace()).await?;
            if let Some(decision) = self
                .lookup_create_rejection(&ns, binding, budget, &mut reads)
                .await?
            {
                return Ok(Some(decision));
            }
        }
        let head = match deadline_read(deadline, self.load_table_head(binding.table_id)).await {
            Ok(head) => head,
            Err(StorageError::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        let decision = match self
            .lookup_table_history(&head, binding, budget, &mut reads)
            .await?
        {
            HistoryLookup::Absent => return Ok(None),
            HistoryLookup::IdentityConflict => return Err(StorageError::Conflict),
            HistoryLookup::Found(decision) => decision,
        };
        if decision.base_revision == 0 {
            self.prove_create_publication(&head, binding, &decision, budget, &mut reads, true)
                .await?;
        } else if decision.response_status == 200 && head.state() == TableHeadState::Retired {
            let request = parse_request(decision.request_body.as_bytes())
                .map_err(|_| StorageError::InvalidCatalog)?;
            if matches!(request.operation, Operation::Drop(_)) {
                deadline_read(
                    deadline,
                    self.finish_table_drop(head.fence(), head.table_id()),
                )
                .await?;
            }
        }
        Ok(Some(decision))
    }

    pub(super) async fn prove_create_publication(
        &self,
        head: &LoadedTableHead,
        binding: &TableRequestBinding,
        decision: &Decision,
        budget: HistoryBudget,
        reads: &mut Reads,
        finish: bool,
    ) -> Result<(), StorageError> {
        let invalid = StorageError::InvalidCatalog;
        let request = parse_request(decision.request_body.as_bytes()).map_err(|_| invalid)?;
        let Operation::Create(create) = request.operation else {
            return Err(invalid);
        };
        let name = &create.name;
        let table = head.table_id();
        if decision.response_status != 200
            || name != &head.snapshot().descriptor.name
            || binding.admission.is_some() && binding.create_name() != Some(name)
        {
            return Err(invalid);
        }
        let deadline = budget.deadline();
        let fresh;
        let retired = if head.state() == TableHeadState::Retired {
            head
        } else {
            let ns = deadline_read(deadline, self.load_table_namespace()).await?;
            if let Some(entry) = ns
                .binding(name)
                .filter(|entry| entry.table_id == table && entry.request_id == binding.request_id)
            {
                if entry.visible {
                    return Ok(());
                }
                if finish && !ns.is_frozen() {
                    deadline_read(deadline, self.finish_table_create(ns.fence(), table, name))
                        .await?;
                    return Ok(());
                }
                return Err(StorageError::Ambiguous);
            }
            // The namespace was read after this head. A DROP may have won
            // in between, and its generation may already have been replaced.
            fresh = deadline_read(deadline, self.load_table_head(table))
                .await
                .map_err(referenced)?;
            &fresh
        };
        if retired.state() != TableHeadState::Retired {
            return Err(StorageError::Ambiguous);
        }
        let drop_id = retired.head.decision_head;
        let key = ObjectKey::table_decision(table, drop_id);
        let stored = self
            .read_table_history_object(&key, super::super::MAX_DECISION_BYTES, budget, reads)
            .await?;
        let drop = Decision::decode(&stored.bytes)?;
        let request = parse_request(drop.request_body.as_bytes()).map_err(|_| invalid)?;
        if drop.id != drop_id
            || drop.response_status != 200
            || drop.parent.is_none()
            || drop.base_revision < decision.revision
            || drop.revision > retired.revision()
            || !matches!(request.operation, Operation::Drop(payload) if payload.table_id == table)
        {
            return Err(invalid);
        }
        Ok(())
    }

    /// Resolve a live name for admission under the currently installed fence.
    pub async fn resolve_table_name(
        &self,
        name: &str,
        expected: CatalogFence,
    ) -> Result<LoadedTableHead, StorageError> {
        let ns = self.load_table_namespace().await?;
        ns.check(expected, false)?;
        let table = ns.resolve(name).ok_or(StorageError::NotFound)?;
        let head = self.load_table_head(table).await.map_err(referenced)?;
        if head.fence() != expected || head.head.epoch != ns.root.epoch {
            return Err(StorageError::Conflict);
        }
        if head.state() != TableHeadState::Live {
            return Err(StorageError::NotFound);
        }
        Ok(head)
    }

    pub async fn initialize_table_namespace(
        &self,
        fence: CatalogFence,
        owner_cluster: Option<Uuid>,
    ) -> Result<LoadedTableNamespace, StorageError> {
        fence.validate()?;
        let loaded = match self.load_table_namespace().await {
            Ok(loaded) => loaded,
            Err(StorageError::NotFound) => {
                let root = TableNamespace {
                    format_version: TABLE_NAMESPACE_FORMAT,
                    owner_cluster,
                    revision: 1,
                    epoch: 1,
                    fence,
                    frozen: false,
                    names: BTreeMap::new(),
                    create_rejections: None,
                };
                match self
                    .write_table_namespace(&root, WriteCondition::Create)
                    .await
                {
                    Ok(etag) => LoadedTableNamespace { root, etag },
                    Err(StorageError::Ambiguous | StorageError::Conflict) => self
                        .load_table_namespace()
                        .await
                        .map_err(uncertain_absence)?,
                    Err(error) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        };
        if loaded.owner_cluster() != owner_cluster {
            return Err(StorageError::Conflict);
        }
        Ok(loaded)
    }

    /// The caller authorizes the run change using the existing scheduler protocol.
    /// The monotonically advancing epoch also orders cold starts with reset terms.
    pub async fn freeze_table_namespace(
        &self,
        expected: CatalogFence,
        next: CatalogFence,
        transition: FenceTransition,
    ) -> Result<LoadedTableNamespace, StorageError> {
        expected.validate()?;
        next.validate()?;
        let valid = match transition {
            FenceTransition::Takeover => {
                expected.run_id == next.run_id && expected.scheduler_term < next.scheduler_term
            }
            FenceTransition::ColdStart => expected.run_id != next.run_id,
        };
        if !valid {
            return Err(StorageError::Conflict);
        }
        let base = self.load_table_namespace().await?;
        if base.fence() == next {
            return Ok(base);
        }
        if base.fence() != expected {
            return Err(StorageError::Conflict);
        }
        let mut root = base.root;
        root.advance()?;
        root.epoch = root
            .epoch
            .checked_add(1)
            .ok_or(StorageError::LimitExceeded)?;
        root.fence = next;
        root.frozen = true;
        self.replace_table_namespace(root, &base.etag).await
    }

    /// Resume a frozen barrier from durable metadata. A stale recovery cannot
    /// overwrite a newer head or reopen a newer namespace.
    pub async fn recover_table_namespace(
        &self,
        expected: CatalogFence,
    ) -> Result<LoadedTableNamespace, StorageError> {
        let base = self.load_table_namespace().await?;
        if base.fence() == expected && !base.is_frozen() {
            return Ok(base);
        }
        base.check(expected, true)?;
        let mut root = base.root.clone();
        let mut after = None;
        loop {
            let page = base.binding_page(after, super::super::MAX_LIST_PAGE)?;
            for (name, binding) in page.bindings {
                let loaded = self.adopt_table_head(&base, name, binding).await?;
                match loaded.state() {
                    TableHeadState::Retired => {
                        root.names.remove(name);
                    }
                    TableHeadState::Live => {
                        root.names.insert(
                            name.to_owned(),
                            NamespaceBinding {
                                visible: true,
                                ..binding
                            },
                        );
                    }
                }
            }
            let Some(next) = page.next else { break };
            after = Some(next);
        }
        root.frozen = false;
        root.advance()?;
        self.replace_table_namespace(root, &base.etag).await
    }

    /// Stage a recoverable, initially empty generation, then reserve its name.
    /// The caller stages the initial range-index page before this operation.
    pub async fn reserve_table(
        &self,
        expected: CatalogFence,
        binding: &TableRequestBinding,
        name: &str,
        snapshot: TableSnapshot,
        decision: Decision,
    ) -> Result<TableCreateReservation, StorageError> {
        let intent = CreateIntent::new(snapshot, decision)?;
        intent.validate(binding, name)?;
        let persisted = self.load_table_request(binding.request_id).await?;
        if &persisted != binding {
            return Err(StorageError::Conflict);
        }
        let table = binding.table_id;
        let base = self.load_table_namespace().await?;
        let budget = HistoryBudget::new(
            64,
            MAX_CREATE_BYTES + 64 * super::super::MAX_INDEX_PAGE_BYTES,
            nabedra_rt::time::now() + std::time::Duration::from_secs(30),
        )?;
        let mut reads = Reads {
            records: 0,
            bytes: 0,
        };
        if let Some(rejected) = self
            .lookup_create_rejection(&base, binding, budget, &mut reads)
            .await?
        {
            return Ok(TableCreateReservation::Rejected(rejected));
        }
        base.check(expected, false)?;
        if binding.admitted_fence() != Some(expected) || binding.create_name() != Some(name) {
            return Err(StorageError::Conflict);
        }
        let reserved = NamespaceBinding {
            table_id: table,
            request_id: binding.request_id,
            visible: false,
        };
        let existing = base.binding(name);
        if let Some(existing) = existing
            && existing.table_id == table
            && existing.request_id == binding.request_id
        {
            return Ok(TableCreateReservation::Reserved(existing));
        }
        match self.load_table_head(table).await {
            Ok(_) => return Err(StorageError::Conflict),
            Err(StorageError::NotFound) => {}
            Err(error) => return Err(error),
        }
        let mut root = base.root;
        root.advance()?;
        if existing.is_none() {
            root.names.insert(name.to_owned(), reserved);
        }
        let rejection = if existing.is_none() && !root.fits_name_reservation() {
            root.names.remove(name);
            let decision = self
                .stage_create_capacity_rejection(table, intent.decision)
                .await?;
            Some((decision.id, decision))
        } else {
            self.open_range_index(
                table,
                &intent.snapshot.index,
                intent.snapshot.index.key_type,
            )
            .await
            .map_err(referenced)?;
            let intent = self.stage_create_intent(binding, name, intent).await?;
            // Legacy index entries use the table UUID to refer to its intent.
            if existing.is_some() {
                Some((table, intent.reject()?))
            } else {
                None
            }
        };
        let result = if let Some((receipt, decision)) = rejection {
            // Reservation and rejection compete on the same namespace CAS.
            // Only a rejection reachable through that CAS can settle a receipt.
            let (index, pages) = self
                .index_insert_scoped(
                    None,
                    root.rejection_root()?,
                    binding.request_id,
                    receipt,
                    budget.deadline(),
                )
                .await?;
            root.create_rejections = Some(hex(&index));
            self.put_index_pages_scoped(None, pages, budget.deadline())
                .await?;
            TableCreateReservation::Rejected(decision)
        } else {
            TableCreateReservation::Reserved(reserved)
        };
        match self.replace_table_namespace(root, &base.etag).await {
            Ok(_) => Ok(result),
            Err(error @ (StorageError::Conflict | StorageError::Ambiguous)) => {
                let fresh = self.load_table_namespace().await?;
                if let Some(rejected) = self
                    .lookup_create_rejection(&fresh, binding, budget, &mut reads)
                    .await?
                {
                    return Ok(TableCreateReservation::Rejected(rejected));
                }
                match fresh.binding(name) {
                    Some(found)
                        if found.table_id == table && found.request_id == binding.request_id =>
                    {
                        Ok(TableCreateReservation::Reserved(found))
                    }
                    _ => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn stage_create_capacity_rejection(
        &self,
        table: Uuid,
        mut decision: Decision,
    ) -> Result<Decision, StorageError> {
        // A losing rejection can leave this object behind. Give it an ID
        // distinct from the original CREATE decision and the legacy index value.
        let id = loop {
            let id = nabedra_rt::ids::uuid_v4();
            if id != table && id != decision.id {
                break id;
            }
        };
        decision.id = id;
        decision.response_status = ErrorCode::LimitExceeded.status_code();
        decision.response_body = create_rejection_body(
            decision.request_id,
            ErrorCode::LimitExceeded,
            "table namespace exceeds size limit",
        )?;
        self.write_immutable(
            &ObjectKey::table_decision(table, id),
            decision.encode()?,
            super::super::MAX_DECISION_BYTES,
        )
        .await?;
        Ok(decision)
    }

    async fn stage_create_intent(
        &self,
        binding: &TableRequestBinding,
        name: &str,
        intent: CreateIntent,
    ) -> Result<CreateIntent, StorageError> {
        let table = binding.table_id;
        let key = ObjectKey::table_create(table);
        match self
            .write_immutable(&key, bounded(&intent, MAX_CREATE_BYTES)?, MAX_CREATE_BYTES)
            .await
        {
            Ok(()) => Ok(intent),
            Err(StorageError::Conflict) => {
                // A retry can carry another candidate decision ID. Keep the
                // original durable intent that matches this request and snapshot.
                let stored = self
                    .read(&key, MAX_CREATE_BYTES)
                    .await
                    .map_err(referenced)?;
                let existing: CreateIntent = object(&stored.bytes, MAX_CREATE_BYTES)?;
                existing.validate(binding, name)?;
                if existing.snapshot != intent.snapshot {
                    return Err(StorageError::Conflict);
                }
                Ok(existing)
            }
            Err(error) => Err(error),
        }
    }

    async fn lookup_create_rejection(
        &self,
        ns: &LoadedTableNamespace,
        binding: &TableRequestBinding,
        budget: HistoryBudget,
        reads: &mut Reads,
    ) -> Result<Option<Decision>, StorageError> {
        let (Some(name), Some(root)) = (binding.create_name(), ns.root.rejection_root()?) else {
            return Ok(None);
        };
        let Some(receipt) = self
            .index_find_scoped(
                None,
                &root,
                binding.request_id,
                budget.deadline(),
                reads,
                budget.caps(),
            )
            .await?
        else {
            return Ok(None);
        };
        let table = binding.table_id;
        let decision = if receipt == table {
            let key = ObjectKey::table_create(table);
            let stored = self
                .read_table_history_object(&key, MAX_CREATE_BYTES, budget, reads)
                .await?;
            let intent: CreateIntent = object(&stored.bytes, MAX_CREATE_BYTES)?;
            intent.validate(binding, name)?;
            intent.reject()?
        } else {
            let key = ObjectKey::table_decision(table, receipt);
            let stored = self
                .read_table_history_object(&key, super::super::MAX_DECISION_BYTES, budget, reads)
                .await?;
            let decision = Decision::decode(&stored.bytes)?;
            let request = parse_request(decision.request_body.as_bytes())
                .map_err(|_| StorageError::InvalidCatalog)?;
            if decision.id != receipt
                || decision.request_id != binding.request_id
                || decision.base_revision != 0
                || decision.parent.is_some()
                || decision.response_status != ErrorCode::LimitExceeded.status_code()
                || !binding.matches_body(decision.request_body.as_bytes())
                || !matches!(request.operation, Operation::Create(create) if create.name == name)
            {
                return Err(StorageError::InvalidCatalog);
            }
            decision
        };
        budget.check_deadline()?;
        Ok(Some(decision))
    }

    pub async fn finish_table_create(
        &self,
        expected: CatalogFence,
        table: Uuid,
        name: &str,
    ) -> Result<LoadedTableHead, StorageError> {
        let base = self.load_table_namespace().await?;
        base.check(expected, false)?;
        let reservation = base
            .binding(name)
            .filter(|binding| binding.table_id == table)
            .ok_or(StorageError::Conflict)?;
        let head = self.adopt_table_head(&base, name, reservation).await?;
        if head.state() != TableHeadState::Live {
            return Err(StorageError::Conflict);
        }
        if reservation.visible {
            return Ok(head);
        }
        let mut root = base.root;
        root.advance()?;
        root.names.insert(
            name.to_owned(),
            NamespaceBinding {
                visible: true,
                ..reservation
            },
        );
        self.replace_table_namespace(root, &base.etag).await?;
        Ok(head)
    }

    pub async fn finish_table_drop(
        &self,
        expected: CatalogFence,
        table: Uuid,
    ) -> Result<(), StorageError> {
        let base = self.load_table_namespace().await?;
        let head = self.load_table_head(table).await?;
        if head.state() != TableHeadState::Retired {
            return Err(StorageError::Conflict);
        }
        let name = &head.snapshot().descriptor.name;
        if base
            .binding(name)
            .is_none_or(|binding| binding.table_id != table)
        {
            return Ok(());
        }
        base.check(expected, false)?;
        let mut root = base.root;
        root.advance()?;
        root.names.remove(name);
        self.replace_table_namespace(root, &base.etag).await?;
        Ok(())
    }

    async fn adopt_table_head(
        &self,
        ns: &LoadedTableNamespace,
        name: &str,
        binding: NamespaceBinding,
    ) -> Result<LoadedTableHead, StorageError> {
        let table = binding.table_id;
        for _ in 0..CAS_ATTEMPTS {
            match self.load_table_head(table).await {
                Ok(base) => {
                    if base.snapshot().descriptor.name != name || base.head.epoch > ns.root.epoch {
                        return Err(StorageError::Conflict);
                    }
                    if base.head.epoch == ns.root.epoch {
                        if base.fence() != ns.fence() {
                            return Err(StorageError::InvalidCatalog);
                        }
                        return Ok(base);
                    }
                    if !ns.is_frozen() {
                        return Err(StorageError::Conflict);
                    }
                    let mut head = base.head;
                    head.advance()?;
                    head.epoch = ns.root.epoch;
                    head.fence = ns.fence();
                    match self
                        .write_table_head(&head, WriteCondition::Match(&base.etag))
                        .await
                    {
                        Ok(etag) => return Ok(LoadedTableHead { head, etag }),
                        Err(StorageError::Conflict | StorageError::Ambiguous) => continue,
                        Err(error) => return Err(error),
                    }
                }
                Err(StorageError::NotFound) if !binding.visible => {
                    match self.initialize_table_head(ns, name, binding).await {
                        Ok(head) => return Ok(head),
                        Err(StorageError::Conflict | StorageError::Ambiguous) => continue,
                        Err(error) => return Err(error),
                    }
                }
                Err(error) => return Err(referenced(error)),
            }
        }
        // A preceding ambiguous table write may still be in flight.
        Err(StorageError::Ambiguous)
    }

    async fn initialize_table_head(
        &self,
        ns: &LoadedTableNamespace,
        name: &str,
        reservation: NamespaceBinding,
    ) -> Result<LoadedTableHead, StorageError> {
        let table = reservation.table_id;
        let bytes = self
            .read(&ObjectKey::table_create(table), MAX_CREATE_BYTES)
            .await
            .map_err(referenced)?;
        let intent: CreateIntent = object(&bytes.bytes, MAX_CREATE_BYTES)?;
        let binding = self
            .load_table_request(reservation.request_id)
            .await
            .map_err(referenced)?;
        if binding.table_id != reservation.table_id {
            return Err(StorageError::InvalidCatalog);
        }
        intent.validate(&binding, name)?;
        let decision = intent.decision;
        let deadline = nabedra_rt::time::now() + std::time::Duration::from_secs(30);
        let (root, pages) = self
            .index_insert_scoped(
                Some(table),
                None,
                decision.request_id,
                decision.id,
                deadline,
            )
            .await?;
        let head = TableHead {
            format_version: CONTROL_FORMAT,
            epoch: ns.root.epoch,
            fence: ns.fence(),
            revision: decision.revision,
            state: TableHeadState::Live,
            snapshot: intent.snapshot,
            decision_head: decision.id,
            decision_index: hex(&root),
            pins: BTreeSet::new(),
        };
        self.put_index_pages_scoped(Some(table), pages, deadline)
            .await?;
        self.write_immutable(
            &ObjectKey::table_decision(table, decision.id),
            decision.encode()?,
            super::super::MAX_DECISION_BYTES,
        )
        .await?;
        let etag = self.write_table_head(&head, WriteCondition::Create).await?;
        Ok(LoadedTableHead { head, etag })
    }

    async fn replace_table_namespace(
        &self,
        root: TableNamespace,
        etag: &str,
    ) -> Result<LoadedTableNamespace, StorageError> {
        match self
            .write_table_namespace(&root, WriteCondition::Match(etag))
            .await
        {
            Ok(etag) => Ok(LoadedTableNamespace { root, etag }),
            Err(StorageError::Ambiguous) => {
                let current = self
                    .load_table_namespace()
                    .await
                    .map_err(|_| StorageError::Ambiguous)?;
                if current.root == root {
                    Ok(current)
                } else {
                    Err(StorageError::Ambiguous)
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn write_table_namespace(
        &self,
        root: &TableNamespace,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        root.validate()?;
        let etag = self
            .put(
                &ObjectKey::table_namespace(),
                bounded(root, MAX_CATALOG_BYTES)?,
                condition,
            )
            .await?;
        nonempty(etag, StorageError::Ambiguous)
    }
}
