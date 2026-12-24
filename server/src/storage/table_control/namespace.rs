//! Name reservation and takeover. A frozen namespace is one stable enumeration;
//! the final CAS publishes recovered names and reopens admission together.
use super::namespace_index::{NamePageRef, NameStage, PreparedNameEdit};
use super::namespace_snapshot::generation_deadline;
use super::*;
use crate::protocol::{ErrorCode, ErrorResponse, Outcome, ProtocolError};

pub const TABLE_NAMESPACE_FORMAT: u32 = 9;
const MAX_CREATE_BYTES: usize = 2 * super::super::MAX_DECISION_BYTES + MAX_CATALOG_BYTES;
const CAS_ATTEMPTS: usize = 8;
#[cfg(not(test))]
const RECOVERY_PAGE_ENTRIES: usize = 128;
#[cfg(test)]
const RECOVERY_PAGE_ENTRIES: usize = 13;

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
pub(super) struct TableNamespace {
    format_version: u32,
    owner_cluster: Option<Uuid>,
    pub(super) deployment: Uuid,
    revision: Uuid,
    epoch: u64,
    fence: CatalogFence,
    frozen: bool,
    pub(super) generation: Uuid,
    pub(super) generation_deadline: u64,
    pub(super) names: Option<NamePageRef>,
    // This ordered request index is published in the same CAS as name changes.
    pub(super) create_rejections: Option<NamePageRef>,
}

impl TableNamespace {
    fn validate(&self) -> Result<(), StorageError> {
        if self.format_version != TABLE_NAMESPACE_FORMAT {
            return Err(StorageError::UnsupportedCatalog);
        }
        self.fence.validate()?;
        if self.owner_cluster.is_some_and(|id| id.is_nil())
            || self.deployment.is_nil()
            || self.revision.is_nil()
            || self.generation.is_nil()
            || self.epoch == 0
            || self.generation_deadline == 0
        {
            return Err(StorageError::InvalidCatalog);
        }
        for root in [&self.names, &self.create_rejections].into_iter().flatten() {
            root.validate()?;
        }
        Ok(())
    }

    fn advance(&mut self) {
        self.revision = nabedra_rt::ids::uuid_v4();
    }

    pub(super) fn rotate_generation(&mut self, now: u64) {
        self.advance();
        self.generation = nabedra_rt::ids::uuid_v4();
        self.generation_deadline = generation_deadline(now);
    }

    pub(super) fn stage(&self) -> NameStage {
        NameStage {
            deployment: self.deployment,
            generation: self.generation,
        }
    }

    fn seal_overdue_generation(&mut self, now: u64) {
        if !self.frozen && now >= self.generation_deadline {
            self.rotate_generation(now);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedTableNamespace {
    pub(super) root: TableNamespace,
    pub(super) etag: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceBindingPage {
    pub bindings: Vec<(String, NamespaceBinding)>,
    pub next: Option<String>,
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

    pub(super) fn check(&self, fence: CatalogFence, frozen: bool) -> Result<(), StorageError> {
        if self.fence() != fence || self.is_frozen() != frozen {
            return Err(StorageError::Conflict);
        }
        Ok(())
    }
}

enum CreateReservation {
    New(Box<ReservedCreate>),
    Existing(NamespaceBinding),
    Rejected(Decision),
}

struct ReservedCreate {
    namespace: LoadedTableNamespace,
    edit: PreparedNameEdit,
    reservation: NamespaceBinding,
    intent: CreateIntent,
}

fn rejection_key(request: Uuid) -> String {
    format!("r{}", request.simple())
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
        let asked = match &request.operation {
            Operation::Create(payload) => {
                descriptor.name == payload.name
                    && descriptor.schema == payload.schema
                    && descriptor.format == payload.format
                    && descriptor.key == payload.key
                    && descriptor.nullable_columns == payload.nullable_columns
                    && self.snapshot.index.is_empty()
            }
            Operation::Save(payload) => descriptor.name == payload.name,
            _ => false,
        };
        if !asked
            || decision.version != Decision::TABLE_FORMAT
            || decision.response_status != 200
            || decision.id.is_nil()
            || decision.base_revision != 0
            || decision.parent.is_some()
            || decision.request_id != binding.request_id
            || descriptor.id != binding.table_id
            || name != descriptor.name
            || binding.admission.is_some() && binding.create_name() != Some(name)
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
        let root: TableNamespace = object(&stored.bytes, SMALL_CONTROL_BYTES)?;
        root.validate()?;
        Ok(LoadedTableNamespace {
            root,
            etag: nonempty(stored.etag, StorageError::Unavailable)?,
        })
    }

    pub async fn namespace_binding(
        &self,
        namespace: &LoadedTableNamespace,
        name: &str,
    ) -> Result<Option<NamespaceBinding>, StorageError> {
        let binding = self
            .lookup_namespace_index(namespace.root.names.as_ref(), name, None)
            .await;
        self.check_namespace_read(namespace, binding).await
    }

    pub async fn namespace_resolve(
        &self,
        namespace: &LoadedTableNamespace,
        name: &str,
    ) -> Result<Option<Uuid>, StorageError> {
        Ok(self
            .namespace_binding(namespace, name)
            .await?
            .filter(|binding| binding.visible)
            .map(|binding| binding.table_id))
    }

    /// A bounded page from the supplied immutable snapshot. The caller must
    /// retry on Conflict if maintenance has reclaimed an unpinned old root.
    pub async fn namespace_binding_page(
        &self,
        namespace: &LoadedTableNamespace,
        after: Option<&str>,
        limit: usize,
    ) -> Result<NamespaceBindingPage, StorageError> {
        let page = self
            .scan_namespace_index(namespace.root.names.as_ref(), after, limit)
            .await;
        self.check_namespace_read(namespace, page).await
    }

    async fn check_namespace_read<T>(
        &self,
        namespace: &LoadedTableNamespace,
        result: Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        if matches!(result, Err(StorageError::NotFound)) {
            let current = self.load_table_namespace().await?;
            return if current.root.names == namespace.root.names {
                Err(StorageError::InvalidCatalog)
            } else {
                Err(StorageError::Conflict)
            };
        }
        result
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
        if decision.parent.is_none() {
            self.prove_create_publication(&head, binding, &decision, budget, &mut reads, true)
                .await?;
        } else if decision.response_status == 200 && head.state() == TableHeadState::Retired {
            let request = parse_request(decision.request_body.as_bytes())
                .map_err(|_| StorageError::InvalidCatalog)?;
            if matches!(request.operation, Operation::Drop(_)) {
                deadline_read(
                    deadline,
                    self.finish_table_drop_from_head(head.fence(), &head),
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
        let name = match &request.operation {
            Operation::Create(create) => &create.name,
            Operation::Save(save) => &save.name,
            _ => return Err(invalid),
        };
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
            if let Some(entry) = deadline_read(deadline, self.namespace_binding(&ns, name))
                .await?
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
        if drop.version != Decision::TABLE_FORMAT
            || drop.id != drop_id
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
        let table = self
            .namespace_resolve(&ns, name)
            .await?
            .ok_or(StorageError::NotFound)?;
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
                    deployment: nabedra_rt::ids::uuid_v4(),
                    revision: nabedra_rt::ids::uuid_v4(),
                    epoch: 1,
                    fence,
                    frozen: false,
                    generation: nabedra_rt::ids::uuid_v4(),
                    generation_deadline: generation_deadline(crate::node::queue_runtime::now_ms()),
                    names: None,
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
        root.rotate_generation(crate::node::queue_runtime::now_ms());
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
        self.recover_table_namespace_checked(expected, |_| {}, || async { Ok(()) })
            .await
    }

    /// The supervised controller renews its lease during the walk, then holds
    /// its control-publication guard across the exact namespace thaw CAS.
    pub(crate) async fn recover_table_namespace_checked<A, F>(
        &self,
        expected: CatalogFence,
        mut progress: impl FnMut(Option<&str>),
        authorize_thaw: impl Fn() -> F + Send + Sync,
    ) -> Result<LoadedTableNamespace, StorageError>
    where
        A: Send,
        F: Future<Output = Result<A, StorageError>> + Send,
    {
        let base = self.load_table_namespace().await?;
        if base.fence() == expected && !base.is_frozen() {
            return Ok(base);
        }
        base.check(expected, true)?;
        progress(None);
        let mut root = base.root.clone();
        let mut after = None;
        loop {
            let page = self
                .retry_recovery_step(&base, || async {
                    self.namespace_binding_page(&base, after.as_deref(), RECOVERY_PAGE_ENTRIES)
                        .await
                })
                .await?;
            for (name, binding) in page.bindings {
                let loaded = self
                    .retry_recovery_step(&base, || async {
                        self.adopt_table_head(&base, &name, binding).await
                    })
                    .await?;
                let replacement = match loaded.state() {
                    TableHeadState::Retired => None,
                    TableHeadState::Live if binding.visible => {
                        progress(Some(&name));
                        continue;
                    }
                    TableHeadState::Live => Some(NamespaceBinding {
                        visible: true,
                        ..binding
                    }),
                };
                root.names = self
                    .retry_recovery_step(&base, || async {
                        self.edit_namespace_index(
                            root.names.as_ref(),
                            root.stage(),
                            &name,
                            replacement,
                        )
                        .await
                    })
                    .await?;
                progress(Some(&name));
            }
            let Some(next) = page.next else { break };
            after = Some(next);
        }
        root.frozen = false;
        root.advance();
        self.retry_recovery_step(&base, || async {
            let _authority = authorize_thaw().await?;
            self.replace_table_namespace(root.clone(), &base.etag).await
        })
        .await
    }

    /// Retry an idempotent read, adoption or immutable stage at its current
    /// position. Only a transient I/O failure enters the backoff loop.
    async fn retry_recovery_step<T, F>(
        &self,
        base: &LoadedTableNamespace,
        mut step: impl FnMut() -> F,
    ) -> Result<T, StorageError>
    where
        F: Future<Output = Result<T, StorageError>> + Send,
    {
        fn transient<T>(result: &Result<T, StorageError>) -> bool {
            matches!(
                result,
                Err(StorageError::Unavailable | StorageError::Ambiguous)
            )
        }

        match step().await {
            Err(StorageError::Unavailable | StorageError::Ambiguous) => {}
            result => return result,
        }
        use std::time::Duration;
        nabedra_rt::time::timeout(Duration::from_secs(30), async {
            let mut delay = Duration::from_millis(100);
            loop {
                nabedra_rt::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(1));
                let result = match self.load_table_namespace().await {
                    Ok(current) if &current == base => step().await,
                    Ok(_) => return Err(StorageError::Conflict),
                    Err(error) => Err(error),
                };
                if !transient(&result) {
                    return result;
                }
            }
        })
        .await
        .map_err(|_| StorageError::Unavailable)?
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
        Ok(
            match self
                .reserve_table_intent(expected, binding, name, snapshot, decision)
                .await?
            {
                CreateReservation::New(create) => {
                    TableCreateReservation::Reserved(create.reservation)
                }
                CreateReservation::Existing(existing) => TableCreateReservation::Reserved(existing),
                CreateReservation::Rejected(rejection) => {
                    TableCreateReservation::Rejected(rejection)
                }
            },
        )
    }

    /// Return the exact durable CREATE decision after publishing its live
    /// name. Existing or adopted reservations use the ordinary replay proof.
    pub(crate) async fn publish_table_create(
        &self,
        expected: CatalogFence,
        binding: &TableRequestBinding,
        name: &str,
        snapshot: TableSnapshot,
        decision: Decision,
    ) -> Result<Option<Decision>, StorageError> {
        match self
            .reserve_table_intent(expected, binding, name, snapshot, decision)
            .await?
        {
            CreateReservation::New(create) => {
                let ReservedCreate {
                    namespace,
                    mut edit,
                    reservation,
                    intent,
                } = *create;
                let CreateIntent {
                    snapshot, decision, ..
                } = intent;
                self.initialize_table_head_from_intent(&namespace, snapshot, &decision)
                    .await?;
                self.promote_table_binding(namespace, &mut edit, reservation)
                    .await?;
                Ok(Some(decision))
            }
            CreateReservation::Existing(_) => {
                self.finish_table_create(expected, binding.table_id, name)
                    .await?;
                Ok(None)
            }
            CreateReservation::Rejected(rejection) => Ok(Some(rejection)),
        }
    }

    async fn reserve_table_intent(
        &self,
        expected: CatalogFence,
        binding: &TableRequestBinding,
        name: &str,
        snapshot: TableSnapshot,
        decision: Decision,
    ) -> Result<CreateReservation, StorageError> {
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
            return Ok(CreateReservation::Rejected(rejected));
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
        let mut edit = self.prepare_table_name_edit(&base, name).await?;
        let existing = edit.binding();
        if let Some(existing) = existing
            && existing.table_id == table
            && existing.request_id == binding.request_id
        {
            return Ok(CreateReservation::Existing(existing));
        }
        match self.load_table_head(table).await {
            Ok(_) => return Err(StorageError::Conflict),
            Err(StorageError::NotFound) => {}
            Err(error) => return Err(error),
        }
        self.open_range_index(
            table,
            &intent.snapshot.index,
            intent.snapshot.index.key_type,
        )
        .await
        .map_err(referenced)?;
        let intent = self.stage_create_intent(binding, name, intent).await?;
        let mut root = base.root;
        root.advance();
        let rejection = if existing.is_some() {
            // Reservation and rejection compete on the same CAS. Keep the
            // exact rejection intent reachable across name reuse and restart.
            root.create_rejections = self
                .edit_namespace_index(
                    root.create_rejections.as_ref(),
                    root.stage(),
                    &rejection_key(binding.request_id),
                    Some(reserved),
                )
                .await
                .map_err(referenced)?;
            true
        } else {
            root.names = self
                .stage_namespace_edit(&mut edit, root.stage(), Some(reserved))
                .await?;
            false
        };
        match self.replace_table_namespace(root, &base.etag).await {
            Ok(_) if rejection => Ok(CreateReservation::Rejected(intent.reject()?)),
            Ok(namespace) => Ok(CreateReservation::New(Box::new(ReservedCreate {
                namespace,
                edit,
                reservation: reserved,
                intent,
            }))),
            Err(error @ (StorageError::Conflict | StorageError::Ambiguous)) => {
                let fresh = self.load_table_namespace().await?;
                if let Some(rejected) = self
                    .lookup_create_rejection(&fresh, binding, budget, &mut reads)
                    .await?
                {
                    return Ok(CreateReservation::Rejected(rejected));
                }
                match self.namespace_binding(&fresh, name).await? {
                    Some(found)
                        if found.table_id == table && found.request_id == binding.request_id =>
                    {
                        Ok(CreateReservation::Existing(found))
                    }
                    _ => Err(error),
                }
            }
            Err(error) => Err(error),
        }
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
                // The rows of a save are other files each time. Those of the first intent are all there.
                let save = !intent.snapshot.index.is_empty() || !existing.snapshot.index.is_empty();
                // So is the page of an empty index.
                let same = TableSnapshot {
                    index: existing.snapshot.index.clone(),
                    ..intent.snapshot
                };
                if existing.snapshot != same && !save {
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
        let Some(name) = binding.create_name() else {
            return Ok(None);
        };
        let Some(rejection) = self
            .lookup_namespace_index(
                ns.root.create_rejections.as_ref(),
                &rejection_key(binding.request_id),
                Some((budget, reads)),
            )
            .await?
        else {
            return Ok(None);
        };
        if rejection.request_id != binding.request_id
            || rejection.table_id != binding.table_id
            || rejection.visible
        {
            return Err(StorageError::InvalidCatalog);
        }
        let key = ObjectKey::table_create(binding.table_id);
        let stored = self
            .read_table_history_object(&key, MAX_CREATE_BYTES, budget, reads)
            .await?;
        let intent: CreateIntent = object(&stored.bytes, MAX_CREATE_BYTES)?;
        intent.validate(binding, name)?;
        let decision = intent.reject()?;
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
        let mut edit = self.prepare_table_name_edit(&base, name).await?;
        let reservation = edit
            .binding()
            .filter(|binding| binding.table_id == table)
            .ok_or(StorageError::Conflict)?;
        let head = self.adopt_table_head(&base, name, reservation).await?;
        if head.state() != TableHeadState::Live {
            return Err(StorageError::Conflict);
        }
        if !reservation.visible {
            self.promote_table_binding(base, &mut edit, reservation)
                .await?;
        }
        Ok(head)
    }

    async fn prepare_table_name_edit(
        &self,
        base: &LoadedTableNamespace,
        name: &str,
    ) -> Result<PreparedNameEdit, StorageError> {
        let edit = self
            .prepare_namespace_edit(base.root.names.as_ref(), name)
            .await;
        self.check_namespace_read(base, edit).await
    }

    async fn promote_table_binding(
        &self,
        base: LoadedTableNamespace,
        edit: &mut PreparedNameEdit,
        reservation: NamespaceBinding,
    ) -> Result<(), StorageError> {
        let mut root = base.root;
        root.advance();
        // Just one name differs between the two CASes. A freshly reserved
        // CREATE can promote using its original edit path. A deeper original
        // ancestor reclaimed in the meantime requires reopening the winner.
        root.names = self
            .stage_namespace_edit(
                edit,
                root.stage(),
                Some(NamespaceBinding {
                    visible: true,
                    ..reservation
                }),
            )
            .await
            .map_err(uncertain_absence)?;
        self.replace_table_namespace(root, &base.etag).await?;
        Ok(())
    }

    pub async fn finish_table_drop(
        &self,
        expected: CatalogFence,
        table: Uuid,
    ) -> Result<(), StorageError> {
        let head = self.load_table_head(table).await?;
        self.finish_table_drop_from_head(expected, &head).await
    }

    async fn finish_table_drop_from_head(
        &self,
        expected: CatalogFence,
        head: &LoadedTableHead,
    ) -> Result<(), StorageError> {
        if head.state() != TableHeadState::Retired {
            return Err(StorageError::Conflict);
        }
        let base = self.load_table_namespace().await?;
        let name = &head.snapshot().descriptor.name;
        if !base
            .root
            .names
            .as_ref()
            .is_some_and(|page| page.covers(name))
        {
            return Ok(());
        }
        let mut edit = self.prepare_table_name_edit(&base, name).await?;
        if edit
            .binding()
            .is_none_or(|binding| binding.table_id != head.table_id())
        {
            return Ok(());
        }
        base.check(expected, false)?;
        let mut root = base.root;
        root.advance();
        root.names = self
            .stage_namespace_edit(&mut edit, root.stage(), None)
            .await?;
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
                    head.advance();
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
        self.initialize_table_head_from_intent(ns, intent.snapshot, &intent.decision)
            .await
    }

    async fn initialize_table_head_from_intent(
        &self,
        ns: &LoadedTableNamespace,
        snapshot: TableSnapshot,
        decision: &Decision,
    ) -> Result<LoadedTableHead, StorageError> {
        let table = snapshot.descriptor.id;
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
        self.put_index_pages_scoped(Some(table), pages, deadline)
            .await?;
        let root = self.index_job(decision, table, root, deadline).await?;
        let head = TableHead {
            format_version: TABLE_HEAD_FORMAT,
            epoch: ns.root.epoch,
            fence: ns.fence(),
            revision: decision.revision,
            publication_nonce: nabedra_rt::ids::uuid_v4(),
            state: TableHeadState::Live,
            snapshot,
            decision_head: decision.id,
            decision_index: hex(&root),
            pins: BTreeSet::new(),
        };
        self.write_immutable(
            &ObjectKey::table_decision(table, decision.id),
            decision.encode()?,
            super::super::MAX_DECISION_BYTES,
        )
        .await?;
        let etag = self.write_table_head(&head, WriteCondition::Create).await?;
        Ok(LoadedTableHead { head, etag })
    }

    pub(super) async fn replace_table_namespace(
        &self,
        mut root: TableNamespace,
        etag: &str,
    ) -> Result<LoadedTableNamespace, StorageError> {
        // A winning DDL CAS also seals an overdue generation. A sweep can
        // keep making progress even when concurrent writers win every CAS.
        root.seal_overdue_generation(crate::node::queue_runtime::now_ms());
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
                bounded(root, SMALL_CONTROL_BYTES)?,
                condition,
            )
            .await?;
        nonempty(etag, StorageError::Ambiguous)
    }
}
