//! Standalone admission, table-local publication, and durable receipt replay.
use super::*;
use crate::{
    api::response::{self, EncodedResponse},
    protocol::{CreatePayload, ErrorResponse, Request, SuccessResponse, TablePayload},
    storage::{
        CatalogFence, Decision, FenceTransition, HistoryBudget, HistoryLookup,
        LoadedClusterCatalog, LoadedTableHead, PreparedTablePublication, PublicationOutcome,
        ReaderPin, TableRequestBinding, TableSnapshot,
    },
};
use tokio::time::Duration;

pub(crate) fn operation_table_id(operation: &Operation) -> Option<Uuid> {
    Some(match operation {
        Operation::Drop(p) => p.table_id,
        Operation::AddColumn(p) => p.table_id,
        Operation::DropColumn(p) => p.table_id,
        Operation::Insert(p) | Operation::Upsert(p) => p.table_id,
        Operation::InsertMany(p) => p.table_id,
        Operation::Get(p) | Operation::Delete(p) => p.table_id,
        Operation::Update(p) => p.table_id,
        Operation::Collect(p) | Operation::Count(p) | Operation::Explain(p) => p.table_id,
        Operation::Create(_) | Operation::Describe(_) | Operation::List(_) => return None,
    })
}

fn unavailable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::OutcomeUnknown,
        "request outcome requires reconciliation",
        Outcome::Unknown,
    )
}

fn identity_conflict() -> ProtocolError {
    failure(ErrorCode::Conflict, "request identity has a different body")
}

fn terminal(decision: Decision) -> EncodedResponse {
    EncodedResponse {
        status: decision.response_status,
        body: decision.response_body.into_bytes(),
    }
}

fn history_budget() -> Result<HistoryBudget, ProtocolError> {
    HistoryBudget::new(
        4096,
        64 * 1024 * 1024,
        nabedra_rt::time::now() + Duration::from_secs(60),
    )
    .map_err(|_| unavailable())
}

fn decision(
    request: &Request,
    bytes: &[u8],
    base: Option<&LoadedTableHead>,
    id: Uuid,
    encoded: EncodedResponse,
) -> Result<Decision, ProtocolError> {
    let base_revision = base.map_or(0, LoadedTableHead::revision);
    Ok(Decision {
        version: 1,
        id,
        parent: base.and_then(LoadedTableHead::decision_head),
        base_revision,
        revision: base_revision
            .checked_add(1)
            .ok_or_else(|| failure(ErrorCode::LimitExceeded, "table revision exhausted"))?,
        request_id: request.request_id,
        request_body: String::from_utf8(bytes.to_vec()).map_err(|_| unavailable())?,
        response_status: encoded.status,
        response_body: String::from_utf8(encoded.body).map_err(|_| unavailable())?,
    })
}

impl<B: ObjectStore + 'static> Engine<B> {
    /// Initialize a fresh standalone prefix or complete an authorized cold-start
    /// fence and its recovery sweep before admitting any queued work.
    pub async fn initialize_standalone_namespace(
        &self,
        proposed: CatalogFence,
        cold_start: bool,
    ) -> Result<CatalogFence, ProtocolError> {
        let storage = self.storage();
        if let Some(message) = crate::cluster::attachment::supervised_prefix(storage)
            .await
            .map_err(storage_failure)?
        {
            return Err(failure(ErrorCode::Conflict, message));
        }
        let loaded = storage
            .initialize_table_namespace(proposed, None)
            .await
            .map_err(|error| match error {
                StorageError::UnsupportedCatalog => failure(
                    ErrorCode::StorageUnavailable,
                    "standalone OLAP requires the format-7 namespace",
                ),
                StorageError::Conflict => failure(
                    ErrorCode::Conflict,
                    "standalone OLAP cannot open a supervised namespace",
                ),
                _ => unavailable(),
            })?;
        if loaded.fence() != proposed {
            if !cold_start {
                return Err(ProtocolError::new(
                    ErrorCode::StorageUnavailable,
                    "no live queue remains; restart serve with --cold-start to fence old work",
                    Outcome::Unknown,
                ));
            }
            storage
                .freeze_table_namespace(loaded.fence(), proposed, FenceTransition::ColdStart)
                .await
                .map_err(|_| unavailable())?;
        }
        storage
            .recover_table_namespace(proposed)
            .await
            .map_err(|_| unavailable())?;
        Ok(proposed)
    }

    pub(super) async fn current_standalone_fence(&self) -> Result<CatalogFence, ProtocolError> {
        let ns = self
            .storage()
            .load_table_namespace()
            .await
            .map_err(storage_failure)?;
        if ns.is_frozen() || ns.owner_cluster().is_some() {
            return Err(unavailable());
        }
        Ok(ns.fence())
    }

    /// Retain the same reader pin across retries. The queue releases it once
    /// all work has drained, including when a client disconnects.
    pub async fn pin_operation(
        &self,
        operation: &Operation,
        fence: CatalogFence,
        pin_id: Uuid,
    ) -> Result<Option<ReaderPin>, ProtocolError> {
        if self.current_standalone_fence().await? != fence {
            return Err(unavailable());
        }
        let Some(id) = operation_table_id(operation).filter(|_| !operation.is_mutation()) else {
            return Ok(None);
        };
        let pin = self
            .storage()
            .pin_table_reader(id, fence, pin_id)
            .await
            .map_err(|error| {
                if matches!(error, StorageError::Conflict) {
                    unavailable()
                } else {
                    storage_failure(error)
                }
            })?;
        Ok(Some(pin))
    }

    pub async fn release_operation_pin(
        &self,
        pin: Option<&ReaderPin>,
    ) -> Result<(), ProtocolError> {
        if let Some(pin) = pin {
            self.storage()
                .release_reader_pin(pin.snapshot().descriptor.id, pin.pin_id())
                .await
                .map_err(storage_failure)?;
        }
        Ok(())
    }

    /// Recover a terminal receipt by its immutable binding. A replay does not
    /// consult the current name to resolve the committed generation.
    pub async fn table_decision(
        &self,
        request_id: Uuid,
        body: Option<&[u8]>,
    ) -> Result<Option<Decision>, ProtocolError> {
        let binding = match self.storage().load_table_request(request_id).await {
            Ok(binding) => binding,
            Err(StorageError::NotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        if body.is_some_and(|body| !binding.matches_body(body)) {
            return Err(identity_conflict());
        }
        self.replay_table_decision(&binding, history_budget()?)
            .await
    }

    async fn lookup(
        &self,
        head: &LoadedTableHead,
        binding: &TableRequestBinding,
        budget: HistoryBudget,
    ) -> Result<Option<Decision>, ProtocolError> {
        match self
            .storage()
            .lookup_table_decision(head, binding, budget)
            .await
            .map_err(|_| unavailable())?
        {
            HistoryLookup::Absent => Ok(None),
            HistoryLookup::Found(decision) => Ok(Some(decision)),
            HistoryLookup::IdentityConflict => Err(identity_conflict()),
        }
    }

    async fn replay_table_decision(
        &self,
        binding: &TableRequestBinding,
        budget: HistoryBudget,
    ) -> Result<Option<Decision>, ProtocolError> {
        let head = match self.storage().load_table_head(binding.table_id()).await {
            Ok(head) => head,
            Err(StorageError::NotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let Some(decision) = self.lookup(&head, binding, budget).await? else {
            return Ok(None);
        };
        if decision.response_status == 200 {
            let request = protocol::parse_request(decision.request_body.as_bytes())?;
            self.finish_name_change(&request.operation, &head).await?;
        }
        Ok(Some(decision))
    }

    async fn finish_name_change(
        &self,
        operation: &Operation,
        head: &LoadedTableHead,
    ) -> Result<(), ProtocolError> {
        let storage = self.storage();
        match operation {
            Operation::Create(payload) if head.state() == TableHeadState::Live => {
                let ns = storage
                    .load_table_namespace()
                    .await
                    .map_err(|_| unavailable())?;
                if ns
                    .binding(&payload.name)
                    .is_some_and(|binding| binding.table_id == head.table_id() && !binding.visible)
                {
                    storage
                        .finish_table_create(head.fence(), head.table_id(), &payload.name)
                        .await
                        .map_err(|_| unavailable())?;
                }
            }
            Operation::Drop(_) => storage
                .finish_table_drop(head.fence(), head.table_id())
                .await
                .map_err(|_| unavailable())?,
            _ => {}
        }
        Ok(())
    }

    /// Queue entry point for exact request bytes and a captured reader pin.
    pub async fn execute_table_request(
        &self,
        body: &[u8],
        fence: CatalogFence,
        pin: Option<&ReaderPin>,
    ) -> Result<EncodedResponse, ProtocolError> {
        let request = protocol::parse_request(body)?;
        if request.operation.is_mutation() {
            return self.execute_mutation(&request, body, fence, None).await;
        }
        if self.current_standalone_fence().await? != fence {
            return Err(unavailable());
        }
        if let Some(pin) = pin {
            if Some(pin.snapshot().descriptor.id) != operation_table_id(&request.operation)
                || pin.fence() != fence
                || self
                    .storage()
                    .load_reader_pin(pin.snapshot().descriptor.id, pin.pin_id())
                    .await
                    .map_err(storage_failure)?
                    != *pin
            {
                return Err(unavailable());
            }
        }
        Ok(match self.execute_read(request.operation, pin).await {
            Ok(value) => response::encode_success(request.request_id, &value, false),
            Err(error) => response::encode_error(Some(request.request_id), error),
        })
    }

    /// Compatibility entry point while callers switch to durable reader pins.
    pub async fn execute_identified(
        &self,
        body: Vec<u8>,
        fence: CatalogFence,
        legacy_pin: Option<LoadedClusterCatalog>,
    ) -> Result<EncodedResponse, ProtocolError> {
        if legacy_pin.is_some() {
            return Err(failure(
                ErrorCode::UnsupportedOperation,
                "legacy read snapshot format",
            ));
        }
        self.execute_table_request(&body, fence, None).await
    }

    /// Queue callers may supply a descriptor captured before admission. This
    /// keeps the column binding stable over both CAS retries and queue retries.
    pub async fn execute_table_mutation(
        &self,
        body: &[u8],
        fence: CatalogFence,
        captured: Option<&TableDescriptor>,
    ) -> Result<EncodedResponse, ProtocolError> {
        let request = protocol::parse_request(body)?;
        if !request.operation.is_mutation() {
            return Err(failure(ErrorCode::ValidationError, "expected a mutation"));
        }
        self.execute_mutation(&request, body, fence, captured).await
    }

    async fn execute_mutation(
        &self,
        request: &Request,
        body: &[u8],
        fence: CatalogFence,
        captured: Option<&TableDescriptor>,
    ) -> Result<EncodedResponse, ProtocolError> {
        let budget = history_budget()?;
        let storage = self.storage();
        let id = request.request_id;
        let binding = match storage.load_table_request(id).await {
            Ok(binding) => {
                if !binding.matches_body(body) {
                    return Err(identity_conflict());
                }
                if let Some(decision) = self.replay_table_decision(&binding, budget).await? {
                    return Ok(terminal(decision));
                }
                binding
            }
            Err(StorageError::NotFound) => {
                if self.current_standalone_fence().await? != fence {
                    return Err(unavailable());
                }
                let table_id =
                    operation_table_id(&request.operation).unwrap_or_else(nabedra_rt::ids::uuid_v4);
                storage
                    .bind_table_request(id, table_id, body)
                    .await
                    .map_err(|err| {
                        if err == StorageError::Conflict {
                            identity_conflict()
                        } else {
                            unavailable()
                        }
                    })?
            }
            Err(_) => return Err(unavailable()),
        };
        let table_id = binding.table_id();
        let mut captured = captured.cloned();
        for attempt in 1..=3 {
            if attempt != 1 {
                nabedra_rt::time::sleep(crate::storage::cas_retry_delay(attempt - 1)).await;
                if let Some(decision) = self.replay_table_decision(&binding, budget).await? {
                    return Ok(terminal(decision));
                }
            }
            if self.current_standalone_fence().await? != fence {
                return Err(unavailable());
            }
            if let Operation::Create(payload) = &request.operation {
                if let Some(decision) = self
                    .create_generation(request, body, &binding, payload, fence, budget)
                    .await?
                {
                    return Ok(terminal(decision));
                }
                continue;
            }

            let base = match storage.load_table_head(table_id).await {
                Ok(base) => base,
                Err(StorageError::NotFound) => return Err(not_found()),
                Err(_) => return Err(unavailable()),
            };
            if let Some(decision) = self.lookup(&base, &binding, budget).await? {
                if decision.response_status == 200 {
                    self.finish_name_change(&request.operation, &base).await?;
                }
                return Ok(terminal(decision));
            }
            if base.state() != TableHeadState::Live {
                return Err(not_found());
            }
            if base.fence() != fence {
                return Err(unavailable());
            }
            let snapshot = base.snapshot();
            let original = captured.get_or_insert_with(|| snapshot.descriptor.clone());
            let decision_id = nabedra_rt::ids::uuid_v4();
            let planned =
                match check_column_bindings(original, &snapshot.descriptor, &request.operation) {
                    Ok(()) => {
                        self.prepare_mutation(snapshot, &request.operation, decision_id)
                            .await
                    }
                    Err(error) => Err(error),
                };
            let (encoded, next) = match planned {
                Ok((result, next)) => (response::encode_success(id, &result, false), next),
                Err(error) if matches!(error.status_code(), 400 | 404 | 409 | 413) => {
                    (response::encode_error(Some(id), error), snapshot.clone())
                }
                Err(_) => return Err(unavailable()),
            };
            let success = encoded.status == 200;
            let next = if success { next } else { snapshot.clone() };
            let decision = decision(request, body, Some(&base), decision_id, encoded)?;
            let prepared = if success && matches!(request.operation, Operation::Drop(_)) {
                PreparedTablePublication::prepare_drop(base, fence, binding.clone(), decision)
            } else {
                PreparedTablePublication::prepare(base, fence, binding.clone(), next, decision)
            }
            .map_err(|_| unavailable())?;
            match prepared
                .publish(storage, budget)
                .await
                .map_err(|_| unavailable())?
            {
                PublicationOutcome::Terminal(decision) => {
                    if decision.response_status == 200
                        && matches!(request.operation, Operation::Drop(_))
                    {
                        storage
                            .finish_table_drop(fence, table_id)
                            .await
                            .map_err(|_| unavailable())?;
                    }
                    return Ok(terminal(decision));
                }
                PublicationOutcome::IdentityConflict => return Err(identity_conflict()),
                PublicationOutcome::NeedsRecompute => {}
                PublicationOutcome::Unknown => return Err(unavailable()),
            }
        }
        self.replay_table_decision(&binding, budget)
            .await?
            .map(terminal)
            .ok_or_else(unavailable)
    }

    async fn create_generation(
        &self,
        request: &Request,
        body: &[u8],
        binding: &TableRequestBinding,
        payload: &CreatePayload,
        fence: CatalogFence,
        budget: HistoryBudget,
    ) -> Result<Option<Decision>, ProtocolError> {
        let table_id = binding.table_id();
        let storage = self.storage();
        let descriptor = create_descriptor(table_id, payload)?;
        let index = storage
            .build_range_index(table_id, descriptor.schema[&descriptor.key], &[])
            .await
            .map_err(storage_failure)?;
        let snapshot = TableSnapshot {
            last_column_id: descriptor.column_ids.len() as u64,
            index,
            descriptor,
        };
        let encoded = response::encode_success(request.request_id, &snapshot.descriptor, false);
        if encoded.status != 200 {
            return Err(response_error(&encoded)?);
        }
        let decision = decision(request, body, None, nabedra_rt::ids::uuid_v4(), encoded)?;
        match storage
            .reserve_table(fence, binding, &payload.name, snapshot, decision)
            .await
        {
            Ok(_) => {}
            Err(StorageError::Conflict | StorageError::Ambiguous) => {
                if let Some(decision) = self.replay_table_decision(binding, budget).await? {
                    return Ok(Some(decision));
                }
                let ns = storage
                    .load_table_namespace()
                    .await
                    .map_err(|_| unavailable())?;
                if ns.fence() == fence
                    && !ns.is_frozen()
                    && ns
                        .binding(&payload.name)
                        .is_some_and(|other| other.table_id != table_id)
                {
                    return Err(failure(ErrorCode::Conflict, "table name already exists"));
                }
                return Ok(None);
            }
            Err(error) => return Err(storage_failure(error)),
        }
        match storage
            .finish_table_create(fence, table_id, &payload.name)
            .await
        {
            Ok(head) => self.lookup(&head, binding, budget).await,
            Err(StorageError::Conflict | StorageError::Ambiguous) => Ok(None),
            Err(_) => Err(unavailable()),
        }
    }

    pub(super) async fn execute_new_mutation(
        &self,
        operation: Operation,
        fence: CatalogFence,
    ) -> Result<ExecuteResult, ProtocolError> {
        let request = Request {
            request_id: nabedra_rt::ids::uuid_v4(),
            operation,
        };
        let bytes = serde_json::to_vec(&request).map_err(|_| unavailable())?;
        let encoded = self.execute_table_request(&bytes, fence, None).await?;
        if encoded.status != 200 {
            return Err(response_error(&encoded)?);
        }
        fn data<T: serde::de::DeserializeOwned>(
            encoded: EncodedResponse,
        ) -> Result<T, ProtocolError> {
            serde_json::from_slice::<SuccessResponse<T>>(&encoded.body)
                .map(|response| response.data)
                .map_err(|_| unavailable())
        }
        Ok(match request.operation {
            Operation::Create(_) | Operation::AddColumn(_) | Operation::DropColumn(_) => {
                ExecuteResult::Descriptor(data(encoded)?)
            }
            Operation::InsertMany(_) => {
                ExecuteResult::Mutation(MutationResult::Count(data(encoded)?))
            }
            Operation::Update(_) | Operation::Delete(_) => {
                ExecuteResult::Mutation(MutationResult::Found(data(encoded)?))
            }
            Operation::Insert(_) | Operation::Upsert(_) => {
                ExecuteResult::Mutation(MutationResult::Null)
            }
            Operation::Drop(_) => ExecuteResult::Null,
            _ => unreachable!("mutation entry point"),
        })
    }

    pub async fn create(&self, payload: CreatePayload) -> Result<TableDescriptor, ProtocolError> {
        let ExecuteResult::Descriptor(value) = self.execute(Operation::Create(payload)).await?
        else {
            unreachable!("create returns a descriptor");
        };
        Ok(value)
    }

    pub async fn drop(&self, table_id: Uuid) -> Result<(), ProtocolError> {
        self.execute(Operation::Drop(TablePayload { table_id }))
            .await?;
        Ok(())
    }
}

fn response_error(encoded: &EncodedResponse) -> Result<ProtocolError, ProtocolError> {
    serde_json::from_slice::<ErrorResponse>(&encoded.body)
        .map(|response| response.error)
        .map_err(|_| unavailable())
}
