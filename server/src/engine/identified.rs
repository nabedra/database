//! Standalone admission, table-local publication, and durable receipt replay.
use super::*;
use crate::{
    api::response::{self, EncodedResponse},
    protocol::{CreatePayload, ErrorResponse, Request, SuccessResponse, TablePayload},
    storage::{
        CatalogFence, Decision, FenceTransition, HistoryBudget, LoadedClusterCatalog,
        LoadedTableHead, PreparedTablePublication, PublicationOutcome, ReaderPin,
        TableRequestBinding, TableSnapshot,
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
        Operation::InsertColumns(p) => p.table_id,
        Operation::Get(p) | Operation::Delete(p) => p.table_id,
        Operation::Update(p) => p.table_id,
        Operation::Collect(p) | Operation::Count(p) | Operation::Explain(p) => p.table_id,
        Operation::Create(_)
        | Operation::Describe(_)
        | Operation::DescribeId(_)
        | Operation::List(_)
        | Operation::ListPage(_)
        | Operation::CollectPlan(_)
        | Operation::CountPlan(_)
        | Operation::ExplainPlan(_)
        | Operation::Next(_) => return None,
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
        version: Decision::TABLE_FORMAT,
        id,
        parent: base.and_then(LoadedTableHead::decision_head),
        base_revision,
        revision: base_revision.saturating_add(1),
        request_id: request.request_id,
        request_body: String::from_utf8(bytes.to_vec()).map_err(|_| unavailable())?,
        response_status: encoded.status,
        response_body: String::from_utf8(encoded.body).map_err(|_| unavailable())?,
    })
}

enum MutationAdmission<'a> {
    Direct,
    Queued(Option<&'a TableDescriptor>),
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
                    "standalone OLAP requires the paged OLAP namespace",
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
        let storage = self.storage();
        match storage.pin_table_reader(id, fence, pin_id).await {
            Ok(pin) => Ok(Some(pin)),
            Err(StorageError::NotFound) => Err(not_found()),
            Err(StorageError::Conflict) => Err(unavailable()),
            Err(error) => Err(storage_failure(error)),
        }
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

    async fn replay_table_decision(
        &self,
        binding: &TableRequestBinding,
        budget: HistoryBudget,
    ) -> Result<Option<Decision>, ProtocolError> {
        Box::pin(self.storage().replay_table_request(binding, budget))
            .await
            .map_err(|_| unavailable())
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
            return Box::pin(self.execute_mutation(
                &request,
                body,
                fence,
                MutationAdmission::Direct,
            ))
            .await;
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
        // Direct identified reads acquire their own pin. A queue-supplied pin
        // belongs to the accepted request and persists across its attempts.
        let owned_pin = if pin.is_none() && operation_table_id(&request.operation).is_some() {
            self.pin_operation(&request.operation, fence, nabedra_rt::ids::uuid_v4())
                .await?
        } else {
            None
        };
        let result = self
            .execute_read(request.operation, pin.or(owned_pin.as_ref()))
            .await;
        self.release_operation_pin(owned_pin.as_ref()).await?;
        Ok(match result {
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
        Box::pin(self.execute_mutation(&request, body, fence, MutationAdmission::Queued(captured)))
            .await
    }

    async fn execute_mutation(
        &self,
        request: &Request,
        body: &[u8],
        fence: CatalogFence,
        admission: MutationAdmission<'_>,
    ) -> Result<EncodedResponse, ProtocolError> {
        let budget = history_budget()?;
        let storage = self.storage();
        let id = request.request_id;
        let binding = match storage.load_table_request(id).await {
            Ok(binding) => binding,
            Err(StorageError::NotFound) => {
                if self.current_standalone_fence().await? != fence {
                    return Err(unavailable());
                }
                // An accepted queue record can execute only the binding
                // created by its true admission, even after a retry or restart.
                if matches!(admission, MutationAdmission::Queued(_)) {
                    return Err(unavailable());
                }
                let (table_id, head) = match operation_table_id(&request.operation) {
                    Some(table_id) => {
                        let head = storage.load_table_head(table_id).await.map_err(|error| {
                            if error == StorageError::NotFound {
                                not_found()
                            } else {
                                unavailable()
                            }
                        })?;
                        if head.state() != TableHeadState::Live {
                            return Err(not_found());
                        }
                        if head.fence() != fence {
                            return Err(unavailable());
                        }
                        (table_id, Some(head))
                    }
                    None => (nabedra_rt::ids::uuid_v4(), None),
                };
                storage
                    .bind_table_request(id, table_id, body, fence, head.as_ref())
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
        if !binding.matches_body(body) {
            return Err(identity_conflict());
        }

        let table_id = binding.table_id();
        for attempt in 1..=3 {
            if attempt != 1 {
                nabedra_rt::time::sleep(crate::storage::cas_retry_delay(attempt - 1)).await;
            }
            if let Some(decision) = self.replay_table_decision(&binding, budget).await? {
                return Ok(terminal(decision));
            }
            if let MutationAdmission::Queued(Some(captured)) = admission
                && binding.admitted_schema() != Some(captured)
            {
                return Err(unavailable());
            }
            if binding.admitted_fence() != Some(fence)
                || self
                    .current_standalone_fence()
                    .await
                    .map_err(|_| unavailable())?
                    != fence
            {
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

            let base = storage
                .load_table_head(table_id)
                .await
                .map_err(|_| unavailable())?;
            if base.state() != TableHeadState::Live {
                // A different request retired the generation. Recheck history
                // on the sealed generation before reporting a missing table.
                if let Some(decision) = self.replay_table_decision(&binding, budget).await? {
                    return Ok(terminal(decision));
                }
                return Err(not_found());
            }
            if base.fence() != fence {
                return Err(unavailable());
            }
            let snapshot = base.snapshot();
            let decision_id = nabedra_rt::ids::uuid_v4();
            let planned = match binding.check_columns(&request.operation, &snapshot.descriptor) {
                Ok(()) => {
                    Box::pin(self.prepare_mutation(snapshot, &request.operation, decision_id)).await
                }
                Err(StorageError::Conflict) => Err(failure(
                    ErrorCode::Conflict,
                    "operation schema changed after admission",
                )),
                Err(_) => return Err(unavailable()),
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
            match Box::pin(prepared.publish(storage, budget))
                .await
                .map_err(|_| unavailable())?
            {
                PublicationOutcome::Terminal(decision) => {
                    if decision.response_status == 200
                        && matches!(request.operation, Operation::Drop(_))
                        && storage
                            .finish_table_drop(fence, binding.table_id())
                            .await
                            .is_err()
                    {
                        return self
                            .replay_table_decision(&binding, budget)
                            .await?
                            .map(terminal)
                            .ok_or_else(unavailable);
                    }
                    return Ok(terminal(decision));
                }
                PublicationOutcome::IdentityConflict => return Err(identity_conflict()),
                PublicationOutcome::NeedsRecompute => {}
                PublicationOutcome::Unknown => break,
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
            .build_range_index(table_id, descriptor.key_type(), &[])
            .await
            .map_err(storage_failure)?;
        let snapshot = TableSnapshot {
            last_column_id: descriptor.column_ids.len() as u64,
            index,
            descriptor,
        };
        let encoded = response::encode_success(
            request.request_id,
            &ExecuteResult::Descriptor(snapshot.descriptor.clone()),
            false,
        );
        if encoded.status != 200 {
            return Err(response_error(&encoded)?);
        }
        let decision = decision(request, body, None, nabedra_rt::ids::uuid_v4(), encoded)?;
        match Box::pin(storage.publish_table_create(
            fence,
            binding,
            &payload.name,
            snapshot,
            decision,
        ))
        .await
        {
            Ok(Some(decision)) => Ok(Some(decision)),
            Ok(None) | Err(StorageError::Conflict | StorageError::Ambiguous) => {
                self.replay_table_decision(binding, budget).await
            }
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
            Operation::InsertMany(_) | Operation::InsertColumns(_) => {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        storage::{Namespace, ObjectKey},
        test_storage::Fake,
    };
    use serde_json::{Value, json};

    fn request(operation: &str, payload: Value) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "request_id": nabedra_rt::ids::uuid_v4(),
            "operation": operation,
            "payload": payload,
        }))
        .unwrap()
    }

    async fn execute(
        engine: &Engine<Fake>,
        fence: CatalogFence,
        body: &[u8],
        pin: Option<&ReaderPin>,
    ) -> Value {
        let response = engine
            .execute_table_request(body, fence, pin)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response.status, 200, "{body}");
        body["data"].clone()
    }

    #[tokio::test]
    async fn standalone_replays_dropped_generation_and_keeps_old_pins() {
        let (pool, workers) = WorkerPool::start_with_resources(
            crate::config::WorkerResources::default(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let engine = Engine::new(
            Storage::new(Fake::default(), Namespace::new("sharded").unwrap()),
            pool,
            "1 B".parse().unwrap(),
        );
        let storage = engine.storage();
        let fence = CatalogFence {
            run_id: nabedra_rt::ids::uuid_v4(),
            scheduler_term: 1,
        };
        assert_eq!(
            engine
                .initialize_standalone_namespace(fence, false)
                .await
                .unwrap(),
            fence
        );
        let create = || {
            request(
                "table.create",
                json!({
                    "name":"t", "schema":{"id":"int64", "value":"utf8"}, "key":"id",
                    "format":"parquet", "nullable_columns":["value"],
                }),
            )
        };
        let original_create = create();
        let descriptor = execute(&engine, fence, &original_create, None).await;
        let table_id: Uuid = serde_json::from_value(descriptor["id"].clone()).unwrap();
        let insert = request(
            "table.insert_many",
            json!({
                "table_id":table_id, "rows":[{"id":1},{"id":2,"value":"old"},{"id":3}],
            }),
        );
        let head_key = format!("sharded/{}", ObjectKey::table_head(table_id).as_str());
        storage
            .backend()
            .state
            .lock()
            .unwrap()
            .put_faults
            .insert(head_key, (StorageError::Ambiguous, true));
        assert_eq!(execute(&engine, fence, &insert, None).await, 3);
        let head = storage.load_table_head(table_id).await.unwrap();
        let totals = storage
            .range_index_totals(table_id, &head.snapshot().index)
            .await
            .unwrap();
        assert!(totals.shard_count > ExactCount::ONE);
        assert_eq!(execute(&engine, fence, &insert, None).await, 3);
        let namespace_writes = || {
            storage
                .backend()
                .state
                .lock()
                .unwrap()
                .put_keys
                .iter()
                .filter(|key| key.as_str() == "sharded/catalog.json")
                .count()
        };
        let name_writes = namespace_writes();

        let get = request("table.get", json!({"table_id":table_id, "key":2}));
        let get_op = protocol::parse_request(&get).unwrap().operation;
        let old_pin = engine
            .pin_operation(&get_op, fence, nabedra_rt::ids::uuid_v4())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            execute(&engine, fence, &get, Some(&old_pin)).await,
            json!({"id":2, "value":"old"})
        );
        let count = |table, filter, limit| {
            request(
                "query.count",
                json!({
                    "table_id":table, "query":{
                        "select":null, "filter":filter, "order_by":null, "limit":limit,
                        "group_by":null, "aggregates":null,
                    },
                }),
            )
        };
        let old_count = count(table_id, Value::Null, Value::Null);
        let count_op = protocol::parse_request(&old_count).unwrap().operation;
        let old_count_pin = engine
            .pin_operation(&count_op, fence, nabedra_rt::ids::uuid_v4())
            .await
            .unwrap()
            .unwrap();
        let shard_gets = || {
            storage
                .backend()
                .state
                .lock()
                .unwrap()
                .get_keys
                .iter()
                .filter(|key| key.ends_with(".parquet"))
                .count()
        };
        let stale_update = request(
            "table.update",
            json!({"table_id":table_id, "key":2, "values":{"value":"stale"}}),
        );
        let stale_id = protocol::parse_request(&stale_update).unwrap().request_id;
        let admitted_head = storage.load_table_head(table_id).await.unwrap();
        storage
            .bind_table_request(
                stale_id,
                table_id,
                &stale_update,
                fence,
                Some(&admitted_head),
            )
            .await
            .unwrap();
        let drop_column = request(
            "table.drop_column",
            json!({"table_id":table_id, "column":"value"}),
        );
        let old_id = descriptor["column_ids"]["value"].as_u64().unwrap();
        execute(&engine, fence, &drop_column, None).await;
        let add_column = request(
            "table.add_column",
            json!({"table_id":table_id, "column":"value", "type":"utf8"}),
        );
        let evolved = execute(&engine, fence, &add_column, None).await;
        assert!(evolved["column_ids"]["value"].as_u64().unwrap() > old_id);
        let new_pin = engine
            .pin_operation(&get_op, fence, nabedra_rt::ids::uuid_v4())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            execute(&engine, fence, &get, Some(&new_pin)).await,
            json!({"id":2, "value":null})
        );
        engine.release_operation_pin(Some(&new_pin)).await.unwrap();

        let error = engine
            .execute_table_mutation(&stale_update, fence, Some(&old_pin.snapshot().descriptor))
            .await
            .unwrap();
        assert_eq!(error.status, 409);
        assert_eq!(
            engine
                .execute_table_request(&stale_update, fence, None)
                .await
                .unwrap()
                .body,
            error.body
        );

        let delete = request("table.delete", json!({"table_id":table_id, "key":3}));
        assert_eq!(execute(&engine, fence, &delete, None).await, true);
        let present_count_pin = engine
            .pin_operation(&count_op, fence, nabedra_rt::ids::uuid_v4())
            .await
            .unwrap()
            .unwrap();
        let before = shard_gets();
        for (limit, expected) in [(Value::Null, "2"), (json!(1), "1"), (json!(0), "0")] {
            let request = count(table_id, Value::Null, limit);
            assert_eq!(
                execute(&engine, fence, &request, Some(&present_count_pin)).await,
                expected
            );
        }
        assert_eq!(shard_gets(), before, "plain count downloaded a shard");
        let captured = present_count_pin.snapshot();
        let root_key = format!(
            "sharded/{}",
            ObjectKey::range_index_page(table_id, captured.index.root.as_bytes()).as_str()
        );
        let root = storage
            .backend()
            .state
            .lock()
            .unwrap()
            .objects
            .remove(&root_key)
            .unwrap();
        for damaged in [None, Some((vec![0], root.1.clone()))] {
            if let Some(damaged) = damaged {
                storage
                    .backend()
                    .state
                    .lock()
                    .unwrap()
                    .objects
                    .insert(root_key.clone(), damaged);
            }
            let response = engine
                .execute_table_request(&old_count, fence, Some(&present_count_pin))
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&response.body).unwrap();
            assert_eq!(response.status, 503, "{body}");
            assert_eq!(body["error"]["code"], "storage_unavailable");
        }
        storage
            .backend()
            .state
            .lock()
            .unwrap()
            .objects
            .insert(root_key, root);
        assert_eq!(
            shard_gets(),
            before,
            "root faults still must avoid shard reads"
        );
        let filtered = count(
            table_id,
            json!({"op":"eq","column":"id","value":2}),
            Value::Null,
        );
        assert_eq!(
            execute(&engine, fence, &filtered, Some(&present_count_pin)).await,
            "1"
        );
        assert!(shard_gets() > before, "filtered count did not scan");
        engine
            .release_operation_pin(Some(&present_count_pin))
            .await
            .unwrap();
        let collect = request(
            "query.collect",
            json!({
                "table_id":table_id, "query":{
                    "select":["id", "value"], "filter":{"op":"is_null", "column":"value"},
                    "order_by":null, "limit":null, "group_by":null, "aggregates":null,
                },
            }),
        );
        let collect_op = protocol::parse_request(&collect).unwrap().operation;
        let pin = engine
            .pin_operation(&collect_op, fence, nabedra_rt::ids::uuid_v4())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            execute(&engine, fence, &collect, Some(&pin)).await,
            json!([{"id":1,"value":null},{"id":2,"value":null}])
        );
        engine.release_operation_pin(Some(&pin)).await.unwrap();
        assert_eq!(namespace_writes(), name_writes);

        let conflicting_create = create();
        let rejection = engine
            .execute_table_request(&conflicting_create, fence, None)
            .await
            .unwrap();
        assert_eq!(rejection.status, 409);

        let drop = request("table.drop", json!({"table_id":table_id}));
        assert_eq!(execute(&engine, fence, &drop, None).await, Value::Null);
        let replacement = execute(&engine, fence, &create(), None).await;
        assert_ne!(replacement["id"], descriptor["id"]);
        assert_eq!(
            execute(&engine, fence, &get, Some(&old_pin)).await,
            json!({"id":2,"value":"old"})
        );
        engine.release_operation_pin(Some(&old_pin)).await.unwrap();

        let replacement_id: Uuid = serde_json::from_value(replacement["id"].clone()).unwrap();
        let empty_count = count(replacement_id, Value::Null, Value::Null);
        let empty_op = protocol::parse_request(&empty_count).unwrap().operation;
        let empty_pin = engine
            .pin_operation(&empty_op, fence, nabedra_rt::ids::uuid_v4())
            .await
            .unwrap()
            .unwrap();
        let before = shard_gets();
        assert_eq!(
            execute(&engine, fence, &old_count, Some(&old_count_pin)).await,
            "3"
        );
        assert_eq!(
            execute(&engine, fence, &empty_count, Some(&empty_pin)).await,
            "0"
        );
        assert_eq!(shard_gets(), before);
        engine
            .release_operation_pin(Some(&empty_pin))
            .await
            .unwrap();
        engine
            .release_operation_pin(Some(&old_count_pin))
            .await
            .unwrap();
        let abandoned = request(
            "table.insert",
            json!({
                "table_id":replacement_id, "row":{"id":7},
            }),
        );
        let abandoned_id = protocol::parse_request(&abandoned).unwrap().request_id;
        let admitted_head = storage.load_table_head(replacement_id).await.unwrap();
        storage
            .bind_table_request(
                abandoned_id,
                replacement_id,
                &abandoned,
                fence,
                Some(&admitted_head),
            )
            .await
            .unwrap();
        let restart = CatalogFence {
            run_id: nabedra_rt::ids::uuid_v4(),
            scheduler_term: 1,
        };
        assert_eq!(
            engine
                .initialize_standalone_namespace(restart, true)
                .await
                .unwrap(),
            restart
        );
        assert_eq!(
            execute(&engine, restart, &original_create, None).await,
            descriptor
        );
        assert_eq!(execute(&engine, restart, &insert, None).await, 3);
        assert_eq!(execute(&engine, restart, &drop, None).await, Value::Null);
        assert_eq!(
            engine
                .execute_table_request(&conflicting_create, restart, None)
                .await
                .unwrap()
                .body,
            rejection.body,
        );
        let replay = engine
            .execute_table_request(&abandoned, restart, None)
            .await;
        assert!(matches!(replay, Err(error) if error.outcome == Outcome::Unknown));
        let head = storage.load_table_head(replacement_id).await.unwrap();
        assert!(head.snapshot().index.is_empty());
        assert_eq!(
            engine.list().await.unwrap()[0].id.to_string(),
            replacement["id"].as_str().unwrap()
        );
        workers.shutdown().await.unwrap();
    }
}
