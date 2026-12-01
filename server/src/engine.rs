//! Dispatch all thirteen operations over initialized storage and immutable snapshots.
//! Success values serialize directly as wire data; HTTP owns response envelopes.
//! The executor must await admitted mutations through completion, including all
//! blocking work, even if the client disconnects. This module owns no runtime.
pub(crate) mod aggregate;
mod identified;
mod job;
pub(crate) use job::{
    CapturedInput, job_memory_bytes, prepare_captured, run_captured, run_prepared,
};
mod mutation;
mod partition;
mod partition_cache;
mod query;
mod read;
pub(crate) mod stream;
mod write;

pub use aggregate::AggregateRow;
pub use mutation::MutationResult;
pub(crate) use partition::row_key;
pub(crate) use partition::validate_partition_rows;
use partition_cache::PartitionCache;
pub(crate) use query::{
    collect_candidate_limit, explain as explain_query, reduce_collect, retained_collect_table,
};
pub(crate) use query::{compare_rows, matches_filter};
use serde::Serialize;
use std::sync::Arc;

use crate::{
    commit::Coordinator,
    partition_size::PartitionSize,
    protocol::{
        self, CreatePayload, ErrorCode, Operation, Outcome, ProtocolError, Row, TableDescriptor,
    },
    storage::{CatalogEntry, ObjectStore, Storage, StorageError, TableData},
    worker_pool::WorkerPool,
};
use uuid::Uuid;

#[cfg(feature = "s3")]
impl Engine<crate::storage::S3Store> {
    /// Compose standalone serving with the cache budget for the bound S3
    /// client. Request-scoped credential snapshots are always ineligible.
    pub fn standalone(
        storage: Storage<crate::storage::S3Store>,
        worker_pool: WorkerPool,
        partition_size: PartitionSize,
        execution: &crate::config::ExecutionConfig,
    ) -> Result<Self, ProtocolError> {
        let mut engine = Self::new(storage, worker_pool, partition_size);
        if engine.storage().backend().is_worker_owned() {
            engine.install_standalone_partition_cache(execution)?;
        }
        Ok(engine)
    }
}

/// Owned success data without an operation tag or response envelope.
/// Descriptors serve create/describe, descriptors arrays serve list, and Null
/// serves drop. Mutation preserves insert/upsert null, batch count and found bool.
/// Row serves get, Rows and AggregateRows serve collect, Count serves count, and Explain serves explain.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum ExecuteResult {
    Descriptor(TableDescriptor),
    Descriptors(Vec<TableDescriptor>),
    Null,
    Mutation(MutationResult),
    Row(Option<Row>),
    Rows(Vec<Row>),
    AggregateRows(Vec<AggregateRow>),
    Count(u64),
    Explain(String),
}

/// Clones share the mutation coordinator and injected worker pool without requiring B: Clone.
pub struct Engine<B: ObjectStore> {
    coordinator: Arc<Coordinator<B>>,
    worker_pool: WorkerPool,
    partition_size: PartitionSize,
    partition_cache: Option<CacheScope>,
}

#[derive(Clone)]
enum CacheScope {
    #[cfg(any(test, feature = "s3"))]
    Standalone(Arc<PartitionCache>),
    CapturedRead(Arc<PartitionCache>),
}

impl<B: ObjectStore> Clone for Engine<B> {
    fn clone(&self) -> Self {
        Self {
            coordinator: Arc::clone(&self.coordinator),
            worker_pool: self.worker_pool.clone(),
            partition_size: self.partition_size,
            partition_cache: self.partition_cache.clone(),
        }
    }
}

impl<B: ObjectStore> Engine<B> {
    /// Storage must have completed startup initialization. Never initializes or
    /// repairs metadata. Construct once, then clone Engine for shared execution.
    pub fn new(
        storage: Storage<B>,
        worker_pool: WorkerPool,
        partition_size: PartitionSize,
    ) -> Self {
        Self {
            coordinator: Arc::new(Coordinator::new(storage)),
            worker_pool,
            partition_size,
            partition_cache: None,
        }
    }

    #[cfg(any(test, feature = "s3"))]
    fn install_standalone_partition_cache(
        &mut self,
        execution: &crate::config::ExecutionConfig,
    ) -> Result<u64, ProtocolError> {
        let resources = self.worker_pool.resources();
        let budget = crate::config::StandaloneQueueBudget::new(execution, resources)?;
        let bytes = PartitionCache::envelope(
            resources.memory_limit_bytes,
            budget.cache_headroom(resources),
        );
        if bytes == 0 {
            return Ok(0);
        }
        let Ok(charge) = self.worker_pool.scheduler().charge_memory(0, bytes) else {
            return Ok(0);
        };
        let Some(cache) = PartitionCache::new(self.storage().namespace(), charge) else {
            return Ok(0);
        };
        self.partition_cache = Some(CacheScope::Standalone(cache));
        Ok(bytes)
    }

    pub(crate) fn partition_cache_reserved_bytes(&self) -> u64 {
        match &self.partition_cache {
            #[cfg(any(test, feature = "s3"))]
            Some(CacheScope::Standalone(cache)) => cache.reserved_bytes(),
            _ => 0,
        }
    }

    fn partition_cache(&self) -> Option<&Arc<PartitionCache>> {
        match &self.partition_cache {
            Some(CacheScope::CapturedRead(cache)) => Some(cache),
            _ => None,
        }
    }

    /// Shared partition dispatch handle. Startup retains its separate lifecycle owner.
    pub fn worker_pool(&self) -> &WorkerPool {
        &self.worker_pool
    }

    /// Validated maximum encoded partition size supplied at startup.
    pub fn partition_size(&self) -> PartitionSize {
        self.partition_size
    }

    /// Execute one operation, preserving downstream errors without retry or
    /// reclassification. Callers serialize this data into their bounded envelope.
    /// Admitted mutations must be awaited through completion across disconnects.
    pub async fn execute(&self, operation: Operation) -> Result<ExecuteResult, ProtocolError>
    where
        B: 'static,
    {
        match operation {
            Operation::Create(payload) => self.create(payload).await.map(ExecuteResult::Descriptor),
            Operation::Describe(payload) => self
                .describe(payload.name)
                .await
                .map(ExecuteResult::Descriptor),
            Operation::List(_) => self.list().await.map(ExecuteResult::Descriptors),
            Operation::Drop(payload) => {
                self.drop(payload.table_id).await?;
                Ok(ExecuteResult::Null)
            }
            operation @ (Operation::Insert(_)
            | Operation::InsertMany(_)
            | Operation::Update(_)
            | Operation::Upsert(_)
            | Operation::Delete(_)) => self.mutate(operation).await.map(ExecuteResult::Mutation),
            Operation::Get(payload) => self.get(payload).await.map(ExecuteResult::Row),
            Operation::Collect(payload) if payload.query.is_aggregate() => self
                .collect_aggregates(payload)
                .await
                .map(ExecuteResult::AggregateRows),
            Operation::Collect(payload) => self.collect(payload).await.map(ExecuteResult::Rows),
            Operation::Count(payload) => self.count(payload).await.map(ExecuteResult::Count),
            Operation::Explain(payload) => self.explain(payload).await.map(ExecuteResult::Explain),
        }
    }

    /// Shared coordinator for later mutation methods and read-only inspection.
    pub fn coordinator(&self) -> &Arc<Coordinator<B>> {
        &self.coordinator
    }

    /// Unlocked storage reads for health checks and later snapshot consumers.
    /// Mutations must use the coordinator's session API.
    pub fn storage(&self) -> &Storage<B> {
        self.coordinator.storage()
    }

    /// Validate owned protocol input and publish a fresh identity with an
    /// empty partition manifest. Returns only after confirmed catalog publication.
    pub async fn create(&self, payload: CreatePayload) -> Result<TableDescriptor, ProtocolError> {
        let session = self.coordinator.begin().await?;
        let payload = self
            .worker_pool
            .submit(0, move |_, _| {
                protocol::validate_schema(&payload.name, &payload.schema, &payload.key)?;
                Ok(payload)
            })
            .await?
            .receive()
            .await?;
        if session.catalog().tables.contains_key(&payload.name) {
            return Err(failure(ErrorCode::Conflict, "table name already exists"));
        }
        let table = TableDescriptor {
            id: nabedra_rt::ids::uuid_v4(),
            name: payload.name,
            schema: payload.schema,
            key: payload.key,
            format: payload.format,
        };
        let mut candidate = session.candidate();
        candidate.tables.insert(
            table.name.clone(),
            CatalogEntry {
                id: table.id,
                schema: table.schema.clone(),
                key: table.key.clone(),
                format: table.format,
                data: TableData::Partitioned { files: vec![] },
                row_count: 0,
            },
        );
        session.publish_partitions(candidate, vec![]).await?;
        Ok(table)
    }

    /// Validate the name and perform exactly one fresh catalog load without
    /// acquiring the mutation lock. The returned descriptor owns its metadata.
    pub async fn describe(&self, name: String) -> Result<TableDescriptor, ProtocolError> {
        protocol::validate_identifier(&name)?;
        let loaded = self
            .storage()
            .load_catalog()
            .await
            .map_err(storage_failure)?;
        loaded
            .catalog
            .tables
            .get(&name)
            .map(|entry| entry.descriptor(&name))
            .ok_or_else(not_found)
    }

    /// One fresh unlocked catalog load, in ascending table-name order.
    pub async fn list(&self) -> Result<Vec<TableDescriptor>, ProtocolError> {
        let loaded = self
            .storage()
            .load_catalog()
            .await
            .map_err(storage_failure)?;
        // Catalog uses a BTreeMap, whose iteration order is name order.
        Ok(loaded
            .catalog
            .tables
            .iter()
            .map(|(name, entry)| entry.descriptor(name))
            .collect())
    }

    /// Remove exactly the immutable ID from a fresh mutation session. Stale IDs
    /// never resolve by name. Old snapshots remain available; no upload or delete.
    pub async fn drop(&self, table_id: Uuid) -> Result<(), ProtocolError> {
        let session = self.coordinator.begin().await?;
        let name = session
            .catalog()
            .tables
            .iter()
            .find(|(_, entry)| entry.id == table_id)
            .map(|(name, _)| name.clone())
            .ok_or_else(not_found)?;
        let mut candidate = session.candidate();
        candidate.tables.remove(&name);
        session.publish_partitions(candidate, vec![]).await?;
        Ok(())
    }
}

fn failure(code: ErrorCode, message: &str) -> ProtocolError {
    ProtocolError::new(code, message, Outcome::NotApplied)
}

fn not_found() -> ProtocolError {
    failure(ErrorCode::NotFound, "table not found")
}

fn storage_failure(error: StorageError) -> ProtocolError {
    match error {
        StorageError::LimitExceeded => {
            failure(ErrorCode::LimitExceeded, "catalog exceeds byte limit")
        }
        _ => failure(ErrorCode::StorageUnavailable, "catalog is unavailable"),
    }
}
