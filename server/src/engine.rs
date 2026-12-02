//! Execute OLAP operations over per-table immutable snapshots.
//! Success values serialize directly as wire data; HTTP owns response envelopes.
//! The executor must await admitted mutations through completion, including all
//! blocking work, even if the client disconnects. This module owns no runtime.
pub(crate) mod aggregate;
mod identified;
mod job;
pub(crate) use job::{
    CapturedInput, job_memory_bytes, prepare_captured, prepared_control_memory, run_captured,
    run_prepared,
};
mod mutation;
mod partition;
mod partition_cache;
mod query;
mod read;
pub(crate) mod stream;
mod write;

pub use aggregate::AggregateRow;
pub(crate) use identified::operation_table_id;
pub use mutation::MutationResult;
pub(crate) use mutation::{
    create_descriptor, evolve_snapshot, staged_part_memory, validate_row_mutation,
};
pub(crate) use partition::row_key;
pub(crate) use partition::validate_partition_rows;
use partition_cache::PartitionCache;
pub(crate) use query::{
    collect_candidate_limit, explain as explain_query, merge_collect_candidates, reduce_collect,
    retained_collect_table,
};
pub(crate) use query::{compare_rows, matches_filter};
use serde::Serialize;
use std::sync::Arc;

use crate::{
    commit::Coordinator,
    partition_size::PartitionSize,
    protocol::{self, ErrorCode, Operation, Outcome, ProtocolError, Row, TableDescriptor},
    storage::{ObjectStore, Storage, StorageError, TableHeadState},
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
    partition_cache: Option<Arc<PartitionCache>>,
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
    /// Construct once, then clone Engine for shared execution. Serving startup
    /// must initialize the standalone namespace before admitting operations.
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
        self.partition_cache = Some(cache);
        Ok(bytes)
    }

    pub(crate) fn partition_cache_reserved_bytes(&self) -> u64 {
        match &self.partition_cache {
            Some(cache) => cache.reserved_bytes(),
            _ => 0,
        }
    }

    fn partition_cache(&self) -> Option<&Arc<PartitionCache>> {
        self.partition_cache.as_ref()
    }

    /// Shared partition dispatch handle. Startup retains its separate lifecycle owner.
    pub fn worker_pool(&self) -> &WorkerPool {
        &self.worker_pool
    }

    /// Validated maximum encoded partition size supplied at startup.
    pub fn partition_size(&self) -> PartitionSize {
        self.partition_size
    }

    /// Execute an operation without a caller-supplied request identity.
    /// HTTP and the receipt runtime use the identified request entry point.
    pub async fn execute(&self, operation: Operation) -> Result<ExecuteResult, ProtocolError>
    where
        B: 'static,
    {
        operation.validate()?;
        let fence = self.current_standalone_fence().await?;
        if operation.is_mutation() {
            return self.execute_new_mutation(operation, fence).await;
        }
        let pin = self
            .pin_operation(&operation, fence, nabedra_rt::ids::uuid_v4())
            .await?;
        let result = self.execute_read(operation, pin.as_ref()).await;
        self.release_operation_pin(pin.as_ref()).await?;
        result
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

    /// Resolve a live name through the namespace and read its bounded head.
    pub async fn describe(&self, name: String) -> Result<TableDescriptor, ProtocolError> {
        protocol::validate_identifier(&name)?;
        let namespace = self
            .storage()
            .load_table_namespace()
            .await
            .map_err(partition::storage_failure)?;
        let id = namespace.resolve(&name).ok_or_else(not_found)?;
        let head = self
            .storage()
            .load_table_head(id)
            .await
            .map_err(storage_failure)?;
        if head.state() != TableHeadState::Live {
            return Err(not_found());
        }
        Ok(head.snapshot().descriptor.clone())
    }

    /// Enumeration is bounded by the namespace and the wire response size.
    pub async fn list(&self) -> Result<Vec<TableDescriptor>, ProtocolError> {
        let namespace = self
            .storage()
            .load_table_namespace()
            .await
            .map_err(partition::storage_failure)?;
        let mut bytes = 2usize;
        let mut result = Vec::new();
        for (_, binding) in namespace.bindings().filter(|(_, binding)| binding.visible) {
            let head = self
                .storage()
                .load_table_head(binding.table_id)
                .await
                .map_err(storage_failure)?;
            if head.state() == TableHeadState::Live {
                let descriptor = &head.snapshot().descriptor;
                let entry_bytes = query::body_size(descriptor)?;
                bytes = bytes
                    .checked_add(entry_bytes + usize::from(!result.is_empty()))
                    .filter(|bytes| *bytes <= protocol::MAX_BODY_BYTES)
                    .ok_or_else(|| {
                        failure(
                            ErrorCode::LimitExceeded,
                            "table list exceeds response limit",
                        )
                    })?;
                result.push(descriptor.clone());
            }
        }
        Ok(result)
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
            failure(ErrorCode::LimitExceeded, "storage object exceeds limit")
        }
        StorageError::NotFound => not_found(),
        _ => failure(
            ErrorCode::StorageUnavailable,
            "table storage is unavailable",
        ),
    }
}
