//! Execute OLAP operations over per-table immutable snapshots.
//! Success values serialize directly as wire data; HTTP owns response envelopes.
//! The executor must await admitted mutations through completion, including all
//! blocking work, even if the client disconnects. This module owns no runtime.
pub(crate) mod aggregate;
// The admitted join caller will use this internal operator after cursor qualification.
#[allow(dead_code)]
pub(crate) mod equijoin;
// This internal spill operator is separate from durable cursor admission.
#[allow(dead_code)]
pub(crate) mod external_join;
mod identified;
mod job;
#[allow(
    dead_code,
    reason = "Internal join executor is gated on cursor qualification"
)]
pub(crate) mod join_execution;
pub(crate) use job::{
    CapturedInput, job_memory_bytes, prepare_captured, prepared_control_memory, run_captured,
    run_prepared,
};
mod mutation;
mod partition;
mod partition_cache;
pub(crate) mod plan;
mod query;
mod read;
pub(crate) mod stream;
mod write;
pub(crate) use write::splice_shard;

pub use aggregate::AggregateRow;
pub(crate) use identified::operation_table_id;
pub use mutation::MutationResult;
pub(crate) use mutation::{
    Change, ChangeSize, create_descriptor, evolve_snapshot, staged_part_memory,
    validate_row_mutation,
};
use nabedra_protocol::ExactCount;
pub(crate) use partition::row_key;
pub(crate) use partition::validate_partition_rows;
use partition_cache::PartitionCache;
pub(crate) use query::{
    collect_candidate_limit, explain as explain_query, limit_count, merge_collect_candidates,
    reduce_collect, retained_collect_table,
};
pub(crate) use query::{compare_rows, matches_filter};
pub(crate) use read::index_count;
use serde::Serialize;
use std::sync::Arc;

use crate::{
    commit::Coordinator,
    partition_size::PartitionSize,
    protocol::{
        self, ErrorCode, ListPagePayload, Operation, Outcome, ProtocolError, Row, TableDescriptor,
        TableListPage, TableMembership,
    },
    storage::{
        CatalogFence, LoadedTableHead, LoadedTableNamespace, ObjectStore, RangeIndex,
        RangeIndexHead, RangeIndexScratch, Storage, StorageError, TableHeadState,
    },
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

fn public_descriptor<S: serde::Serializer>(
    table: &TableDescriptor,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    table.clone().public().serialize(serializer)
}

fn public_descriptors<S: serde::Serializer>(
    tables: &[TableDescriptor],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(tables.iter().map(|table| table.clone().public()))
}

/// Owned success data without an operation tag or response envelope.
/// Descriptors serve create/describe, descriptors arrays serve list, and Null
/// serves drop. Mutation preserves insert/upsert null, batch count and found bool.
/// Row serves get, Rows and AggregateRows serve collect, Count serves count, and Explain serves explain.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum ExecuteResult {
    #[serde(serialize_with = "public_descriptor")]
    Descriptor(TableDescriptor),
    #[serde(serialize_with = "public_descriptors")]
    Descriptors(Vec<TableDescriptor>),
    TableListPage(TableListPage),
    Null,
    Mutation(MutationResult),
    Row(Option<Row>),
    Rows(Vec<Row>),
    AggregateRows(Vec<AggregateRow>),
    Count(ExactCount),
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
        let id = resolve_live_name(self.storage(), &namespace, &name)
            .await?
            .ok_or_else(not_found)?;
        let head = descriptor_head(self.storage(), id, None).await?;
        Ok(head.snapshot().descriptor.clone())
    }

    /// Read the descriptor for the generation identified by a membership page.
    pub async fn describe_id(&self, id: Uuid) -> Result<TableDescriptor, ProtocolError> {
        let namespace = self
            .storage()
            .load_table_namespace()
            .await
            .map_err(partition::storage_failure)?;
        describe_exact(self.storage(), &namespace, id, None).await
    }

    pub async fn list_page(
        &self,
        payload: ListPagePayload,
    ) -> Result<TableListPage, ProtocolError> {
        Operation::ListPage(payload.clone()).validate()?;
        let namespace = self
            .storage()
            .load_table_namespace()
            .await
            .map_err(partition::storage_failure)?;
        membership_page(self.storage(), &namespace, payload).await
    }

    /// Compatibility endpoint with a bounded descriptor response.
    pub async fn list(&self) -> Result<Vec<TableDescriptor>, ProtocolError> {
        let namespace = self
            .storage()
            .load_table_namespace()
            .await
            .map_err(partition::storage_failure)?;
        list_descriptors(self.storage(), &namespace, None).await
    }
}

async fn descriptor_head<B: ObjectStore>(
    storage: &Storage<B>,
    id: Uuid,
    fence: Option<CatalogFence>,
) -> Result<LoadedTableHead, ProtocolError> {
    let head = storage.load_table_head(id).await.map_err(storage_failure)?;
    if head.state() != TableHeadState::Live {
        return Err(not_found());
    }
    // A name released by DROP leaves its tombstone at the retiring fence.
    check_descriptor_fence(&head, fence)?;
    Ok(head)
}

fn check_descriptor_fence(
    head: &LoadedTableHead,
    fence: Option<CatalogFence>,
) -> Result<(), ProtocolError> {
    if fence.is_some_and(|fence| fence != head.fence()) {
        return Err(failure(
            ErrorCode::StorageUnavailable,
            "table fence changed",
        ));
    }
    Ok(())
}

/// Retry if collection reclaimed the immutable root while this lookup was paused.
pub(crate) async fn resolve_live_name<B: ObjectStore>(
    storage: &Storage<B>,
    namespace: &LoadedTableNamespace,
    name: &str,
) -> Result<Option<Uuid>, ProtocolError> {
    let owner = namespace.owner_cluster();
    let fence = namespace.fence();
    let mut current = None;
    for _ in 0..3 {
        match storage
            .namespace_resolve(current.as_ref().unwrap_or(namespace), name)
            .await
        {
            Err(StorageError::Conflict) => {
                let fresh = storage
                    .load_table_namespace()
                    .await
                    .map_err(storage_failure)?;
                if fresh.is_frozen() || fresh.fence() != fence || fresh.owner_cluster() != owner {
                    return Err(failure(
                        ErrorCode::StorageUnavailable,
                        "table namespace changed",
                    ));
                }
                current = Some(fresh);
            }
            result => return result.map_err(storage_failure),
        }
    }
    Err(failure(
        ErrorCode::StorageUnavailable,
        "table namespace is busy",
    ))
}

pub(crate) async fn describe_exact<B: ObjectStore>(
    storage: &Storage<B>,
    namespace: &LoadedTableNamespace,
    id: Uuid,
    fence: Option<CatalogFence>,
) -> Result<TableDescriptor, ProtocolError> {
    let head = descriptor_head(storage, id, fence).await?;
    let descriptor = &head.snapshot().descriptor;
    let visible = resolve_live_name(storage, namespace, &descriptor.name).await?;
    if visible != Some(id) {
        return Err(not_found());
    }
    Ok(descriptor.clone())
}

pub(crate) async fn membership_page<B: ObjectStore>(
    storage: &Storage<B>,
    namespace: &LoadedTableNamespace,
    payload: ListPagePayload,
) -> Result<TableListPage, ProtocolError> {
    let page = storage
        .namespace_membership_page(
            namespace,
            payload.cursor,
            payload
                .limit
                .unwrap_or(protocol::DEFAULT_TABLE_LIST_PAGE_LIMIT),
        )
        .await
        .map_err(|error| match error {
            StorageError::NotFound => failure(ErrorCode::NotFound, "table list cursor not found"),
            error => storage_failure(error),
        })?;
    Ok(TableListPage {
        entries: page
            .entries
            .into_iter()
            .map(|(name, table_id)| TableMembership { name, table_id })
            .collect(),
        next: page.next,
    })
}

pub(crate) async fn list_descriptors<B: ObjectStore>(
    storage: &Storage<B>,
    namespace: &LoadedTableNamespace,
    fence: Option<CatalogFence>,
) -> Result<Vec<TableDescriptor>, ProtocolError> {
    let limit = || {
        failure(
            ErrorCode::LimitExceeded,
            "table list exceeds response limit; use table.list_page",
        )
    };
    let mut bytes = 2usize;
    let mut result = Vec::new();
    let mut cursor = None;
    loop {
        let page = membership_page(
            storage,
            namespace,
            ListPagePayload {
                limit: Some(protocol::MAX_TABLE_LIST_PAGE_LIMIT),
                cursor,
            },
        )
        .await?;
        for entry in page.entries {
            let head = match storage.load_table_head(entry.table_id).await {
                Ok(head) => head,
                Err(StorageError::NotFound) => continue,
                Err(error) => return Err(storage_failure(error)),
            };
            if head.state() != TableHeadState::Live {
                continue;
            }
            check_descriptor_fence(&head, fence)?;
            let descriptor = &head.snapshot().descriptor;
            let entry_bytes = query::body_size(descriptor)?;
            bytes = bytes
                .checked_add(entry_bytes + usize::from(!result.is_empty()))
                .filter(|bytes| *bytes <= protocol::MAX_BODY_BYTES - 128)
                .ok_or_else(limit)?;
            result.push(descriptor.clone());
        }
        let Some(next) = page.next else {
            return Ok(result);
        };
        cursor = Some(next);
    }
}

pub(crate) async fn open_accounted_index<'a, B: ObjectStore>(
    storage: &'a Storage<B>,
    pool: &WorkerPool,
    table: Uuid,
    head: &RangeIndexHead,
    cache_path: bool,
) -> Result<RangeIndex<'a, B>, ProtocolError> {
    let scratch = RangeIndexScratch::reserve(
        pool.scheduler(),
        pool.resources().task_memory_limit_bytes,
        cache_path && !head.is_empty(),
    )?;
    storage
        .open_range_index_charged(table, head, head.key_type, scratch)
        .await
        .map_err(partition::storage_failure)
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
