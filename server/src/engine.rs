//! Execute OLAP operations over per-table immutable snapshots.
//! Success values serialize directly as wire data; HTTP owns response envelopes.
//! The executor must await admitted mutations through completion, including all
//! blocking work, even if the client disconnects. This module owns no runtime.
mod export;
pub(crate) mod files;
mod identified;
mod job;
mod join;
mod kept_files;
pub(crate) use job::{
    CapturedInput, job_memory_bytes, prepare_captured, prepared_control_memory, run_captured,
    run_prepared,
};
mod mutation;
mod partition;
mod partition_cache;
pub(crate) mod plan;
mod point;
mod read;
mod save;
mod write;
pub(crate) use write::splice_shard;

pub(crate) use export::export;
#[doc(hidden)]
pub use files::count_text;
pub(crate) use identified::operation_table_id;
pub(crate) use kept_files::KeptFiles;
pub use mutation::MutationResult;
pub(crate) use mutation::{
    Change, ChangeSize, Equal, Merged, create_descriptor, evolve_snapshot, staged_part_memory,
};
pub(crate) use partition::row_key;
pub(crate) use partition::validate_partition_rows;
use partition_cache::PartitionCache;
pub(crate) use save::{Save, Work, insert_after, named_table};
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
            engine.install_kept_files(execution)?;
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
/// Row serves get and Explain serves explain. The rows of a query are written elsewhere.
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
    Explain(String),
    Exported(export::Exported),
    /// Names and types.
    Columns {
        columns: Vec<(String, String)>,
    },
}

impl ExecuteResult {
    /// Answers `files.describe`.
    pub(crate) async fn files(
        payload: protocol::DescribeFilesPayload,
    ) -> Result<Self, ProtocolError> {
        let found = files::describe(&payload.files, payload.format).await?;
        let columns = found.into_iter().map(|(name, ty)| (name, ty.to_string()));
        Ok(Self::Columns {
            columns: columns.collect(),
        })
    }
}

/// Clones share the mutation coordinator and injected worker pool without requiring B: Clone.
pub struct Engine<B: ObjectStore> {
    coordinator: Arc<Coordinator<B>>,
    /// Set for a query: what it reads with holds on to its pins.
    reads: Option<Arc<Storage<B>>>,
    worker_pool: WorkerPool,
    partition_size: PartitionSize,
    partition_cache: Option<Arc<PartitionCache>>,
    kept_files: Option<Arc<KeptFiles>>,
}

impl<B: ObjectStore> Clone for Engine<B> {
    fn clone(&self) -> Self {
        Self {
            coordinator: Arc::clone(&self.coordinator),
            reads: self.reads.clone(),
            worker_pool: self.worker_pool.clone(),
            partition_size: self.partition_size,
            partition_cache: self.partition_cache.clone(),
            kept_files: self.kept_files.clone(),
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
            reads: None,
            worker_pool,
            partition_size,
            partition_cache: None,
            kept_files: None,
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

    /// Keeps the files that queries read, in the memory that the partition cache leaves.
    #[cfg(feature = "s3")]
    fn install_kept_files(
        &mut self,
        execution: &crate::config::ExecutionConfig,
    ) -> Result<(), ProtocolError> {
        let resources = self.worker_pool.resources();
        let budget = crate::config::StandaloneQueueBudget::new(execution, resources)?;
        let left = budget
            .cache_headroom(resources)
            .saturating_sub(self.cache_reserved_bytes());
        let bytes = KeptFiles::envelope(resources.memory_limit_bytes, left);
        if bytes > 0
            && let Ok(charge) = self.worker_pool.scheduler().charge_memory(0, bytes)
        {
            self.kept_files = Some(KeptFiles::new(charge));
        }
        Ok(())
    }

    pub(crate) fn cache_reserved_bytes(&self) -> u64 {
        let partitions = self.partition_cache.as_ref();
        let files = self.kept_files.as_ref();
        partitions.map_or(0, |cache| cache.reserved_bytes())
            + files.map_or(0, |files| files.reserved_bytes())
    }

    fn kept_files(&self) -> Option<&Arc<KeptFiles>> {
        self.kept_files.as_ref()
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
        let result = self
            .storage()
            .while_pinned(
                pin.as_ref().and_then(crate::storage::ReaderPin::held),
                self.execute_read(operation, pin.as_ref()),
            )
            .await
            .unwrap_or_else(|_| Err(crate::storage::pin_ended()));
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
        match &self.reads {
            Some(reads) => reads,
            None => self.coordinator.storage(),
        }
    }

    fn following(&self, pins: &[crate::storage::ReaderPin]) -> Self {
        Self {
            reads: Some(Arc::new(self.storage().following(pins))),
            ..self.clone()
        }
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
            let entry_bytes = body_size(descriptor)?;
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

/// The bytes of a value as JSON, without keeping them.
fn body_size(value: &impl Serialize) -> Result<usize, ProtocolError> {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value)
        .map_err(|_| failure(ErrorCode::InternalError, "result serialization failed"))?;
    Ok(count.0)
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
        StorageError::PinEnded => crate::storage::pin_ended(),
        StorageError::ClockWrong => crate::storage::clock_wrong(),
        _ => failure(
            ErrorCode::StorageUnavailable,
            "table storage is unavailable",
        ),
    }
}
