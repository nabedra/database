//! Feed the external sorter from the ordinary checked scan of both held pins.
use super::{RunBuilder, SortLimits, SortedRun, SpilledJoin, limit};
use crate::{
    engine::{
        equijoin::{JoinError, JoinPlan},
        join_execution::{ProjectedJoin, projected_scan},
        partition::storage_failure,
        stream::ScanReader,
    },
    node::spool::SpoolOperation,
    protocol::MAX_CATALOG_BYTES,
    storage::{ObjectStore, ReaderPin, Storage, StorageError, join_pins::CapturedJoinPins},
    worker_pool::WorkerPool,
};
use std::{future::Future, sync::Arc};

#[derive(Clone, Copy)]
pub(crate) struct SpillReadBudget {
    pub(crate) sort: SortLimits,
    pub(crate) row_bytes: u64,
    pub(crate) decoder_bytes: u64,
}

/// Caller grants storage authority and owns both pins through drain and
/// cleanup. Sorted files stay within the supplied operation and process spool
/// quotas. Neither a request path nor a new namespace is accepted here.
pub(crate) async fn spill_pins<B, F, Fut>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    pins: &CapturedJoinPins,
    request: ProjectedJoin<'_>,
    spool: Arc<SpoolOperation>,
    limits: SpillReadBudget,
    authorize: F,
) -> Result<SpilledJoin, JoinError>
where
    B: ObjectStore,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), StorageError>> + Send,
{
    authorize().await.map_err(storage_failure)?;
    let plan = JoinPlan::new(
        &pins.left().snapshot().descriptor,
        &pins.right().snapshot().descriptor,
        request.left_key,
        request.right_key,
    )?;
    plan.project(request.left_columns, request.right_columns)?;
    let sort_bytes = u64::try_from(limits.sort.workspace_bytes)
        .map_err(|_| limit("local join workspace is too large"))?;
    let metadata_bytes = 4 * MAX_CATALOG_BYTES as u64;
    let budget = sort_bytes
        .checked_add(metadata_bytes)
        .and_then(|bytes| bytes.checked_add(limits.row_bytes))
        .and_then(|bytes| bytes.checked_add(limits.decoder_bytes))
        .ok_or_else(|| limit("local join workspace is too large"))?;
    if budget > pool.resources().task_memory_limit_bytes {
        return Err(limit("local join exceeds worker task workspace"));
    }
    let scheduler = pool.scheduler();
    let _metadata = scheduler.charge_memory(0, metadata_bytes)?;
    let _sort = scheduler.charge_memory(0, sort_bytes)?;
    let request_id = pool.request_id();
    let checked = storage.checked_reads(&authorize);
    let left = spill_side(
        &checked,
        pool,
        pins.left(),
        request.left_key,
        request.left_columns,
        spool.clone(),
        limits,
        request_id,
    )
    .await?;
    let right = spill_side(
        &checked,
        pool,
        pins.right(),
        request.right_key,
        request.right_columns,
        spool,
        limits,
        request_id,
    )
    .await?;
    authorize().await.map_err(storage_failure)?;
    Ok(SpilledJoin::new(left, right))
}

#[allow(clippy::too_many_arguments)] // Shared context for one pinned scan.
async fn spill_side<B: ObjectStore>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    pin: &ReaderPin,
    key: &str,
    columns: &[&str],
    spool: Arc<SpoolOperation>,
    limits: SpillReadBudget,
    request: u64,
) -> Result<SortedRun, JoinError> {
    let scan = projected_scan(pin, key, columns)?;
    let mut cursor = scan.cursor_at(storage, pool, 0, 1).await?;
    let mut reader = ScanReader::default();
    let mut builder = RunBuilder::new(spool, limits.sort)?;
    let key: Arc<str> = key.into();
    let columns: Arc<[String]> = columns.iter().map(|name| (*name).to_owned()).collect();
    while !cursor.exhausted() {
        let (next, batch, batch_charge) = reader
            .next_projected_rows(
                storage,
                pool,
                scan.clone(),
                cursor,
                request,
                limits.row_bytes,
                limits.decoder_bytes,
            )
            .await?;
        cursor = next;
        let key = key.clone();
        let columns = columns.clone();
        // Move the memory charge with the batch. The caller awaits this job
        // even on downstream cancellation. I/O happens on a bounded worker.
        builder = pool
            .submit_request(request, 1, 0, move |_, _| {
                let _charge = batch_charge;
                let fields: Vec<&str> = columns.iter().map(String::as_str).collect();
                for row in &batch {
                    if let Err(error) = builder.push_row(row, &key, &fields) {
                        return Ok(Err(error));
                    }
                }
                Ok(Ok(builder))
            })
            .await?
            .receive()
            .await??;
    }
    drop(reader);
    pool.submit_request(request, 1, 0, move |_, _| Ok(builder.finish()))
        .await?
        .receive()
        .await?
}
