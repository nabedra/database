//! Local projected equijoins over two immutable, protected table snapshots.
//! An admitted caller owns the pin intent and must drain this operation before
//! settlement. A cancellable transport can await that owner but cannot release
//! the pins when the transport wait ends.
use super::{
    equijoin::{JoinError, JoinPair, JoinPlan, Projection, Side},
    open_accounted_index,
    partition::storage_failure,
    stream::{PinnedScan, ScanReader},
};
use crate::{
    protocol::{MAX_CATALOG_BYTES, Query, Row, Scalar},
    scheduling::MemoryCharge,
    storage::{ObjectStore, ReaderPin, Storage, StorageError, join_pins::CapturedJoinPins},
    worker_pool::WorkerPool,
};
use std::{collections::BTreeSet, future::Future, mem::size_of, sync::Arc};

#[cfg(test)]
mod tests;

pub(crate) struct ProjectedJoin<'a> {
    pub(crate) left_key: &'a str,
    pub(crate) right_key: &'a str,
    pub(crate) left_columns: &'a [&'a str],
    pub(crate) right_columns: &'a [&'a str],
}

#[derive(Debug, PartialEq)]
pub(crate) struct JoinedRow {
    pub(crate) left: Vec<Scalar>,
    pub(crate) right: Vec<Scalar>,
}

pub(crate) struct JoinedRows {
    rows: Vec<JoinedRow>,
    _charge: MemoryCharge,
}

impl JoinedRows {
    pub(crate) fn rows(&self) -> &[JoinedRow] {
        &self.rows
    }
}
impl From<crate::protocol::ProtocolError> for JoinError {
    fn from(error: crate::protocol::ProtocolError) -> Self {
        Self::Operation(error)
    }
}

/// A scoped grant and both live holds must outlive the runner and any decoder
/// job it submits. The admitted owner awaits this operation through completion
/// without aborting it, even when the response consumer disconnects. The
/// authorizer checks the exact request, owner incarnation, fence, and scope.
/// On any error the entire unpublished result is discarded.
pub(crate) async fn execute<B, F, Fut>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    pins: &CapturedJoinPins,
    request: ProjectedJoin<'_>,
    authorize: F,
) -> Result<JoinedRows, JoinError>
where
    B: ObjectStore,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), StorageError>> + Send,
{
    authorize().await.map_err(storage_failure)?;
    let checked = storage.checked_reads(&authorize);
    let task_budget = pool.resources().task_memory_limit_bytes;
    let metadata_bytes = 4 * MAX_CATALOG_BYTES as u64;
    let remaining = task_budget
        .checked_sub(metadata_bytes)
        .ok_or(JoinError::NeedsSpill)?;
    let build_bytes = remaining / 3;
    let index_bytes = remaining / 6;
    let output_bytes = remaining / 8;
    let row_bytes = remaining / 16;
    let decoder_bytes = remaining - build_bytes - index_bytes - output_bytes - row_bytes;
    let scheduler = pool.scheduler();
    let _metadata = scheduler.charge_memory(0, metadata_bytes)?;
    let _build = scheduler.charge_memory(0, build_bytes)?;
    let _index = scheduler.charge_memory(0, index_bytes)?;
    let mut output_charge = scheduler.charge_memory(0, output_bytes)?;
    let scheduler_request = pool.request_id();

    let left = pins.left();
    let right = pins.right();
    let plan = JoinPlan::new(
        &left.snapshot().descriptor,
        &right.snapshot().descriptor,
        request.left_key,
        request.right_key,
    )?;
    let projection = plan.project(request.left_columns, request.right_columns)?;
    let left_scan = projected_scan(left, request.left_key, request.left_columns)?;
    let right_scan = projected_scan(right, request.right_key, request.right_columns)?;
    let left_cursor = left_scan.cursor_at(&checked, pool, 0, 1).await?;
    let right_cursor = right_scan.cursor_at(&checked, pool, 0, 1).await?;
    let weight = async |pin: &ReaderPin| {
        let snapshot = pin.snapshot();
        let index = open_accounted_index(
            &checked,
            pool,
            snapshot.descriptor.id,
            &snapshot.index,
            false,
        )
        .await?;
        let totals = index.totals().await.map_err(storage_failure)?;
        Ok::<_, JoinError>((totals.payload_bytes, snapshot.descriptor.id))
    };
    let (build, mut build_cursor, build_key, build_side, probe, mut probe_cursor) =
        if weight(left).await? <= weight(right).await? {
            (
                left_scan,
                left_cursor,
                request.left_key,
                Side::Left,
                right_scan,
                right_cursor,
            )
        } else {
            (
                right_scan,
                right_cursor,
                request.right_key,
                Side::Right,
                left_scan,
                left_cursor,
            )
        };

    let mut reader = ScanReader::default();
    let mut retained = 0u64;
    let mut build_rows = Vec::<Row>::new();
    while !build_cursor.exhausted() {
        let (next, batch, _batch_charge) = reader
            .next_projected_rows(
                &checked,
                pool,
                build.clone(),
                build_cursor,
                scheduler_request,
                row_bytes,
                decoder_bytes,
            )
            .await?;
        build_cursor = next;
        let nonnull = batch.into_iter().filter(|row| {
            row.get(build_key)
                .is_some_and(|value| *value != Scalar::Null)
        });
        for row in nonnull {
            // The same conservative retained-row bound as the typed decoder.
            retained = retained
                .checked_add(super::stream::projected_row_charge(
                    row.iter().map(|(name, value)| (name.as_str(), value)),
                )?)
                .filter(|&bytes| bytes <= build_bytes)
                .ok_or(JoinError::NeedsSpill)?;
            build_rows
                .try_reserve(1)
                .map_err(|_| JoinError::NeedsSpill)?;
            build_rows.push(row);
        }
    }
    drop(reader);

    let cpu = scheduler.reserve_on(scheduler_request, 1, 0, 0).await?;
    let prepared = plan.prepare(
        build_side,
        &build_rows,
        usize::try_from(index_bytes).map_err(|_| JoinError::NeedsSpill)?,
    )?;
    drop(cpu);

    let mut rows = Vec::new();
    let mut bytes = 0u64;
    let mut reader = ScanReader::default();
    while !build_rows.is_empty() && !probe_cursor.exhausted() {
        let (next, batch, _batch_charge) = reader
            .next_projected_rows(
                &checked,
                pool,
                probe.clone(),
                probe_cursor,
                scheduler_request,
                row_bytes,
                decoder_bytes,
            )
            .await?;
        probe_cursor = next;
        let mut pairs = prepared.probe_batch(&batch)?.peekable();
        while pairs.peek().is_some() {
            authorize().await.map_err(storage_failure)?;
            let _cpu = scheduler.reserve_on(scheduler_request, 1, 0, 0).await?;
            for pair in pairs.by_ref().take(1024) {
                bytes = bytes
                    .checked_add(joined_row_bytes(&projection, pair)?)
                    .filter(|&next| next <= output_bytes)
                    .ok_or(JoinError::NeedsSpill)?;
                rows.try_reserve(1).map_err(|_| JoinError::NeedsSpill)?;
                let (left, right) = projection.values(pair);
                rows.push(JoinedRow {
                    left: copy_columns(left, request.left_columns.len())?,
                    right: copy_columns(right, request.right_columns.len())?,
                });
            }
        }
    }
    drop(reader);
    authorize().await.map_err(storage_failure)?;
    output_charge.shrink_to(bytes)?;
    Ok(JoinedRows {
        rows,
        _charge: output_charge,
    })
}

fn projected_scan(
    pin: &ReaderPin,
    key: &str,
    columns: &[&str],
) -> Result<Arc<PinnedScan>, JoinError> {
    let select: BTreeSet<_> = columns
        .iter()
        .copied()
        .chain(std::iter::once(key))
        .collect();
    let query = Query {
        select: Some(select.into_iter().map(str::to_owned).collect()),
        filter: None,
        group_by: None,
        aggregates: None,
        order_by: None,
        limit: None,
    };
    Ok(Arc::new(PinnedScan::from_reader_pin(pin.clone(), query)?))
}

fn joined_row_bytes(projection: &Projection<'_>, pair: JoinPair<'_>) -> Result<u64, JoinError> {
    let (left, right) = projection.values(pair);
    let bytes = left.chain(right).try_fold(0usize, |total, value| {
        let payload = match value {
            Scalar::Utf8(text) => text.len(),
            _ => 0,
        };
        total.checked_add(size_of::<Scalar>())?.checked_add(payload)
    });
    // The accumulator can reallocate its outer vector while old slots live.
    // Charge enough per row for all simultaneously retained vector capacities.
    let bytes = bytes
        .and_then(|n| n.checked_add(4 * size_of::<JoinedRow>()))
        .ok_or(JoinError::NeedsSpill)?;
    u64::try_from(bytes).map_err(|_| JoinError::NeedsSpill)
}

fn copy_columns<'a>(
    values: impl Iterator<Item = &'a Scalar>,
    columns: usize,
) -> Result<Vec<Scalar>, JoinError> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(columns)
        .map_err(|_| JoinError::NeedsSpill)?;
    for value in values {
        let value = match value {
            Scalar::Utf8(text) => {
                let mut copy = String::new();
                copy.try_reserve_exact(text.len())
                    .map_err(|_| JoinError::NeedsSpill)?;
                copy.push_str(text);
                Scalar::Utf8(copy)
            }
            _ => value.clone(),
        };
        output.push(value);
    }
    Ok(output)
}
