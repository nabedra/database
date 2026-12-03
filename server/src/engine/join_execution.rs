//! Local projected equijoins over two immutable, protected table snapshots.
//! An admitted caller owns the pin intent and must drain this operation before
//! settlement. A cancellable transport can await that owner but cannot release
//! the pins when the transport wait ends.
use super::{
    equijoin::{
        GroupAggregate, GroupResult, GroupState, JoinError, JoinPair, JoinPlan, Projection,
        QualifiedColumn, Side,
    },
    open_accounted_index,
    partition::storage_failure,
    stream::{PinnedScan, ScanReader},
};
use crate::{
    protocol::{ErrorCode, MAX_CATALOG_BYTES, Outcome, ProtocolError, Query, Row, Scalar},
    scheduling::MemoryCharge,
    storage::{ObjectStore, ReaderPin, Storage, StorageError, join_pins::CapturedJoinPins},
    worker_pool::WorkerPool,
};
use std::{
    collections::BTreeSet, future::Future, mem::size_of, num::NonZeroUsize, ops::ControlFlow,
    sync::Arc,
};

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

pub(crate) struct GroupedJoin<'a> {
    pub(crate) left_key: &'a str,
    pub(crate) right_key: &'a str,
    pub(crate) columns: &'a [QualifiedColumn<'a>],
    pub(crate) aggregates: &'a [GroupAggregate<'a>],
}

pub(crate) struct JoinedGroups<'a> {
    result: GroupResult<'a>,
    _charge: MemoryCharge,
}

impl<'a> JoinedGroups<'a> {
    pub(crate) fn result(&self) -> &GroupResult<'a> {
        &self.result
    }
}

struct ReadPlan<'a> {
    keys: [&'a str; 2],
    columns: [Vec<&'a str>; 2],
}

impl ReadPlan<'_> {
    fn join<'a>(&'a self, pins: &'a CapturedJoinPins) -> Result<JoinPlan<'a>, JoinError> {
        JoinPlan::new(
            &pins.left().snapshot().descriptor,
            &pins.right().snapshot().descriptor,
            self.keys[0],
            self.keys[1],
        )
    }
}

struct JoinBudget {
    metadata: u64,
    build: u64,
    index: u64,
    output: u64,
    batch: u64,
    decoder: u64,
}

impl JoinBudget {
    fn new(pool: &WorkerPool) -> Result<Self, JoinError> {
        let metadata = 4 * MAX_CATALOG_BYTES as u64;
        let remaining = pool
            .resources()
            .task_memory_limit_bytes
            .checked_sub(metadata)
            .ok_or(JoinError::NeedsSpill)?;
        let build = remaining / 3;
        let index = remaining / 6;
        let output = remaining / 8;
        let batch = remaining / 16;
        let decoder = remaining - build - index - output - batch;
        Ok(Self {
            metadata,
            build,
            index,
            output,
            batch,
            decoder,
        })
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
    execute_limited(storage, pool, pins, request, None, authorize).await
}

pub(crate) async fn execute_limited<B, F, Fut>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    pins: &CapturedJoinPins,
    request: ProjectedJoin<'_>,
    limit: Option<usize>,
    authorize: F,
) -> Result<JoinedRows, JoinError>
where
    B: ObjectStore,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), StorageError>> + Send,
{
    let budget = JoinBudget::new(pool)?;
    let mut charge = pool.scheduler().charge_memory(0, budget.output)?;
    let mut output = ProjectedOutput::default();
    let (read, projection) = projection_input(pins, &request)?;
    if limit == Some(0) {
        authorize().await.map_err(storage_failure)?;
    } else {
        run_join(storage, pool, pins, &read, &budget, &authorize, |rows| {
            for pair in rows {
                let bytes = joined_row_bytes(&projection, pair)?;
                if bytes > budget.output.saturating_sub(output.bytes) {
                    return Err(JoinError::Operation(ProtocolError::new(
                        ErrorCode::LimitExceeded,
                        "complete join result exceeds the collection memory budget",
                        Outcome::NotApplied,
                    )));
                }
                output.push(&projection, pair, bytes)?;
                if limit == Some(output.rows.len()) {
                    return Ok(ControlFlow::Break(()));
                }
            }
            Ok(ControlFlow::Continue(()))
        })
        .await?;
    }
    charge.shrink_to(output.bytes)?;
    Ok(JoinedRows {
        rows: output.rows,
        _charge: charge,
    })
}

#[derive(Clone, Copy)]
pub(crate) struct JoinBatchBudget {
    pub(crate) rows: NonZeroUsize,
    pub(crate) bytes: NonZeroUsize,
}

/// Deliver complete bounded row batches to a synchronous local consumer.
/// Borrowed rows remain charged by the runner. A later error ends the scan
/// after any previously delivered batches, so a caller cannot silently retry
/// from the beginning or treat a prefix as EOF. The caller still owns both
/// holds and must drain this operation before settling them.
pub(crate) async fn execute_batches<B, F, Fut, C>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    pins: &CapturedJoinPins,
    request: ProjectedJoin<'_>,
    batch: JoinBatchBudget,
    authorize: F,
    mut deliver: C,
) -> Result<(), JoinError>
where
    B: ObjectStore,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), StorageError>> + Send,
    C: FnMut(&[JoinedRow]) -> Result<(), JoinError> + Send,
{
    let budget = JoinBudget::new(pool)?;
    let limit = budget.output.min(batch.bytes.get() as u64);
    let _charge = pool.scheduler().charge_memory(0, limit)?;
    let mut output = ProjectedOutput::default();
    let (read, projection) = projection_input(pins, &request)?;
    run_join(storage, pool, pins, &read, &budget, &authorize, |rows| {
        for pair in rows {
            let bytes = joined_row_bytes(&projection, pair)?;
            if bytes > limit {
                return Err(join_row_too_large());
            }
            if output.bytes > limit - bytes {
                output.flush(&mut deliver)?;
            }
            output.push(&projection, pair, bytes)?;
            if output.rows.len() == batch.rows.get() || output.bytes == limit {
                output.flush(&mut deliver)?;
            }
        }
        Ok(ControlFlow::Continue(()))
    })
    .await?;
    output.flush(&mut deliver)
}

fn projection_input<'a>(
    pins: &CapturedJoinPins,
    request: &ProjectedJoin<'a>,
) -> Result<(ReadPlan<'a>, Projection<'a>), JoinError> {
    let plan = JoinPlan::new(
        &pins.left().snapshot().descriptor,
        &pins.right().snapshot().descriptor,
        request.left_key,
        request.right_key,
    )?;
    let projection = plan.project(request.left_columns, request.right_columns)?;
    Ok((
        ReadPlan {
            keys: [request.left_key, request.right_key],
            columns: [
                request.left_columns.to_vec(),
                request.right_columns.to_vec(),
            ],
        },
        projection,
    ))
}

fn join_row_too_large() -> JoinError {
    JoinError::Operation(ProtocolError::new(
        ErrorCode::LimitExceeded,
        "projected join row exceeds the batch memory budget",
        Outcome::NotApplied,
    ))
}

#[derive(Default)]
struct ProjectedOutput {
    rows: Vec<JoinedRow>,
    bytes: u64,
}

impl ProjectedOutput {
    fn push(
        &mut self,
        projection: &Projection<'_>,
        pair: JoinPair<'_>,
        bytes: u64,
    ) -> Result<(), JoinError> {
        self.bytes += bytes;
        self.rows
            .try_reserve(1)
            .map_err(|_| JoinError::NeedsSpill)?;
        let (left, right) = projection.values(pair);
        self.rows.push(JoinedRow {
            left: copy_columns(left)?,
            right: copy_columns(right)?,
        });
        Ok(())
    }

    fn flush(
        &mut self,
        deliver: &mut impl FnMut(&[JoinedRow]) -> Result<(), JoinError>,
    ) -> Result<(), JoinError> {
        if !self.rows.is_empty() {
            deliver(&self.rows)?;
            *self = Self::default();
        }
        Ok(())
    }
}

pub(crate) async fn execute_grouped<'a, B, F, Fut>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    pins: &CapturedJoinPins,
    request: GroupedJoin<'a>,
    authorize: F,
) -> Result<JoinedGroups<'a>, JoinError>
where
    B: ObjectStore,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), StorageError>> + Send,
{
    let budget = JoinBudget::new(pool)?;
    let charge = pool.scheduler().charge_memory(0, budget.output)?;
    let mut read = ReadPlan {
        keys: [request.left_key, request.right_key],
        columns: [Vec::new(), Vec::new()],
    };
    let plan = read
        .join(pins)?
        .grouping(request.columns, request.aggregates)?;
    let mut group = GroupState::new(
        plan,
        usize::try_from(budget.output).map_err(|_| JoinError::NeedsSpill)?,
    );
    let columns = request
        .columns
        .iter()
        .copied()
        .chain(
            request
                .aggregates
                .iter()
                .filter_map(|aggregate| match aggregate {
                    GroupAggregate::Sum { column, .. } => Some(*column),
                    GroupAggregate::Count { .. } => None,
                }),
        );
    for column in columns {
        let slot = if column.side == Side::Left { 0 } else { 1 };
        read.columns[slot].push(column.name);
    }

    run_join(storage, pool, pins, &read, &budget, &authorize, |pairs| {
        group.push_batch(pairs)?;
        Ok(ControlFlow::Continue(()))
    })
    .await?;
    let result = group.finish()?;
    authorize().await.map_err(storage_failure)?;
    Ok(JoinedGroups {
        result,
        _charge: charge,
    })
}

async fn run_join<B, F, Fut>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    pins: &CapturedJoinPins,
    read: &ReadPlan<'_>,
    budget: &JoinBudget,
    authorize: &F,
    mut visit: impl for<'a> FnMut(
        &mut dyn Iterator<Item = JoinPair<'a>>,
    ) -> Result<ControlFlow<()>, JoinError>
    + Send,
) -> Result<(), JoinError>
where
    B: ObjectStore,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), StorageError>> + Send,
{
    authorize().await.map_err(storage_failure)?;
    let checked = storage.checked_reads(authorize);
    let scheduler = pool.scheduler();
    let _metadata = scheduler.charge_memory(0, budget.metadata)?;
    let _build = scheduler.charge_memory(0, budget.build)?;
    let _index = scheduler.charge_memory(0, budget.index)?;
    let scheduler_request = pool.request_id();
    let left = pins.left();
    let right = pins.right();
    let plan = read.join(pins)?;
    let left_scan = projected_scan(left, read.keys[0], &read.columns[0])?;
    let right_scan = projected_scan(right, read.keys[1], &read.columns[1])?;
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
                read.keys[0],
                Side::Left,
                right_scan,
                right_cursor,
            )
        } else {
            (
                right_scan,
                right_cursor,
                read.keys[1],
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
                budget.batch,
                budget.decoder,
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
                .filter(|&bytes| bytes <= budget.build)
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
        usize::try_from(budget.index).map_err(|_| JoinError::NeedsSpill)?,
    )?;
    drop(cpu);

    let mut reader = ScanReader::default();
    'probe: while !build_rows.is_empty() && !probe_cursor.exhausted() {
        let (next, batch, _batch_charge) = reader
            .next_projected_rows(
                &checked,
                pool,
                probe.clone(),
                probe_cursor,
                scheduler_request,
                budget.batch,
                budget.decoder,
            )
            .await?;
        probe_cursor = next;
        let mut pairs = prepared.probe_batch(&batch)?.peekable();
        // A probe batch can match an arbitrarily large build bucket. Do not
        // materialize its product or monopolize a worker between grant checks.
        while pairs.peek().is_some() {
            let _cpu = scheduler.reserve_on(scheduler_request, 1, 0, 0).await?;
            authorize().await.map_err(storage_failure)?;
            if visit(&mut pairs.by_ref().take(8192))?.is_break() {
                break 'probe;
            }
        }
    }
    drop(reader);
    authorize().await.map_err(storage_failure)?;
    Ok(())
}
pub(super) fn projected_scan(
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

fn copy_columns<'a>(values: impl Iterator<Item = &'a Scalar>) -> Result<Vec<Scalar>, JoinError> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(values.size_hint().1.ok_or(JoinError::NeedsSpill)?)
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
