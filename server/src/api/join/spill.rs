//! Full-response fallback over operation-owned, quota-accounted local spill.
use super::scratch::ProcessScratch;
use super::{Aggregate, JoinRequest, Output, ProjectedJoin, storage_error};
use crate::{
    api::response::{EncodedResponse, encode_success},
    engine::{
        equijoin::{JoinError, JoinPlan, Side},
        external_join::{
            GroupedSpill, PageBounds, SortLimits, SpillAggregate, SpillGroupColumn,
            SpillReadBudget, spill_pins,
        },
    },
    node::spool::{Spool, SpoolLimits, SpoolOperation},
    protocol::{ErrorCode, MAX_BODY_BYTES, MAX_CATALOG_BYTES, Outcome, ProtocolError},
    storage::{ObjectStore, Storage, StorageError, join_pins::CapturedJoinPins},
    worker_pool::WorkerPool,
};
use serde::Serialize;
use serde_json::value::RawValue;
use std::{future::Future, sync::Arc};

const POOL_BYTES: u64 = 8 << 30;
const OPERATION_BYTES: u64 = 4 << 30;
const FILES: u64 = 4096;
const MAX_ARRAY_BYTES: usize = MAX_BODY_BYTES - 128;

pub(in crate::api) struct Scratch {
    spool: Spool,
    per_join: SpoolLimits,
}

impl Scratch {
    /// An administrator supplies a dedicated local scratch parent. There is
    /// no implicit system temp directory or unbounded per-request disk owner.
    pub(in crate::api) fn configured() -> Result<Option<Self>, ProtocolError> {
        std::env::var_os("NABEDRA_OLAP_JOIN_SCRATCH")
            .map(Self::new)
            .transpose()
    }

    pub(super) fn new(path: impl AsRef<std::path::Path>) -> Result<Self, ProtocolError> {
        let limits = SpoolLimits::new(POOL_BYTES, FILES).map_err(|_| invalid_scratch())?;
        let per_join = SpoolLimits::new(OPERATION_BYTES, FILES).map_err(|_| invalid_scratch())?;
        let (directory, owner) =
            ProcessScratch::acquire(path.as_ref(), FILES as usize)?.into_parts();
        Ok(Self {
            spool: Spool::new_locked(&directory, limits, owner).map_err(|_| invalid_scratch())?,
            per_join,
        })
    }

    pub(super) fn operation(&self) -> Arc<SpoolOperation> {
        Arc::new(self.spool.operation(self.per_join))
    }
}

fn invalid_scratch() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "cannot initialize local join scratch",
        Outcome::NotApplied,
    )
}

fn resource(message: &'static str) -> JoinError {
    ProtocolError::new(ErrorCode::LimitExceeded, message, Outcome::NotApplied).into()
}

struct GroupShape {
    keys: Vec<SpillGroupColumn>,
    aggregates: Vec<(String, Option<SpillGroupColumn>)>,
}

pub(super) async fn collect<B, F, Fut>(
    store: &Storage<B>,
    pool: &WorkerPool,
    pins: &CapturedJoinPins,
    request: &JoinRequest,
    limit: Option<usize>,
    spool: Arc<SpoolOperation>,
    authorize: F,
) -> Result<EncodedResponse, JoinError>
where
    B: ObjectStore,
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<(), StorageError>> + Send,
{
    let worker_bytes = usize::try_from(pool.resources().task_memory_limit_bytes)
        .map_err(|_| resource("join workspace too large"))?;
    let usable = worker_bytes
        .checked_sub(4 * MAX_CATALOG_BYTES)
        .ok_or_else(|| resource("insufficient external join workspace"))?;
    let sort_bytes = usable / 2;
    let row_bytes = usable / 16;
    let decoder_bytes = usable - sort_bytes - row_bytes;
    let max_record = (sort_bytes / 16).min(MAX_BODY_BYTES);
    let sort = SortLimits::new(sort_bytes, max_record)?;
    let limits = SpillReadBudget {
        sort,
        row_bytes: row_bytes as u64,
        decoder_bytes: decoder_bytes as u64,
    };
    let (columns, grouped) = match &request.output {
        Output::Rows {
            left_columns,
            right_columns,
        } => (
            [
                left_columns.iter().map(String::as_str).collect::<Vec<_>>(),
                right_columns.iter().map(String::as_str).collect::<Vec<_>>(),
            ],
            None,
        ),
        Output::Grouped {
            columns,
            aggregates,
        } => {
            let plan = JoinPlan::new(
                &pins.left().snapshot().descriptor,
                &pins.right().snapshot().descriptor,
                &request.left.key,
                &request.right.key,
            )?;
            let group_columns: Vec<_> = columns.iter().map(super::Column::qualified).collect();
            let group_aggregates: Vec<_> = aggregates.iter().map(Aggregate::normalized).collect();
            plan.grouping(&group_columns, &group_aggregates)?;
            let mut projection = [Vec::new(), Vec::new()];
            let keys = group_columns
                .into_iter()
                .map(|column| project_column(&mut projection, column))
                .collect();
            let aggregates = aggregates
                .iter()
                .map(|aggregate| match aggregate {
                    Aggregate::Count { label } => (label.clone(), None),
                    Aggregate::Sum { label, column } => (
                        label.clone(),
                        Some(project_column(&mut projection, column.qualified())),
                    ),
                })
                .collect();
            if projection[0].is_empty() {
                projection[0].push(request.left.key.as_str());
            }
            if projection[1].is_empty() {
                projection[1].push(request.right.key.as_str());
            }
            (projection, Some(GroupShape { keys, aggregates }))
        }
    };
    let join = spill_pins(
        store,
        pool,
        pins,
        ProjectedJoin {
            left_key: &request.left.key,
            right_key: &request.right.key,
            left_columns: &columns[0],
            right_columns: &columns[1],
        },
        spool.clone(),
        limits,
        &authorize,
    )
    .await?;
    authorize().await.map_err(storage_error)?;
    let grouped_output = grouped.is_some();
    let result = pool
        .submit_request(pool.request_id(), 1, worker_bytes as u64, move |_, _| {
            let result = (|| {
                if let Some(grouped) = grouped {
                    let aggregates: Vec<_> = grouped
                        .aggregates
                        .iter()
                        .map(|(label, column)| match column {
                            None => SpillAggregate::Count { label },
                            Some(column) => SpillAggregate::Sum {
                                label,
                                column: *column,
                            },
                        })
                        .collect();
                    let result = GroupedSpill::build(
                        &join,
                        spool,
                        sort,
                        worker_bytes,
                        &grouped.keys,
                        &aggregates,
                    )?;
                    if let Some(limit) = limit {
                        if limit == 0 {
                            return Ok(b"[]".to_vec());
                        }
                        let page = result.read_page(result.start(), bounds(limit, worker_bytes))?;
                        require_complete(page.rows, page.next.is_some(), limit)?;
                        Ok(page.json)
                    } else {
                        result.collect(MAX_ARRAY_BYTES, worker_bytes)
                    }
                } else if let Some(limit) = limit {
                    if limit == 0 {
                        return Ok(b"[]".to_vec());
                    }
                    let page = join.read_page(join.start(), bounds(limit, worker_bytes))?;
                    require_complete(page.rows, page.next.is_some(), limit)?;
                    Ok(page.json)
                } else {
                    join.collect(MAX_ARRAY_BYTES, worker_bytes)
                }
            })();
            Ok(result)
        })
        .await?
        .receive()
        .await??;
    authorize().await.map_err(storage_error)?;
    let array = String::from_utf8(result).map_err(|_| invalid_scratch())?;
    let array = RawValue::from_string(array).map_err(|_| invalid_scratch())?;
    #[derive(Serialize)]
    struct Payload<'a> {
        #[serde(skip_serializing_if = "Option::is_none")]
        rows: Option<&'a RawValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        groups: Option<&'a RawValue>,
    }
    Ok(encode_success(
        request.request_id(),
        &Payload {
            rows: (!grouped_output).then_some(array.as_ref()),
            groups: grouped_output.then_some(array.as_ref()),
        },
        false,
    ))
}

fn project_column<'a>(
    projection: &mut [Vec<&'a str>; 2],
    column: crate::engine::equijoin::QualifiedColumn<'a>,
) -> SpillGroupColumn {
    let slot = if column.side == Side::Left { 0 } else { 1 };
    let position = projection[slot].len();
    projection[slot].push(column.name);
    SpillGroupColumn {
        side: column.side,
        position,
    }
}
fn bounds(rows: usize, workspace_bytes: usize) -> PageBounds {
    PageBounds {
        rows,
        bytes: MAX_ARRAY_BYTES,
        workspace_bytes,
    }
}

fn require_complete(rows: usize, has_more: bool, logical_limit: usize) -> Result<(), JoinError> {
    if rows < logical_limit && has_more {
        return Err(resource("join output exceeds the full-result byte budget"));
    }
    Ok(())
}
