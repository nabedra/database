//! One durable table snapshot per read, with bounded shard dispatch and reduction.
use super::partition::{Buffered, PartitionTask, ReadFile, ReadInput, storage_failure};
use super::{
    AggregateRow, Engine, ExecuteResult, aggregate, failure, open_accounted_index, partition, query,
};
use crate::{
    protocol::{
        ErrorCode, KeyPayload, Operation, ProtocolError, Query, QueryPayload, Row, TableDescriptor,
    },
    scheduling::MemoryCharge,
    storage::{
        KeyRange, ObjectStore, RangeIndexPosition, RangeIndexScratch, ReaderPin, Storage,
        TableSnapshot,
    },
    worker_pool::WorkerPool,
};
use nabedra_protocol::ExactCount;
use std::{num::NonZeroUsize, sync::Arc};

impl<B: ObjectStore + 'static> Engine<B> {
    pub(super) async fn execute_read(
        &self,
        operation: Operation,
        pin: Option<&ReaderPin>,
    ) -> Result<ExecuteResult, ProtocolError> {
        match operation {
            Operation::Describe(payload) => {
                return self
                    .describe(payload.name)
                    .await
                    .map(ExecuteResult::Descriptor);
            }
            Operation::DescribeId(payload) => {
                return self
                    .describe_id(payload.table_id)
                    .await
                    .map(ExecuteResult::Descriptor);
            }
            Operation::List(_) => return self.list().await.map(ExecuteResult::Descriptors),
            Operation::ListPage(payload) => {
                return self
                    .list_page(payload)
                    .await
                    .map(ExecuteResult::TableListPage);
            }
            _ => {}
        }
        let snapshot = pin
            .ok_or_else(|| failure(ErrorCode::ValidationError, "reader pin is required"))?
            .snapshot();
        operation.validate_for_table(&snapshot.descriptor)?;
        match operation {
            Operation::Get(payload) => self
                .read_get(snapshot, payload)
                .await
                .map(ExecuteResult::Row),
            Operation::Collect(payload) if payload.query.is_aggregate() => self
                .read_aggregates(snapshot, payload.query, aggregate::reduce_collect)
                .await
                .map(ExecuteResult::AggregateRows),
            Operation::Collect(payload) => self
                .read_collect(snapshot, payload.query)
                .await
                .map(ExecuteResult::Rows),
            Operation::Count(payload) if payload.query.is_aggregate() => self
                .read_aggregates(snapshot, payload.query, aggregate::reduce_count)
                .await
                .map(ExecuteResult::Count),
            Operation::Count(payload) => self
                .read_count(snapshot, payload.query)
                .await
                .map(ExecuteResult::Count),
            Operation::Explain(payload) => {
                let mut explanation = query::explain(&snapshot.descriptor, &payload.query)?;
                let totals = self
                    .storage()
                    .range_index_totals(snapshot.descriptor.id, &snapshot.index)
                    .await
                    .map_err(storage_failure)?;
                explanation.push_str(&format!(
                    "\npartitions {}; worker execution",
                    totals.shard_count
                ));
                query::check_body_budget(&explanation)?;
                Ok(ExecuteResult::Explain(explanation))
            }
            _ => Err(failure(
                ErrorCode::UnsupportedOperation,
                "expected a read operation",
            )),
        }
    }

    pub async fn get(&self, payload: KeyPayload) -> Result<Option<Row>, ProtocolError> {
        let ExecuteResult::Row(row) = self.execute(Operation::Get(payload)).await? else {
            unreachable!("get returns a row");
        };
        Ok(row)
    }

    pub async fn collect(&self, payload: QueryPayload) -> Result<Vec<Row>, ProtocolError> {
        if payload.query.is_aggregate() {
            return Err(failure(
                ErrorCode::ValidationError,
                "use collect_aggregates for aggregate rows",
            ));
        }
        let ExecuteResult::Rows(rows) = self.execute(Operation::Collect(payload)).await? else {
            unreachable!("collect returns rows");
        };
        Ok(rows)
    }

    pub async fn collect_aggregates(
        &self,
        payload: QueryPayload,
    ) -> Result<Vec<AggregateRow>, ProtocolError> {
        if !payload.query.is_aggregate() {
            return Err(failure(
                ErrorCode::ValidationError,
                "expected an aggregate query",
            ));
        }
        let ExecuteResult::AggregateRows(rows) = self.execute(Operation::Collect(payload)).await?
        else {
            unreachable!("aggregate collect returns aggregate rows");
        };
        Ok(rows)
    }

    pub async fn count(&self, payload: QueryPayload) -> Result<ExactCount, ProtocolError> {
        let ExecuteResult::Count(count) = self.execute(Operation::Count(payload)).await? else {
            unreachable!("count returns a count");
        };
        Ok(count)
    }

    pub async fn explain(&self, payload: QueryPayload) -> Result<String, ProtocolError> {
        let ExecuteResult::Explain(explanation) = self.execute(Operation::Explain(payload)).await?
        else {
            unreachable!("explain returns a string");
        };
        Ok(explanation)
    }

    async fn read_get(
        &self,
        snapshot: &TableSnapshot,
        payload: KeyPayload,
    ) -> Result<Option<Row>, ProtocolError> {
        let table = &snapshot.descriptor;
        let located = {
            let index = open_accounted_index(
                self.storage(),
                self.worker_pool(),
                table.id,
                &snapshot.index,
                false,
            )
            .await?;
            index.route(&payload.key).await.map_err(storage_failure)?
        };
        let Some(located) = located else {
            return Ok(None);
        };
        let mut result = None;
        let retains_endpoints = located.endpoint_bytes() != 0;
        partition::for_each_downloaded(
            self.worker_pool(),
            self.storage(),
            table.clone(),
            vec![(0, ReadFile::Indexed(Arc::new(located)))],
            |file| Some(file.clone()),
            PartitionTask::Read(self.partition_cache()),
            retains_endpoints,
            move |_, table, file, read| {
                let (_, _, row) =
                    partition::get_input(table, file.expect("point shard"), read, &payload.key)?;
                let retained = match &row {
                    None => 0,
                    Some(row) => snapshot_retained(table, std::slice::from_ref(row))?,
                };
                Ok((row, retained))
            },
            |_, part| {
                result = Some(part);
                Ok(())
            },
        )
        .await?;
        Ok(result.and_then(|part| part.value))
    }

    async fn read_collect(
        &self,
        snapshot: &TableSnapshot,
        query: Query,
    ) -> Result<Vec<Row>, ProtocolError> {
        if query.limit_u64() == Some(0) {
            return Ok(Vec::new());
        }
        let table = &snapshot.descriptor;
        let worker_query = query.clone();
        let budget = self.worker_pool().resources().task_memory_limit_bytes;
        let output_table = query::retained_collect_table(table, &query);
        let mut charges = Vec::new();
        let mut rows = Vec::new();
        self.for_each_shard(
            snapshot,
            PartitionTask::Collect(&query, self.partition_cache()),
            false,
            move |_, table, file, read| {
                let (_, _, rows) = partition::collect_input(
                    table,
                    file.expect("collect shard"),
                    read,
                    &worker_query,
                )?;
                let output_table = query::retained_collect_table(table, &worker_query);
                let retained = snapshot_retained(&output_table, &rows)?;
                Ok((rows, retained))
            },
            |_, part| {
                query::merge_collect_candidates(table, &query, &mut rows, part.value)?;
                keep_charge(
                    &mut charges,
                    part.charge,
                    snapshot_retained(&output_table, &rows)?,
                    budget,
                )
            },
        )
        .await?;
        if rows.is_empty() {
            return Ok(rows);
        }
        let table = table.clone();
        let pool = self.worker_pool();
        let (result, _charge) = pool
            .submit_buffered(pool.request_id(), 1, charges, budget, move |_, _| {
                query::reduce_collect(&table, &query, &rows)
            })
            .await?
            .receive()
            .await?;
        Ok(result)
    }

    async fn read_count(
        &self,
        snapshot: &TableSnapshot,
        mut query: Query,
    ) -> Result<ExactCount, ProtocolError> {
        let limit = query.limit.take();
        if limit
            .as_ref()
            .is_some_and(crate::protocol::QueryLimit::is_zero)
        {
            return Ok(ExactCount::ZERO);
        }
        if let Some(total) =
            index_count(self.storage(), self.worker_pool(), snapshot, &query).await?
        {
            return Ok(query::limit_count(total, limit.as_ref()));
        }
        let mut total = ExactCount::ZERO;
        self.for_each_shard(
            snapshot,
            PartitionTask::Read(None),
            false,
            move |_, table, file, read| {
                let ReadInput::Downloaded(bytes, _) = read else {
                    unreachable!("count bypasses cache")
                };
                let (_, _, count) =
                    partition::count_downloaded(table, file.expect("count shard"), bytes, &query)?;
                Ok((count, 0))
            },
            |_, part| {
                total += part.value;
                Ok(())
            },
        )
        .await?;
        Ok(query::limit_count(total, limit.as_ref()))
    }

    async fn read_aggregates<T: Send + 'static>(
        &self,
        snapshot: &TableSnapshot,
        query: Query,
        finish: fn(
            &TableDescriptor,
            &Query,
            [aggregate::Groups; 1],
            u64,
        ) -> Result<T, ProtocolError>,
    ) -> Result<T, ProtocolError> {
        let pool = self.worker_pool();
        let budget = pool.resources().task_memory_limit_bytes;
        let worker_query = query.clone();
        let mut merged = aggregate::Groups::default();
        let mut charges = Vec::new();
        self.for_each_shard(
            snapshot,
            PartitionTask::Aggregate(&query, self.partition_cache()),
            true,
            move |_, table, file, read| {
                let task_budget = crate::scheduling::task_memory_limit().unwrap_or(budget);
                let groups = match read {
                    ReadInput::Cached(cached) => aggregate::fold_arrow(
                        table,
                        &worker_query,
                        query::parquet::cached_matches(&cached, &worker_query),
                        task_budget,
                    )?,
                    ReadInput::Downloaded(bytes, builder) => {
                        let (_, _, groups) = partition::fold_downloaded(
                            table,
                            file.expect("aggregate shard"),
                            bytes,
                            &worker_query,
                            task_budget,
                            builder,
                        )?;
                        groups
                    }
                };
                let retained = groups.memory_bytes();
                Ok((groups, retained))
            },
            |_, part| {
                aggregate::merge_into(&mut merged, part.value, &query, budget)?;
                keep_charge(&mut charges, part.charge, merged.memory_bytes(), budget)
            },
        )
        .await?;
        let table = snapshot.descriptor.clone();
        let (result, _charge) = pool
            .submit_buffered(pool.request_id(), 1, charges, budget, move |_, _| {
                finish(&table, &query, [merged], budget)
            })
            .await?
            .receive()
            .await?;
        Ok(result)
    }

    async fn for_each_shard<T, F, C>(
        &self,
        snapshot: &TableSnapshot,
        task: PartitionTask<'_>,
        ordered: bool,
        work: F,
        mut consume: C,
    ) -> Result<(), ProtocolError>
    where
        T: Send + 'static,
        F: Fn(
                ReadFile,
                &TableDescriptor,
                Option<&ReadFile>,
                ReadInput<'_>,
            ) -> Result<(T, u64), ProtocolError>
            + Clone
            + Send
            + Sync
            + 'static,
        C: FnMut(usize, Buffered<T>) -> Result<(), ProtocolError>,
    {
        let table = &snapshot.descriptor;
        let pool = self.worker_pool();
        let full = KeyRange {
            lower: None,
            upper: None,
        };
        let resources = pool.resources();
        let task_limit = resources.task_memory_limit_bytes;
        let headroom = resources.working_bytes().saturating_sub(task_limit);
        // Keep the seek path between file batches only when a dependent file
        // task can still get its full grant. Otherwise retain just a fence.
        let mut resident = None;
        if !snapshot.index.is_empty() && headroom >= RangeIndexScratch::MINIMUM_BYTES {
            let scratch = RangeIndexScratch::reserve_with_headroom(
                pool.scheduler(),
                task_limit,
                true,
                task_limit,
            );
            if let Ok(scratch) = scratch {
                resident = Some(
                    self.storage()
                        .open_range_index_charged(
                            table.id,
                            &snapshot.index,
                            snapshot.index.key_type,
                            scratch,
                        )
                        .await
                        .map_err(storage_failure)?,
                );
            }
        }
        let mut cursor = resident
            .as_ref()
            .map(|index| index.cursor(&full))
            .transpose()
            .map_err(storage_failure)?;
        let mut resume = Some(RangeIndexPosition::first());
        // A one-shard window for ordered folds merges floating-point partials
        // in key order without buffering completed shards behind a slow read.
        let parallelism = if ordered {
            1
        } else {
            pool.worker_count().get().min(8)
        };
        let window = NonZeroUsize::new(parallelism).expect("positive worker window");
        loop {
            let page = if let Some(cursor) = &mut cursor {
                cursor.next_page(window).await.map_err(storage_failure)?
            } else {
                let Some(position) = resume.take() else {
                    return Ok(());
                };
                let index =
                    open_accounted_index(self.storage(), pool, table.id, &snapshot.index, false)
                        .await?;
                let mut cursor = index
                    .cursor_from_position(&full, &position)
                    .map_err(storage_failure)?;
                let page = cursor.next_page(window).await.map_err(storage_failure)?;
                resume = page
                    .last()
                    .and_then(|located| located.upper_position.clone());
                page
            };
            if page.is_empty() {
                return Ok(());
            }
            let retains_endpoints = page.iter().any(|located| located.endpoint_bytes() != 0);
            let inputs = page
                .into_iter()
                .map(|located| ReadFile::Indexed(Arc::new(located)))
                .enumerate()
                .collect();
            partition::for_each_downloaded(
                pool,
                self.storage(),
                table.clone(),
                inputs,
                |file| Some(file.clone()),
                task,
                retains_endpoints,
                work.clone(),
                &mut consume,
            )
            .await?;
        }
    }
}

/// Read the exact count from the captured index when no predicate or grouping
/// needs shard data. Callers must validate the operation and hold its reader pin.
pub(crate) async fn index_count<B: ObjectStore>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    snapshot: &TableSnapshot,
    query: &Query,
) -> Result<Option<ExactCount>, ProtocolError> {
    if query.filter.is_some() || query.is_aggregate() {
        return Ok(None);
    }
    let index = open_accounted_index(
        storage,
        pool,
        snapshot.descriptor.id,
        &snapshot.index,
        false,
    )
    .await?;
    let totals = index.totals().await.map_err(storage_failure)?;
    Ok(Some(totals.row_count))
}

fn keep_charge(
    charges: &mut Vec<MemoryCharge>,
    incoming: MemoryCharge,
    mut retained: u64,
    budget: u64,
) -> Result<(), ProtocolError> {
    if retained > budget {
        return Err(failure(ErrorCode::LimitExceeded, "reduction memory limit"));
    }
    charges.push(incoming);
    for charge in charges.iter_mut() {
        let kept = retained.min(charge.bytes());
        if kept < charge.bytes() {
            charge.shrink_to(kept)?;
        }
        retained -= kept;
    }
    charges.retain(|charge| charge.bytes() != 0);
    Ok(())
}

fn snapshot_retained(table: &TableDescriptor, rows: &[Row]) -> Result<u64, ProtocolError> {
    let payload = rows.iter().try_fold(0usize, |sum, row| {
        sum.checked_add(crate::snapshot::row_payload(row))
            .ok_or_else(|| failure(ErrorCode::LimitExceeded, "retained rows limit"))
    })?;
    crate::snapshot::memory_shape(table, rows.len(), payload, 0)
}
