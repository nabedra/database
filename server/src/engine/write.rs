//! Route mutations through the captured range index and stage only changed shards.
use super::{
    Engine, ExecuteResult, evolve_snapshot, failure,
    mutation::{self, Change, ChangeSize},
    open_accounted_index, partition, validate_row_mutation,
};
use crate::{
    protocol::{BatchPayload, ErrorCode, Operation, ProtocolError, TableDescriptor},
    scheduling::{MemoryCharge, check_task_memory, with_task_limit},
    snapshot::{self, EncodedPartition},
    storage::{
        IndexedShard, KeyRange, LocatedShard, ObjectHash, ObjectKey, ObjectStore, PartitionFile,
        RangeIndex, RangeIndexHead, RangeIndexPosition, Storage, StorageError, TableSnapshot,
        WriteCondition,
    },
};
use bytes::Bytes;
use futures_util::{StreamExt, stream, stream::FuturesOrdered};
use std::{
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
};
use uuid::Uuid;

const FULL_RANGE: KeyRange = KeyRange {
    lower: None,
    upper: None,
};

struct PreparedShard {
    applied: mutation::MutationResult,
    changed: bool,
    replacements: Vec<IndexedShard>,
    _charge: MemoryCharge,
}

impl<B: ObjectStore + 'static> Engine<B> {
    pub async fn mutate(
        &self,
        operation: Operation,
    ) -> Result<mutation::MutationResult, ProtocolError> {
        if !matches!(
            operation,
            Operation::Insert(_)
                | Operation::InsertMany(_)
                | Operation::InsertColumns(_)
                | Operation::Update(_)
                | Operation::Upsert(_)
                | Operation::Delete(_)
        ) {
            return Err(failure(
                ErrorCode::UnsupportedOperation,
                "expected a row mutation",
            ));
        }
        let ExecuteResult::Mutation(result) = self.execute(operation).await? else {
            unreachable!("row mutation returns a mutation result");
        };
        Ok(result)
    }

    pub(super) async fn prepare_mutation(
        &self,
        base: &TableSnapshot,
        operation: &Operation,
        decision_id: Uuid,
    ) -> Result<(ExecuteResult, TableSnapshot), ProtocolError> {
        match operation {
            Operation::Drop(_) => {
                operation.validate_for_table(&base.descriptor)?;
                Ok((ExecuteResult::Null, base.clone()))
            }
            Operation::AddColumn(_) | Operation::DropColumn(_) => {
                let next = evolve_snapshot(base, operation)?;
                Ok((ExecuteResult::Descriptor(next.descriptor.clone()), next))
            }
            _ => {
                let (result, index) = self
                    .stage_row_mutation(base, operation, decision_id)
                    .await?;
                let next = TableSnapshot {
                    index,
                    ..base.clone()
                };
                Ok((ExecuteResult::Mutation(result), next))
            }
        }
    }

    async fn stage_row_mutation(
        &self,
        base: &TableSnapshot,
        operation: &Operation,
        decision_id: Uuid,
    ) -> Result<(mutation::MutationResult, RangeIndexHead), ProtocolError> {
        let table = &base.descriptor;
        let table_id = table.id;
        let store = self.storage();
        validate_row_mutation(table, operation)?;
        let pool = self.worker_pool();
        if !table.is_keyed() {
            let (index, result) = super::insert_after(
                self,
                pool,
                base,
                operation,
                decision_id,
                self.partition_size(),
            )
            .await?;
            return Ok((result, index));
        }
        let index = open_accounted_index(store, pool, table_id, &base.index, false).await?;
        let mut jobs: Vec<(RangeIndexPosition, Change)> = Vec::new();
        let mut prefetched = None;
        let mut result = mutation::MutationResult::Null;
        match operation {
            Operation::InsertMany(batch) => {
                result = mutation::MutationResult::Count(batch.rows.len());
                let mut rows: Vec<_> = batch.rows.iter().collect();
                rows.sort_unstable_by(|a, b| {
                    crate::query_semantics::compare(&a[&table.key], &b[&table.key])
                });
                let mut upper = None;
                for row in rows {
                    let key = partition::row_key(table, row);
                    if jobs.is_empty()
                        || !index
                            .below_upper_bound(&key, upper.as_ref())
                            .await
                            .map_err(partition::storage_failure)?
                    {
                        let (position, end) = index
                            .route_bounds(&key)
                            .await
                            .map_err(partition::storage_failure)?
                            .unwrap_or_else(|| (RangeIndexPosition::first(), None));
                        upper = end;
                        jobs.push((
                            position,
                            Change::Rows(Operation::InsertMany(BatchPayload {
                                table_id,
                                rows: Vec::new(),
                            })),
                        ));
                    }
                    let (_, Change::Rows(Operation::InsertMany(batch))) =
                        jobs.last_mut().expect("routed shard")
                    else {
                        unreachable!()
                    };
                    batch.rows.push(row.clone());
                }
            }
            Operation::InsertColumns(payload) => {
                let batch = crate::columns::read_rows_by_column(table, payload)?.batch;
                result = mutation::MutationResult::Count(batch.num_rows());
                // The rows are in key order, so every shard gets one piece of them.
                let mut pieces: Vec<(RangeIndexPosition, usize)> = Vec::new();
                let mut upper = None;
                for row in 0..batch.num_rows() {
                    let key = snapshot::batch_key(table, &batch, row);
                    if pieces.is_empty()
                        || !index
                            .below_upper_bound(&key, upper.as_ref())
                            .await
                            .map_err(partition::storage_failure)?
                    {
                        let (position, end) = index
                            .route_bounds(&key)
                            .await
                            .map_err(partition::storage_failure)?
                            .unwrap_or_else(|| (RangeIndexPosition::first(), None));
                        upper = end;
                        pieces.push((position, row));
                    }
                }
                let ends: Vec<usize> = pieces
                    .iter()
                    .skip(1)
                    .map(|(_, start)| *start)
                    .chain([batch.num_rows()])
                    .collect();
                for ((position, start), end) in pieces.into_iter().zip(ends) {
                    jobs.push((position, Change::Columns(batch.slice(start, end - start))));
                }
            }
            operation => {
                let key = match operation {
                    Operation::Insert(p) | Operation::Upsert(p) => {
                        partition::row_key(table, &p.row)
                    }
                    Operation::Update(p) => p.key.clone(),
                    Operation::Delete(p) => p.key.clone(),
                    _ => {
                        return Err(failure(
                            ErrorCode::UnsupportedOperation,
                            "expected a row mutation",
                        ));
                    }
                };
                prefetched = index
                    .route(&key)
                    .await
                    .map_err(partition::storage_failure)?;
                let position = prefetched
                    .as_ref()
                    .map_or_else(RangeIndexPosition::first, |source| {
                        source.lower_position.clone()
                    });
                jobs.push((position, Change::Rows(operation.clone())));
            }
        }
        let empty = index.head().is_empty();
        // A single shard can reuse the open index. Other jobs keep only fences.
        if !empty
            && prefetched.is_none()
            && let [(position, _)] = jobs.as_slice()
        {
            prefetched = index
                .at_position(position)
                .await
                .map_err(partition::storage_failure)?;
        }
        drop(index);
        let mut next = base.index.clone();
        let object_ordinal = Arc::new(AtomicU32::new(0));
        let parallelism = pool.worker_count().get();
        let mut running = FuturesOrdered::new();
        let staged = async {
            // Reserve memory in splice order. A later result holding its output
            // charge cannot block an earlier shard from obtaining its grant.
            let mut admissions = pin!(stream::iter(jobs.into_iter().rev()).then(
                |(position, job)| {
                    let prefetched = prefetched.take();
                    async move {
                    let source = if prefetched.is_some() || empty {
                        prefetched
                    } else {
                        let index = open_accounted_index(store, pool, table_id, &base.index, false).await?;
                        index.at_position(&position).await.map_err(partition::storage_failure)?
                    };
                    let request = pool.request_id();
                    let task_budget = pool.resources().task_memory_limit_bytes;
                    let budget = match &source {
                        Some(source) => {
                            let task_budget = task_budget.saturating_sub(source.endpoint_bytes());
                            let file = &source.shard.file;
                            let budget = mutation::rewrite_memory(
                                table,
                                file,
                                ChangeSize::of(table, &job)?,
                                self.partition_size(),
                            )?
                            .min(task_budget);
                            if !snapshot::is_large(table, file) {
                                with_task_limit(budget, || check_task_memory(4 * file.byte_size))?;
                            }
                            budget
                        }
                        None if empty => task_budget,
                        None => return Err(partition::storage_failure(StorageError::InvalidCatalog)),
                    };
                    let retains_endpoints = source.as_ref().is_some_and(|source| source.endpoint_bytes() != 0);
                        let charge = partition::reserve_partition_memory(pool, request, budget, retains_endpoints).await?;
                    Ok::<_, ProtocolError>((position, source, job, request, charge))
                    }
                }
            ));
            let mut exhausted = false;
            while !exhausted || !running.is_empty() {
                tokio::select! {
                    biased;
                    output = running.next(), if !running.is_empty() => {
                        let (position, prepared): (RangeIndexPosition, PreparedShard) =
                            output.expect("admitted shard")?;
                        if !matches!(
                            operation,
                            Operation::InsertMany(_) | Operation::InsertColumns(_)
                        ) {
                            result = prepared.applied;
                        }
                        if prepared.changed {
                            let index = open_accounted_index(store, pool, table_id, &next, false).await?;
                            next = splice_shard(&index, &position, prepared.replacements)
                                .await
                                .map_err(partition::storage_failure)?;
                        }
                    }
                    input = admissions.next(), if !exhausted && running.len() < parallelism => {
                        if let Some(input) = input {
                            let (position, source, job, request, charge) = input?;
                            let object_ordinal = object_ordinal.clone();
                            running.push_back(async move {
                                self.prepare_shard(
                                    table, source, job, request, charge, decision_id, object_ordinal,
                                )
                                .await
                                .map(|prepared| (position, prepared))
                            });
                        } else {
                            exhausted = true;
                        }
                    }
                }
            }
            Ok((result, next))
        }
        .await;
        // A failed admission, rewrite or splice closes the admission stream.
        // Downloads and worker jobs already admitted still own their grants.
        while running.next().await.is_some() {}
        staged
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "each shard owns its input and admission"
    )]
    async fn prepare_shard(
        &self,
        table: &TableDescriptor,
        source: Option<LocatedShard>,
        job: Change,
        request: u64,
        charge: MemoryCharge,
        decision_id: Uuid,
        object_ordinal: Arc<AtomicU32>,
    ) -> Result<PreparedShard, ProtocolError> {
        let table_id = table.id;
        let input = if let Some(source) = source {
            // A captured index leaf has already validated the encoded size.
            let key = ObjectKey::parse_partition(&source.shard.file.object, table_id)
                .map_err(partition::storage_failure)?;
            let bytes = self
                .storage()
                .read(&key, source.shard.file.byte_size as usize)
                .await
                .map_err(partition::storage_failure)?
                .bytes;
            Some((source, bytes))
        } else {
            None
        };
        let storage = self.coordinator().clone();
        let worker_table = table.clone();
        let target = self.partition_size();
        let budget = charge.bytes();
        let ((applied, changed, replacements, metadata_bytes), mut charge) = self
            .worker_pool()
            .submit_buffered(request, 1, vec![charge], budget, move |_, runtime| {
                let mut shards = Vec::new();
                let mut metadata_bytes = 0;
                let indexed = input.is_some();
                let mut emit = |part: EncodedPartition| {
                    metadata_bytes += mutation::staged_part_memory(&part.range);
                    if !indexed {
                        check_task_memory(metadata_bytes)?;
                    }
                    let ordinal = object_ordinal
                        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                        .map_err(|_| ordinal_limit())?;
                    let key = ObjectKey::partition(table_id, decision_id, ordinal);
                    let shard = runtime.block_on(stage_partition(storage.storage(), key, part))?;
                    shards.push(shard);
                    Ok(())
                };
                let (result, changed) = if let Some((source, bytes)) = input {
                    source
                        .shard
                        .verify_bytes(&bytes)
                        .map_err(partition::storage_failure)?;
                    mutation::rewrite(
                        &worker_table,
                        &source.shard.file,
                        Bytes::from(bytes),
                        &job,
                        target,
                        |result, changed| Ok((result, changed)),
                        |_, part| emit(part),
                    )?
                } else {
                    apply_and_encode(&worker_table, &job, FULL_RANGE, target, &mut emit)?
                };
                Ok((result, changed, shards, metadata_bytes))
            })
            .await?
            .receive()
            .await?;
        charge.shrink_to(metadata_bytes)?;
        Ok(PreparedShard {
            applied,
            changed,
            replacements,
            _charge: charge,
        })
    }
}

/// Replace one shard in the staged root, retaining full coverage if it emptied.
pub(crate) async fn splice_shard<B: ObjectStore>(
    index: &RangeIndex<'_, B>,
    position: &RangeIndexPosition,
    mut replacements: Vec<IndexedShard>,
) -> Result<RangeIndexHead, StorageError> {
    let mut memory = Vec::new();
    let (mut span, successor) = match index.at_position(position).await? {
        Some(located) => {
            let successor = located.upper_position.clone();
            let (source, charge) = located.into_parts();
            memory.extend(charge);
            (source.file.range, successor)
        }
        None if index.head().is_empty() && *position == RangeIndexPosition::first() => {
            (FULL_RANGE, None)
        }
        None => return Err(StorageError::InvalidCatalog),
    };
    if let Some(last) = replacements.last_mut() {
        // A deletion on the right can extend the last fence before this
        // earlier rewrite reaches the staged root.
        if last.file.range.upper != span.upper {
            memory.extend(index.retain_range_copy(None, span.upper.as_ref())?);
            last.file.range.upper = span.upper.clone();
        }
    } else if let Some(successor) = successor {
        let (mut right, charge) = index
            .at_position(&successor)
            .await?
            .ok_or(StorageError::InvalidCatalog)?
            .into_parts();
        memory.extend(charge);
        memory
            .extend(index.retain_range_copy(span.lower.as_ref(), right.file.range.upper.as_ref())?);
        span.upper = right.file.range.upper.clone();
        right.file.range.lower = span.lower.clone();
        replacements.push(right);
    } else if let Some(lower) = &span.lower {
        let (mut left, charge) = index
            .shard_before(lower)
            .await?
            .ok_or(StorageError::InvalidCatalog)?
            .into_parts();
        memory.extend(charge);
        memory.extend(index.retain_range_copy(left.file.range.lower.as_ref(), None)?);
        span.lower = left.file.range.lower.clone();
        left.file.range.upper = None;
        replacements.push(left);
    }
    index.splice(&span, &replacements).await
}

fn apply_and_encode(
    table: &crate::protocol::TableDescriptor,
    change: &Change,
    range: KeyRange,
    target: crate::partition_size::PartitionSize,
    emit: impl FnMut(EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<(mutation::MutationResult, bool), ProtocolError> {
    let operation = match change {
        Change::Rows(operation) => operation,
        Change::Columns(batch) => {
            let rows = batch.num_rows();
            snapshot::encode_batch_range_each(table, batch.clone(), range, target, emit)?;
            return Ok((mutation::MutationResult::Count(rows), rows != 0));
        }
    };
    let applied = mutation::apply(table, operation, Vec::new())?;
    if applied.changed {
        snapshot::encode_partition_range_each(table, applied.rows, range, target, emit)?;
    }
    Ok((applied.result, applied.changed))
}

async fn stage_partition<B: ObjectStore>(
    storage: &Storage<B>,
    key: ObjectKey,
    part: EncodedPartition,
) -> Result<IndexedShard, ProtocolError> {
    let shard = IndexedShard {
        file: PartitionFile {
            object: key.as_str().into(),
            range: part.range,
            row_count: part.row_count,
            byte_size: part.bytes.len() as u64,
            payload_bytes: part.payload_bytes,
        },
        object_sha256: ObjectHash::digest(&part.bytes),
    };
    storage
        .put(&key, part.bytes, WriteCondition::Create)
        .await
        .map_err(partition::storage_failure)?;
    Ok(shard)
}

fn ordinal_limit() -> ProtocolError {
    failure(ErrorCode::LimitExceeded, "shard ordinal exceeds limit")
}
