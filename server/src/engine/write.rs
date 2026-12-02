//! Route mutations through the captured range index and stage only changed shards.
use super::{
    Engine, ExecuteResult, evolve_snapshot, failure, mutation, partition, validate_row_mutation,
};
use crate::{
    protocol::{BatchPayload, ErrorCode, Operation, ProtocolError},
    snapshot::{self, EncodedPartition},
    storage::{
        IndexedShard, KeyRange, LocatedShard, ObjectHash, ObjectKey, ObjectStore, PartitionFile,
        RangeIndexHead, Storage, TableSnapshot, WriteCondition,
    },
};
use bytes::Bytes;
use std::collections::BTreeMap;
use uuid::Uuid;

const FULL_RANGE: KeyRange = KeyRange {
    lower: None,
    upper: None,
};

impl<B: ObjectStore + 'static> Engine<B> {
    pub async fn mutate(
        &self,
        operation: Operation,
    ) -> Result<mutation::MutationResult, ProtocolError> {
        if !matches!(
            operation,
            Operation::Insert(_)
                | Operation::InsertMany(_)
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
        let key_type = table.schema[&table.key];
        let store = self.storage();
        validate_row_mutation(table, operation)?;
        let index = store
            .open_range_index(table_id, &base.index, key_type)
            .await
            .map_err(partition::storage_failure)?;
        let mut jobs = BTreeMap::new();
        let mut result = mutation::MutationResult::Null;
        match operation {
            Operation::InsertMany(batch) => {
                result = mutation::MutationResult::Count(batch.rows.len());
                let mut rows: Vec<_> = batch.rows.iter().collect();
                rows.sort_unstable_by(|a, b| {
                    crate::query_semantics::compare(&a[&table.key], &b[&table.key])
                });
                let mut routed: Option<LocatedShard> = None;
                for row in rows {
                    let key = partition::row_key(table, row);
                    if base.index.shard_count != 0 {
                        let same_shard = routed
                            .as_ref()
                            .map(|located| located.shard.file.range.contains(&key, key_type))
                            .transpose()
                            .map_err(partition::storage_failure)?
                            .unwrap_or(false);
                        if !same_shard {
                            routed = index
                                .route(&key)
                                .await
                                .map_err(partition::storage_failure)?;
                        }
                    }
                    let ordinal = routed.as_ref().map_or(0, |located| located.ordinal);
                    let job = jobs.entry(ordinal).or_insert_with(|| {
                        Operation::InsertMany(BatchPayload {
                            table_id,
                            rows: Vec::new(),
                        })
                    });
                    let Operation::InsertMany(batch) = job else {
                        unreachable!()
                    };
                    batch.rows.push(row.clone());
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
                let ordinal = index
                    .route(&key)
                    .await
                    .map_err(partition::storage_failure)?
                    .map_or(0, |located| located.ordinal);
                jobs.insert(ordinal, operation.clone());
            }
        }
        let mut next = base.index.clone();
        let mut object_ordinal = 0u32;
        // Descending ordinals retain the identity of every job to the left
        // through splits and deletions. Open the latest staged root to use a
        // possibly extended neighbor fence when that job rewrites its shard.
        for (ordinal, job) in jobs.into_iter().rev() {
            let index = store
                .open_range_index(table_id, &next, key_type)
                .await
                .map_err(partition::storage_failure)?;
            let source = index
                .shard_at(ordinal)
                .await
                .map_err(partition::storage_failure)?;
            let end = if source.is_some() {
                ordinal.checked_add(1).ok_or_else(ordinal_limit)?
            } else if next.shard_count == 0 && ordinal == 0 {
                0
            } else {
                return Err(failure(
                    ErrorCode::StorageUnavailable,
                    "referenced shard is unavailable",
                ));
            };
            let mut span = ordinal..end;
            let file = source.map(|located| located.shard);
            let range = file
                .as_ref()
                .map_or_else(|| FULL_RANGE, |file| file.file.range.clone());
            let lower = range.lower.clone();
            let pool = self.worker_pool();
            let request_id = pool.request_id();
            let task_budget = pool.resources().task_memory_limit_bytes;
            let input = match file {
                Some(file) => {
                    let reserve =
                        mutation::rewrite_memory(table, &file.file, &job, self.partition_size())?;
                    let downloaded = partition::download_file_reserving(
                        store,
                        pool,
                        request_id,
                        table,
                        partition::ReadFile::Indexed(file),
                        reserve,
                    )
                    .await?;
                    let (file, bytes, charge) = downloaded.into_parts();
                    (Some((file, bytes)), charge)
                }
                None => (
                    None,
                    pool.scheduler()
                        .reserve_memory(request_id, 0, task_budget)
                        .await?,
                ),
            };
            let (file, charge) = input;
            let storage = self.coordinator().clone();
            let worker_table = table.clone();
            let target = self.partition_size();
            let (applied, changed, mut replacements, next_object_ordinal) = pool
                .submit_precharged(request_id, 1, charge, move |_, runtime| {
                    let mut shards = Vec::new();
                    let mut metadata_bytes = 0u64;
                    let mut emit = |part| {
                        let key = ObjectKey::partition(table_id, decision_id, object_ordinal);
                        object_ordinal = object_ordinal.checked_add(1).ok_or_else(ordinal_limit)?;
                        let shard =
                            runtime.block_on(stage_partition(storage.storage(), key, part))?;
                        metadata_bytes = metadata_bytes
                            .checked_add(
                                256 + key_bytes(&shard.file.range.lower)
                                    + key_bytes(&shard.file.range.upper),
                            )
                            .ok_or_else(ordinal_limit)?;
                        crate::scheduling::check_task_memory(metadata_bytes)?;
                        shards.push(shard);
                        Ok(())
                    };
                    let (result, changed) = if let Some((file, bytes)) = file {
                        let descriptor = file.partition().expect("indexed mutation shard");
                        file.verify_digest(&bytes)?;
                        mutation::rewrite(
                            &worker_table,
                            descriptor,
                            Bytes::from(bytes),
                            &job,
                            target,
                            |result, changed| Ok((result.clone(), changed)),
                            |_, part| emit(part),
                        )?
                    } else {
                        apply_and_encode(&worker_table, &job, Vec::new(), range, target, &mut emit)?
                    };
                    Ok((result, changed, shards, object_ordinal))
                })
                .await?
                .receive()
                .await?;
            object_ordinal = next_object_ordinal;
            if !matches!(operation, Operation::InsertMany(_)) {
                result = applied;
            }
            if !changed {
                continue;
            }

            // Deleting an empty shard extends one neighbor's routing fence.
            // No rewrite is needed for the neighbor's immutable Parquet object.
            if replacements.is_empty() && next.shard_count > 1 {
                if let Some(mut right) = index
                    .shard_at(end)
                    .await
                    .map_err(partition::storage_failure)?
                {
                    span.end = end.checked_add(1).ok_or_else(ordinal_limit)?;
                    right.shard.file.range.lower = lower;
                    replacements.push(right.shard);
                } else {
                    let mut left = index
                        .shard_at(ordinal - 1)
                        .await
                        .map_err(partition::storage_failure)?
                        .ok_or_else(ordinal_limit)?;
                    span.start -= 1;
                    left.shard.file.range.upper = None;
                    replacements.push(left.shard);
                }
            }
            next = index
                .splice(span, &replacements)
                .await
                .map_err(partition::storage_failure)?;
        }
        Ok((result, next))
    }
}

fn apply_and_encode(
    table: &crate::protocol::TableDescriptor,
    operation: &Operation,
    rows: Vec<crate::protocol::Row>,
    range: KeyRange,
    target: crate::partition_size::PartitionSize,
    emit: impl FnMut(EncodedPartition) -> Result<(), ProtocolError>,
) -> Result<(mutation::MutationResult, bool), ProtocolError> {
    let applied = mutation::apply(table, operation, rows)?;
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

fn key_bytes(key: &Option<crate::protocol::Key>) -> u64 {
    match key {
        Some(crate::protocol::Key::Utf8(value)) => value.len() as u64,
        _ => 0,
    }
}

fn ordinal_limit() -> ProtocolError {
    failure(ErrorCode::LimitExceeded, "shard ordinal exceeds limit")
}
