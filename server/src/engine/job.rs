//! Execute exactly one coordinator-captured input on an admitted partition worker.
use super::{
    aggregate,
    mutation::{self, Change, Merge},
    partition::{self, ReadFile, ReadInput},
};
use crate::worker_pool::WorkerRuntime;
use crate::{
    node::{
        LocalOutput,
        job::{
            Effect, FileInput, JobEnvelope, JobError, JobResult, ResultEnvelope, RowMutation, Task,
            encode_job,
        },
        payload::aggregate::IO_BUFFER_BYTES,
    },
    partition_size::PartitionSize,
    protocol::{ErrorCode, Key, KeyPayload, Outcome, ProtocolError, UpdatePayload},
    snapshot,
    storage::{ObjectStore, PartitionFile, Storage},
};
use bytes::Bytes;

pub(crate) fn run_captured<B: ObjectStore>(
    runtime: &WorkerRuntime,
    storage: &Storage<B>,
    job: &JobEnvelope,
    output: &mut LocalOutput<'_>,
) -> Result<ResultEnvelope, JobError> {
    encode_job(job)?;
    output.check(job)?;
    let file = match &job.task {
        Task::Get { file, .. } | Task::Collect { file, .. } | Task::Count { file, .. } => {
            Some(file)
        }
        Task::Prepare {
            file,
            range,
            mutation,
            ..
        } => {
            let contains = |key: &Key| {
                range
                    .contains(key, job.table.key_type())
                    .map_err(|_| failure(ErrorCode::ValidationError))
                    .and_then(|yes| {
                        if yes {
                            Ok(())
                        } else {
                            Err(failure(ErrorCode::ValidationError))
                        }
                    })
            };
            match mutation {
                RowMutation::Insert(p) | RowMutation::Upsert(p) => {
                    contains(&partition::row_key(&job.table, &p.row))?
                }
                RowMutation::InsertMany(p) => {
                    for row in &p.rows {
                        contains(&partition::row_key(&job.table, row))?;
                    }
                }
                // Read once, into arrays, and checked against the range when they are written.
                RowMutation::InsertColumns(_) => {}
                RowMutation::Update(p) => contains(&p.key)?,
                RowMutation::Delete(p) => contains(&p.key)?,
            }
            file.as_ref()
        }
    };
    let file = file.map(read_file);
    let bytes = file
        .as_ref()
        .map(|file| partition::read_file_bytes(runtime, storage, &job.table, file))
        .transpose()?
        .unwrap_or_default();
    run_file(job, file.as_ref(), bytes, output)
}

pub(crate) struct CapturedInput {
    file: Option<ReadFile>,
    bytes: Vec<u8>,
}
fn captured_file(job: &JobEnvelope) -> Option<ReadFile> {
    let file = match &job.task {
        Task::Get { file, .. } | Task::Collect { file, .. } | Task::Count { file, .. } => {
            Some(file)
        }
        Task::Prepare { file, .. } => file.as_ref(),
    };
    file.map(read_file)
}

fn read_file(file: &FileInput) -> ReadFile {
    match file {
        FileInput::Legacy { object, row_count } => ReadFile::Legacy {
            object: object.clone(),
            row_count: *row_count,
        },
        FileInput::Partition {
            object,
            range,
            row_count,
            byte_size,
            payload_bytes,
        } => ReadFile::Partition(PartitionFile {
            object: object.clone(),
            range: range.clone(),
            row_count: *row_count,
            byte_size: *byte_size,
            payload_bytes: *payload_bytes,
        }),
    }
}
/// Scratch for validating and framing a closed preparation. Its Parquet
/// objects stay in the spool while the control record is sent.
pub(crate) fn prepared_control_memory(job: &JobEnvelope) -> Result<u64, ProtocolError> {
    let Task::Prepare {
        mutation, range, ..
    } = &job.task
    else {
        unreachable!("prepared control");
    };
    let size = mutation.size(&job.table);
    let shape = snapshot::memory_shape(&job.table, size.rows as usize, size.payload as usize, 0)?;
    let range = mutation::staged_part_memory(range);
    let key_bytes = match mutation {
        RowMutation::Update(UpdatePayload {
            key: Key::Utf8(key),
            ..
        })
        | RowMutation::Delete(KeyPayload {
            key: Key::Utf8(key),
            ..
        }) => 8 * key.len() as u64,
        _ => 0,
    };
    Ok(IO_BUFFER_BYTES + 2 * shape + range + key_bytes)
}

/// The remote ledger and partition worker use the same estimate, including
/// the decoder and any concurrent output or rewrite work.
pub(crate) fn job_memory_bytes(job: &JobEnvelope) -> Result<u64, ProtocolError> {
    let limit = || {
        ProtocolError::new(
            ErrorCode::LimitExceeded,
            "job memory estimate overflow",
            Outcome::NotApplied,
        )
    };
    let captured = captured_file(job);
    if let Some(file) = captured.as_ref().and_then(ReadFile::partition) {
        let reader = partition::read_memory(&job.table, file)?;
        return match &job.task {
            Task::Prepare {
                mutation,
                target_bytes,
                ..
            } => mutation::rewrite_memory(
                &job.table,
                file,
                mutation.size(&job.table),
                partition_size(*target_bytes)?,
            ),
            _ if job.task.aggregate_query().is_some() => aggregate::fold_memory(
                &job.table,
                job.task.aggregate_query().expect("aggregate task"),
                file.row_count,
                file.payload_bytes,
                reader + IO_BUFFER_BYTES,
            )
            .ok_or_else(limit),
            Task::Collect { query, .. } => reader
                .checked_add(partition::collect_memory(&job.table, file, query)?)
                .ok_or_else(limit),
            _ => Ok(reader.max(4096)),
        };
    }
    // A legacy manifest has no encoded or decoded byte counts. The worker
    // reserves its whole task budget and checks the actual file.
    let mut count = match captured {
        Some(ReadFile::Legacy { row_count, .. }) => row_count,
        _ => 0,
    };
    let mut payload = 0u64;
    if let Task::Prepare { mutation, .. } = &job.task {
        let size = mutation.size(&job.table);
        count = count.checked_add(size.rows).ok_or_else(limit)?;
        payload = size.payload;
    }
    let input = snapshot::memory_shape(
        &job.table,
        usize::try_from(count).map_err(|_| limit())?,
        usize::try_from(payload).map_err(|_| limit())?,
        0,
    )?;
    let Some(query) = job.task.aggregate_query() else {
        return Ok(input.max(4096));
    };
    let fold = aggregate::fold_memory(
        &job.table,
        query,
        count,
        payload,
        input.saturating_add(IO_BUFFER_BYTES),
    )
    .ok_or_else(limit)?;
    Ok(input.max(fold))
}

/// Partition estimates include overlapping output or rewrite work. A legacy
/// file has no byte counts and uses the worker's whole task budget.
fn captured_reservation(job: &JobEnvelope, task_limit: u64) -> u64 {
    if matches!(captured_file(job), Some(ReadFile::Legacy { .. }))
        || matches!(job.task, Task::Prepare { file: None, .. })
    {
        return task_limit;
    }
    job_memory_bytes(job).map_or(task_limit, |bytes| bytes.min(task_limit))
}

pub(crate) async fn prepare_captured<B: ObjectStore>(
    storage: &Storage<B>,
    pool: &crate::worker_pool::WorkerPool,
    job: &JobEnvelope,
) -> Result<(CapturedInput, crate::scheduling::MemoryCharge), JobError> {
    encode_job(job)?;
    let request = job.scheduler_request_id();
    let reserve = captured_reservation(job, pool.resources().task_memory_limit_bytes);
    if let Some(file) = captured_file(job) {
        let prepared =
            partition::download_file_reserving(storage, pool, request, &job.table, file, reserve)
                .await
                .map_err(JobError::from)?;
        let (file, bytes, charge) = prepared.into_parts();
        Ok((
            CapturedInput {
                file: Some(file),
                bytes,
            },
            charge,
        ))
    } else {
        let charge = pool
            .scheduler()
            .reserve_memory(request, 0, reserve)
            .await
            .map_err(JobError::from)?;
        Ok((
            CapturedInput {
                file: None,
                bytes: Vec::new(),
            },
            charge,
        ))
    }
}
pub(crate) fn run_prepared(
    job: &JobEnvelope,
    input: CapturedInput,
    output: &mut LocalOutput<'_>,
) -> Result<ResultEnvelope, JobError> {
    encode_job(job)?;
    output.check(job)?;
    if captured_file(job).is_some() != input.file.is_some() {
        return Err(failure(ErrorCode::ValidationError));
    }
    if let Task::Prepare {
        range, mutation, ..
    } = &job.task
    {
        let contains = |key: &Key| range.contains(key, job.table.key_type()).ok() == Some(true);
        let valid = match mutation {
            RowMutation::Insert(p) | RowMutation::Upsert(p) => {
                contains(&partition::row_key(&job.table, &p.row))
            }
            RowMutation::InsertMany(p) => p
                .rows
                .iter()
                .all(|r| contains(&partition::row_key(&job.table, r))),
            RowMutation::InsertColumns(_) => true,
            RowMutation::Update(p) => contains(&p.key),
            RowMutation::Delete(p) => contains(&p.key),
        };
        if !valid {
            return Err(failure(ErrorCode::ValidationError));
        }
    }
    run_file(job, input.file.as_ref(), input.bytes, output)
}

fn run_file(
    job: &JobEnvelope,
    file: Option<&ReadFile>,
    bytes: Vec<u8>,
    output: &mut LocalOutput<'_>,
) -> Result<ResultEnvelope, JobError> {
    job.verify_file_bytes(&bytes)?;
    if let (Some(file), Some(query)) = (file, job.task.aggregate_query()) {
        let budget = crate::scheduling::task_memory_limit().unwrap_or(u64::MAX);
        let (source_rows, source_payload_bytes, groups) = partition::fold_downloaded(
            &job.table,
            file,
            bytes,
            query,
            budget.saturating_sub(IO_BUFFER_BYTES),
            &mut None,
        )?;
        return output.accept_aggregate(
            job,
            source_rows as u64,
            source_payload_bytes as u64,
            groups,
        );
    }
    if let (
        Task::Prepare {
            mutation,
            target_bytes,
            ..
        },
        Some(file),
    ) = (&job.task, file.and_then(ReadFile::partition))
    {
        let producer = mutation::rewrite(
            &job.table,
            file,
            Bytes::from(bytes),
            &mutation.change(&job.table)?,
            partition_size(*target_bytes)?,
            |result, changed| {
                output
                    .prepared(job, effect(&result), changed)
                    .map_err(output_error)
            },
            |producer, part| {
                output
                    .check(job)
                    .and_then(|()| producer.push(part))
                    .map_err(output_error)
            },
        )?;
        return output.accept_prepared(job, producer.finish()?);
    }
    let (result, rows) = match (&job.task, file) {
        (Task::Get { key, .. }, Some(file)) => {
            let (source_rows, source_payload_bytes, row) = partition::get_input(
                &job.table,
                file,
                ReadInput::Downloaded(bytes, &mut None),
                key,
            )?;
            (
                JobResult::Get {
                    source_rows: source_rows as u64,
                    source_payload_bytes: source_payload_bytes as u64,
                    found: row.is_some(),
                },
                row.into_iter().collect(),
            )
        }
        (Task::Collect { query, .. }, Some(file)) if !query.is_aggregate() => {
            let (source_rows, source_payload_bytes, rows) = partition::collect_input(
                &job.table,
                file,
                ReadInput::Downloaded(bytes, &mut None),
                query,
            )?;
            (
                JobResult::Collect {
                    source_rows: source_rows as u64,
                    source_payload_bytes: source_payload_bytes as u64,
                    matched_rows: rows.len() as u64,
                },
                rows,
            )
        }
        (Task::Count { query, .. }, Some(file)) if !query.is_aggregate() => {
            let (source_rows, source_payload_bytes, matched_rows) =
                partition::count_downloaded(&job.table, file, bytes, query)?;
            (
                JobResult::Count {
                    source_rows: source_rows as u64,
                    source_payload_bytes: source_payload_bytes as u64,
                    matched_rows,
                },
                Vec::new(),
            )
        }
        _ => {
            let loaded = file
                .map(|file| partition::decode_downloaded(&job.table, file, bytes))
                .transpose()?;
            return run_loaded(job, loaded, output);
        }
    };
    output.accept(job, result, rows)
}
fn run_loaded(
    job: &JobEnvelope,
    loaded: Option<partition::LoadedRows>,
    output: &mut LocalOutput<'_>,
) -> Result<ResultEnvelope, JobError> {
    let rows = loaded.map_or_else(Vec::new, |v| v.rows);
    output.check(job)?;
    let Task::Prepare {
        mutation,
        range,
        target_bytes,
        ..
    } = &job.task
    else {
        unreachable!("captured row reads always have an input file");
    };
    let operation = match mutation.change(&job.table)? {
        Change::Rows(operation) => operation,
        Change::Columns(new) => {
            let count = new.num_rows() as u64;
            let mut producer = output.prepared(job, Effect::Count { value: count }, count != 0)?;
            let old = mutation::old_rows(&job.table, rows)?;
            let budget = crate::scheduling::task_memory_limit().unwrap_or(u64::MAX);
            let mut merge = Merge::new(
                &job.table,
                range.clone(),
                new,
                partition_size(*target_bytes)?,
                u64::MAX,
                budget,
                |part| {
                    output
                        .check(job)
                        .and_then(|()| producer.push(part))
                        .map_err(output_error)
                },
            );
            merge.old(&old)?;
            merge.finish()?;
            return output.accept_prepared(job, producer.finish()?);
        }
    };
    let changed = mutation::apply(&job.table, &operation, rows).map_err(JobError::from)?;
    let mut producer = output.prepared(job, effect(&changed.result), changed.changed)?;
    if changed.changed {
        let target = partition_size(*target_bytes)?;
        snapshot::encode_partition_range_each(
            &job.table,
            changed.rows,
            range.clone(),
            target,
            |part| {
                output
                    .check(job)
                    .and_then(|()| producer.push(part))
                    .map_err(output_error)
            },
        )
        .map_err(JobError::from)?;
    }
    output.accept_prepared(job, producer.finish()?)
}

fn partition_size(bytes: u64) -> Result<PartitionSize, ProtocolError> {
    format!("{bytes}B").parse().map_err(|_| {
        ProtocolError::new(
            ErrorCode::ValidationError,
            "invalid shard target",
            Outcome::NotApplied,
        )
    })
}

fn effect(result: &mutation::MutationResult) -> Effect {
    match *result {
        mutation::MutationResult::Null => Effect::Null {},
        mutation::MutationResult::Count(value) => Effect::Count {
            value: value as u64,
        },
        mutation::MutationResult::Found(value) => Effect::Found { value },
    }
}

fn output_error(error: JobError) -> ProtocolError {
    ProtocolError::new(error.code, error.message, Outcome::NotApplied)
}

fn failure(code: ErrorCode) -> JobError {
    JobError {
        code,
        message: "captured job failed".into(),
    }
}
