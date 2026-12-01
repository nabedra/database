//! Shared synchronous file validation and bounded indexed worker dispatch.
use super::{
    aggregate,
    partition_cache::{
        CacheKey, FillGuard, FillPermit, PartitionBorrow, PartitionBuilder, PartitionCache,
        submit_charged,
    },
    query,
};
use crate::worker_pool::WorkerRuntime;
use crate::{
    partition_size::MAX_PARTITION_BYTES,
    protocol::{ErrorCode, Key, Outcome, ProtocolError, Query, Row, Scalar, TableDescriptor},
    scheduling::{MemoryCharge, check_task_memory, with_task_limit},
    snapshot,
    storage::{
        CatalogEntry, KeyRange, ObjectKey, ObjectStore, PartitionFile, Storage, StorageError,
        TableData,
    },
    worker_pool::WorkerPool,
};
use bytes::Bytes;
use std::{cmp::Ordering, sync::Arc};

#[derive(Clone)]
pub(super) enum ReadFile {
    Legacy { object: String, row_count: u64 },
    Partition(PartitionFile),
}

pub(super) fn files(entry: &CatalogEntry) -> Vec<(usize, ReadFile)> {
    match &entry.data {
        TableData::Legacy { snapshot } => vec![(
            0,
            ReadFile::Legacy {
                object: snapshot.clone(),
                row_count: entry.row_count,
            },
        )],
        TableData::Partitioned { files } => files
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, f)| (i, ReadFile::Partition(f)))
            .collect(),
    }
}

pub(super) struct LoadedRows {
    pub rows: Vec<Row>,
    pub payload_bytes: usize,
}

/// Call on a worker, outside block_on, to download a bounded object.
/// Metadata must belong to the operation's captured, validated catalog.
pub(super) fn read_file_bytes<B: ObjectStore>(
    runtime: &WorkerRuntime,
    storage: &Storage<B>,
    table: &TableDescriptor,
    file: &ReadFile,
) -> Result<Vec<u8>, ProtocolError> {
    let (object, mut cap, count) = match file {
        ReadFile::Legacy { object, row_count } => (
            ObjectKey::parse_snapshot(object, table.id),
            snapshot::MAX_ENCODED_SNAPSHOT_BYTES,
            *row_count,
        ),
        ReadFile::Partition(f) => (
            ObjectKey::parse_partition(&f.object, table.id),
            MAX_PARTITION_BYTES,
            f.row_count,
        ),
    };
    let count = usize::try_from(count).map_err(|_| corrupt())?;
    match file {
        ReadFile::Partition(f) => {
            cap = usize::try_from(f.byte_size).map_err(|_| corrupt())?;
            snapshot::check_memory_shape(
                table,
                count,
                usize::try_from(f.payload_bytes).map_err(|_| corrupt())?,
                cap,
            )?;
        }
        ReadFile::Legacy { .. } => {
            cap = legacy_input_cap(table, count, cap)?;
        }
    }
    let object = runtime
        .block_on(storage.read(&object.map_err(storage_failure)?, cap))
        .map_err(storage_failure)?;
    if let ReadFile::Partition(f) = file
        && object.bytes.len() as u64 != f.byte_size
    {
        return Err(corrupt());
    }
    Ok(object.bytes)
}

fn legacy_input_cap(
    table: &TableDescriptor,
    count: usize,
    maximum: usize,
) -> Result<usize, ProtocolError> {
    let base = snapshot::memory_shape(table, count, 0, 0)?;
    crate::scheduling::check_task_memory(base)?;
    // Legacy catalogs have no encoded/payload sizes. Bound the download itself,
    // then the codec validates actual metadata and decoded payload before growth.
    Ok(
        crate::scheduling::task_memory_limit().map_or(maximum, |budget| {
            maximum.min((budget.saturating_sub(base) / 4) as usize)
        }),
    )
}

pub(crate) struct DownloadedFile {
    file: ReadFile,
    bytes: Vec<u8>,
    charge: crate::scheduling::MemoryCharge,
}
impl DownloadedFile {
    pub(crate) fn into_parts(self) -> (ReadFile, Vec<u8>, crate::scheduling::MemoryCharge) {
        (self.file, self.bytes, self.charge)
    }
}
/// Download one file while holding `reserve` bytes of the worker's memory,
/// at most its task budget. The shape check still uses the whole budget.
pub(crate) async fn download_file_reserving<B: ObjectStore>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    request: u64,
    table: &TableDescriptor,
    file: ReadFile,
    reserve: u64,
) -> Result<DownloadedFile, ProtocolError> {
    let budget = pool.resources().task_memory_limit_bytes;
    let reserve = reserve.min(budget);
    let (object, cap) = download_shape(table, &file, budget)?;
    let charge = pool.scheduler().reserve_memory(request, 0, reserve).await?;
    let bytes = download_bytes(storage, &file, &object, cap).await?;
    Ok(DownloadedFile {
        file,
        bytes,
        charge,
    })
}

fn download_shape(
    table: &TableDescriptor,
    file: &ReadFile,
    budget: u64,
) -> Result<(ObjectKey, usize), ProtocolError> {
    let (object, cap) = match file {
        ReadFile::Legacy { object, row_count } => {
            let cap = with_task_limit(budget, || {
                legacy_input_cap(
                    table,
                    usize::try_from(*row_count).map_err(|_| corrupt())?,
                    snapshot::MAX_ENCODED_SNAPSHOT_BYTES,
                )
            })?;
            (ObjectKey::parse_snapshot(object, table.id), cap)
        }
        ReadFile::Partition(f) => {
            let cap = usize::try_from(f.byte_size).map_err(|_| corrupt())?;
            with_task_limit(budget, || {
                snapshot::check_memory_shape(
                    table,
                    usize::try_from(f.row_count).map_err(|_| corrupt())?,
                    usize::try_from(f.payload_bytes).map_err(|_| corrupt())?,
                    cap,
                )
            })?;
            (ObjectKey::parse_partition(&f.object, table.id), cap)
        }
    };
    Ok((object.map_err(storage_failure)?, cap))
}

async fn download_bytes<B: ObjectStore>(
    storage: &Storage<B>,
    file: &ReadFile,
    object: &ObjectKey,
    cap: usize,
) -> Result<Vec<u8>, ProtocolError> {
    let object = storage.read(object, cap).await.map_err(storage_failure)?;
    if let ReadFile::Partition(f) = file
        && object.bytes.len() as u64 != f.byte_size
    {
        return Err(corrupt());
    }
    Ok(object.bytes)
}

pub(crate) fn decode_downloaded(
    table: &TableDescriptor,
    file: &ReadFile,
    bytes: Vec<u8>,
) -> Result<LoadedRows, ProtocolError> {
    decode_file(table, file, Bytes::from(bytes))
}

fn decode_file(
    table: &TableDescriptor,
    file: &ReadFile,
    bytes: Bytes,
) -> Result<LoadedRows, ProtocolError> {
    let count = match file {
        ReadFile::Legacy { row_count, .. } => *row_count,
        ReadFile::Partition(f) => f.row_count,
    };
    let rows = snapshot::decode(table, bytes, Some(count))?;
    let partition = match file {
        ReadFile::Partition(f) => Some((&f.range, f.payload_bytes)),
        ReadFile::Legacy { .. } => None,
    };
    let payload_bytes = validate_partition_rows(table, &rows, partition)?;
    Ok(LoadedRows {
        rows,
        payload_bytes,
    })
}

pub(super) enum ReadInput<'a> {
    Downloaded(Vec<u8>, &'a mut Option<PartitionBuilder>),
    Cached(PartitionBorrow),
}

pub(super) fn get_input(
    table: &TableDescriptor,
    file: &ReadFile,
    input: ReadInput<'_>,
    key: &Key,
) -> Result<(usize, usize, Option<Row>), ProtocolError> {
    match input {
        ReadInput::Cached(cached) => Ok((
            cached.row_count(),
            cached.payload_bytes(),
            query::parquet::cached_get(table, &cached, key)?,
        )),
        ReadInput::Downloaded(bytes, builder) => read_downloaded(
            table,
            file,
            bytes,
            builder,
            |file, bytes, builder| query::parquet::try_get(table, file, bytes, key, builder),
            |rows| rows.into_iter().find(|row| row_key(table, row) == *key),
        ),
    }
}

pub(super) fn collect_input(
    table: &TableDescriptor,
    file: &ReadFile,
    input: ReadInput<'_>,
    query: &Query,
) -> Result<(usize, usize, Vec<Row>), ProtocolError> {
    match input {
        ReadInput::Cached(cached) => Ok((
            cached.row_count(),
            cached.payload_bytes(),
            query::parquet::cached_collect(table, &cached, query)?,
        )),
        ReadInput::Downloaded(bytes, builder) => read_downloaded(
            table,
            file,
            bytes,
            builder,
            |file, bytes, builder| query::parquet::try_collect(table, file, bytes, query, builder),
            |rows| query::local_collect(table, query, rows),
        ),
    }
}

pub(super) fn count_downloaded(
    table: &TableDescriptor,
    file: &ReadFile,
    bytes: Vec<u8>,
    query: &Query,
) -> Result<(usize, usize, u64), ProtocolError> {
    read_downloaded(
        table,
        file,
        bytes,
        &mut None,
        |file, bytes, _| query::parquet::try_count(table, file, bytes, query),
        |rows| query::local_count(query, &rows),
    )
}

fn read_downloaded<T>(
    table: &TableDescriptor,
    file: &ReadFile,
    bytes: Vec<u8>,
    builder: &mut Option<PartitionBuilder>,
    scan: impl FnOnce(&PartitionFile, Bytes, &mut Option<PartitionBuilder>) -> Option<(usize, usize, T)>,
    evaluate: impl FnOnce(Vec<Row>) -> T,
) -> Result<(usize, usize, T), ProtocolError> {
    let bytes = Bytes::from(bytes);
    if let ReadFile::Partition(partition) = file
        && let Some(result) = scan(partition, bytes.clone(), builder)
    {
        return Ok(result);
    }
    // A row-decoder fallback never publishes a partially verified Arrow copy.
    *builder = None;
    let loaded = decode_file(table, file, bytes)?;
    Ok((
        loaded.rows.len(),
        loaded.payload_bytes,
        evaluate(loaded.rows),
    ))
}

pub(super) fn load_for_aggregate(
    table: &TableDescriptor,
    file: &ReadFile,
    bytes: Vec<u8>,
    builder: &mut Option<PartitionBuilder>,
) -> Result<LoadedRows, ProtocolError> {
    let bytes = Bytes::from(bytes);
    if builder.is_some()
        && let ReadFile::Partition(file) = file
        && let Some((payload_bytes, rows)) =
            query::parquet::try_load(table, file, bytes.clone(), builder)
    {
        return Ok(LoadedRows {
            rows,
            payload_bytes,
        });
    }
    *builder = None;
    decode_file(table, file, bytes)
}

pub(super) struct Buffered<T> {
    pub value: T,
    pub charge: crate::scheduling::MemoryCharge,
}

#[derive(Clone, Copy)]
pub(super) enum PartitionTask<'a> {
    Read(Option<&'a Arc<PartitionCache>>),
    Aggregate(&'a Query, Option<&'a Arc<PartitionCache>>),
    Rewrite,
}

impl<'a> PartitionTask<'a> {
    fn cache(self) -> Option<&'a Arc<PartitionCache>> {
        match self {
            Self::Read(cache) | Self::Aggregate(_, cache) => cache,
            Self::Rewrite => None,
        }
    }

    fn memory(
        self,
        table: &TableDescriptor,
        file: Option<&ReadFile>,
        task_limit: u64,
    ) -> Result<u64, ProtocolError> {
        let Some(ReadFile::Partition(file)) = file else {
            return Ok(task_limit);
        };
        if matches!(self, Self::Rewrite) {
            return Ok(task_limit);
        }
        let count = usize::try_from(file.row_count).map_err(|_| corrupt())?;
        let payload = usize::try_from(file.payload_bytes).map_err(|_| corrupt())?;
        let bytes = usize::try_from(file.byte_size).map_err(|_| corrupt())?;
        let decode = snapshot::memory_shape(table, count, payload, bytes)?;
        let peak = match self {
            Self::Aggregate(query, _) => {
                let loaded = snapshot::memory_shape(table, count, payload, 0)?;
                let fold = aggregate::fold_memory(
                    table,
                    query,
                    file.row_count,
                    file.payload_bytes,
                    loaded,
                )
                .unwrap_or(u64::MAX);
                decode.max(fold.min(task_limit))
            }
            _ => decode,
        };
        Ok(peak)
    }
}

pub(super) async fn map_prepared<B, I, T, S, F>(
    pool: &WorkerPool,
    storage: &Storage<B>,
    table: TableDescriptor,
    inputs: Vec<(usize, I)>,
    select: S,
    task: PartitionTask<'_>,
    work: F,
) -> Result<Vec<Buffered<T>>, ProtocolError>
where
    B: ObjectStore,
    I: Send + 'static,
    T: Send + 'static,
    S: Fn(&I) -> Option<ReadFile>,
    F: Fn(I, LoadedRows) -> Result<(T, u64), ProtocolError> + Send + Sync + 'static,
{
    map_downloaded(
        pool,
        storage,
        table,
        inputs,
        select,
        task,
        move |input, table, file, read| {
            let ReadInput::Downloaded(bytes, _) = read else {
                unreachable!("rewrite tasks bypass the cache");
            };
            let loaded = match file {
                Some(file) => decode_downloaded(table, file, bytes)?,
                None => LoadedRows {
                    rows: Vec::new(),
                    payload_bytes: 0,
                },
            };
            work(input, loaded)
        },
    )
    .await
}

pub(super) async fn map_downloaded<B, I, T, S, F>(
    pool: &WorkerPool,
    storage: &Storage<B>,
    table: TableDescriptor,
    inputs: Vec<(usize, I)>,
    select: S,
    task: PartitionTask<'_>,
    work: F,
) -> Result<Vec<Buffered<T>>, ProtocolError>
where
    B: ObjectStore,
    I: Send + 'static,
    T: Send + 'static,
    S: Fn(&I) -> Option<ReadFile>,
    F: Fn(I, &TableDescriptor, Option<&ReadFile>, ReadInput<'_>) -> Result<(T, u64), ProtocolError>
        + Send
        + Sync
        + 'static,
{
    let mut output = Vec::new();
    let mut retained = 0u64;
    for_each_downloaded(
        pool,
        storage,
        table,
        inputs,
        select,
        task,
        work,
        |index, part| {
            if matches!(task, PartitionTask::Aggregate(..)) {
                retained = retained.saturating_add(part.charge.bytes());
                if retained > pool.resources().task_memory_limit_bytes {
                    return Err(ProtocolError::new(
                        ErrorCode::LimitExceeded,
                        "aggregate groups exceed task memory limit",
                        Outcome::NotApplied,
                    ));
                }
            }
            output.push((index, part));
            Ok(())
        },
    )
    .await?;
    output.sort_by_key(|(index, _)| *index);
    Ok(output.into_iter().map(|(_, value)| value).collect())
}

/// Download under memory-only reservations, then acquire CPU using that memory.
/// A consumer can release unnecessary output before the next partition runs.
#[allow(clippy::too_many_arguments)]
pub(super) async fn for_each_downloaded<B, I, T, S, F, C>(
    pool: &WorkerPool,
    storage: &Storage<B>,
    table: TableDescriptor,
    inputs: Vec<(usize, I)>,
    select: S,
    task: PartitionTask<'_>,
    work: F,
    mut consume: C,
) -> Result<(), ProtocolError>
where
    B: ObjectStore,
    I: Send + 'static,
    T: Send + 'static,
    S: Fn(&I) -> Option<ReadFile>,
    F: Fn(I, &TableDescriptor, Option<&ReadFile>, ReadInput<'_>) -> Result<(T, u64), ProtocolError>
        + Send
        + Sync
        + 'static,
    C: FnMut(usize, Buffered<T>) -> Result<(), ProtocolError>,
{
    use futures_util::{StreamExt, stream::FuturesUnordered};
    let request = pool.request_id();
    let work = Arc::new(work);
    let mut pending = inputs.into_iter();
    let mut running = FuturesUnordered::new();
    let mut error = None;
    let resources = pool.resources();
    let task_limit = resources.task_memory_limit_bytes;
    let mut parallelism = pool.worker_count().get();
    if matches!(task, PartitionTask::Rewrite) {
        // Full-budget rewrites leave space for retained Parquet and the actor.
        let slots = (resources.working_bytes() / task_limit)
            .saturating_sub(1)
            .max(1);
        parallelism = parallelism.min(slots as usize);
    }
    loop {
        while error.is_none() && running.len() < parallelism {
            let Some((index, input)) = pending.next() else {
                break;
            };
            let selected = select(&input);
            let budget = task.memory(&table, selected.as_ref(), task_limit);
            let work = work.clone();
            let table = table.clone();
            running.push(async move {
                let budget = budget?;
                let download = selected
                    .as_ref()
                    .map(|file| download_shape(&table, file, task_limit))
                    .transpose()?;
                let charge = pool
                    .scheduler()
                    .reserve_memory(request, 0, budget.min(task_limit))
                    .await?;
                let cache = match selected.as_ref() {
                    Some(ReadFile::Partition(file)) => task
                        .cache()
                        .and_then(|cache| prepare_cache(pool, cache, &table, file, &charge)),
                    _ => None,
                };
                // On an aborted download, drop the fill state before its charge.
                let (extra, _guard, fill, cached) = match cache {
                    Some(CacheRead::Hit(pin)) => (None, None, None, Some(pin)),
                    Some(CacheRead::Fill {
                        fill,
                        guard,
                        charge,
                    }) => (Some(charge), Some(guard), Some(fill), None),
                    None => (None, None, None, None),
                };
                let bytes = match (&cached, &selected, &download) {
                    (None, Some(file), Some((object, cap))) => {
                        download_bytes(storage, file, object, *cap).await?
                    }
                    _ => Vec::new(),
                };
                let uses_cache = cached.is_some() || fill.is_some();
                // Only the async side owns the guard. If submission or receive
                // is dropped, an executor-owned miss may finish but cannot fill.
                let work = move || {
                    let mut builder = match (&fill, &selected) {
                        (Some(fill), Some(ReadFile::Partition(file))) => {
                            PartitionBuilder::new(&table, file, fill.limit)
                        }
                        _ => None,
                    };
                    let read = match cached {
                        Some(pin) => ReadInput::Cached(pin),
                        None => ReadInput::Downloaded(bytes, &mut builder),
                    };
                    let (value, retained) = work(input, &table, selected.as_ref(), read)?;
                    if let Some(fill) = fill
                        && let Some(decoded) = builder.and_then(PartitionBuilder::finish)
                    {
                        check_task_memory(retained)?;
                        drop(fill.cache.publish(fill.key, decoded, &fill.permit));
                    }
                    Ok((value, retained))
                };
                let job = if uses_cache {
                    submit_charged(pool, request, charge, extra, work).await?
                } else {
                    pool.submit_buffered(request, 1, vec![charge], budget, move |_, _| work())
                        .await?
                };
                let ((value, retained), mut charge) = job.receive().await?;
                charge.shrink_to(retained)?;
                Ok::<_, ProtocolError>((index, Buffered { value, charge }))
            });
        }
        let Some(result) = running.next().await else {
            break;
        };
        match result {
            Ok((index, value)) if error.is_none() => error = consume(index, value).err(),
            Ok(_) => {}
            Err(e) => {
                if error.is_none() {
                    error = Some(e)
                }
            }
        }
    }
    if let Some(error) = error {
        return Err(error);
    }
    Ok(())
}

enum CacheRead {
    Hit(PartitionBorrow),
    Fill {
        fill: CacheFill,
        guard: FillGuard,
        charge: MemoryCharge,
    },
}

struct CacheFill {
    cache: Arc<PartitionCache>,
    key: CacheKey,
    limit: usize,
    permit: FillPermit,
}

fn prepare_cache(
    pool: &WorkerPool,
    cache: &Arc<PartitionCache>,
    table: &TableDescriptor,
    file: &PartitionFile,
    cold: &MemoryCharge,
) -> Option<CacheRead> {
    // At lookup there is no encoded input or query output alongside the key.
    let key = cache.key(table, file, cold.bytes())?;
    if let Some(pin) = cache.lookup(&key) {
        return Some(CacheRead::Hit(pin));
    }
    let extra = pool
        .resources()
        .task_memory_limit_bytes
        .saturating_sub(cold.bytes())
        .min(cache.reserved_bytes());
    // Existing cold allocations keep their full budget. A miss can only copy
    // Arrow buffers after the scheduler also admits the optional fill bytes.
    let limit = cache.fill_budget(&key, table, file, extra)?;
    let charge = pool.scheduler().charge_memory(0, extra).ok()?;
    let (guard, permit) = FillGuard::new();
    Some(CacheRead::Fill {
        fill: CacheFill {
            cache: cache.clone(),
            key,
            limit,
            permit,
        },
        guard,
        charge,
    })
}

/// Validate decoded rows with optional partition payload/range/order metadata.
/// Legacy snapshots preserve their existing unrestricted key ordering.
pub(crate) fn validate_partition_rows(
    table: &TableDescriptor,
    rows: &[Row],
    partition: Option<(&KeyRange, u64)>,
) -> Result<usize, ProtocolError> {
    let payload_bytes = snapshot::validate_rows(table, rows)?;
    if let Some((range, expected_payload)) = partition {
        if payload_bytes as u64 != expected_payload {
            return Err(corrupt());
        }
        let mut previous: Option<Key> = None;
        for row in rows {
            let key = row_key(table, row);
            if !range
                .contains(&key, table.schema[&table.key])
                .map_err(storage_failure)?
            {
                return Err(corrupt());
            }
            if let Some(prev) = &previous {
                let order = match (prev, &key) {
                    (Key::Int64(a), Key::Int64(b)) => a.cmp(b),
                    (Key::Utf8(a), Key::Utf8(b)) => a.cmp(b),
                    _ => return Err(corrupt()),
                };
                if order != Ordering::Less {
                    return Err(corrupt());
                }
            }
            previous = Some(key);
        }
    }
    Ok(payload_bytes)
}

pub(crate) fn row_key(table: &TableDescriptor, row: &Row) -> Key {
    match &row[&table.key] {
        Scalar::Int64(n) => Key::Int64(*n),
        Scalar::Utf8(s) => Key::Utf8(s.clone()),
        _ => unreachable!("validated primary key"),
    }
}

pub(super) fn storage_failure(error: StorageError) -> ProtocolError {
    let (code, message) = match error {
        StorageError::LimitExceeded => {
            (ErrorCode::LimitExceeded, "stored object exceeds byte limit")
        }
        _ => (ErrorCode::StorageUnavailable, "stored data is unavailable"),
    };
    ProtocolError::new(code, message, Outcome::NotApplied)
}
fn corrupt() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "invalid stored partition",
        Outcome::NotApplied,
    )
}
