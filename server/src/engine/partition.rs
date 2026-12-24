//! Files of rows: their download, their checks, and one row by its key.
use super::{
    KeptFiles,
    partition_cache::{
        CacheKey, FillGuard, FillPermit, PartitionBorrow, PartitionBuilder, PartitionCache,
        submit_charged,
    },
    point,
};
use crate::worker_pool::WorkerRuntime;
use crate::{
    partition_size::MAX_PARTITION_BYTES,
    protocol::{ErrorCode, Key, Outcome, ProtocolError, Row, Scalar, TableDescriptor},
    scheduling::{MemoryCharge, check_task_memory, with_task_limit},
    snapshot,
    storage::{
        KeyRange, LocatedShard, ObjectHash, ObjectKey, ObjectStore, PartitionFile, Storage,
        StorageError,
    },
    worker_pool::WorkerPool,
};
use bytes::Bytes;
use std::{cmp::Ordering, sync::Arc};

#[derive(Clone)]
pub(super) enum ReadFile {
    Legacy { object: String, row_count: u64 },
    Partition(PartitionFile),
    Indexed(Arc<LocatedShard>),
}

impl ReadFile {
    fn endpoint_bytes(&self) -> u64 {
        match self {
            Self::Indexed(located) => located.endpoint_bytes(),
            _ => 0,
        }
    }

    pub(super) fn partition(&self) -> Option<&PartitionFile> {
        match self {
            Self::Partition(file) => Some(file),
            Self::Indexed(located) => Some(&located.shard.file),
            Self::Legacy { .. } => None,
        }
    }

    fn digest(&self) -> Option<ObjectHash> {
        match self {
            Self::Indexed(located) => Some(located.shard.object_sha256),
            _ => None,
        }
    }

    fn kept(&self, files: &KeptFiles) -> Option<Bytes> {
        match self {
            Self::Indexed(located) => files.get(&located.shard, &(0..located.shard.file.byte_size)),
            _ => None,
        }
    }

    pub(super) fn verify_digest(&self, bytes: &[u8]) -> Result<(), ProtocolError> {
        if let Self::Indexed(located) = self {
            located.shard.verify_bytes(bytes).map_err(storage_failure)?;
        }
        Ok(())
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
    let budget = crate::scheduling::task_memory_limit().unwrap_or(u64::MAX);
    let (object, cap) = download_shape(table, file, budget)?;
    let bytes = runtime.block_on(download_bytes(storage, file, &object, cap))?;
    file.verify_digest(&bytes)?;
    Ok(bytes)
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
    let (object, cap) = download_shape(table, &file, reserve)?;
    let charge =
        reserve_partition_memory(pool, request, reserve, file.endpoint_bytes() != 0).await?;
    let bytes = download_bytes(storage, &file, &object, cap).await?;
    Ok(DownloadedFile {
        file,
        bytes,
        charge,
    })
}

/// Avoid waiting on a dependent file grant while a request owns endpoint
/// buffers that another request may need in order to finish its own grant.
pub(super) async fn reserve_partition_memory(
    pool: &WorkerPool,
    request: u64,
    bytes: u64,
    retains_endpoints: bool,
) -> Result<MemoryCharge, ProtocolError> {
    if retains_endpoints {
        pool.scheduler()
            .reserve_dependent_memory(request, 0, bytes)
            .await
    } else {
        pool.scheduler().reserve_memory(request, 0, bytes).await
    }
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
        ReadFile::Partition(_) | ReadFile::Indexed(_) => {
            let f = file.partition().expect("partition metadata");
            let cap = usize::try_from(f.byte_size).map_err(|_| corrupt())?;
            if cap > MAX_PARTITION_BYTES {
                return Err(corrupt());
            }
            // The rows of a large file are never all in memory one by one.
            let copies = if snapshot::is_large(table, f) { 1 } else { 4 };
            with_task_limit(budget, || check_task_memory(copies * cap as u64))?;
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
    if let Some(bytes) = file.partition().map(|file| 0..file.byte_size)
        && storage.has_disk()
    {
        let (bytes, _) = (storage.read_part(object, bytes).await).map_err(storage_failure)?;
        return Ok(bytes.into());
    }
    let object = storage.read(object, cap).await.map_err(storage_failure)?;
    if let Some(file) = file.partition()
        && object.bytes.len() as u64 != file.byte_size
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
    file.verify_digest(&bytes)?;
    decode_file(table, file, Bytes::from(bytes))
}

fn decode_file(
    table: &TableDescriptor,
    file: &ReadFile,
    bytes: Bytes,
) -> Result<LoadedRows, ProtocolError> {
    let (rows, payload_bytes) = if let Some(file) = file.partition() {
        let rows = snapshot::decode_partition(table, bytes, file)?;
        let payload = usize::try_from(file.payload_bytes).map_err(|_| corrupt())?;
        (rows, payload)
    } else {
        let ReadFile::Legacy { row_count, .. } = file else {
            unreachable!()
        };
        let rows = snapshot::decode(table, bytes, Some(*row_count))?;
        let payload = validate_partition_rows(table, &rows, None)?;
        (rows, payload)
    };
    Ok(LoadedRows {
        rows,
        payload_bytes,
    })
}

pub(super) enum ReadInput<'a> {
    Downloaded(Bytes, &'a mut Option<PartitionBuilder>),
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
            point::cached(table, &cached, key)?,
        )),
        ReadInput::Downloaded(bytes, builder) => read_downloaded(
            table,
            file,
            bytes,
            builder,
            |file, bytes, builder| {
                if builder.is_some()
                    && let Some(result) = point::find(table, file, bytes.clone(), key, builder)
                {
                    return Ok(result);
                }
                *builder = None;
                snapshot::read_partition_key(table, bytes, file, key)
            },
            |rows| rows.into_iter().find(|row| row_key(table, row) == *key),
        ),
    }
}

fn read_downloaded<T>(
    table: &TableDescriptor,
    file: &ReadFile,
    bytes: Bytes,
    builder: &mut Option<PartitionBuilder>,
    scan: impl FnOnce(
        &PartitionFile,
        Bytes,
        &mut Option<PartitionBuilder>,
    ) -> Result<(usize, usize, T), ProtocolError>,
    evaluate: impl FnOnce(Vec<Row>) -> T,
) -> Result<(usize, usize, T), ProtocolError> {
    if let Some(partition) = file.partition() {
        return scan(partition, bytes, builder);
    }
    *builder = None;
    let loaded = decode_file(table, file, bytes)?;
    Ok((
        loaded.rows.len(),
        loaded.payload_bytes,
        evaluate(loaded.rows),
    ))
}

pub(super) fn read_memory(
    table: &TableDescriptor,
    file: &PartitionFile,
) -> Result<u64, ProtocolError> {
    let count = usize::try_from(file.row_count).map_err(|_| corrupt())?;
    let payload = usize::try_from(file.payload_bytes).map_err(|_| corrupt())?;
    let bytes = usize::try_from(file.byte_size).map_err(|_| corrupt())?;
    let codec_peak = crate::partition_size::MAX_DECODED_PARTITION_BYTES as u64
        + file.byte_size.saturating_mul(4);
    // Schema identities allow physical columns that the captured table has
    // dropped. Their decoder allowance cannot be inferred from its live width.
    if !table.column_ids.is_empty() {
        return Ok(codec_peak);
    }
    Ok(snapshot::memory_shape(table, count, payload, bytes)?.min(codec_peak))
}

/// Keep output growth separate from the decoder. Under smaller task limits
/// the codec can fit smaller batches, and the reducer checks actual growth.
pub(super) fn split_read_memory(reader: u64, output: u64, task: u64) -> (u64, u64) {
    let output = output
        .min(task / 2)
        .max(output.min(task.saturating_sub(reader)));
    (reader.min(task - output), output)
}

/// Download the file that may have a key, or find it in the cache, and take its row.
/// The memory for the file comes first and the CPU after the download.
pub(super) async fn read_row<B: ObjectStore>(
    pool: &WorkerPool,
    storage: &Storage<B>,
    cache: Option<&Arc<PartitionCache>>,
    kept: Option<&KeptFiles>,
    table: TableDescriptor,
    file: ReadFile,
    key: Key,
) -> Result<Option<Row>, ProtocolError> {
    let request = pool.request_id();
    let endpoints = file.endpoint_bytes();
    let task_limit = pool
        .resources()
        .task_memory_limit_bytes
        .saturating_sub(endpoints);
    let budget = match file.partition() {
        Some(partition) => read_memory(&table, partition)?.min(task_limit),
        None => task_limit,
    };
    let (object, cap) = download_shape(&table, &file, task_limit)?;
    let charge = reserve_partition_memory(pool, request, budget, endpoints != 0).await?;
    let found = cache.zip(file.partition()).and_then(|(cache, partition)| {
        prepare_cache(pool, cache, &table, partition, file.digest(), &charge)
    });
    // On an aborted download, drop the fill state before its charge.
    let (extra, _guard, fill, cached) = match found {
        Some(CacheRead::Hit(pin)) => (None, None, None, Some(pin)),
        Some(CacheRead::Fill {
            fill,
            guard,
            charge,
        }) => (Some(charge), Some(guard), Some(fill), None),
        None => (None, None, None, None),
    };
    let bytes = match &cached {
        None => match kept.and_then(|kept| file.kept(kept)) {
            Some(bytes) => bytes,
            None => download_bytes(storage, &file, &object, cap).await?.into(),
        },
        Some(_) => Bytes::new(),
    };
    let uses_cache = cached.is_some() || fill.is_some();
    // Only the async side owns the guard. If submission or receive
    // is dropped, an executor-owned miss may finish but cannot fill.
    let work = move || {
        let mut builder = match (&fill, file.partition()) {
            (Some(fill), Some(file)) => PartitionBuilder::new(&table, file, fill.limit),
            _ => None,
        };
        let input = match cached {
            Some(pin) => ReadInput::Cached(pin),
            None => {
                file.verify_digest(&bytes)?;
                ReadInput::Downloaded(bytes, &mut builder)
            }
        };
        let (_, _, row) = get_input(&table, &file, input, &key)?;
        let retained = match &row {
            Some(row) => snapshot::memory_shape(&table, 1, snapshot::row_payload(row), 0)?,
            None => 0,
        };
        check_task_memory(retained)?;
        if let Some(fill) = fill
            && let Some(decoded) = builder.and_then(PartitionBuilder::finish)
        {
            drop(fill.cache.publish(fill.key, decoded, &fill.permit));
        }
        Ok((row, retained))
    };
    let job = if uses_cache {
        submit_charged(pool, request, charge, extra, work).await?
    } else {
        pool.submit_buffered(request, 1, vec![charge], budget, move |_, _| work())
            .await?
    };
    let ((row, _), _charge) = job.receive().await?;
    Ok(row)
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
    digest: Option<ObjectHash>,
    cold: &MemoryCharge,
) -> Option<CacheRead> {
    // At lookup there is no encoded input or query output alongside the key.
    let key = cache.key_with_hash(table, file, digest, cold.bytes())?;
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
                .contains(&key, table.key_type())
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
        StorageError::PinEnded => return crate::storage::pin_ended(),
        StorageError::ClockWrong => return crate::storage::clock_wrong(),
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
