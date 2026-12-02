//! Bounded batch scans of immutable OLAP table manifests.
mod encoding;
mod file;
#[cfg(test)]
mod tests;

#[cfg(test)]
use crate::storage::{Catalog, CatalogEntry};
use crate::{
    engine::partition::storage_failure,
    protocol::{
        ErrorCode, LogicalPredicate, MAX_BATCH_ROWS, MAX_BODY_BYTES, Outcome, Predicate,
        ProtocolError, Query, TableDescriptor,
    },
    scheduling::MemoryCharge,
    storage::{
        IndexedShard, KeyRange, ObjectAccessError, ObjectKey, ObjectStore, ReaderPin, Storage,
        TableData,
    },
    worker_pool::WorkerPool,
};
use bytes::Bytes;
use nabedra_rt::time::timeout_at;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
#[cfg(test)]
use std::collections::BTreeMap;
use std::{
    collections::BTreeSet,
    io::{self, Write},
    ops::Range,
    sync::Arc,
    time::Duration,
};
use uuid::Uuid;

use encoding::BatchEncoder;
use file::OpenFile;

pub(crate) const MAX_PINNED_QUERY_BYTES: usize = 128 * 1024;
const GET_AUTH_BYTES: u64 = 64 * 1024;
const GET_AUTH_TIMEOUT: Duration = Duration::from_secs(20);

/// The worker can transfer this descriptor through its replicated RAM queue.
/// The manifest and query come from a validated catalog and stream request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PinnedScan {
    catalog_revision: u64,
    catalog_commit: Uuid,
    table: TableDescriptor,
    #[serde(deserialize_with = "decode_pinned_query")]
    query: Query,
    data: TableData,
    /// One prefix per file, followed by the full raw row count.
    file_starts: Vec<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    durable: Option<ReaderPin>,
    #[cfg(test)]
    #[serde(skip)]
    force_full_scan: bool,
}

fn decode_pinned_query<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Query, D::Error> {
    let raw = Box::<RawValue>::deserialize(decoder)?;
    if raw.get().len() > MAX_PINNED_QUERY_BYTES {
        return Err(serde::de::Error::custom(
            "pinned stream query exceeds the byte limit",
        ));
    }
    serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)
}

struct QueryBytesLeft(usize);
impl Write for QueryBytesLeft {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(bytes.len())
            .ok_or(io::ErrorKind::WriteZero)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl PinnedScan {
    #[cfg(test)]
    pub(crate) fn capture(
        catalog: &Catalog,
        table_id: Uuid,
        query: Query,
    ) -> Result<Self, ProtocolError> {
        Self::from_entries(
            catalog.revision,
            catalog.commit_id,
            &catalog.tables,
            table_id,
            query,
        )
    }

    #[cfg(test)]
    fn from_entries(
        catalog_revision: u64,
        catalog_commit: Uuid,
        tables: &BTreeMap<String, CatalogEntry>,
        table_id: Uuid,
        query: Query,
    ) -> Result<Self, ProtocolError> {
        let (name, entry) = tables
            .iter()
            .find(|(_, entry)| entry.id == table_id)
            .ok_or_else(|| error(ErrorCode::NotFound, "table not found"))?;
        let table = entry.descriptor(name);
        let query = normalize_query(&table, query)?;
        serde_json::to_writer(QueryBytesLeft(MAX_PINNED_QUERY_BYTES), &query).map_err(|_| {
            error(
                ErrorCode::LimitExceeded,
                "pinned stream query exceeds the byte limit",
            )
        })?;
        let mut file_starts = vec![0_u64];
        match &entry.data {
            TableData::Legacy { .. } => file_starts.push(entry.row_count),
            TableData::Partitioned { files } => {
                file_starts
                    .try_reserve_exact(files.len())
                    .map_err(|_| resource())?;
                for file in files {
                    let next = file_starts
                        .last()
                        .unwrap()
                        .checked_add(file.row_count)
                        .ok_or_else(corrupt)?;
                    file_starts.push(next);
                }
            }
        }
        if file_starts.last() != Some(&entry.row_count) {
            return Err(corrupt());
        }
        Ok(Self {
            catalog_revision,
            catalog_commit,
            table,
            query,
            data: entry.data.clone(),
            file_starts,
            durable: None,
            #[cfg(test)]
            force_full_scan: false,
        })
    }

    pub(crate) fn from_reader_pin(pin: ReaderPin, query: Query) -> Result<Self, ProtocolError> {
        let table = pin.snapshot().descriptor.clone();
        let query = normalize_query(&table, query)?;
        serde_json::to_writer(QueryBytesLeft(MAX_PINNED_QUERY_BYTES), &query).map_err(|_| {
            error(
                ErrorCode::LimitExceeded,
                "pinned stream query exceeds the byte limit",
            )
        })?;
        Ok(Self {
            catalog_revision: 0,
            catalog_commit: pin.pin_id(),
            table,
            query,
            data: TableData::Partitioned { files: Vec::new() },
            file_starts: Vec::new(),
            durable: Some(pin),
            #[cfg(test)]
            force_full_scan: false,
        })
    }

    pub(crate) fn durable_pin(&self) -> Option<&ReaderPin> {
        self.durable.as_ref()
    }

    pub(crate) async fn prove<B: ObjectStore>(
        &self,
        storage: &Storage<B>,
    ) -> Result<(), ProtocolError> {
        #[cfg(not(test))]
        if self.durable.is_none() {
            return Err(corrupt());
        }
        if let Some(pin) = &self.durable {
            let current = storage
                .load_reader_pin(self.table.id, pin.pin_id())
                .await
                .map_err(storage_failure)?;
            if current != *pin || current.snapshot().descriptor != self.table {
                return Err(corrupt());
            }
        }
        Ok(())
    }

    pub(crate) async fn cursor_at<B: ObjectStore>(
        &self,
        storage: &Storage<B>,
        shard: u32,
        shards: u32,
    ) -> Result<Cursor, ProtocolError> {
        let Some(pin) = &self.durable else {
            return self.cursor(shard, shards);
        };
        self.prove(storage).await?;
        let (start, end) = self.boundaries(pin.snapshot().index.row_count, shard, shards)?;
        let mut file = 0;
        let mut raw_offset = start;
        if start != 0 && start != end {
            let index = storage
                .open_range_index(
                    self.table.id,
                    &pin.snapshot().index,
                    self.table.schema[&self.table.key],
                )
                .await
                .map_err(storage_failure)?;
            let range = KeyRange {
                lower: None,
                upper: None,
            };
            let mut cursor = index.cursor(&range).map_err(storage_failure)?;
            loop {
                let found = cursor
                    .next()
                    .await
                    .map_err(storage_failure)?
                    .ok_or_else(corrupt)?;
                if raw_offset < found.shard.file.row_count {
                    file = usize::try_from(found.ordinal).map_err(|_| corrupt())?;
                    break;
                }
                raw_offset = raw_offset
                    .checked_sub(found.shard.file.row_count)
                    .ok_or_else(corrupt)?;
            }
        }
        Ok(Cursor {
            file,
            raw_offset,
            raw_remaining: end - start,
            matches_remaining: self.query.limit,
        })
    }

    async fn indexed_shard<B: ObjectStore>(
        &self,
        storage: &Storage<B>,
        file: usize,
    ) -> Result<Option<IndexedShard>, ProtocolError> {
        let Some(pin) = &self.durable else {
            return Ok(None);
        };
        let index = storage
            .open_range_index(
                self.table.id,
                &pin.snapshot().index,
                self.table.schema[&self.table.key],
            )
            .await
            .map_err(storage_failure)?;
        let ordinal = u64::try_from(file).map_err(|_| corrupt())?;
        let shard = index
            .shard_at(ordinal)
            .await
            .map_err(storage_failure)?
            .ok_or_else(corrupt)?;
        Ok(Some(shard.shard))
    }

    pub(crate) fn check_query(&self, table_id: Uuid, query: &Query) -> Result<(), ProtocolError> {
        if table_id != self.table.id || normalize_query(&self.table, query.clone())? != self.query {
            return Err(error(
                ErrorCode::Conflict,
                "stream snapshot query does not match",
            ));
        }
        Ok(())
    }

    fn boundaries(&self, total: u64, shard: u32, shards: u32) -> Result<(u64, u64), ProtocolError> {
        if shard >= shards {
            return Err(error(ErrorCode::ValidationError, "invalid stream shard"));
        }
        if shards > 1 && self.query.limit.is_some() {
            return Err(error(
                ErrorCode::UnsupportedOperation,
                "scan limits require a single stream shard",
            ));
        }
        let boundary = |rank| {
            u64::try_from(u128::from(total) * u128::from(rank) / u128::from(shards))
                .map_err(|_| corrupt())
        };
        Ok((boundary(shard)?, boundary(shard + 1)?))
    }

    pub(crate) fn cursor(&self, shard: u32, shards: u32) -> Result<Cursor, ProtocolError> {
        let total = *self.file_starts.last().ok_or_else(corrupt)?;
        let (start, end) = self.boundaries(total, shard, shards)?;
        let file = self
            .file_starts
            .partition_point(|offset| *offset <= start)
            .checked_sub(1)
            .ok_or_else(corrupt)?;
        Ok(Cursor {
            file,
            raw_offset: start - self.file_starts[file],
            raw_remaining: end - start,
            matches_remaining: self.query.limit,
        })
    }

    fn file_rows(&self, file: usize) -> Result<u64, ProtocolError> {
        let start = self.file_starts.get(file).ok_or_else(corrupt)?;
        let end = self
            .file_starts
            .get(file.checked_add(1).ok_or_else(corrupt)?)
            .ok_or_else(corrupt)?;
        end.checked_sub(*start).ok_or_else(corrupt)
    }

    fn file_key(&self, file: usize) -> Result<ObjectKey, ProtocolError> {
        match &self.data {
            TableData::Partitioned { files } => {
                let partition = files.get(file).ok_or_else(corrupt)?;
                ObjectKey::parse_partition(&partition.object, self.table.id)
            }
            TableData::Legacy { snapshot } if file == 0 => {
                ObjectKey::parse_snapshot(snapshot, self.table.id)
            }
            TableData::Legacy { .. } => return Err(corrupt()),
        }
        .map_err(storage_failure)
    }

    pub(crate) async fn authorize_examined<B: ObjectStore>(
        &self,
        storage: &Storage<B>,
        pool: &WorkerPool,
        first: Cursor,
        next: Cursor,
    ) -> Result<(), ProtocolError> {
        self.prove(storage).await?;
        if first == next {
            return Ok(());
        }
        // Readers advance to the next file at an exact boundary. A nonzero
        // final offset includes that file, even if every row was filtered out.
        let end = next
            .file
            .checked_add(usize::from(next.raw_offset != 0))
            .ok_or_else(corrupt)?;
        self.authorize_files(storage, pool, first.file..end).await
    }

    async fn authorize_files<B: ObjectStore>(
        &self,
        storage: &Storage<B>,
        pool: &WorkerPool,
        files: Range<usize>,
    ) -> Result<(), ProtocolError> {
        if files.is_empty() || (self.durable.is_none() && files.end >= self.file_starts.len()) {
            return Err(corrupt());
        }
        let _charge = pool.scheduler().charge_memory(0, GET_AUTH_BYTES)?;
        let deadline = nabedra_rt::time::now() + GET_AUTH_TIMEOUT;
        for file in files {
            let key = match self.indexed_shard(storage, file).await? {
                Some(shard) => ObjectKey::parse_partition(&shard.file.object, self.table.id)
                    .map_err(storage_failure)?,
                None => self.file_key(file)?,
            };
            timeout_at(deadline, storage.authorize_object(&key))
                .await
                .map_err(|_| {
                    error(
                        ErrorCode::StorageUnavailable,
                        "stream authorization timed out",
                    )
                })?
                .map_err(|failure| match failure {
                    ObjectAccessError::Denied => {
                        error(ErrorCode::Unauthorized, "stream object access denied")
                    }
                    ObjectAccessError::Storage(_) => error(
                        ErrorCode::StorageUnavailable,
                        "stream object access check unavailable",
                    ),
                })?;
        }
        Ok(())
    }

    fn output_columns(&self) -> &[String] {
        self.query.select.as_ref().expect("normalized projection")
    }

    fn read_columns(&self) -> Vec<usize> {
        let mut names: BTreeSet<&str> = self.output_columns().iter().map(String::as_str).collect();
        names.insert(&self.table.key);
        if let Some(predicate) = &self.query.filter {
            filter_columns(predicate, &mut names);
        }
        self.table
            .schema
            .keys()
            .enumerate()
            .filter_map(|(index, name)| names.contains(name.as_str()).then_some(index))
            .collect()
    }
}

fn normalize_query(table: &TableDescriptor, mut query: Query) -> Result<Query, ProtocolError> {
    if query.is_aggregate() {
        return Err(error(
            ErrorCode::UnsupportedOperation,
            "streams do not support aggregate queries",
        ));
    }
    query.validate(&table.schema)?;
    if query
        .order_by
        .take()
        .is_some_and(|order| order.desc || order.column != table.key)
    {
        return Err(error(
            ErrorCode::UnsupportedOperation,
            "streams require ascending primary-key order",
        ));
    }
    if query.select.is_none() {
        query.select = Some(table.schema.keys().cloned().collect());
    }
    Ok(query)
}

fn filter_columns<'a>(predicate: &'a Predicate, names: &mut BTreeSet<&'a str>) {
    match predicate {
        Predicate::Comparison(comparison) => {
            names.insert(&comparison.column);
        }
        Predicate::Null(null) => {
            names.insert(null.column());
        }
        Predicate::Logical(LogicalPredicate::And { args } | LogicalPredicate::Or { args }) => {
            for predicate in args {
                filter_columns(predicate, names);
            }
        }
        Predicate::Logical(LogicalPredicate::Not { arg }) => filter_columns(arg, names),
    }
}

/// The offset is relative to a file in the pinned manifest. On replay the
/// reader locates its row group by prefix count before decoding selected rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Cursor {
    file: usize,
    raw_offset: u64,
    raw_remaining: u64,
    matches_remaining: Option<u64>,
}
impl Cursor {
    fn exhausted(self) -> bool {
        self.raw_remaining == 0 || self.matches_remaining == Some(0)
    }

    fn visit(&mut self, matched: bool) {
        self.raw_offset += 1;
        self.raw_remaining -= 1;
        if let (true, Some(remaining)) = (matched, &mut self.matches_remaining) {
            *remaining -= 1;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum BatchFormat {
    Rows,
    Arrow,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct BatchOptions {
    pub(crate) batch_rows: usize,
    pub(crate) max_batch_bytes: usize,
    pub(crate) format: BatchFormat,
    pub(crate) drop_last: bool,
}
impl BatchOptions {
    fn validate(self) -> Result<(), ProtocolError> {
        if !(1..=MAX_BATCH_ROWS).contains(&self.batch_rows)
            || !(1..=MAX_BODY_BYTES).contains(&self.max_batch_bytes)
        {
            return Err(error(
                ErrorCode::ValidationError,
                "invalid stream batch budget",
            ));
        }
        Ok(())
    }
}

pub(crate) struct ScanBatch {
    pub(crate) cursor: Cursor,
    pub(crate) data: Option<BatchBytes>,
}

/// Every clone of the returned Bytes holds the original reservation, including
/// clones moved into an HTTP body that outlives the stream cache.
#[derive(Debug, Clone)]
pub(crate) struct BatchBytes(Bytes);
impl BatchBytes {
    pub(crate) fn bytes(&self) -> &Bytes {
        &self.0
    }

    fn new(bytes: Vec<u8>, mut charge: MemoryCharge) -> Result<Self, ProtocolError> {
        charge.shrink_to(
            (bytes.capacity() as u64)
                .checked_add(128)
                .ok_or_else(resource)?,
        )?;
        Ok(Self(Bytes::from_owner(ChargedBytes {
            bytes,
            _charge: charge,
        })))
    }
}
struct ChargedBytes {
    bytes: Vec<u8>,
    _charge: MemoryCharge,
}
impl AsRef<[u8]> for ChargedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// The current file and its projected decoder are local, disposable caches.
/// The caller's serializable cursor is the source of truth after takeover.
#[derive(Default)]
pub(crate) struct ScanReader {
    file: Option<OpenFile>,
}
impl ScanReader {
    pub(crate) async fn authorize_retained_file<B: ObjectStore>(
        &mut self,
        storage: &Storage<B>,
        pool: &WorkerPool,
        scan: &PinnedScan,
        cursor: Cursor,
    ) -> Result<(), ProtocolError> {
        if !cursor.exhausted() && self.file.as_ref().is_some_and(|file| file.at(scan, cursor)) {
            let end = cursor.file.checked_add(1).ok_or_else(corrupt)?;
            scan.authorize_files(storage, pool, cursor.file..end)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn next_batch<B: ObjectStore>(
        &mut self,
        storage: &Storage<B>,
        pool: &WorkerPool,
        scan: Arc<PinnedScan>,
        mut cursor: Cursor,
        options: BatchOptions,
    ) -> Result<ScanBatch, ProtocolError> {
        options.validate()?;
        scan.prove(storage).await?;
        if cursor.exhausted() {
            self.file = None;
            return Ok(ScanBatch { cursor, data: None });
        }

        let job_id = pool.request_id();
        let budget = BatchEncoder::budget(&scan, options);
        let file_budget = pool
            .resources()
            .task_memory_limit_bytes
            .checked_sub(budget)
            .filter(|budget| *budget > 0)
            .ok_or_else(resource)?;
        let mut batch_charge = pool.scheduler().reserve_memory(job_id, 0, budget).await?;
        let mut encoder = BatchEncoder::new(&scan, options)?;
        let mut file = self.file.take().filter(|file| file.at(&scan, cursor));
        while !cursor.exhausted() && !encoder.full() {
            let current = match file.take() {
                Some(file) => file,
                None => OpenFile::load(storage, pool, &scan, cursor, file_budget).await?,
            };
            let scan = scan.clone();
            let result = pool
                .submit_buffered(job_id, 1, vec![batch_charge], budget, move |_, _| {
                    current.read(&scan, cursor, encoder)
                })
                .await?
                .receive()
                .await?;
            ((file, cursor, encoder), batch_charge) = result;
        }

        let job = pool
            .submit_buffered(job_id, 1, vec![batch_charge], budget, move |_, _| {
                encoder.finish()
            })
            .await?;
        let (encoded, charge) = job.receive().await?;
        let data = encoded
            .map(|bytes| BatchBytes::new(bytes, charge))
            .transpose()?;
        if !cursor.exhausted() {
            self.file = file;
        }
        Ok(ScanBatch { cursor, data })
    }
}

fn error(code: ErrorCode, message: &'static str) -> ProtocolError {
    ProtocolError::new(code, message, Outcome::NotApplied)
}
fn corrupt() -> ProtocolError {
    error(
        ErrorCode::StorageUnavailable,
        "invalid stored stream partition",
    )
}
fn resource() -> ProtocolError {
    error(
        ErrorCode::LimitExceeded,
        "stream exceeds the worker task memory limit",
    )
}

#[cfg(test)]
#[test]
fn st03_rejects_an_over_cap_pinned_query_before_typed_decode() {
    let input = format!(r#"{{"unknown":"{}"}}"#, "x".repeat(MAX_PINNED_QUERY_BYTES));
    let mut decoder = serde_json::Deserializer::from_str(&input);
    let error = decode_pinned_query(&mut decoder).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("pinned stream query exceeds the byte limit")
    );
}
