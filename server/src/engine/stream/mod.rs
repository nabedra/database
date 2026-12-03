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
        ProtocolError, Query, QueryLimit, Row, Scalar, TableDescriptor,
    },
    scheduling::MemoryCharge,
    storage::{
        LocatedShard, ObjectAccessError, ObjectKey, ObjectStore, RangeIndexPosition, ReaderPin,
        Storage, TableData,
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
    borrow::Cow,
    collections::BTreeSet,
    io::{self, Write},
    sync::Arc,
    time::Duration,
};
use uuid::Uuid;

use encoding::BatchEncoder;
use file::{OpenFile, ScanOutput};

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
        pool: &WorkerPool,
        shard: u32,
        shards: u32,
    ) -> Result<Cursor, ProtocolError> {
        let Some(pin) = &self.durable else {
            return self.cursor(shard, shards);
        };
        self.prove(storage).await?;
        self.validate_shards(shard, shards)?;
        let head = &pin.snapshot().index;
        let (start, end) = if head.is_empty() {
            (Position::end(), Position::end())
        } else if shards == 1 {
            (
                Position::indexed(RangeIndexPosition::first(), 0),
                Position::end(),
            )
        } else {
            let index =
                crate::engine::open_accounted_index(storage, pool, self.table.id, head, false)
                    .await?;
            let total = index.totals().await.map_err(storage_failure)?.row_count;
            let position = |located: Option<(RangeIndexPosition, u64)>| match located {
                Some((position, offset)) => Position::indexed(position, offset),
                None => Position::end(),
            };
            let start = if shard == 0 {
                Position::indexed(RangeIndexPosition::first(), 0)
            } else {
                position(
                    index
                        .seek_row_position(&total.proportional(shard, shards))
                        .await
                        .map_err(storage_failure)?,
                )
            };
            let end = if shard + 1 == shards {
                Position::end()
            } else {
                position(
                    index
                        .seek_row_position(&total.proportional(shard + 1, shards))
                        .await
                        .map_err(storage_failure)?,
                )
            };
            (start, end)
        };
        Ok(Cursor {
            position: start,
            end,
            matches_remaining: self.query.limit.clone(),
        })
    }

    async fn indexed_shard<B: ObjectStore>(
        &self,
        storage: &Storage<B>,
        pool: &WorkerPool,
        position: &RangeIndexPosition,
    ) -> Result<LocatedShard, ProtocolError> {
        let pin = self.durable.as_ref().ok_or_else(corrupt)?;
        let head = &pin.snapshot().index;
        let index =
            crate::engine::open_accounted_index(storage, pool, self.table.id, head, false).await?;
        index
            .at_position(position)
            .await
            .map_err(storage_failure)?
            .ok_or_else(corrupt)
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

    fn validate_shards(&self, shard: u32, shards: u32) -> Result<(), ProtocolError> {
        if shard >= shards {
            return Err(error(ErrorCode::ValidationError, "invalid stream shard"));
        }
        if shards > 1 && self.query.limit.is_some() {
            return Err(error(
                ErrorCode::UnsupportedOperation,
                "scan limits require a single stream shard",
            ));
        }
        Ok(())
    }

    pub(crate) fn cursor(&self, shard: u32, shards: u32) -> Result<Cursor, ProtocolError> {
        self.validate_shards(shard, shards)?;
        let total = *self.file_starts.last().ok_or_else(corrupt)?;
        let position = |rank| {
            let row = (u128::from(total) * u128::from(rank) / u128::from(shards)) as u64;
            let file = self.file_starts.partition_point(|offset| *offset <= row) - 1;
            Position {
                file: FilePosition::Legacy(file),
                offset: row - self.file_starts[file],
            }
        };
        Ok(Cursor {
            position: position(shard),
            end: position(shard + 1),
            matches_remaining: self.query.limit.clone(),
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
        first: &Cursor,
        next: &Cursor,
    ) -> Result<(), ProtocolError> {
        self.prove(storage).await?;
        if first == next {
            return Ok(());
        }
        let _charge = pool.scheduler().charge_memory(0, GET_AUTH_BYTES)?;
        let deadline = nabedra_rt::time::now() + GET_AUTH_TIMEOUT;
        let mut file = first.position.file.clone();
        let last = &next.position.file;
        loop {
            let is_last = &file == last;
            if is_last && next.position.offset == 0 {
                return Ok(());
            }
            let (key, successor) = match file {
                FilePosition::Indexed(ref position) => {
                    let pin = self.durable.as_ref().ok_or_else(corrupt)?;
                    let index = crate::engine::open_accounted_index(
                        storage,
                        pool,
                        self.table.id,
                        &pin.snapshot().index,
                        false,
                    )
                    .await?;
                    let (object, upper) = index
                        .object_at_position(position)
                        .await
                        .map_err(storage_failure)?
                        .ok_or_else(corrupt)?;
                    (object, FilePosition::after_indexed(upper))
                }
                FilePosition::Legacy(file) => (
                    self.file_key(file)?,
                    FilePosition::Legacy(file.checked_add(1).ok_or_else(corrupt)?),
                ),
                FilePosition::End => return Err(corrupt()),
            };
            Self::authorize_file(storage, &key, deadline).await?;
            if is_last {
                return Ok(());
            }
            file = successor;
        }
    }

    async fn authorize_file<B: ObjectStore>(
        storage: &Storage<B>,
        key: &ObjectKey,
        deadline: nabedra_rt::time::Instant,
    ) -> Result<(), ProtocolError> {
        timeout_at(deadline, storage.authorize_object(key))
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
            })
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

/// A position identifies a file by its captured lower key and an offset
/// within that file. The legacy ordinal indexes only the test manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FilePosition {
    Legacy(usize),
    #[serde(rename = "indexed_v2")]
    Indexed(RangeIndexPosition),
    End,
}

impl FilePosition {
    fn after_indexed(upper: Option<RangeIndexPosition>) -> Self {
        match upper {
            Some(position) => Self::Indexed(position),
            None => Self::End,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    file: FilePosition,
    offset: u64,
}

impl Position {
    fn indexed(position: RangeIndexPosition, offset: u64) -> Self {
        Self {
            file: FilePosition::Indexed(position),
            offset,
        }
    }

    fn end() -> Self {
        Self {
            file: FilePosition::End,
            offset: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Cursor {
    position: Position,
    end: Position,
    #[serde(deserialize_with = "decode_checkpoint_limit")]
    matches_remaining: Option<QueryLimit>,
}

// Replicated cursors sit inside a tagged entry. Its Serde content buffer
// handles JSON numbers, unlike RawValue, while public query limits use raw parsing.
fn decode_checkpoint_limit<'de, D: serde::Deserializer<'de>>(
    decoder: D,
) -> Result<Option<QueryLimit>, D::Error> {
    Option::<serde_json::Number>::deserialize(decoder)?
        .map(|number| {
            if let Some(word) = number.as_u64() {
                Ok(QueryLimit::from(word))
            } else {
                QueryLimit::from_decimal(&number.to_string()).map_err(serde::de::Error::custom)
            }
        })
        .transpose()
}

impl Cursor {
    #[cfg(test)]
    pub(crate) fn indexed_position(&self) -> Option<&RangeIndexPosition> {
        match &self.position.file {
            FilePosition::Indexed(position) => Some(position),
            _ => None,
        }
    }

    pub(crate) fn exhausted(&self) -> bool {
        self.position == self.end
            || self
                .matches_remaining
                .as_ref()
                .is_some_and(QueryLimit::is_zero)
    }

    fn visit(&mut self, matched: bool) {
        self.position.offset += 1;
        if let (true, Some(remaining)) = (matched, &mut self.matches_remaining) {
            let visited = remaining.take_one();
            debug_assert!(visited);
        }
    }

    fn file_end(&self, file_rows: u64) -> u64 {
        if self.position.file == self.end.file {
            self.end.offset.min(file_rows)
        } else {
            file_rows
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
        cursor: &Cursor,
    ) -> Result<(), ProtocolError> {
        if !cursor.exhausted()
            && let Some(file) = self.file.as_ref().filter(|file| file.at(scan, cursor))
        {
            let _charge = pool.scheduler().charge_memory(0, GET_AUTH_BYTES)?;
            PinnedScan::authorize_file(
                storage,
                file.key(),
                nabedra_rt::time::now() + GET_AUTH_TIMEOUT,
            )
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
        let mut file = self.file.take().filter(|file| file.at(&scan, &cursor));
        while !cursor.exhausted() && !encoder.full() {
            let current = match file.take() {
                Some(file) => file,
                None => OpenFile::load(storage, pool, &scan, &cursor, file_budget).await?,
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

impl ScanOutput for BatchEncoder {
    const RAW_ROWS_PER_JOB: u64 = 1024;

    fn full(&self) -> bool {
        BatchEncoder::full(self)
    }

    fn push(&mut self, scan: &PinnedScan, row: Cow<'_, Row>) -> Result<bool, ProtocolError> {
        BatchEncoder::push(self, scan, &row)?;
        Ok(true)
    }
}

/// A typed projection for local admitted operators. The charge covers the
/// retained row maps and simultaneous vector growth, until ownership moves
/// to the consuming operator.
struct ProjectedRows {
    rows: Vec<Row>,
    retained: u64,
    limit: u64,
}

pub(crate) fn projected_row_charge<'a>(
    mut columns: impl Iterator<Item = (&'a str, &'a Scalar)>,
) -> Result<u64, ProtocolError> {
    columns
        .try_fold(256u64, |sum, (name, value)| {
            let text = match value {
                Scalar::Utf8(text) => text.len() as u64,
                _ => 0,
            };
            sum.checked_add(768 + 4 * (name.len() as u64 + text + 16))
        })
        .ok_or_else(resource)
}
impl ScanOutput for ProjectedRows {
    // A local join has its own byte reservation and consumes the entire batch.
    // Amortize pin validation and scheduler admission across that scan slice.
    const RAW_ROWS_PER_JOB: u64 = 8192;

    fn full(&self) -> bool {
        self.retained >= self.limit
    }

    fn push(&mut self, scan: &PinnedScan, row: Cow<'_, Row>) -> Result<bool, ProtocolError> {
        // Match snapshot::memory_shape's retained-row accounting. Only decoded
        // output columns are copied. The primary key used solely for file
        // validation is still owned and charged by the decoder.
        let bytes = projected_row_charge(
            scan.output_columns()
                .iter()
                .map(|name| (name.as_str(), &row[name])),
        )?;
        let retained = self.retained.checked_add(bytes).ok_or_else(resource)?;
        if retained > self.limit {
            return if self.rows.is_empty() {
                Err(resource())
            } else {
                Ok(false)
            };
        }
        self.rows.try_reserve(1).map_err(|_| resource())?;
        let columns = scan.output_columns();
        let row = match row {
            Cow::Owned(mut row) => {
                // A native join only adds the primary key for shard validation.
                // Move the decoded map, including its UTF-8 buffers, into the batch.
                if row.len() != columns.len() && !columns.contains(&scan.table.key) {
                    row.remove(&scan.table.key);
                }
                if row.len() != columns.len() {
                    row.retain(|name, _| columns.contains(name));
                }
                row
            }
            Cow::Borrowed(row) => columns
                .iter()
                .map(|name| (name.clone(), row[name].clone()))
                .collect(),
        };
        self.rows.push(row);
        self.retained = retained;
        Ok(true)
    }
}

impl ScanReader {
    /// Read one charged typed batch using the same checked decoder and cursor
    /// validation as a regular stream, with an explicit decoder budget.
    pub(crate) async fn next_projected_rows<B: ObjectStore>(
        &mut self,
        storage: &Storage<B>,
        pool: &WorkerPool,
        scan: Arc<PinnedScan>,
        cursor: Cursor,
        request: u64,
        row_bytes: u64,
        decoder_bytes: u64,
    ) -> Result<(Cursor, Vec<Row>, MemoryCharge), ProtocolError> {
        let output = ProjectedRows {
            rows: Vec::new(),
            retained: 0,
            limit: row_bytes,
        };
        let charge = pool
            .scheduler()
            .reserve_dependent_memory(request, 0, row_bytes)
            .await?;
        scan.prove(storage).await?;
        if cursor.exhausted() {
            self.file = None;
            return Ok((cursor, output.rows, charge));
        }
        let file = match self.file.take().filter(|file| file.at(&scan, &cursor)) {
            Some(file) => file,
            None => OpenFile::load(storage, pool, &scan, &cursor, decoder_bytes).await?,
        };
        let ((file, cursor, output), mut charge) = pool
            .submit_buffered(request, 1, vec![charge], row_bytes, move |_, _| {
                file.read(&scan, cursor, output)
            })
            .await?
            .receive()
            .await?;
        charge.shrink_to(output.retained)?;
        self.file = file;
        Ok((cursor, output.rows, charge))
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
