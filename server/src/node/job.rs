//! Typed CONTROL records only. Parsing does not resolve catalogs or publish data.
//! Use the bounded parse/encode entry points at the future framing boundary.
use crate::{
    engine::{Change, ChangeSize},
    partition_size::{MAX_DECODED_PARTITION_BYTES, MAX_PARTITION_BYTES},
    protocol::{
        self, BatchPayload, ColumnsPayload, ErrorCode, Key, KeyPayload, MAX_BATCH_ROWS,
        MAX_BODY_BYTES, MAX_TABLE_ROWS, Operation, ProtocolError, Query, QueryPayload, Request,
        Row, RowPayload, TableDescriptor, UpdatePayload,
    },
    snapshot::MAX_ENCODED_SNAPSHOT_BYTES,
    storage::{IndexedShard, KeyRange, ObjectHash, ObjectKey, PartitionFile},
};
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_json::value::RawValue;
use std::{borrow::Cow, collections::BTreeSet, fmt};
use uuid::Uuid;

pub(super) const CAPTURED_JOB_VERSION: u32 = 2;

pub const MAX_CONTROL_BYTES: usize = 16 * 1024 * 1024;
/// The values of a request and the names that are counted with each row.
const MAX_COLUMNS_PAYLOAD_BYTES: u64 = 4 * protocol::MAX_DECODED_PAYLOAD_BYTES as u64;
/// Escaped JSON row-array bound; the public response cap belongs to the reducer.
pub const MAX_INTERNAL_ROW_BYTES: usize = 6 * MAX_DECODED_PARTITION_BYTES + 2;
// Every logical partition row costs at least eight bytes before column values.
const MAX_PARTITION_ROWS: usize = MAX_DECODED_PARTITION_BYTES / 8;
pub const MAX_PREPARATION_ROWS: usize = MAX_PARTITION_ROWS + MAX_BATCH_ROWS;
pub const MAX_ERROR_BYTES: usize = 1024;
pub const MAX_CATALOG_ETAG_BYTES: usize = 1024;

/// A job failure makes no assertion about the database outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobError {
    #[serde(deserialize_with = "error_code")]
    pub code: ErrorCode,
    pub message: String,
}
impl From<protocol::ProtocolError> for JobError {
    fn from(error: protocol::ProtocolError) -> Self {
        Self {
            code: error.code,
            message: error.message,
        }
    }
}
impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for JobError {}
fn invalid() -> JobError {
    JobError {
        code: ErrorCode::ValidationError,
        message: "invalid job control record".into(),
    }
}
fn check(ok: bool) -> Result<(), JobError> {
    if ok { Ok(()) } else { Err(invalid()) }
}
fn digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn safe(s: &str, max: usize) -> bool {
    !s.is_empty() && s.len() <= max && !s.chars().any(char::is_control)
}
fn error_code<'de, D: Deserializer<'de>>(d: D) -> Result<ErrorCode, D::Error> {
    let name = String::deserialize(d)?;
    serde_json::from_value(serde_json::Value::String(name)).map_err(serde::de::Error::custom)
}
fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    Option::deserialize(d)
}

// Each record uses raw JSON so derived structs cannot accept positional arrays.
// The preflight rejects duplicates in maps too (schemas and rows included).
macro_rules! record {
    ($name:ident { $($(#[$attr:meta])* $field:ident : $ty:ty),* $(,)? }) => {
        #[derive(Debug, Clone, PartialEq, Serialize)]
        pub struct $name { $($(#[$attr])* pub $field: $ty),* }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d:D)->Result<Self,D::Error>{
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Wire { $($(#[$attr])* $field: $ty),* }
                let raw=Box::<RawValue>::deserialize(d)?;
                strict(raw.get()).map_err(serde::de::Error::custom)?;
                let w:Wire=object(&raw).map_err(serde::de::Error::custom)?;
                Ok(Self { $($field:w.$field),* })
            }
        }
    }
}
macro_rules! tagged {
    ($name:ident { $($variant:ident => $tag:literal { $($(#[$attr:meta])* $field:ident : $ty:ty),* $(,)? }),* $(,)? }) => {
        #[derive(Debug, Clone, PartialEq, Serialize)]
        #[serde(tag="kind",content="payload")]
        pub enum $name { $(#[serde(rename=$tag)] $variant { $($field:$ty),* }),* }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D:Deserializer<'de>>(d:D)->Result<Self,D::Error>{
                #[derive(Deserialize)] #[serde(deny_unknown_fields)]
                struct Tag { kind:String, payload:Box<RawValue> }
                let raw=Box::<RawValue>::deserialize(d)?;
                strict(raw.get()).map_err(serde::de::Error::custom)?;
                let tag:Tag=object(&raw).map_err(serde::de::Error::custom)?;
                match tag.kind.as_str() { $($tag => {
                    #[derive(Deserialize)] #[serde(deny_unknown_fields)]
                    struct Payload { $($(#[$attr])* $field:$ty),* }
                    let _p:Payload=object(&tag.payload).map_err(serde::de::Error::custom)?;
                    Ok(Self::$variant { $($field:_p.$field),* })
                }),*, _=>Err(serde::de::Error::custom("unknown control kind")) }
            }
        }
    }
}
fn object<T: DeserializeOwned>(raw: &RawValue) -> Result<T, serde_json::Error> {
    protocol::deserialize_object(&mut serde_json::Deserializer::from_str(raw.get()))
}
// Raw subtrees retain integer syntax and signed zero. Depth is bounded even
// though each subtree starts a new deserializer.
fn strict(text: &str) -> Result<(), JobError> {
    strict_at(text, 0)
}
fn strict_at(text: &str, depth: usize) -> Result<(), JobError> {
    check(text.len() <= MAX_CONTROL_BYTES && depth <= 96)?;
    match text.trim_start().as_bytes().first() {
        Some(b'{') => {
            struct Unique;
            impl<'de> serde::de::Visitor<'de> for Unique {
                type Value = Vec<Box<RawValue>>;
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("unique object fields")
                }
                fn visit_map<M: serde::de::MapAccess<'de>>(
                    self,
                    mut m: M,
                ) -> Result<Self::Value, M::Error> {
                    let mut names = BTreeSet::new();
                    let mut values = Vec::new();
                    while let Some(k) = m.next_key::<String>()? {
                        if !names.insert(k) {
                            return Err(serde::de::Error::custom("duplicate field"));
                        }
                        values.push(m.next_value()?);
                    }
                    Ok(values)
                }
            }
            let mut d = serde_json::Deserializer::from_str(text);
            let values =
                serde::Deserializer::deserialize_map(&mut d, Unique).map_err(|_| invalid())?;
            d.end().map_err(|_| invalid())?;
            for v in values {
                strict_at(v.get(), depth + 1)?;
            }
        }
        Some(b'[') => {
            let values: Vec<Box<RawValue>> = serde_json::from_str(text).map_err(|_| invalid())?;
            for v in values {
                strict_at(v.get(), depth + 1)?;
            }
        }
        _ => {
            serde_json::from_str::<Box<RawValue>>(text).map_err(|_| invalid())?;
        }
    }
    Ok(())
}
fn range<'de, D: Deserializer<'de>>(d: D) -> Result<KeyRange, D::Error> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Wire {
        #[serde(deserialize_with = "nullable")]
        lower: Option<Key>,
        #[serde(deserialize_with = "nullable")]
        upper: Option<Key>,
    }
    let w: Wire = protocol::deserialize_object(d)?;
    Ok(KeyRange {
        lower: w.lower,
        upper: w.upper,
    })
}
record!(Snapshot {
    catalog_revision: u64,
    catalog_commit_id: Uuid,
    catalog_etag: String,
    #[serde(default,skip_serializing_if="Option::is_none")]
    table_capture: Option<TableCapture>
});
record!(TableCapture {
    root: ObjectHash,
    #[serde(deserialize_with="nullable")]
    pin_id: Option<Uuid>,
    #[serde(deserialize_with="nullable")]
    object_sha256: Option<ObjectHash>
});
tagged!(FileInput {
    Legacy => "legacy" { object:String, row_count:u64 },
    Partition => "partition" { object:String, #[serde(deserialize_with="range")] range:KeyRange, row_count:u64, byte_size:u64, payload_bytes:u64 }
});
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", content = "payload", rename_all = "snake_case")]
pub enum RowMutation {
    Insert(RowPayload),
    InsertMany(BatchPayload),
    InsertColumns(ColumnsMutation),
    Update(UpdatePayload),
    Upsert(RowPayload),
    Delete(KeyPayload),
}
/// Some of the rows of `table.insert_many` by column, with what the coordinator counted, so nobody has
/// to read them only to know how much memory they need.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnsMutation {
    pub rows: u64,
    pub payload_bytes: u64,
    pub insert: ColumnsPayload,
}
impl RowMutation {
    fn validate(&self, table: &TableDescriptor) -> Result<Operation, ProtocolError> {
        let operation = match self {
            Self::Insert(p) => Operation::Insert(p.clone()),
            Self::InsertMany(p) => Operation::InsertMany(p.clone()),
            Self::InsertColumns(p) => Operation::InsertColumns(p.insert.clone()),
            Self::Update(p) => Operation::Update(p.clone()),
            Self::Upsert(p) => Operation::Upsert(p.clone()),
            Self::Delete(p) => Operation::Delete(p.clone()),
        };
        operation.validate_for_table(table)?;
        Ok(operation)
    }

    pub(crate) fn change(&self, table: &TableDescriptor) -> Result<Change, ProtocolError> {
        Ok(match self.validate(table)? {
            Operation::InsertColumns(p) => {
                Change::Columns(crate::columns::read_rows_by_column(table, &p)?.batch)
            }
            operation => Change::Rows(operation),
        })
    }

    pub(crate) fn size(&self, table: &TableDescriptor) -> ChangeSize {
        match self {
            Self::Insert(p) | Self::Upsert(p) => {
                ChangeSize::of_rows(std::slice::from_ref(&p.row), None)
            }
            Self::InsertMany(p) => ChangeSize::of_rows(&p.rows, None),
            Self::InsertColumns(p) => {
                ChangeSize::of_columns(table, p.rows as usize, p.payload_bytes as usize)
            }
            Self::Update(p) => ChangeSize::of_rows(std::slice::from_ref(&p.values), Some(&p.key)),
            Self::Delete(p) => ChangeSize::of_rows(&[], Some(&p.key)),
        }
    }
}
impl<'de> Deserialize<'de> for RowMutation {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Tag {
            kind: String,
            payload: Box<RawValue>,
        }
        let raw = Box::<RawValue>::deserialize(d)?;
        strict(raw.get()).map_err(serde::de::Error::custom)?;
        let t: Tag = object(&raw).map_err(serde::de::Error::custom)?;
        macro_rules! decode {
            ($variant:ident) => {
                object(&t.payload)
                    .map(Self::$variant)
                    .map_err(serde::de::Error::custom)
            };
        }
        match t.kind.as_str() {
            "insert" => decode!(Insert),
            "insert_many" => decode!(InsertMany),
            "insert_columns" => decode!(InsertColumns),
            "update" => decode!(Update),
            "upsert" => decode!(Upsert),
            "delete" => decode!(Delete),
            _ => Err(serde::de::Error::custom("unsupported mutation")),
        }
    }
}
tagged!(Task {
    Get => "get" { file:FileInput, key:Key },
    Collect => "collect" { file:FileInput, #[serde(deserialize_with="protocol::deserialize_object")] query:Query },
    Count => "count" { file:FileInput, #[serde(deserialize_with="protocol::deserialize_object")] query:Query },
    Prepare => "prepare" { #[serde(deserialize_with="nullable")] file:Option<FileInput>, #[serde(deserialize_with="range")] range:KeyRange, mutation:RowMutation, target_bytes:u64 }
});
impl Task {
    pub(crate) fn aggregate_query(&self) -> Option<&Query> {
        match self {
            Self::Collect { query, .. } | Self::Count { query, .. } if query.is_aggregate() => {
                Some(query)
            }
            _ => None,
        }
    }
}
record!(QueueBinding {
    #[serde(default,skip_serializing_if="Option::is_none")]
    storage_digest: Option<[u8;32]>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    grant_digest: Option<[u8;32]>,
    run_id: Uuid,
    scheduler_term: u64,
    membership_revision: u64,
    sequence: u64
});
impl Copy for QueueBinding {}
record!(JobEnvelope {
    #[serde(default,skip_serializing_if="Option::is_none")]
    queue_binding:Option<QueueBinding>,
    version: u32,
    cluster_id: Uuid,
    operation_id: Uuid,
    job_id: Uuid,
    attempt_id: Uuid,
    request_digest: String,
    snapshot: Snapshot,
    ordinal: u64,
    #[serde(deserialize_with = "protocol::deserialize_object")]
    table: TableDescriptor,
    task: Task
});
tagged!(Effect { Null => "null" {}, Count => "count" {value:u64}, Found => "found" {value:bool} });
record!(PartMeta {
    #[serde(deserialize_with = "range")]
    range: KeyRange,
    row_count: u64,
    payload_bytes: u64,
    byte_size: u64,
    content_digest: String
});
tagged!(JobResult {
    Get => "get" {source_rows:u64, source_payload_bytes:u64, found:bool},
    Collect => "collect" {source_rows:u64, source_payload_bytes:u64, matched_rows:u64},
    Count => "count" {source_rows:u64, source_payload_bytes:u64, matched_rows:u64},
    Aggregate => "aggregate" {source_rows:u64, source_payload_bytes:u64, groups:u64, memory_bytes:u64},
    Prepared => "prepared" {effect:Effect, #[serde(deserialize_with="nullable")] replacement_count:Option<u32>},
    Error => "error" {#[serde(deserialize_with="error_code")] code:ErrorCode, message:String}
});
record!(ResultEnvelope {
    version: u32,
    cluster_id: Uuid,
    operation_id: Uuid,
    job_id: Uuid,
    attempt_id: Uuid,
    request_digest: String,
    snapshot: Snapshot,
    ordinal: u64,
    result: JobResult
});
impl FileInput {
    pub fn row_count(&self) -> u64 {
        match self {
            Self::Legacy { row_count, .. } | Self::Partition { row_count, .. } => *row_count,
        }
    }
    pub fn read_limit(&self) -> usize {
        match self {
            Self::Legacy { .. } => MAX_ENCODED_SNAPSHOT_BYTES,
            Self::Partition { .. } => MAX_PARTITION_BYTES,
        }
    }
    pub fn validate(&self, table: &TableDescriptor) -> Result<(), JobError> {
        table.validate().map_err(|_| invalid())?;
        match self {
            Self::Legacy { object, row_count } => {
                check(*row_count <= MAX_TABLE_ROWS as u64)?;
                ObjectKey::parse_snapshot(object, table.id).map_err(|_| invalid())?;
            }
            Self::Partition {
                object,
                range,
                row_count,
                byte_size,
                payload_bytes,
            } => {
                ObjectKey::parse_partition(object, table.id).map_err(|_| invalid())?;
                range.validate(table.key_type()).map_err(|_| invalid())?;
                check(
                    *row_count > 0
                        && *row_count <= MAX_PARTITION_ROWS as u64
                        && *byte_size > 0
                        && *byte_size <= MAX_PARTITION_BYTES as u64
                        && *payload_bytes > 0
                        && *payload_bytes <= MAX_DECODED_PARTITION_BYTES as u64,
                )?;
            }
        }
        Ok(())
    }
}
/// Stable across transport attempts against the same captured shard.
pub(super) fn logical_job_id(
    table: Uuid,
    root: ObjectHash,
    lower: Option<&Key>,
    object: Option<ObjectHash>,
) -> Uuid {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash.update(b"nabedra/olap-shard-job/1");
    hash.update(table.as_bytes());
    hash.update(root.as_bytes());
    match lower {
        None => hash.update([0]),
        Some(Key::Int64(key)) => {
            hash.update([1]);
            hash.update(key.to_be_bytes());
        }
        Some(Key::Utf8(key)) => {
            hash.update([2]);
            hash.update((key.len() as u64).to_be_bytes());
            hash.update(key.as_bytes());
        }
    }
    if let Some(object) = object {
        hash.update(object.as_bytes());
    }
    let digest = hash.finalize();
    Uuid::from_bytes(digest[..16].try_into().expect("SHA-256 prefix"))
}

impl From<PartitionFile> for FileInput {
    fn from(p: PartitionFile) -> Self {
        Self::Partition {
            object: p.object,
            range: p.range,
            row_count: p.row_count,
            byte_size: p.byte_size,
            payload_bytes: p.payload_bytes,
        }
    }
}
impl JobEnvelope {
    pub(super) fn count_failure(&self, phase: &'static str, error: impl std::fmt::Debug) {
        if matches!(&self.task, Task::Count { .. }) {
            super::count_failure(self.operation_id, Some(self.job_id), phase, error);
        }
    }

    pub(crate) fn verify_file_bytes(&self, bytes: &[u8]) -> Result<(), JobError> {
        if let Some(expected) = self
            .snapshot
            .table_capture
            .as_ref()
            .and_then(|c| c.object_sha256)
            && ObjectHash::digest(bytes) != expected
        {
            return Err(JobError {
                code: ErrorCode::StorageUnavailable,
                message: "captured partition checksum mismatch".into(),
            });
        }
        Ok(())
    }

    pub(super) async fn validate_table_capture<B: crate::storage::ObjectStore>(
        &self,
        storage: &crate::storage::Storage<B>,
        pool: &crate::worker_pool::WorkerPool,
        fence: crate::storage::CatalogFence,
    ) -> super::http::Result<()> {
        use super::http::unavailable;
        let capture = self
            .snapshot
            .table_capture
            .as_ref()
            .ok_or_else(unavailable)?;
        let snapshot = if let Some(pin_id) = capture.pin_id {
            let pin = storage
                .load_reader_pin(self.table.id, pin_id)
                .await
                .map_err(|error| {
                    self.count_failure("worker_pin_load", error);
                    unavailable()
                })?;
            if pin.fence().run_id != fence.run_id
                || pin.fence().scheduler_term > fence.scheduler_term
            {
                self.count_failure("worker_pin_fence", ErrorCode::StorageUnavailable);
                return Err(unavailable());
            }
            pin.snapshot().clone()
        } else {
            // A write can read its current base without a long-lived reader
            // pin. If DROP or a replacement wins, the attempt must replan or
            // reconcile the winning head before it can commit.
            let head = storage
                .load_table_head(self.table.id)
                .await
                .map_err(|_| unavailable())?;
            if head.state() != crate::storage::TableHeadState::Live || head.fence() != fence {
                return Err(unavailable());
            }
            head.snapshot().clone()
        };
        if snapshot.descriptor != self.table || snapshot.index.root != capture.root {
            self.count_failure("worker_pin_snapshot", ErrorCode::StorageUnavailable);
            return Err(unavailable());
        }
        let index = crate::engine::open_accounted_index(
            storage,
            pool,
            self.table.id,
            &snapshot.index,
            false,
        )
        .await
        .inspect_err(|error| self.count_failure("worker_index_open", error.code))?;
        match self.file() {
            Some(file @ FileInput::Partition { range, .. }) => {
                let located = match &range.lower {
                    Some(lower) => index.route(lower).await,
                    None => index.first_shard().await,
                }
                .map_err(|error| {
                    self.count_failure("worker_index_lookup", error);
                    unavailable()
                })?
                .ok_or_else(|| {
                    self.count_failure(
                        "worker_index_lookup",
                        crate::storage::StorageError::NotFound,
                    );
                    unavailable()
                })?;
                let (shard, _endpoint_memory) = located.into_parts();
                if Some(shard.object_sha256) != capture.object_sha256
                    || &FileInput::from(shard.file) != file
                {
                    self.count_failure("worker_index_shard", ErrorCode::StorageUnavailable);
                    return Err(unavailable());
                }
            }
            None if index.head().is_empty() => {}
            _ => return Err(unavailable()),
        }
        Ok(())
    }

    /// Native jobs use their accepted queue sequence. The full UUID hash is a
    /// compatibility key only for direct, non-native codec/unit callers.
    pub fn scheduler_request_id(&self) -> u64 {
        self.queue_binding.map_or_else(
            || {
                use std::hash::{Hash, Hasher};
                let mut hash = std::collections::hash_map::DefaultHasher::new();
                self.operation_id.hash(&mut hash);
                hash.finish()
            },
            |binding| binding.sequence,
        )
    }
    pub fn validate(&self) -> Result<(), JobError> {
        if let Some(binding) = self.queue_binding {
            check(
                !binding.run_id.is_nil()
                    && binding.scheduler_term > 0
                    && binding.membership_revision > 0
                    && binding.sequence > 0,
            )?;
        }
        let version = if self.snapshot.table_capture.is_some() {
            CAPTURED_JOB_VERSION
        } else {
            1
        };
        check(
            self.version == version
                && digest(&self.request_digest)
                && safe(&self.snapshot.catalog_etag, MAX_CATALOG_ETAG_BYTES),
        )?;
        self.table.validate().map_err(|_| invalid())?;
        if let Some(capture) = &self.snapshot.table_capture {
            check(self.ordinal == 0)?;
            let lower = match self.file() {
                Some(FileInput::Partition { range, .. }) => {
                    check(capture.object_sha256.is_some())?;
                    range.lower.as_ref()
                }
                None => {
                    check(capture.object_sha256.is_none())?;
                    check(matches!(&self.task, Task::Prepare { range, .. }
                        if range.lower.is_none() && range.upper.is_none()))?;
                    None
                }
                _ => return Err(invalid()),
            };
            check(
                capture.pin_id.is_none_or(|pin| !pin.is_nil())
                    && (capture.pin_id.is_none() == matches!(self.task, Task::Prepare { .. }))
                    && !self.table.column_ids.is_empty()
                    && self.job_id
                        == logical_job_id(
                            self.table.id,
                            capture.root,
                            lower,
                            capture.object_sha256,
                        ),
            )?;
        }
        let ty = self.table.key_type();
        match &self.task {
            Task::Get { file, key } => {
                file.validate(&self.table)?;
                key.validate(ty).map_err(|_| invalid())?;
                validate_body(
                    Operation::Get(KeyPayload {
                        table_id: self.table.id,
                        key: key.clone(),
                    }),
                    self.operation_id,
                )?;
            }
            Task::Collect { file, query } | Task::Count { file, query } => {
                file.validate(&self.table)?;
                query.validate(&self.table.schema).map_err(|_| invalid())?;
                let p = QueryPayload {
                    table_id: self.table.id,
                    query: query.clone(),
                };
                let op = if matches!(self.task, Task::Collect { .. }) {
                    Operation::Collect(p)
                } else {
                    Operation::Count(p)
                };
                validate_body(op, self.operation_id)?;
            }
            Task::Prepare {
                file,
                range,
                mutation,
                target_bytes,
            } => {
                check(*target_bytes > 0 && *target_bytes <= MAX_PARTITION_BYTES as u64)?;
                range.validate(ty).map_err(|_| invalid())?;
                if let Some(file) = file {
                    file.validate(&self.table)?;
                    match file {
                        FileInput::Partition { range: r, .. } => check(r == range)?,
                        FileInput::Legacy { .. } => {
                            check(range.lower.is_none() && range.upper.is_none())?
                        }
                    }
                }
                let op = mutation.validate(&self.table).map_err(|_| invalid())?;
                if let RowMutation::InsertColumns(columns) = mutation {
                    check(
                        columns.rows > 0
                            && columns.rows <= protocol::MAX_BATCH_ROWS as u64
                            && columns.payload_bytes <= MAX_COLUMNS_PAYLOAD_BYTES,
                    )?;
                }
                // Preserve the public mutation body limit, independently of the
                // larger control envelope and the descriptor carried alongside it.
                validate_body(op, self.operation_id)?;
            }
        }
        Ok(())
    }
    pub(super) fn retained_rows_table(&self) -> Cow<'_, TableDescriptor> {
        match &self.task {
            Task::Collect { query, .. } => {
                crate::engine::retained_collect_table(&self.table, query)
            }
            _ => Cow::Borrowed(&self.table),
        }
    }

    pub(super) fn file(&self) -> Option<&FileInput> {
        match &self.task {
            Task::Get { file, .. } | Task::Collect { file, .. } | Task::Count { file, .. } => {
                Some(file)
            }
            Task::Prepare { file, .. } => file.as_ref(),
        }
    }
}

/// Production dispatch calls this with its locally replicated complete request
/// record and the current catalog fence before installing/executing the job.
/// Membership/lease authority and attempt replay checks remain with dispatch.
pub fn validate_queue_binding(
    job: &JobEnvelope,
    record: &crate::request_queue::RequestRecord,
    fence: crate::storage::CatalogFence,
) -> Result<(), JobError> {
    let binding = job.queue_binding.ok_or_else(invalid)?;
    check(
        !binding.run_id.is_nil()
            && binding.scheduler_term > 0
            && binding.membership_revision > 0
            && binding.sequence > 0,
    )?;
    let (storage_digest, grant_digest) = record.binding_digests().map_err(|_| invalid())?;
    check(
        binding.storage_digest == storage_digest
            && binding.grant_digest == grant_digest
            && record.accepted
            && !record.state.terminal()
            && binding.run_id == record.run_id
            && binding.run_id == fence.run_id
            && binding.scheduler_term == record.scheduler_term
            && binding.scheduler_term == fence.scheduler_term
            && binding.membership_revision == record.membership_revision
            && binding.sequence == record.sequence
            && job.operation_id == record.request_id
            && job.request_digest == record.digest,
    )
}
impl ResultEnvelope {
    /// Validates CONTROL only. Get rows and Prepared metadata/Parquet remain unverified.
    pub fn validate_for(&self, j: &JobEnvelope) -> Result<(), JobError> {
        j.validate()?;
        check(
            self.version == j.version
                && self.cluster_id == j.cluster_id
                && self.operation_id == j.operation_id
                && self.job_id == j.job_id
                && self.attempt_id == j.attempt_id
                && self.request_digest == j.request_digest
                && self.snapshot == j.snapshot
                && self.ordinal == j.ordinal,
        )?;
        let source = |rows: u64, bytes: u64| -> Result<(), JobError> {
            check(if rows == 0 {
                bytes == 0
            } else {
                bytes >= rows.checked_mul(8).ok_or_else(invalid)?
            })?;
            check(
                rows <= MAX_PARTITION_ROWS as u64
                    && bytes <= MAX_DECODED_PARTITION_BYTES as u64
                    && Some(rows) == j.file().map(FileInput::row_count),
            )?;
            if let Some(FileInput::Partition { payload_bytes, .. }) = j.file() {
                check(bytes == *payload_bytes)?;
            }
            Ok(())
        };
        match (&j.task, &self.result) {
            (_, JobResult::Error { code, message }) => {
                check(
                    safe(message, MAX_ERROR_BYTES) && !matches!(code, ErrorCode::OutcomeUnknown),
                )?;
                check(
                    serde_json::to_vec(&JobError {
                        code: *code,
                        message: message.clone(),
                    })
                    .map_err(|_| invalid())?
                    .len()
                        <= MAX_ERROR_BYTES,
                )?;
            }
            (
                Task::Get { .. },
                JobResult::Get {
                    source_rows,
                    source_payload_bytes,
                    found,
                },
            ) => {
                source(*source_rows, *source_payload_bytes)?;
                check(!found || *source_rows > 0)?;
            }
            (
                Task::Collect { query, .. },
                JobResult::Collect {
                    source_rows,
                    source_payload_bytes,
                    matched_rows,
                },
            )
            | (
                Task::Count { query, .. },
                JobResult::Count {
                    source_rows,
                    source_payload_bytes,
                    matched_rows,
                },
            ) => {
                check(!query.is_aggregate())?;
                source(*source_rows, *source_payload_bytes)?;
                check(*matched_rows <= *source_rows)?;
                if matches!(j.task, Task::Collect { .. }) {
                    check(*matched_rows <= crate::engine::collect_candidate_limit(query) as u64)?;
                }
            }
            (
                Task::Collect { query, .. } | Task::Count { query, .. },
                JobResult::Aggregate {
                    source_rows,
                    source_payload_bytes,
                    groups,
                    memory_bytes,
                },
            ) => {
                source(*source_rows, *source_payload_bytes)?;
                check(
                    query.is_aggregate()
                        && *groups <= *source_rows
                        && (query.group_by.is_some() || *groups <= 1)
                        && *memory_bytes >= *groups,
                )?;
            }
            (
                Task::Prepare { mutation, .. },
                JobResult::Prepared {
                    effect,
                    replacement_count,
                },
            ) => {
                match (mutation, effect) {
                    (RowMutation::InsertMany(p), Effect::Count { value }) => {
                        check(*value == p.rows.len() as u64)?
                    }
                    (RowMutation::InsertColumns(p), Effect::Count { value }) => {
                        check(*value == p.rows)?
                    }
                    (RowMutation::Update(_) | RowMutation::Delete(_), Effect::Found { .. }) => {}
                    (RowMutation::Insert(_) | RowMutation::Upsert(_), Effect::Null {}) => {}
                    _ => return Err(invalid()),
                }
                if let Some(count) = replacement_count {
                    check(*count <= MAX_PREPARATION_ROWS as u32)?;
                }
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}
fn validate_body(operation: Operation, request_id: Uuid) -> Result<(), JobError> {
    check(
        encode(&Request {
            request_id,
            operation,
        })?
        .len()
            <= MAX_BODY_BYTES,
    )
}
fn parse<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, JobError> {
    check(bytes.len() <= MAX_CONTROL_BYTES)?;
    serde_json::from_slice(bytes).map_err(|_| invalid())
}
pub fn parse_job(bytes: &[u8]) -> Result<JobEnvelope, JobError> {
    let j: JobEnvelope = parse(bytes)?;
    j.validate()?;
    Ok(j)
}
pub fn parse_result(bytes: &[u8], expected: &JobEnvelope) -> Result<ResultEnvelope, JobError> {
    let r: ResultEnvelope = parse(bytes)?;
    r.validate_for(expected)?;
    Ok(r)
}
pub fn encode_job(job: &JobEnvelope) -> Result<Vec<u8>, JobError> {
    job.validate()?;
    encode(job)
}
pub fn encode_result(result: &ResultEnvelope, expected: &JobEnvelope) -> Result<Vec<u8>, JobError> {
    result.validate_for(expected)?;
    encode(result)
}
fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, JobError> {
    struct Sink(Vec<u8>);
    impl std::io::Write for Sink {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > MAX_CONTROL_BYTES - self.0.len() {
                return Err(std::io::Error::other("control limit"));
            }
            self.0
                .try_reserve_exact(bytes.len())
                .map_err(std::io::Error::other)?;
            self.0.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut sink = Sink(Vec::new());
    serde_json::to_writer(&mut sink, value).map_err(|_| invalid())?;
    Ok(sink.0)
}

impl PartMeta {
    pub(super) fn indexed_shard(
        &self,
        table: Uuid,
        commit: Uuid,
        ordinal: u32,
    ) -> Result<IndexedShard, JobError> {
        check(digest(&self.content_digest))?;
        let mut bytes = [0; 32];
        for (byte, offset) in bytes.iter_mut().zip((0..64).step_by(2)) {
            *byte = u8::from_str_radix(&self.content_digest[offset..offset + 2], 16)
                .map_err(|_| invalid())?;
        }
        Ok(IndexedShard {
            file: PartitionFile {
                object: ObjectKey::partition(table, commit, ordinal).as_str().into(),
                range: self.range.clone(),
                row_count: self.row_count,
                byte_size: self.byte_size,
                payload_bytes: self.payload_bytes,
            },
            object_sha256: ObjectHash::from_bytes(bytes),
        })
    }

    pub fn validate(&self, table: &TableDescriptor) -> Result<(), JobError> {
        table.validate().map_err(|_| invalid())?;
        self.range
            .validate(table.key_type())
            .map_err(|_| invalid())?;
        check(
            self.row_count > 0
                && self.row_count <= MAX_PARTITION_ROWS as u64
                && self.payload_bytes > 0
                && self.payload_bytes <= MAX_DECODED_PARTITION_BYTES as u64
                && self.byte_size > 0
                && self.byte_size <= MAX_PARTITION_BYTES as u64
                && digest(&self.content_digest),
        )?;
        counted_size(self, MAX_CONTROL_BYTES)?;
        Ok(())
    }
}
/// Each metadata CONTROL is independently bounded. Actual Parquet bytes are not verified here.
pub fn parse_part_meta(bytes: &[u8], table: &TableDescriptor) -> Result<PartMeta, JobError> {
    let part: PartMeta = parse(bytes)?;
    part.validate(table)?;
    Ok(part)
}
pub fn encode_part_meta(part: &PartMeta, table: &TableDescriptor) -> Result<Vec<u8>, JobError> {
    part.validate(table)?;
    encode(part)
}

/// Constant-space metadata checks. Finish is mandatory even for null/zero counts.
/// Parquet lengths, hashes and spool limits are checked by the payload owner.
#[must_use = "metadata sequences must be finished before accepting a result"]
pub struct PreparationValidator {
    table: TableDescriptor,
    range: KeyRange,
    lower: Option<Key>,
    declared: u32,
    seen: u32,
    rows: u64,
    payload_bytes: u64,
    encoded_bytes: u64,
    failed: bool,
}
impl PreparationValidator {
    pub fn new(result: &ResultEnvelope, job: &JobEnvelope) -> Result<Self, JobError> {
        result.validate_for(job)?;
        let (
            Task::Prepare { range, .. },
            JobResult::Prepared {
                replacement_count, ..
            },
        ) = (&job.task, &result.result)
        else {
            return Err(invalid());
        };
        Ok(Self {
            table: job.table.clone(),
            range: range.clone(),
            lower: range.lower.clone(),
            declared: replacement_count.unwrap_or(0),
            seen: 0,
            rows: 0,
            payload_bytes: 0,
            encoded_bytes: 0,
            failed: false,
        })
    }
    /// A rejected record permanently invalidates this sequence.
    pub fn push(&mut self, part: &PartMeta) -> Result<(), JobError> {
        check(!self.failed)?;
        self.failed = true;
        check(self.seen < self.declared)?;
        part.validate(&self.table)?;
        check(part.range.lower == self.lower)?;
        let seen = self.seen.checked_add(1).ok_or_else(invalid)?;
        check(if seen == self.declared {
            part.range.upper == self.range.upper
        } else {
            part.range.upper.is_some()
        })?;
        // Reject crossing a finite input bound before accepting further records.
        if let (Some(upper), Some(end)) = (&part.range.upper, &self.range.upper) {
            let remaining = KeyRange {
                lower: Some(upper.clone()),
                upper: Some(end.clone()),
            };
            if seen < self.declared {
                remaining
                    .validate(self.table.key_type())
                    .map_err(|_| invalid())?;
            }
        }
        let rows = self.rows.checked_add(part.row_count).ok_or_else(invalid)?;
        let payload = self
            .payload_bytes
            .checked_add(part.payload_bytes)
            .ok_or_else(invalid)?;
        let encoded = self
            .encoded_bytes
            .checked_add(part.byte_size)
            .ok_or_else(invalid)?;
        check(rows <= MAX_PREPARATION_ROWS as u64)?;
        self.seen = seen;
        self.rows = rows;
        self.payload_bytes = payload;
        self.encoded_bytes = encoded;
        self.lower = part.range.upper.clone();
        self.failed = false;
        Ok(())
    }
    pub fn finish(self) -> Result<(), JobError> {
        check(
            !self.failed
                && self.seen == self.declared
                && (self.declared == 0 || self.lower == self.range.upper),
        )
    }
}

/// Checks an already decoded Get array, including its serialized escaped size.
/// The framing layer must still enforce actual stream lengths and a terminal record.
/// Returns JSON-array bytes without allocating a second serialized row buffer.
pub(super) fn row_payload_bound(job: &JobEnvelope, rows: usize, physical: u64) -> usize {
    let physical = physical as usize;
    if job.snapshot.table_capture.is_none() {
        return physical;
    }
    // A logical row can add missing nullable fields with zero value bytes.
    // The pinned physical byte count still bounds all non-null value bytes.
    let fields = job
        .retained_rows_table()
        .schema
        .keys()
        .map(|name| 8 + name.len())
        .sum::<usize>();
    physical
        .saturating_add(rows.saturating_mul(fields))
        .min(MAX_DECODED_PARTITION_BYTES)
}

pub fn validate_get_rows(
    result: &ResultEnvelope,
    job: &JobEnvelope,
    rows: &[Row],
) -> Result<usize, JobError> {
    result.validate_for(job)?;
    let (
        Task::Get { key, .. },
        JobResult::Get {
            source_payload_bytes,
            found,
            ..
        },
    ) = (&job.task, &result.result)
    else {
        return Err(invalid());
    };
    check(rows.len() == usize::from(*found))?;
    let payload = crate::snapshot::validate_rows(&job.table, rows).map_err(|_| invalid())?;
    check(payload <= row_payload_bound(job, rows.len(), *source_payload_bytes))?;
    if let Some(row) = rows.first() {
        check(match (&row[&job.table.key], key) {
            (protocol::Scalar::Int64(a), Key::Int64(b)) => a == b,
            (protocol::Scalar::Utf8(a), Key::Utf8(b)) => a == b,
            _ => false,
        })?;
    }
    counted_size(rows, MAX_INTERNAL_ROW_BYTES)
}

/// DTO decoding for a bounded in-memory Get array, not a transport/frame reader.
/// A future incremental reader must preserve these scalar and duplicate-field rules.
pub fn parse_get_rows(
    bytes: &[u8],
    result: &ResultEnvelope,
    job: &JobEnvelope,
) -> Result<Vec<Row>, JobError> {
    check(bytes.len() <= MAX_INTERNAL_ROW_BYTES)?;
    struct StrictRow(Row);
    impl<'de> Deserialize<'de> for StrictRow {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            struct Fields;
            impl<'de> serde::de::Visitor<'de> for Fields {
                type Value = StrictRow;
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("row object")
                }
                fn visit_map<M: serde::de::MapAccess<'de>>(
                    self,
                    mut map: M,
                ) -> Result<StrictRow, M::Error> {
                    let mut row = Row::new();
                    while let Some((key, value)) = map.next_entry()? {
                        if row.insert(key, value).is_some() {
                            return Err(serde::de::Error::custom("duplicate row field"));
                        }
                    }
                    Ok(StrictRow(row))
                }
            }
            d.deserialize_map(Fields)
        }
    }
    struct Rows;
    impl<'de> serde::de::Visitor<'de> for Rows {
        type Value = Vec<Row>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("zero or one row")
        }
        fn visit_seq<S: serde::de::SeqAccess<'de>>(self, mut seq: S) -> Result<Vec<Row>, S::Error> {
            let row = seq.next_element::<StrictRow>()?;
            if seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                return Err(serde::de::Error::custom("too many Get rows"));
            }
            Ok(row.into_iter().map(|r| r.0).collect())
        }
    }
    let mut d = serde_json::Deserializer::from_slice(bytes);
    let rows = serde::Deserializer::deserialize_seq(&mut d, Rows).map_err(|_| invalid())?;
    d.end().map_err(|_| invalid())?;
    validate_get_rows(result, job, &rows)?;
    Ok(rows)
}

fn counted_size<T: Serialize + ?Sized>(value: &T, limit: usize) -> Result<usize, JobError> {
    struct Counter {
        size: usize,
        limit: usize,
    }
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit - self.size {
                return Err(std::io::Error::other("JSON limit"));
            }
            self.size += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter { size: 0, limit };
    serde_json::to_writer(&mut counter, value).map_err(|_| invalid())?;
    Ok(counter.size)
}

#[cfg(test)]
mod queue_binding_tests {
    use super::*;
    use crate::{
        request_queue::{QueueLimits, RequestQueue},
        storage::CatalogFence,
    };
    fn fixture() -> (
        JobEnvelope,
        crate::request_queue::RequestRecord,
        CatalogFence,
    ) {
        let member = Uuid::from_u128(10);
        let run = Uuid::from_u128(20);
        let id = Uuid::from_u128(1);
        let body = serde_json::to_vec(
            &serde_json::json!({"request_id":id,"operation":"table.list","payload":{}}),
        )
        .unwrap();
        let mut queue = RequestQueue::new(
            run,
            2,
            3,
            QueueLimits {
                max_pending_requests: 10,
                max_queue_bytes_per_replica: 1 << 20,
                max_retained_result_bytes_per_worker: 1 << 20,
                result_retention_ms: 1000,
            },
            [member].into_iter().collect(),
        )
        .unwrap();
        let proposed = queue.propose(body, 0).unwrap();
        let record = queue
            .acknowledge_version(id, proposed.version, member)
            .unwrap();
        let table:TableDescriptor=serde_json::from_value(serde_json::json!({"id":Uuid::from_u128(4),"name":"items","schema":{"id":"int64"},"key":"id","format":"parquet"})).unwrap();
        let job = JobEnvelope {
            queue_binding: Some(QueueBinding {
                storage_digest: None,
                grant_digest: None,
                run_id: run,
                scheduler_term: 2,
                membership_revision: 3,
                sequence: record.sequence,
            }),
            version: 1,
            cluster_id: Uuid::from_u128(5),
            operation_id: id,
            job_id: Uuid::from_u128(6),
            attempt_id: Uuid::from_u128(7),
            request_digest: record.digest.clone(),
            snapshot: Snapshot {
                catalog_revision: 1,
                catalog_commit_id: Uuid::from_u128(8),
                catalog_etag: "token".into(),
                table_capture: None,
            },
            ordinal: 0,
            table,
            task: Task::Get {
                file: FileInput::Legacy {
                    object: format!(
                        "tables/{}/{}.parquet",
                        Uuid::from_u128(4),
                        Uuid::from_u128(9)
                    ),
                    row_count: 1,
                },
                key: Key::Int64(1),
            },
        };
        (
            job,
            record,
            CatalogFence {
                run_id: run,
                scheduler_term: 2,
            },
        )
    }
    #[test]
    fn indexed_job_binds_file_bytes_and_requires_the_captured_job_version() {
        let (mut job, _, _) = fixture();
        let file = PartitionFile {
            object: ObjectKey::partition(job.table.id, Uuid::from_u128(9), 0)
                .as_str()
                .into(),
            range: KeyRange {
                lower: Some(Key::Int64(0)),
                upper: None,
            },
            row_count: 1,
            byte_size: 4,
            payload_bytes: 26,
        };
        let root = ObjectHash::digest(b"root");
        let object = ObjectHash::digest(b"file");
        job.job_id = logical_job_id(job.table.id, root, file.range.lower.as_ref(), Some(object));
        job.snapshot.table_capture = Some(TableCapture {
            root,
            pin_id: Some(Uuid::from_u128(10)),
            object_sha256: Some(object),
        });
        job.table.column_ids.insert("id".into(), 1);
        job.task = Task::Get {
            file: file.into(),
            key: Key::Int64(1),
        };
        assert!(job.validate().is_err());
        job.version = CAPTURED_JOB_VERSION;
        let decoded = parse_job(&encode_job(&job).unwrap()).unwrap();
        assert_eq!(decoded, job);
        assert!(decoded.verify_file_bytes(b"file").is_ok());
        assert!(decoded.verify_file_bytes(b"fake").is_err());
        job.snapshot.table_capture.as_mut().unwrap().object_sha256 =
            Some(ObjectHash::digest(b"fake"));
        assert!(job.validate().is_err());
    }

    #[test]
    fn sl02_signed_binding_rejects_other_database_or_rotated_grant() {
        let (mut job, mut record, fence) = fixture();
        let context = |bucket: &str, access: &str| {
            serde_json::from_value(serde_json::json!({"version":1,"bucket":bucket,"region":"eu-west-1","prefix":"db/","credentials":{"access_key_id":access,"secret_access_key":"secret","session_token":null,"expires_at":null}})).unwrap()
        };
        record.context = Some(context("tenant-one", "accepted"));
        let (storage, grant) = record.binding_digests().unwrap();
        let binding = job.queue_binding.as_mut().unwrap();
        binding.storage_digest = storage;
        binding.grant_digest = grant;
        validate_queue_binding(&job, &record, fence).unwrap();
        record.context = Some(context("tenant-two", "accepted"));
        assert!(validate_queue_binding(&job, &record, fence).is_err());
        record.context = Some(context("tenant-one", "rotated"));
        assert!(validate_queue_binding(&job, &record, fence).is_err());
    }

    #[test]
    fn r05_native_jobs_reject_missing_stale_and_cross_bound_queue_identity() {
        let (job, record, fence) = fixture();
        validate_queue_binding(&job, &record, fence).unwrap();
        let mut missing = job.clone();
        missing.queue_binding = None;
        assert!(validate_queue_binding(&missing, &record, fence).is_err());
        assert!(
            !String::from_utf8(encode_job(&missing).unwrap())
                .unwrap()
                .contains("queue_binding"),
            "direct legacy codec bytes omit the optional extension"
        );
        for index in 0..7 {
            let mut changed = job.clone();
            let binding = changed.queue_binding.as_mut().unwrap();
            match index {
                0 => binding.run_id = Uuid::from_u128(99),
                1 => binding.scheduler_term += 1,
                2 => binding.membership_revision += 1,
                3 => binding.sequence += 1,
                4 => changed.request_digest = "a".repeat(64),
                5 => changed.operation_id = Uuid::from_u128(99),
                6 => binding.sequence = 0,
                _ => unreachable!(),
            }
            assert!(
                validate_queue_binding(&changed, &record, fence).is_err(),
                "changed field {index}"
            );
        }
        assert!(
            validate_queue_binding(
                &job,
                &record,
                CatalogFence {
                    run_id: fence.run_id,
                    scheduler_term: fence.scheduler_term + 1
                }
            )
            .is_err()
        );
        let mut unaccepted = record.clone();
        unaccepted.accepted = false;
        assert!(validate_queue_binding(&job, &unaccepted, fence).is_err());
        let mut terminal = record;
        terminal.state = crate::request_queue::RequestState::Succeeded;
        assert!(validate_queue_binding(&job, &terminal, fence).is_err());
        let roundtrip = parse_job(&encode_job(&job).unwrap()).unwrap();
        assert_eq!(roundtrip.queue_binding, job.queue_binding);
    }
    #[tokio::test]
    async fn c05_same_uuid_prefix_uses_distinct_native_request_shares() {
        use std::{
            future::Future,
            task::{Context, Poll, Waker},
        };
        let (mut first, _, _) = fixture();
        let mut second = first.clone();
        second.operation_id = Uuid::from_u128(2);
        first.queue_binding.as_mut().unwrap().sequence = 41;
        second.queue_binding.as_mut().unwrap().sequence = 42;
        assert_eq!(
            &first.operation_id.as_bytes()[..8],
            &second.operation_id.as_bytes()[..8]
        );
        assert_ne!(first.scheduler_request_id(), second.scheduler_request_id());
        let scheduler = crate::scheduling::ResourceScheduler::new(vec![(
            0,
            crate::config::WorkerResources {
                max_threads: 1,
                memory_limit_bytes: 1000,
                task_memory_limit_bytes: 900,
                control_memory_reserve_bytes: 100,
            },
        )])
        .unwrap();
        let active = scheduler
            .reserve(first.scheduler_request_id(), 1, 100)
            .await
            .unwrap();
        let mut retry = Box::pin(scheduler.reserve(first.scheduler_request_id(), 1, 100));
        let mut peer = Box::pin(scheduler.reserve(second.scheduler_request_id(), 1, 100));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(retry.as_mut().poll(&mut cx).is_pending());
        assert!(peer.as_mut().poll(&mut cx).is_pending());
        drop(active);
        assert!(retry.as_mut().poll(&mut cx).is_pending());
        let peer = match peer.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(grant)) => grant,
            _ => panic!("same-prefix peer must receive its fair turn"),
        };
        drop(peer);
        drop(retry.await.unwrap());
        assert_eq!(scheduler.usage(), vec![(0, 0, 0)]);
        first.queue_binding = None;
        second.queue_binding = None;
        assert_ne!(first.scheduler_request_id(), second.scheduler_request_id());
    }
}
