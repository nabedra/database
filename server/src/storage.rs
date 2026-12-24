//! Bounded object access and validated catalogs. The backend is a trusted adapter;
//! callers use Storage so every object key stays within its namespace.
use crate::protocol::MAX_CATALOG_BYTES;
pub mod backend;
pub mod context;
pub mod registry;
pub use backend::RuntimeStore;
mod control_decision;
mod decision;
mod decision_index;
#[cfg(feature = "olap")]
pub(crate) mod disk_cache;
mod history;
mod listing;
#[cfg(feature = "olap")]
mod loaded;
mod unused;
pub(crate) use unused::{KEPT_MS, Unused};
mod publication;
mod range_index;
mod table_control;
pub use control_decision::{ControlDecision, MAX_CONTROL_BODY_BYTES, MAX_CONTROL_DECISION_BYTES};
pub use decision::{CatalogFence, ClusterCatalog, Decision, MAX_DECISION_BYTES};
pub use decision_index::MAX_INDEX_PAGE_BYTES;
pub use history::{FenceTransition, HistoryBudget, HistoryLookup, LoadedClusterCatalog};
pub use listing::*;
pub use publication::{PreparedPublication, PublicationOutcome};
pub use range_index::*;
#[allow(
    unused_imports,
    reason = "Internal join storage API awaits its runtime caller"
)]
pub use table_control::*;
pub mod http;
mod manifest;
pub use http::HttpStore;
#[cfg(feature = "olap")]
#[cfg_attr(not(feature = "s3"), path = "storage/no_outside.rs")]
pub(crate) mod outside;
#[cfg(feature = "s3")]
pub mod s3;
pub use manifest::*;
#[cfg(feature = "s3")]
pub use s3::S3Store;
#[cfg(test)]
mod commit_protocol_tests;
#[cfg(test)]
mod contract_tests;
#[cfg(test)]
pub(crate) mod sim;
use std::{future::Future, pin::Pin};
use tokio::io::{AsyncRead, AsyncReadExt};
use uuid::Uuid;

mod clock;
mod common;
pub use clock::Clock;
#[cfg(feature = "s3")]
pub(crate) use clock::Sent;
#[cfg(feature = "olap")]
pub(crate) use clock::apart;
pub(crate) use clock::{CLOCK_MARGIN_MS, common_now_ms};
use common::safe_path;
pub use common::{Namespace, StorageError};
pub(crate) use common::{clock_wrong, is_final, pin_ended};

/// A jittered pause before CAS round `retry + 1` of a mutation (OLAP-9):
/// uniform in `[0, min(200 ms, 25 ms * 2^(retry - 1))]`.
pub fn cas_retry_delay(retry: u32) -> std::time::Duration {
    common::jitter(
        retry,
        std::time::Duration::from_millis(25),
        std::time::Duration::from_millis(200),
    )
}
/// Only canonical table objects and explicitly typed metadata can be addressed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectKey(String);
impl ObjectKey {
    pub fn catalog() -> Self {
        Self("catalog.json".into())
    }
    pub fn decision(id: Uuid) -> Self {
        Self(format!("decisions/{id}.json"))
    }
    /// An immutable decision index page, named by the SHA-256 of its bytes.
    pub fn decision_index_page(hash: &[u8; 32]) -> Self {
        Self(format!("decision-index/{}.bin", decision_index::hex(hash)))
    }
    pub fn control_decision(id: Uuid) -> Self {
        Self(format!("control-decisions/{id}.json"))
    }
    pub fn control() -> Self {
        Self("cluster/control.json".into())
    }
    /// Immutable record of a supervised cluster creation, written before its catalog.
    pub fn bootstrap() -> Self {
        Self("cluster/bootstrap.json".into())
    }
    /// The machines of a database and the tokens that let new ones in.
    pub fn machines() -> Self {
        Self("cluster/machines.json".into())
    }
    pub fn table_namespace() -> Self {
        Self::catalog()
    }
    pub(super) fn namespace_name_page(generation: Uuid, first: &str, hash: &ObjectHash) -> Self {
        Self(format!(
            "{}{generation}/{first}/{hash}.bin",
            listing::NAMESPACE_PAGES_PREFIX
        ))
    }
    pub(super) fn namespace_page_parts(path: &str) -> Option<(Uuid, &str, ObjectHash)> {
        let path = path.strip_prefix(listing::NAMESPACE_PAGES_PREFIX)?;
        let (generation, tail) = path.split_once('/')?;
        let epoch = Uuid::parse_str(generation).ok()?;
        if epoch.is_nil() || epoch.to_string() != generation {
            return None;
        }
        let (first, file) = tail.split_once('/')?;
        crate::protocol::validate_identifier(first).ok()?;
        let hash = decision_index::parse_hex(file.strip_suffix(".bin")?)?;
        Some((epoch, first, ObjectHash::from_bytes(hash)))
    }
    pub(super) fn namespace_pin(pin: Uuid) -> Self {
        Self(format!("{}{pin}.json", listing::NAMESPACE_PINS_PREFIX))
    }
    pub(super) fn namespace_cursor(cursor: Uuid) -> Self {
        Self(format!(
            "{}{cursor}.json",
            listing::NAMESPACE_CURSORS_PREFIX
        ))
    }
    pub fn table_head(table: Uuid) -> Self {
        Self(format!("table-control/heads/{table}.json"))
    }
    pub fn table_request(request: Uuid) -> Self {
        Self(format!("table-control/requests/{request}.json"))
    }
    pub(super) fn table_create(table: Uuid) -> Self {
        Self(format!("table-control/creates/{table}.json"))
    }
    pub(super) fn table_decision(table: Uuid, decision: Uuid) -> Self {
        Self(format!("table-control/decisions/{table}/{decision}.json"))
    }
    pub(super) fn table_decision_page(table: Uuid, hash: &[u8; 32]) -> Self {
        Self(format!(
            "table-control/decision-index/{table}/{}.bin",
            decision_index::hex(hash)
        ))
    }
    pub(super) fn table_pin(table: Uuid, pin: Uuid) -> Self {
        Self(format!("table-control/pins/{table}/{pin}.json"))
    }
    pub(super) fn table_pin_release(table: Uuid, pin: Uuid) -> Self {
        Self(format!("table-control/pin-releases/{table}/{pin}.json"))
    }
    pub(super) fn stream_pin_activity(table: Uuid, pin: Uuid) -> Self {
        Self(format!(
            "table-control/stream-pin-activity/{table}/{pin}.json"
        ))
    }
    pub fn range_index_page(table: Uuid, hash: &[u8; 32]) -> Self {
        Self(format!(
            "tables/{table}/index/{}",
            decision_index::hex(hash)
        ))
    }
    /// A list of the files that were loaded into a table, named by the SHA-256 of its bytes.
    pub fn loaded_files(table: Uuid, hash: &[u8; 32]) -> Self {
        Self(format!(
            "tables/{table}/loaded/{}",
            decision_index::hex(hash)
        ))
    }
    /// The digits of a sum of an index that is too large for its page. The same sum has the same name
    /// again, so these are only removed with their table.
    pub fn range_index_count(table: Uuid, hash: &[u8; 32]) -> Self {
        Self(format!(
            "tables/{table}/index-counts/{}",
            decision_index::hex(hash)
        ))
    }
    pub fn range_index_key(table: Uuid, hash: &[u8; 32]) -> Self {
        Self(format!(
            "tables/{table}/index-keys/{}",
            decision_index::hex(hash)
        ))
    }
    pub fn permits_match(&self) -> bool {
        self.0 == "catalog.json"
            || self.0 == "cluster/control.json"
            || self.0 == "cluster/bootstrap.json"
            || self.0 == "cluster/machines.json"
            || self.0.starts_with("table-control/heads/")
            // The leader that may make a change, and that the change was refused.
            || self.0.starts_with("table-control/requests/")
            || self.0.starts_with("table-control/stream-pin-activity/")
            || self.0.starts_with(listing::NAMESPACE_PINS_PREFIX)
    }
    pub fn snapshot(table_id: Uuid, commit_id: Uuid) -> Self {
        Self(format!("tables/{table_id}/{commit_id}.parquet"))
    }
    pub fn partition(table_id: Uuid, commit_id: Uuid, ordinal: u32) -> Self {
        Self(format!("tables/{table_id}/{commit_id}/{ordinal}.parquet"))
    }
    #[cfg(feature = "olap")]
    fn is_file_of_table(&self) -> bool {
        self.0.starts_with("tables/")
    }
    pub fn parse_partition(path: &str, table_id: Uuid) -> Result<Self, StorageError> {
        safe_path(path)?;
        let parts: Vec<_> = path.split('/').collect();
        if parts.len() != 4 || parts[0] != "tables" || parts[1] != table_id.to_string() {
            return Err(StorageError::InvalidPath);
        }
        let commit = Uuid::parse_str(parts[2]).map_err(|_| StorageError::InvalidPath)?;
        let ordinal = parts[3]
            .strip_suffix(".parquet")
            .and_then(|s| s.parse::<u32>().ok())
            .ok_or(StorageError::InvalidPath)?;
        let key = Self::partition(table_id, commit, ordinal);
        if key.0 != path {
            return Err(StorageError::InvalidPath);
        }
        Ok(key)
    }
    /// The shared relative-key guard used by Storage and the S3 adapter.
    pub fn parse_relative(path: &str) -> Result<Self, StorageError> {
        if path == "catalog.json" {
            return Ok(Self::catalog());
        }
        if path == "cluster/control.json" {
            return Ok(Self::control());
        }
        if path == "cluster/bootstrap.json" {
            return Ok(Self::bootstrap());
        }
        if path == "cluster/machines.json" {
            return Ok(Self::machines());
        }
        if let Some(hash) = path
            .strip_prefix("decision-index/")
            .and_then(|s| s.strip_suffix(".bin"))
        {
            let hash = decision_index::parse_hex(hash).ok_or(StorageError::InvalidPath)?;
            return Ok(Self::decision_index_page(&hash));
        }
        if path.starts_with(listing::NAMESPACE_PAGES_PREFIX) {
            let (generation, first, hash) =
                Self::namespace_page_parts(path).ok_or(StorageError::InvalidPath)?;
            return Ok(Self::namespace_name_page(generation, first, &hash));
        }
        for (prefix, constructor) in [
            ("decisions/", Self::decision as fn(Uuid) -> Self),
            ("control-decisions/", Self::control_decision),
            ("table-control/heads/", Self::table_head),
            ("table-control/requests/", Self::table_request),
            ("table-control/creates/", Self::table_create),
            (listing::NAMESPACE_PINS_PREFIX, Self::namespace_pin),
            (listing::NAMESPACE_CURSORS_PREFIX, Self::namespace_cursor),
        ] {
            if let Some(id) = path
                .strip_prefix(prefix)
                .and_then(|s| s.strip_suffix(".json"))
            {
                let id = Uuid::parse_str(id).map_err(|_| StorageError::InvalidPath)?;
                let key = constructor(id);
                return if !id.is_nil() && key.0 == path {
                    Ok(key)
                } else {
                    Err(StorageError::InvalidPath)
                };
            }
        }
        if let Some(rest) = path.strip_prefix("table-control/") {
            let (kind, rest) = rest.split_once('/').ok_or(StorageError::InvalidPath)?;
            let (table, leaf) = rest.split_once('/').ok_or(StorageError::InvalidPath)?;
            let table = Uuid::parse_str(table).map_err(|_| StorageError::InvalidPath)?;
            let key = if kind == "decision-index" {
                let hash = leaf
                    .strip_suffix(".bin")
                    .and_then(decision_index::parse_hex)
                    .ok_or(StorageError::InvalidPath)?;
                Self::table_decision_page(table, &hash)
            } else {
                let leaf = leaf
                    .strip_suffix(".json")
                    .ok_or(StorageError::InvalidPath)?;
                let leaf = Uuid::parse_str(leaf).map_err(|_| StorageError::InvalidPath)?;
                match kind {
                    "decisions" => Self::table_decision(table, leaf),
                    "pins" => Self::table_pin(table, leaf),
                    "pin-releases" => Self::table_pin_release(table, leaf),
                    "stream-pin-activity" => Self::stream_pin_activity(table, leaf),
                    _ => return Err(StorageError::InvalidPath),
                }
            };
            return (key.as_str() == path)
                .then_some(key)
                .ok_or(StorageError::InvalidPath);
        }
        let id = path
            .split('/')
            .nth(1)
            .and_then(|s| Uuid::parse_str(s).ok())
            .ok_or(StorageError::InvalidPath)?;
        Self::parse_snapshot(path, id)
            .or_else(|_| Self::parse_partition(path, id))
            .or_else(|_| Self::parse_range_key(path))
    }
    fn parse_range_key(path: &str) -> Result<Self, StorageError> {
        let path_parts = path
            .strip_prefix("tables/")
            .ok_or(StorageError::InvalidPath)?;
        let (table, rest) = path_parts
            .split_once('/')
            .ok_or(StorageError::InvalidPath)?;
        let table = Uuid::parse_str(table).map_err(|_| StorageError::InvalidPath)?;
        let (kind, hash) = rest.split_once('/').ok_or(StorageError::InvalidPath)?;
        let hash = decision_index::parse_hex(hash).ok_or(StorageError::InvalidPath)?;
        let key = match kind {
            "index" => Self::range_index_page(table, &hash),
            "index-counts" => Self::range_index_count(table, &hash),
            "index-keys" => Self::range_index_key(table, &hash),
            "loaded" => Self::loaded_files(table, &hash),
            _ => return Err(StorageError::InvalidPath),
        };
        (key.as_str() == path)
            .then_some(key)
            .ok_or(StorageError::InvalidPath)
    }
    pub fn parse_snapshot(path: &str, table_id: Uuid) -> Result<Self, StorageError> {
        safe_path(path)?;
        let parts: Vec<_> = path.split('/').collect();
        if parts.len() != 3 || parts[0] != "tables" || parts[1] != table_id.to_string() {
            return Err(StorageError::InvalidPath);
        }
        let commit = parts[2]
            .strip_suffix(".parquet")
            .and_then(|s| Uuid::parse_str(s).ok())
            .ok_or(StorageError::InvalidPath)?;
        let key = Self::snapshot(table_id, commit);
        if key.0 != path {
            return Err(StorageError::InvalidPath);
        }
        Ok(key)
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
#[derive(Debug, Clone, Copy)]
pub enum WriteCondition<'a> {
    Create,
    Match(&'a str),
}
/// One complete object representation and its opaque conditional-write version.
/// Readers must report truncated/failed transfers as I/O errors, never clean EOF.
pub struct Download {
    pub body: Pin<Box<dyn AsyncRead + Send>>,
    pub etag: String,
}
impl Download {
    pub fn new(reader: impl AsyncRead + Send + 'static, etag: String) -> Self {
        Self {
            body: Box::pin(reader),
            etag,
        }
    }
    /// Construct a complete in-memory download, useful for embedded backends and fakes.
    pub fn from_bytes(bytes: Vec<u8>, etag: String) -> Self {
        Self::new(std::io::Cursor::new(bytes), etag)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Object {
    pub bytes: Vec<u8>,
    pub etag: String,
}

/// A sanitized failure while checking permission to read an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectAccessError {
    Denied,
    Storage(StorageError),
}
impl ObjectAccessError {
    pub(crate) fn into_storage_error(self) -> StorageError {
        match self {
            Self::Denied => StorageError::Unavailable,
            Self::Storage(error) => error,
        }
    }
}
impl From<StorageError> for ObjectAccessError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

/// Trusted backend contract. GET is linearizable and returns a complete object
/// with a nonempty version for that same representation. NotFound means definite
/// absence; incomplete reads must fail rather than return a successful prefix.
///
/// Create atomically succeeds only for an absent key; Match atomically succeeds
/// only for the supplied current version. Success means durable bytes and a
/// nonempty version. Content-based ETags can repeat for identical bytes, so
/// callers that need to prevent ABA must write unique content at each revision.
/// A stale version returns Conflict without applying the write. A missing key
/// can produce a different refusal. A write that may have applied must return
/// Ambiguous on failure. Adapters must never automatically retry PUT. Callers
/// reconcile possibly applied writes.
///
/// Keys are already namespace-qualified by Storage; there is no per-call bucket.
/// Storage additionally enforces immutable snapshots and namespace validation.
pub trait ObjectStore: Send + Sync {
    /// What the answers of the store say about the clock of this machine.
    fn clock(&self) -> Option<&Clock> {
        None
    }
    fn get(&self, key: &str) -> impl Future<Output = Result<Download, StorageError>> + Send;
    /// The same with only these bytes of the object. One that can't ask for them reads those before
    /// and drops them.
    fn get_range(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> impl Future<Output = Result<Download, StorageError>> + Send {
        async move {
            let Download { mut body, etag } = self.get(key).await?;
            let mut before = (&mut body).take(range.start);
            let dropped = tokio::io::copy(&mut before, &mut tokio::io::sink())
                .await
                .map_err(|_| StorageError::Unavailable)?;
            if dropped != range.start {
                return Err(StorageError::Unavailable);
            }
            let body = Box::pin(body.take(range.end - range.start));
            Ok(Download { body, etag })
        }
    }
    /// Establish GET permission by opening the object and dropping its body.
    /// Backends can report an explicit denial when they know the response status.
    fn authorize_get(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<(), ObjectAccessError>> + Send {
        async move {
            self.get(key)
                .await
                .map(drop)
                .map_err(ObjectAccessError::Storage)
        }
    }
    fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> impl Future<Output = Result<String, StorageError>> + Send;

    /// A strictly ordered key page beginning after the supplied full key.
    fn list_keys(
        &self,
        _prefix: &str,
        _after: Option<&str>,
        _limit: usize,
    ) -> impl Future<Output = Result<KeyPage, StorageError>> + Send {
        async { Err(StorageError::Unavailable) }
    }
    /// List actual versions, including delete markers and unversioned null
    /// versions. Order by key, with the current version first for each key.
    fn list_versions(
        &self,
        _prefix: &str,
        _cursor: Option<&VersionCursor>,
        _limit: usize,
    ) -> impl Future<Output = Result<VersionPage, StorageError>> + Send {
        async { Err(StorageError::Unavailable) }
    }

    /// Idempotent removal of the exact key/version, without making a delete marker.
    fn delete_version(
        &self,
        _key: &str,
        _version_id: &str,
    ) -> impl Future<Output = Result<(), StorageError>> + Send {
        async { Err(StorageError::Unavailable) }
    }

    /// Delete one bounded page. An error can leave any subset already removed.
    fn delete_versions(
        &self,
        versions: &[ObjectVersion],
    ) -> impl Future<Output = Result<(), StorageError>> + Send {
        async move {
            listing::validate_limit(versions.len())?;
            for version in versions {
                self.delete_version(&version.key, &version.version_id)
                    .await?;
            }
            Ok(())
        }
    }
}

/// What is taken of a download at once.
const READ_BYTES: usize = 64 << 10;

/// The bytes of a download, up to a limit.
pub(crate) async fn collect(
    mut download: Download,
    max_bytes: usize,
) -> Result<Object, StorageError> {
    let mut bytes = Vec::new();
    // Keep the scratch buffer out of the future embedded in each caller.
    let mut chunk = vec![0_u8; READ_BYTES.min(max_bytes.saturating_add(1))];
    loop {
        // Probe at most one byte beyond the remaining budget to detect excess
        // without buffering an unbounded body, including when max_bytes is zero.
        let capacity = chunk
            .len()
            .min(max_bytes.saturating_sub(bytes.len()).saturating_add(1));
        let read = download
            .body
            .read(&mut chunk[..capacity])
            .await
            .map_err(|_| StorageError::Unavailable)?;
        if read == 0 {
            break;
        }
        if read > max_bytes.saturating_sub(bytes.len()) {
            return Err(StorageError::LimitExceeded);
        }
        bytes.extend_from_slice(&chunk[..read]);
    }
    Ok(Object {
        bytes,
        etag: download.etag,
    })
}

pub struct Storage<B> {
    /// Shared with the handles that follow the pins of a query.
    backend: std::sync::Arc<B>,
    namespace: Namespace,
    index_cache: decision_index::PageCache,
    name_stage_witnesses: table_control::NameStageWitnesses,
    leases: table_control::PinLeases,
    /// Where parts of files stay on this machine, and what tells this bucket from others there.
    #[cfg(feature = "olap")]
    disk: Option<(std::sync::Arc<disk_cache::DiskCache>, std::sync::Arc<str>)>,
}

impl<B: ObjectStore> Storage<B> {
    pub fn new(backend: B, namespace: Namespace) -> Self {
        Self {
            backend: std::sync::Arc::new(backend),
            namespace,
            index_cache: Default::default(),
            name_stage_witnesses: Default::default(),
            leases: Default::default(),
            #[cfg(feature = "olap")]
            disk: None,
        }
    }
    /// Keeps the files that are read on this disk. `bucket` is another text for every bucket and prefix.
    #[cfg(feature = "olap")]
    pub(crate) fn with_disk(
        mut self,
        disk: Option<std::sync::Arc<disk_cache::DiskCache>>,
        bucket: &str,
    ) -> Self {
        self.disk = disk.map(|disk| (disk, bucket.into()));
        self
    }
    #[cfg(any(test, feature = "s3"))]
    pub(crate) fn namespace(&self) -> &Namespace {
        &self.namespace
    }
    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// Exactly these bytes of an object.
    pub async fn read_range(
        &self,
        key: &ObjectKey,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<u8>, StorageError> {
        ObjectKey::parse_relative(key.as_str())?;
        self.check_lease(key).await?;
        let path = format!("{}{}", self.namespace.as_str(), key.0);
        let size =
            usize::try_from(range.end - range.start).map_err(|_| StorageError::LimitExceeded)?;
        let read = async { collect(self.backend.get_range(&path, range).await?, size).await };
        let bytes = read
            .await
            .map_err(|error| self.lease_error(key, error))?
            .bytes;
        if bytes.len() != size {
            return Err(StorageError::Unavailable);
        }
        Ok(bytes)
    }

    #[cfg(feature = "olap")]
    pub(crate) fn has_disk(&self) -> bool {
        self.disk.is_some()
    }

    /// A part of a file of a table, and how many bytes of it the bucket was asked for. These files never
    /// change, so what this machine has on its disk is right.
    #[cfg(feature = "olap")]
    pub(crate) async fn read_part(
        &self,
        key: &ObjectKey,
        range: std::ops::Range<u64>,
    ) -> Result<(bytes::Bytes, u64), StorageError> {
        let Some((disk, bucket)) = self.disk.as_ref().filter(|_| key.is_file_of_table()) else {
            let bytes = self.read_range(key, range).await?;
            let asked = bytes.len() as u64;
            return Ok((bytes.into(), asked));
        };
        self.check_lease(key).await?;
        let name = disk_cache::Name::new(bucket, key.as_str());
        let found = disk.read(name, range.clone()).await;
        let Some(missing) = found.missing else {
            return Ok((found.bytes.into(), 0));
        };
        let came = bytes::Bytes::from(self.read_range(key, missing.clone()).await?);
        disk.keep(name, missing.start, came.clone()).await;
        let asked = came.len() as u64;
        if missing == range {
            return Ok((came, asked));
        }
        let mut bytes = found.bytes;
        let from = (missing.start - range.start) as usize;
        bytes[from..from + came.len()].copy_from_slice(&came);
        Ok((bytes.into(), asked))
    }

    pub async fn read(&self, key: &ObjectKey, max_bytes: usize) -> Result<Object, StorageError> {
        ObjectKey::parse_relative(key.as_str())?;
        self.check_lease(key).await?;
        let path = format!("{}{}", self.namespace.as_str(), key.0);
        let read = async { collect(self.backend.get(&path).await?, max_bytes).await };
        read.await.map_err(|error| self.lease_error(key, error))
    }
    pub async fn put(
        &self,
        key: &ObjectKey,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        ObjectKey::parse_relative(key.as_str())?;
        if matches!(condition, WriteCondition::Match(etag) if etag.is_empty()) {
            return Err(StorageError::Configuration);
        }
        // Snapshots are immutable even if a caller accidentally requests replacement.
        if !key.permits_match() && matches!(condition, WriteCondition::Match(_)) {
            return Err(StorageError::InvalidPath);
        }
        self.backend
            .put(
                &format!("{}{}", self.namespace.as_str(), key.0),
                bytes,
                condition,
            )
            .await
    }
    pub async fn load_catalog(&self) -> Result<LoadedCatalog, StorageError> {
        let object = self.read(&ObjectKey::catalog(), MAX_CATALOG_BYTES).await?;
        let catalog = Catalog::decode(&object.bytes).or_else(|error| {
            #[derive(serde::Deserialize)]
            struct Version {
                format_version: u32,
            }
            if decision::object::<Version>(&object.bytes, MAX_CATALOG_BYTES)
                .is_ok_and(|version| (7..=TABLE_NAMESPACE_FORMAT).contains(&version.format_version))
            {
                Err(StorageError::UnsupportedCatalog)
            } else {
                Err(error)
            }
        })?;
        Ok(LoadedCatalog {
            catalog,
            etag: object.etag,
        })
    }
    pub async fn initialize_catalog(&self) -> Result<LoadedCatalog, StorageError> {
        match self.load_catalog().await {
            Ok(catalog) => return Ok(catalog),
            Err(StorageError::NotFound) => {}
            Err(error) => return Err(error),
        }
        let catalog = Catalog::empty();
        match self
            .put(
                &ObjectKey::catalog(),
                catalog.encode()?,
                WriteCondition::Create,
            )
            .await
        {
            Ok(etag) => Ok(LoadedCatalog { catalog, etag }),
            Err(StorageError::Conflict | StorageError::Ambiguous) => self.load_catalog().await,
            Err(error) => Err(error),
        }
    }
}
