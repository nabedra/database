//! Versioned catalog wire compatibility and validated partition metadata.
use super::{ObjectKey, StorageError};
use crate::{
    partition_size::MAX_PARTITION_BYTES,
    protocol::{
        Key, KeyType, MAX_CATALOG_BYTES, MAX_DECODED_PAYLOAD_BYTES, MAX_TABLE_ROWS, Schema,
        TableDescriptor, TableFormat,
    },
};
use serde::{Deserialize, Serialize};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Catalog {
    pub format_version: u32,
    pub revision: u64,
    pub commit_id: Uuid,
    pub tables: BTreeMap<String, CatalogEntry>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogEntry {
    pub id: Uuid,
    #[serde(with = "stored_schema")]
    pub schema: Schema,
    pub key: String,
    pub format: TableFormat,
    pub data: TableData,
    pub row_count: u64,
}
impl CatalogEntry {
    pub fn legacy_snapshot(&self) -> Result<&str, StorageError> {
        match &self.data {
            TableData::Legacy { snapshot } => Ok(snapshot),
            TableData::Partitioned { .. } => Err(StorageError::InvalidCatalog),
        }
    }
    fn key_type(&self) -> Result<KeyType, StorageError> {
        self.schema
            .get(&self.key)
            .and_then(crate::protocol::ColumnType::key_type)
            .ok_or(StorageError::InvalidCatalog)
    }
    /// Metadata-only routing. Legacy entries have no partition manifest.
    pub fn route(&self, key: &Key) -> Result<Option<&PartitionFile>, StorageError> {
        let ty = self.key_type()?;
        key.validate(ty).map_err(|_| StorageError::InvalidCatalog)?;
        match &self.data {
            TableData::Legacy { .. } => Ok(None),
            TableData::Partitioned { files } => {
                for file in files {
                    if file.range.contains(key, ty)? {
                        return Ok(Some(file));
                    }
                }
                Ok(None)
            }
        }
    }

    pub fn descriptor(&self, name: &str) -> TableDescriptor {
        TableDescriptor {
            id: self.id,
            name: name.into(),
            schema: self.schema.clone(),
            key: self.key.clone(),
            format: self.format,
            nullable_columns: BTreeSet::new(),
            column_ids: BTreeMap::new(),
        }
    }
    pub fn snapshot_key(&self) -> Result<ObjectKey, StorageError> {
        ObjectKey::parse_snapshot(self.legacy_snapshot()?, self.id)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedCatalog {
    pub catalog: Catalog,
    pub etag: String,
}
impl Catalog {
    pub fn empty() -> Self {
        Self {
            format_version: 2,
            revision: 0,
            commit_id: Uuid::from_u128(0x6e894cb9_9b3b_47e5_a964_581df72d7e14),
            tables: BTreeMap::new(),
        }
    }
    pub fn validate(&self) -> Result<(), StorageError> {
        if !matches!(self.format_version, 1 | 2) {
            return Err(StorageError::UnsupportedCatalog);
        }
        let mut ids = BTreeSet::new();
        for (name, table) in &self.tables {
            table
                .descriptor(name)
                .validate()
                .map_err(|_| StorageError::InvalidCatalog)?;
            if !ids.insert(table.id)
                || table.row_count > MAX_TABLE_ROWS as u64
                || (self.format_version == 1 && !matches!(table.data, TableData::Legacy { .. }))
            {
                return Err(StorageError::InvalidCatalog);
            }
            table.validate_data()?;
        }
        Ok(())
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, StorageError> {
        if bytes.len() > MAX_CATALOG_BYTES {
            return Err(StorageError::LimitExceeded);
        }
        let value: serde_json::Value =
            serde_json::from_slice(bytes).map_err(|_| StorageError::InvalidCatalog)?;
        if !value.is_object() || !value.get("tables").is_some_and(|v| v.is_object()) {
            return Err(StorageError::InvalidCatalog);
        }
        for entry in value["tables"]
            .as_object()
            .ok_or(StorageError::InvalidCatalog)?
            .values()
        {
            if !entry.is_object() || !entry.get("schema").is_some_and(|v| v.is_object()) {
                return Err(StorageError::InvalidCatalog);
            }
            if let Some(data) = entry.get("data") {
                if !data.is_object() {
                    return Err(StorageError::InvalidCatalog);
                }
                if let Some(files) = data.get("files") {
                    let files = files.as_array().ok_or(StorageError::InvalidCatalog)?;
                    if files.iter().any(|file| {
                        !file.is_object()
                            || !file.get("range").is_some_and(|range| range.is_object())
                    }) {
                        return Err(StorageError::InvalidCatalog);
                    }
                }
            }
        }
        let catalog: Self =
            serde_json::from_slice(bytes).map_err(|_| StorageError::InvalidCatalog)?;
        catalog.validate()?;
        Ok(catalog)
    }
    pub fn encode(&self) -> Result<Vec<u8>, StorageError> {
        self.validate()?;
        let mut output = BoundedCatalogWriter(Vec::new());
        serde_json::to_writer(
            &mut output,
            &Self {
                format_version: 2,
                ..self.clone()
            },
        )
        .map_err(|_| StorageError::LimitExceeded)?;
        Ok(output.0)
    }
}

/// The columns of a table in this catalog, which only `export` still reads. Its types keep the names
/// that it was written with.
mod stored_schema {
    use super::{BTreeMap, Schema, unique_map};
    use crate::protocol::ColumnType;
    use serde::{Deserializer, Serializer, de::Error as _, ser::Error as _};

    const NAMES: [(&str, ColumnType); 4] = [
        ("utf8", ColumnType::Utf8),
        ("int64", ColumnType::Int64),
        ("float64", ColumnType::Float64),
        ("bool", ColumnType::Bool),
    ];

    pub fn serialize<S: Serializer>(schema: &Schema, serializer: S) -> Result<S::Ok, S::Error> {
        let columns = schema
            .iter()
            .map(|(name, ty)| {
                let known = NAMES.iter().find(|(_, known)| known == ty);
                known
                    .map(|(stored, _)| (name, *stored))
                    .ok_or_else(|| S::Error::custom("unknown column type"))
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?;
        serializer.collect_map(columns)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Schema, D::Error> {
        let columns: BTreeMap<String, String> = unique_map(deserializer)?;
        columns
            .into_iter()
            .map(|(name, stored)| {
                let known = NAMES.iter().find(|(known, _)| *known == stored);
                known
                    .map(|(_, ty)| (name, ty.clone()))
                    .ok_or_else(|| D::Error::custom("unknown column type"))
            })
            .collect()
    }
}

// Reject duplicate names rather than silently replacing metadata during decoding.
fn unique_map<'de, D, T>(deserializer: D) -> Result<BTreeMap<String, T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct Visitor<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Visitor<T> {
        type Value = BTreeMap<String, T>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an object with unique names")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut result = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, T>()? {
                if result.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom("duplicate name"));
                }
            }
            Ok(result)
        }
    }
    deserializer.deserialize_map(Visitor(std::marker::PhantomData))
}
struct BoundedCatalogWriter(Vec<u8>);
impl std::io::Write for BoundedCatalogWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_CATALOG_BYTES.saturating_sub(self.0.len()) {
            return Err(std::io::Error::other("catalog byte limit"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "layout", rename_all = "snake_case", deny_unknown_fields)]
pub enum TableData {
    Legacy { snapshot: String },
    Partitioned { files: Vec<PartitionFile> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionFile {
    pub object: String,
    pub range: KeyRange,
    pub row_count: u64,
    /// Actual length of the closed Parquet object, including its footer.
    pub byte_size: u64,
    /// Logical payload bytes in this shard at write time.
    pub payload_bytes: u64,
}

/// A SHA-256 digest with a canonical lowercase hexadecimal JSON representation.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ObjectHash([u8; 32]);

impl ObjectHash {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn digest(bytes: &[u8]) -> Self {
        Self(super::decision_index::page_hash(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl std::fmt::Display for ObjectHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl std::fmt::Debug for ObjectHash {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl Serialize for ObjectHash {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ObjectHash {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let hex = String::deserialize(deserializer)?;
        super::decision_index::parse_hex(&hex)
            .map(Self)
            .ok_or_else(|| serde::de::Error::custom("expected lowercase SHA-256"))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RangeIndexLayout {
    RangeIndexV2,
}

/// Immutable range-index root captured by a table head or reader pin.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeIndexHead {
    layout: RangeIndexLayout,
    pub root: ObjectHash,
    pub(super) totals: StoredRangeIndexTotals,
    pub key_type: KeyType,
}

impl RangeIndexHead {
    pub(super) fn new(root: ObjectHash, totals: StoredRangeIndexTotals, key_type: KeyType) -> Self {
        Self {
            layout: RangeIndexLayout::RangeIndexV2,
            root,
            totals,
            key_type,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.totals.shard_count == StoredCount::Inline(0)
    }

    /// Check head metadata against the authoritative schema. Opening the index
    /// additionally verifies the referenced root and its summary.
    pub fn validate(&self, schema_key_type: KeyType) -> Result<(), StorageError> {
        if self.key_type != schema_key_type || !self.totals.is_valid() {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum StoredCount {
    Inline(u64),
    Paged(ObjectHash),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredRangeIndexTotals {
    pub(super) shard_count: StoredCount,
    pub(super) row_count: StoredCount,
    pub(super) payload_bytes: StoredCount,
}

impl StoredRangeIndexTotals {
    pub(super) fn is_valid(&self) -> bool {
        use StoredCount::{Inline, Paged};

        match (self.shard_count, self.row_count, self.payload_bytes) {
            (Inline(0), rows, bytes) => rows == Inline(0) && bytes == Inline(0),
            (Inline(shards), Inline(rows), _) => rows >= shards,
            (Paged(_), Inline(_), _) => false,
            _ => true,
        }
    }
}

use nabedra_protocol::ExactCount;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RangeIndexTotals {
    pub shard_count: ExactCount,
    pub row_count: ExactCount,
    pub payload_bytes: ExactCount,
}

impl RangeIndexTotals {
    pub(super) fn add(&mut self, other: &Self) {
        self.shard_count += &other.shard_count;
        self.row_count += &other.row_count;
        self.payload_bytes += &other.payload_bytes;
    }
}

/// A shard's validated routing metadata and the digest of its Parquet object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedShard {
    pub file: PartitionFile,
    pub object_sha256: ObjectHash,
}

impl IndexedShard {
    pub fn totals(&self) -> RangeIndexTotals {
        RangeIndexTotals {
            shard_count: ExactCount::ONE,
            row_count: self.file.row_count.into(),
            payload_bytes: self.file.payload_bytes.into(),
        }
    }

    pub fn verify_bytes(&self, bytes: &[u8]) -> Result<(), StorageError> {
        if bytes.len() as u64 != self.file.byte_size
            || ObjectHash::digest(bytes) != self.object_sha256
        {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyRange {
    pub lower: Option<Key>,
    pub upper: Option<Key>,
}

fn compare(a: &Key, b: &Key) -> Result<Ordering, StorageError> {
    match (a, b) {
        (Key::Int64(a), Key::Int64(b)) => Ok(a.cmp(b)),
        (Key::Utf8(a), Key::Utf8(b)) => Ok(a.cmp(b)),
        _ => Err(StorageError::InvalidCatalog),
    }
}
impl KeyRange {
    pub fn validate(&self, ty: KeyType) -> Result<(), StorageError> {
        for bound in [&self.lower, &self.upper].into_iter().flatten() {
            bound
                .validate(ty)
                .map_err(|_| StorageError::InvalidCatalog)?;
        }
        if let (Some(lower), Some(upper)) = (&self.lower, &self.upper)
            && compare(lower, upper)? != Ordering::Less
        {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(())
    }
    /// Inclusive lower bound and exclusive upper bound, with schema type checks.
    pub fn contains(&self, key: &Key, ty: KeyType) -> Result<bool, StorageError> {
        self.validate(ty)?;
        key.validate(ty).map_err(|_| StorageError::InvalidCatalog)?;
        if let Some(lower) = &self.lower
            && compare(key, lower)? == Ordering::Less
        {
            return Ok(false);
        }
        if let Some(upper) = &self.upper
            && compare(key, upper)? != Ordering::Less
        {
            return Ok(false);
        }
        Ok(true)
    }
}
impl CatalogEntry {
    fn validate_data(&self) -> Result<(), StorageError> {
        let invalid = StorageError::InvalidCatalog;
        let TableData::Partitioned { files } = &self.data else {
            self.snapshot_key().map_err(|_| invalid)?;
            return Ok(());
        };
        let ty = self.key_type()?;
        let mut objects = BTreeSet::new();
        let mut rows = 0u64;
        let mut payload = 0u64;
        let mut previous_upper = None;
        for (index, file) in files.iter().enumerate() {
            ObjectKey::parse_partition(&file.object, self.id).map_err(|_| invalid)?;
            file.range.validate(ty)?;
            if !objects.insert(&file.object)
                || file.row_count == 0
                || file.byte_size == 0
                || file.byte_size > MAX_PARTITION_BYTES as u64
                || file.range.lower.as_ref() != previous_upper
                || (index + 1 < files.len() && file.range.upper.is_none())
            {
                return Err(invalid);
            }
            rows = rows.checked_add(file.row_count).ok_or(invalid)?;
            payload = payload.checked_add(file.payload_bytes).ok_or(invalid)?;
            if rows > MAX_TABLE_ROWS as u64 || payload > MAX_DECODED_PAYLOAD_BYTES as u64 {
                return Err(invalid);
            }
            previous_upper = file.range.upper.as_ref();
        }
        if previous_upper.is_some() || rows != self.row_count {
            return Err(invalid);
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireCatalog<T> {
    format_version: u32,
    revision: u64,
    commit_id: Uuid,
    #[serde(
        deserialize_with = "unique_map",
        bound(deserialize = "T: Deserialize<'de>")
    )]
    tables: BTreeMap<String, T>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyEntry {
    id: Uuid,
    #[serde(with = "stored_schema")]
    schema: Schema,
    key: String,
    format: TableFormat,
    snapshot: String,
    row_count: u64,
}
impl<'de> Deserialize<'de> for Catalog {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<serde_json::value::RawValue>::deserialize(d)?;
        let value: serde_json::Value =
            serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
        if value.get("format_version").and_then(|v| v.as_u64()) == Some(1) {
            let wire: WireCatalog<LegacyEntry> =
                serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
            Ok(Self {
                format_version: wire.format_version,
                revision: wire.revision,
                commit_id: wire.commit_id,
                tables: wire
                    .tables
                    .into_iter()
                    .map(|(name, e)| {
                        (
                            name,
                            CatalogEntry {
                                id: e.id,
                                schema: e.schema,
                                key: e.key,
                                format: e.format,
                                data: TableData::Legacy {
                                    snapshot: e.snapshot,
                                },
                                row_count: e.row_count,
                            },
                        )
                    })
                    .collect(),
            })
        } else {
            let wire: WireCatalog<CatalogEntry> =
                serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
            Ok(Self {
                format_version: wire.format_version,
                revision: wire.revision,
                commit_id: wire.commit_id,
                tables: wire.tables,
            })
        }
    }
}
