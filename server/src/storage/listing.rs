//! Bounded and prefix-scoped maintenance operations.
use super::{Namespace, ObjectKey, ObjectStore, Storage, StorageError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use uuid::Uuid;

pub(super) const TABLES_PREFIX: &str = "tables/";
pub(super) const TABLE_HEAD_PREFIX: &str = "table-control/heads/";
pub(super) const NAMESPACE_PAGES_PREFIX: &str = "table-control/namespace-pages/";
pub(super) const NAMESPACE_PINS_PREFIX: &str = "table-control/namespace-pins/";
pub(super) const NAMESPACE_CURSORS_PREFIX: &str = "table-control/namespace-cursors/";

pub const MAX_LIST_PAGE: usize = 1000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyPage {
    /// Fully namespace-qualified and ordered.
    pub keys: Vec<String>,
    pub more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectVersion {
    pub key: String,
    pub version_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VersionCursor {
    pub key: String,
    /// Some providers can continue at a key boundary without a version marker.
    pub version_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VersionPage {
    /// Includes delete markers. Each entry has an explicit version ID.
    pub versions: Vec<ObjectVersion>,
    /// When each was written, in milliseconds since 1970. Empty when the store doesn't say.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub modified_ms: Vec<u64>,
    pub next: Option<VersionCursor>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableControlPage {
    pub table_ids: Vec<Uuid>,
    /// Exclusive cursor typed as a UUID to prevent crossing prefixes.
    pub next: Option<Uuid>,
}

pub(super) fn validate_limit(limit: usize) -> Result<(), StorageError> {
    if (1..=MAX_LIST_PAGE).contains(&limit) {
        Ok(())
    } else {
        Err(StorageError::LimitExceeded)
    }
}

pub(super) fn data_prefix(table: Uuid) -> String {
    format!("tables/{table}/")
}

pub(super) fn check_list_prefix(
    namespace: &Namespace,
    prefix: &str,
    versions: bool,
) -> Result<(), StorageError> {
    let relative = prefix
        .strip_prefix(namespace.as_str())
        .ok_or(StorageError::InvalidPath)?;
    if (!versions && relative == TABLE_HEAD_PREFIX)
        || versions && relative == TABLES_PREFIX
        || relative == NAMESPACE_PINS_PREFIX
        || versions && matches!(relative, NAMESPACE_PAGES_PREFIX | NAMESPACE_CURSORS_PREFIX)
    {
        return Ok(());
    }
    if versions && relative.starts_with(NAMESPACE_PINS_PREFIX) {
        return ObjectKey::parse_relative(relative).map(drop);
    }
    check_data_prefix(relative)
}

fn check_data_prefix(relative: &str) -> Result<(), StorageError> {
    let id = relative
        .strip_prefix("tables/")
        .and_then(|path| path.strip_suffix('/'))
        .and_then(|id| Uuid::parse_str(id).ok())
        .ok_or(StorageError::InvalidPath)?;
    if id.is_nil() || relative != data_prefix(id) {
        return Err(StorageError::InvalidPath);
    }
    Ok(())
}

pub(super) fn check_delete_version(
    namespace: &Namespace,
    key: &str,
    version: &str,
) -> Result<(), StorageError> {
    let relative = key
        .strip_prefix(namespace.as_str())
        .ok_or(StorageError::InvalidPath)?;
    if [
        NAMESPACE_PAGES_PREFIX,
        NAMESPACE_PINS_PREFIX,
        NAMESPACE_CURSORS_PREFIX,
    ]
    .into_iter()
    .any(|prefix| relative.starts_with(prefix))
    {
        if !valid_version(version) {
            return Err(StorageError::InvalidPath);
        }
        return ObjectKey::parse_relative(relative).map(drop);
    }
    let relative = relative
        .strip_prefix("tables/")
        .ok_or(StorageError::InvalidPath)?;
    let (id, suffix) = relative.split_once('/').ok_or(StorageError::InvalidPath)?;
    check_data_prefix(&format!("tables/{id}/"))?;
    if !valid_data_suffix(suffix) || !valid_version(version) {
        return Err(StorageError::InvalidPath);
    }
    Ok(())
}

fn valid_data_suffix(suffix: &str) -> bool {
    suffix.is_empty() || super::safe_path(suffix.strip_suffix('/').unwrap_or(suffix)).is_ok()
}

pub(super) fn valid_version(version: &str) -> bool {
    !version.is_empty() && version.len() <= 1024 && !version.chars().any(char::is_control)
}

pub(super) fn check_cursor(
    prefix: &str,
    cursor: Option<&VersionCursor>,
) -> Result<(), StorageError> {
    if let Some(cursor) = cursor
        && (cursor
            .key
            .strip_prefix(prefix)
            .is_none_or(|suffix| !valid_data_suffix(suffix))
            || cursor
                .version_id
                .as_deref()
                .is_some_and(|id| !valid_version(id)))
    {
        return Err(StorageError::InvalidPath);
    }
    Ok(())
}

pub(super) fn validate_version_page(
    prefix: &str,
    cursor: Option<&VersionCursor>,
    limit: usize,
    page: &VersionPage,
) -> Result<(), StorageError> {
    if page.versions.len() > limit
        || page.versions.is_empty() && page.next.is_some()
        || !page.modified_ms.is_empty() && page.modified_ms.len() != page.versions.len()
    {
        return Err(StorageError::InvalidCatalog);
    }
    check_cursor(prefix, page.next.as_ref()).map_err(|_| StorageError::InvalidCatalog)?;
    if page.next.is_some() && page.next.as_ref() == cursor {
        return Err(StorageError::InvalidCatalog);
    }
    let mut seen = BTreeSet::new();
    for version in &page.versions {
        if version
            .key
            .strip_prefix(prefix)
            .is_none_or(|suffix| !valid_data_suffix(suffix))
            || !valid_version(&version.version_id)
            || !seen.insert((&version.key, &version.version_id))
        {
            return Err(StorageError::InvalidCatalog);
        }
    }
    Ok(())
}

impl<B: ObjectStore> Storage<B> {
    pub async fn list_table_controls(
        &self,
        cursor: Option<Uuid>,
        limit: usize,
    ) -> Result<TableControlPage, StorageError> {
        validate_limit(limit)?;
        let ns = self.namespace.as_str();
        let prefix = format!("{ns}{TABLE_HEAD_PREFIX}");
        let after = cursor.map(|id| format!("{ns}{}", ObjectKey::table_head(id).as_str()));
        let page = self
            .backend
            .list_keys(&prefix, after.as_deref(), limit)
            .await?;
        if page.keys.len() > limit || page.keys.is_empty() && page.more {
            return Err(StorageError::InvalidCatalog);
        }
        let mut table_ids = Vec::with_capacity(page.keys.len());
        let mut previous = after.as_deref();
        for key in &page.keys {
            if previous.is_some_and(|prev| prev >= key.as_str()) {
                return Err(StorageError::InvalidCatalog);
            }
            let id = key
                .strip_prefix(&prefix)
                .and_then(|key| key.strip_suffix(".json"))
                .and_then(|id| Uuid::parse_str(id).ok())
                .ok_or(StorageError::InvalidCatalog)?;
            if id.is_nil() || key != &format!("{ns}{}", ObjectKey::table_head(id).as_str()) {
                return Err(StorageError::InvalidCatalog);
            }
            previous = Some(key);
            table_ids.push(id);
        }
        let next = if page.more {
            table_ids.last().copied()
        } else {
            None
        };
        Ok(TableControlPage { table_ids, next })
    }
}
