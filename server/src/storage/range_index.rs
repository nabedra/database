//! Immutable, content-addressed index for one table generation. A handle is
//! pinned to one head; all reads use the fences and summaries of that root.
use super::manifest::{StoredCount, StoredRangeIndexTotals};
use super::{
    IndexedShard, KeyRange, ObjectHash, ObjectKey, ObjectStore, RangeIndexHead, RangeIndexTotals,
    Storage, StorageError, WriteCondition,
};
use crate::{
    protocol::{ErrorCode, Key, KeyType, Outcome, ProtocolError},
    scheduling::{MemoryCharge, ResourceScheduler},
};
use nabedra_protocol::ExactCount;
use serde::{Deserialize, Serialize};
use std::{cmp::Ordering, collections::HashSet, sync::Arc};
use uuid::Uuid;

mod codec;
mod count;
mod cursor;
mod keys;
mod write;

use codec::{Child, Leaf, Page};
pub use cursor::RangeIndexCursor;
use keys::{Bound, Endpoint, INLINE_KEY_BYTES, KeyView, MAX_KEY_BYTES};

#[cfg(test)]
mod tests;

pub const MAX_RANGE_INDEX_PAGE_BYTES: usize = 64 * 1024;
const CACHED_PATH_PAGES: usize = 8;
const INVALID: StorageError = StorageError::InvalidCatalog;

pub(super) const MARK_BYTES: usize = 16;

/// Ends an object with a number that no other object has. Its name is the hash of its bytes, so a name
/// that was given up is never used again, and the object can be removed while others write.
pub(super) fn never_again(bytes: &mut Vec<u8>) {
    bytes.extend_from_slice(nabedra_rt::ids::uuid_v4().as_bytes());
}
pub(super) fn without_mark(bytes: &[u8]) -> Result<&[u8], StorageError> {
    let end = bytes.len().checked_sub(MARK_BYTES).ok_or(INVALID)?;
    Ok(&bytes[..end])
}

/// Retained decoded pages and space for loading the next page. A transactional
/// batch may retain both its restart path and its working path until it commits.
pub(crate) struct RangeIndexScratch {
    memory: MemoryCharge,
    cache_pages: usize,
    endpoints: EndpointBudget,
}

struct EndpointBudget {
    scheduler: ResourceScheduler,
    max_bytes: u64,
}

impl EndpointBudget {
    fn reserve(&self, bytes: u64) -> Result<Option<MemoryCharge>, StorageError> {
        if bytes == 0 {
            return Ok(None);
        }
        if bytes > self.max_bytes {
            return Err(StorageError::LimitExceeded);
        }
        self.scheduler
            .charge_memory(0, bytes)
            .map(Some)
            .map_err(|_| StorageError::Unavailable)
    }
}

impl RangeIndexScratch {
    const DECODED_PAGE_BYTES: u64 = 2 * MAX_RANGE_INDEX_PAGE_BYTES as u64;
    const READ_BYTES: u64 = 2 * MAX_RANGE_INDEX_PAGE_BYTES as u64;
    pub(crate) const MINIMUM_BYTES: u64 = Self::for_pages(1);
    pub(crate) const MAXIMUM_BYTES: u64 = Self::for_pages(CACHED_PATH_PAGES);

    const fn for_pages(pages: usize) -> u64 {
        (2 * pages as u64 + 2) * Self::DECODED_PAGE_BYTES + Self::READ_BYTES
    }

    pub(crate) fn reserve(
        scheduler: &ResourceScheduler,
        task_budget: u64,
        cache_path: bool,
    ) -> Result<Self, ProtocolError> {
        Self::reserve_with_headroom(scheduler, task_budget, cache_path, 0)
    }

    pub(crate) fn reserve_with_headroom(
        scheduler: &ResourceScheduler,
        task_budget: u64,
        cache_path: bool,
        headroom: u64,
    ) -> Result<Self, ProtocolError> {
        if task_budget < Self::MINIMUM_BYTES {
            return Err(ProtocolError::new(
                ErrorCode::LimitExceeded,
                "range index page needs more worker memory",
                Outcome::NotApplied,
            ));
        }
        let cache_budget = task_budget.min(Self::MAXIMUM_BYTES);
        let mut pages = if cache_path { CACHED_PATH_PAGES } else { 1 };
        while pages > 0 {
            let bytes = Self::for_pages(pages);
            if bytes <= cache_budget
                && let Ok(memory) = scheduler.charge_memory_with_headroom(0, bytes, headroom)
            {
                return Ok(Self {
                    memory,
                    cache_pages: pages,
                    endpoints: EndpointBudget {
                        scheduler: scheduler.clone(),
                        max_bytes: task_budget,
                    },
                });
            }
            pages /= 2;
        }
        Err(ProtocolError::new(
            ErrorCode::Overloaded,
            "range index page is waiting for worker memory",
            Outcome::NotApplied,
        ))
    }

    fn retain_root(&mut self, root: &Page) -> Result<(), StorageError> {
        if let Page::Leaf(entries) = root {
            let endpoints = entries.iter().flat_map(|leaf| [&leaf.lower, &leaf.upper]);
            let text_bytes = endpoints
                .filter_map(|bound| match bound {
                    Some(Endpoint::Text(text)) => Some(text.capacity()),
                    _ => None,
                })
                .sum::<usize>();
            let object_bytes = entries
                .iter()
                .map(|leaf| leaf.object.capacity())
                .sum::<usize>();
            let decoded = std::mem::size_of::<Page>()
                + entries.capacity() * std::mem::size_of::<Leaf>()
                + text_bytes
                + object_bytes;
            self.memory
                .shrink_to(decoded as u64 + MAX_RANGE_INDEX_PAGE_BYTES as u64)
                .map_err(|_| StorageError::LimitExceeded)?;
            self.cache_pages = 1;
        }
        Ok(())
    }
}

pub struct LocatedShard {
    pub shard: IndexedShard,
    pub lower_position: RangeIndexPosition,
    pub upper_position: Option<RangeIndexPosition>,
    endpoint_memory: Option<MemoryCharge>,
}

impl LocatedShard {
    pub(crate) fn endpoint_bytes(&self) -> u64 {
        external_key_bytes(self.shard.file.range.lower.as_ref())
            + external_key_bytes(self.shard.file.range.upper.as_ref())
    }

    pub(crate) fn into_parts(self) -> (IndexedShard, Option<MemoryCharge>) {
        (self.shard, self.endpoint_memory)
    }
}

impl std::fmt::Debug for LocatedShard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocatedShard")
            .field("shard", &self.shard)
            .field("lower_position", &self.lower_position)
            .field("upper_position", &self.upper_position)
            .finish()
    }
}

impl PartialEq for LocatedShard {
    fn eq(&self, other: &Self) -> bool {
        self.shard == other.shard
            && self.lower_position == other.lower_position
            && self.upper_position == other.upper_position
    }
}

impl Eq for LocatedShard {}

fn external_key_bytes(key: Option<&Key>) -> u64 {
    match key {
        Some(Key::Utf8(key)) if key.len() > INLINE_KEY_BYTES => key.len() as u64,
        _ => 0,
    }
}

/// A shard's lower fence within a separately authenticated snapshot. Long
/// UTF-8 endpoints use the same compact references as the range-index pages.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeIndexPosition {
    endpoint: Bound,
}

impl RangeIndexPosition {
    pub const fn first() -> Self {
        Self { endpoint: None }
    }

    fn validate(&self, key_type: KeyType) -> Result<(), StorageError> {
        match (&self.endpoint, key_type) {
            (None, _) | (Some(Endpoint::Int(_)), KeyType::Int64) => Ok(()),
            (Some(Endpoint::Text(key)), KeyType::Utf8) if key.len() <= INLINE_KEY_BYTES => Ok(()),
            (Some(Endpoint::External(reference)), KeyType::Utf8)
                if (INLINE_KEY_BYTES + 1..=MAX_KEY_BYTES).contains(&(reference.len as usize)) =>
            {
                Ok(())
            }
            _ => Err(INVALID),
        }
    }
}

pub struct RangeIndex<'a, B> {
    io: IndexStore<'a, B>,
    head: RangeIndexHead,
    root: Arc<Page>,
    scratch: Option<RangeIndexScratch>,
}

struct IndexStore<'a, B> {
    storage: &'a Storage<B>,
    table_id: Uuid,
    key_type: KeyType,
}

impl<B: ObjectStore> Storage<B> {
    /// Verify the root and retain it for point lookups or ordered traversal.
    pub async fn open_range_index(
        &self,
        table_id: Uuid,
        head: &RangeIndexHead,
        schema_key_type: KeyType,
    ) -> Result<RangeIndex<'_, B>, StorageError> {
        self.open_index(table_id, head, schema_key_type, None).await
    }

    pub(crate) async fn open_range_index_charged(
        &self,
        table_id: Uuid,
        head: &RangeIndexHead,
        schema_key_type: KeyType,
        scratch: RangeIndexScratch,
    ) -> Result<RangeIndex<'_, B>, StorageError> {
        self.open_index(table_id, head, schema_key_type, Some(scratch))
            .await
    }

    async fn open_index(
        &self,
        table_id: Uuid,
        head: &RangeIndexHead,
        schema_key_type: KeyType,
        mut scratch: Option<RangeIndexScratch>,
    ) -> Result<RangeIndex<'_, B>, StorageError> {
        head.validate(schema_key_type)?;
        let io = IndexStore {
            storage: self,
            table_id,
            key_type: schema_key_type,
        };
        let node = Child {
            lower: None,
            hash: head.root,
            totals: head.totals,
        };
        let root = Arc::new(io.load(&node, &None).await?);
        if matches!(root.as_ref(), Page::Internal(children) if children.len() < 2) {
            return Err(INVALID);
        }
        if let Some(scratch) = &mut scratch {
            scratch.retain_root(&root)?;
        }
        Ok(RangeIndex {
            io,
            head: head.clone(),
            root,
            scratch,
        })
    }
}

impl<B: ObjectStore> Storage<B> {
    /// Adds the names of all objects that an index is made of: its pages, its long keys and the files.
    /// What is there already was added by an index that shares it.
    pub(crate) async fn name_index_objects(
        &self,
        table_id: Uuid,
        head: &RangeIndexHead,
        names: &mut HashSet<String>,
    ) -> Result<(), StorageError> {
        let io = IndexStore {
            storage: self,
            table_id,
            key_type: head.key_type,
        };
        let root = Child {
            lower: None,
            hash: head.root,
            totals: head.totals,
        };
        let mut left = vec![(root, None)];
        while let Some((child, upper)) = left.pop() {
            let key = ObjectKey::range_index_page(table_id, child.hash.as_bytes());
            if !names.insert(key.as_str().into()) {
                continue;
            }
            match io.load(&child, &upper).await? {
                Page::Leaf(entries) => {
                    for entry in entries {
                        io.name_key(&entry.lower, names).await?;
                        io.name_key(&entry.upper, names).await?;
                        names.insert(entry.object);
                    }
                }
                Page::Internal(children) => {
                    for (index, child) in children.iter().enumerate() {
                        io.name_key(&child.lower, names).await?;
                        left.push((child.clone(), child_upper(&children, index, &upper).clone()));
                    }
                }
            }
        }
        Ok(())
    }
}

impl<B: ObjectStore> RangeIndex<'_, B> {
    fn endpoint_budget(&self) -> Option<&EndpointBudget> {
        self.scratch.as_ref().map(|scratch| &scratch.endpoints)
    }

    pub fn head(&self) -> &RangeIndexHead {
        &self.head
    }

    pub async fn totals(&self) -> Result<RangeIndexTotals, StorageError> {
        self.io.load_totals(&self.head.totals).await
    }

    /// Find the owner of a point. Equality with a separator selects its right side.
    pub async fn route(&self, key: &Key) -> Result<Option<LocatedShard>, StorageError> {
        key.validate(self.io.key_type).map_err(|_| INVALID)?;
        let Some((leaf, _)) = self.lookup(Seek::Key(key.into(), false)).await? else {
            return Ok(None);
        };
        Ok(Some(leaf.resolve(&self.io, self.endpoint_budget()).await?))
    }

    /// Route pending work without retaining decoded external endpoints.
    pub(crate) async fn route_bounds(
        &self,
        key: &Key,
    ) -> Result<Option<(RangeIndexPosition, Option<RangeIndexPosition>)>, StorageError> {
        key.validate(self.io.key_type).map_err(|_| INVALID)?;
        let Some((leaf, _)) = self.lookup(Seek::Key(key.into(), false)).await? else {
            return Ok(None);
        };
        Ok(Some((
            RangeIndexPosition {
                endpoint: leaf.lower,
            },
            leaf.upper.map(|endpoint| RangeIndexPosition {
                endpoint: Some(endpoint),
            }),
        )))
    }

    /// Check the exclusive upper fence while processing sorted request keys.
    pub(crate) async fn below_upper_bound(
        &self,
        key: &Key,
        upper: Option<&RangeIndexPosition>,
    ) -> Result<bool, StorageError> {
        match upper.and_then(|position| position.endpoint.as_ref()) {
            Some(upper) => Ok(self.io.compare(key.into(), upper.into()).await?.is_lt()),
            None => Ok(true),
        }
    }

    pub async fn first_shard(&self) -> Result<Option<LocatedShard>, StorageError> {
        match self.lookup(Seek::First).await? {
            Some((leaf, _)) => Ok(Some(leaf.resolve(&self.io, self.endpoint_budget()).await?)),
            None => Ok(None),
        }
    }

    /// Resolve a checkpoint only if its position is an exact shard fence in
    /// this pinned index.
    pub async fn at_position(
        &self,
        position: &RangeIndexPosition,
    ) -> Result<Option<LocatedShard>, StorageError> {
        let Some(leaf) = self.leaf_at_position(position).await? else {
            return Ok(None);
        };
        Ok(Some(leaf.resolve(&self.io, self.endpoint_budget()).await?))
    }

    pub(crate) fn retain_range_copy(
        &self,
        lower: Option<&Key>,
        upper: Option<&Key>,
    ) -> Result<Option<MemoryCharge>, StorageError> {
        let bytes = external_key_bytes(lower) + external_key_bytes(upper);
        self.endpoint_budget()
            .map_or(Ok(None), |budget| budget.reserve(bytes))
    }

    async fn leaf_at_position(
        &self,
        position: &RangeIndexPosition,
    ) -> Result<Option<Leaf>, StorageError> {
        position.validate(self.io.key_type)?;
        let seek = position
            .endpoint
            .as_ref()
            .map_or(Seek::First, |key| Seek::Key(key.into(), false));
        let Some((leaf, _)) = self.lookup(seek).await? else {
            return Ok(None);
        };
        if leaf.lower != position.endpoint {
            return Err(INVALID);
        }
        Ok(Some(leaf))
    }

    pub async fn compare_positions(
        &self,
        left: &RangeIndexPosition,
        right: &RangeIndexPosition,
    ) -> Result<Ordering, StorageError> {
        left.validate(self.io.key_type)?;
        right.validate(self.io.key_type)?;
        match (&left.endpoint, &right.endpoint) {
            (None, None) => Ok(Ordering::Equal),
            (None, Some(_)) => Ok(Ordering::Less),
            (Some(_), None) => Ok(Ordering::Greater),
            (Some(left), Some(right)) => self.io.compare(left.into(), right.into()).await,
        }
    }

    /// Find the shard immediately to the left of the supplied finite fence.
    pub async fn shard_before(&self, fence: &Key) -> Result<Option<LocatedShard>, StorageError> {
        fence.validate(self.io.key_type).map_err(|_| INVALID)?;
        let Some((leaf, _)) = self.lookup(Seek::Key(fence.into(), true)).await? else {
            return Ok(None);
        };
        self.io.check_same_bound(&leaf.upper, Some(fence)).await?;
        Ok(Some(leaf.resolve(&self.io, self.endpoint_budget()).await?))
    }

    /// Resolve an exact zero-based row rank into a shard and a shard-local offset.
    pub async fn seek_row(
        &self,
        row: &ExactCount,
    ) -> Result<Option<(LocatedShard, u64)>, StorageError> {
        let Some((leaf, offset)) = self.seek_row_leaf(row).await? else {
            return Ok(None);
        };
        Ok(Some((
            leaf.resolve(&self.io, self.endpoint_budget()).await?,
            offset,
        )))
    }

    pub async fn seek_row_position(
        &self,
        row: &ExactCount,
    ) -> Result<Option<(RangeIndexPosition, u64)>, StorageError> {
        Ok(self.seek_row_leaf(row).await?.map(|(leaf, offset)| {
            (
                RangeIndexPosition {
                    endpoint: leaf.lower,
                },
                offset,
            )
        }))
    }

    async fn seek_row_leaf(&self, row: &ExactCount) -> Result<Option<(Leaf, u64)>, StorageError> {
        if row >= &self.io.load_count(self.head.totals.row_count).await? {
            return Ok(None);
        }
        self.lookup(Seek::Row(row.clone()))
            .await?
            .ok_or(INVALID)
            .map(Some)
    }

    async fn lookup(&self, mut seek: Seek<'_>) -> Result<Option<(Leaf, u64)>, StorageError> {
        let mut page = self.root.clone();
        let mut upper = None;
        let mut path = HashSet::new();
        let mut hash = self.head.root;
        loop {
            match page.as_ref() {
                Page::Leaf(entries) => {
                    if entries.is_empty() {
                        return Ok(None);
                    }
                    let (index, offset) = match &mut seek {
                        Seek::First => (0, 0),
                        Seek::Key(key, strict) => {
                            let index = self
                                .io
                                .predecessor(entries, Some(*key), *strict, |entry| &entry.lower)
                                .await?;
                            (index, 0)
                        }
                        Seek::Row(remaining) => {
                            let mut found = None;
                            for (index, entry) in entries.iter().enumerate() {
                                if let Some(tail) = remaining.checked_sub(&entry.row_count.into()) {
                                    *remaining = tail;
                                } else {
                                    found = Some((index, remaining.as_u64().ok_or(INVALID)?));
                                    break;
                                }
                            }
                            found.ok_or(INVALID)?
                        }
                    };
                    return Ok(Some((entries.get(index).ok_or(INVALID)?.clone(), offset)));
                }
                Page::Internal(children) => {
                    if !path.insert(hash) {
                        return Err(INVALID);
                    }
                    let child_index = match &mut seek {
                        Seek::First => 0,
                        Seek::Key(key, strict) => {
                            self.io
                                .predecessor(children, Some(*key), *strict, |child| &child.lower)
                                .await?
                        }
                        Seek::Row(remaining) => {
                            let mut found = None;
                            for (index, child) in children.iter().enumerate() {
                                let rows = self.io.load_count(child.totals.row_count).await?;
                                if let Some(tail) = remaining.checked_sub(&rows) {
                                    *remaining = tail;
                                } else {
                                    found = Some(index);
                                    break;
                                }
                            }
                            found.ok_or(INVALID)?
                        }
                    };
                    let child = children.get(child_index).ok_or(INVALID)?;
                    hash = child.hash;
                    upper = child_upper(children, child_index, &upper).clone();
                    page = Arc::new(self.io.load(child, &upper).await?);
                }
            }
        }
    }
}

enum Seek<'a> {
    First,
    Key(KeyView<'a>, bool),
    Row(ExactCount),
}

fn child_upper<'a>(children: &'a [Child], index: usize, upper: &'a Bound) -> &'a Bound {
    children.get(index + 1).map_or(upper, |next| &next.lower)
}

impl<B: ObjectStore> IndexStore<'_, B> {
    async fn read_hashed(
        &self,
        key: &ObjectKey,
        hash: ObjectHash,
        max_bytes: usize,
    ) -> Result<Vec<u8>, StorageError> {
        let object = self
            .storage
            .read(key, max_bytes)
            .await
            .map_err(|error| match error {
                StorageError::NotFound | StorageError::LimitExceeded => INVALID,
                error => error,
            })?;
        if ObjectHash::digest(&object.bytes) != hash {
            return Err(INVALID);
        }
        Ok(object.bytes)
    }

    async fn put_hashed(
        &self,
        key: &ObjectKey,
        hash: ObjectHash,
        bytes: Vec<u8>,
        max_bytes: usize,
    ) -> Result<(), StorageError> {
        if bytes.len() > max_bytes {
            return Err(StorageError::LimitExceeded);
        }
        let write = self.storage.put(key, bytes, WriteCondition::Create).await;
        match write {
            Ok(etag) if !etag.is_empty() => Ok(()),
            Ok(_) | Err(StorageError::Conflict | StorageError::Ambiguous) => {
                match self.storage.read(key, max_bytes).await {
                    Ok(object) if ObjectHash::digest(&object.bytes) == hash => Ok(()),
                    Ok(_) | Err(StorageError::LimitExceeded) => Err(INVALID),
                    Err(StorageError::NotFound) => {
                        Err(write.err().unwrap_or(StorageError::Ambiguous))
                    }
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn load(&self, child: &Child, upper: &Bound) -> Result<Page, StorageError> {
        let key = ObjectKey::range_index_page(self.table_id, child.hash.as_bytes());
        let bytes = self
            .read_hashed(&key, child.hash, MAX_RANGE_INDEX_PAGE_BYTES)
            .await?;
        let page = Page::decode(&bytes, self.table_id, self.key_type)?;
        page.validate(self, child, upper).await?;
        Ok(page)
    }

    async fn predecessor<T>(
        &self,
        entries: &[T],
        key: Option<KeyView<'_>>,
        strict: bool,
        lower: impl Fn(&T) -> &Bound,
    ) -> Result<usize, StorageError> {
        let Some(key) = key else {
            return Ok(0);
        };
        let mut first = 0;
        let mut end = entries.len();
        while first < end {
            let middle = first + (end - first) / 2;
            let past = if let Some(bound) = lower(&entries[middle]) {
                let ordering = self.compare(bound.into(), key).await?;
                ordering.is_gt() || (strict && ordering.is_eq())
            } else {
                false
            };
            if past {
                end = middle;
            } else {
                first = middle + 1;
            }
        }
        first.checked_sub(1).ok_or(INVALID)
    }
}
