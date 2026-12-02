//! Immutable, content-addressed index for one table generation. A handle is
//! pinned to one head; all reads use the fences and summaries of that root.
use super::{
    IndexedShard, KeyRange, ObjectHash, ObjectKey, ObjectStore, RangeIndexHead, RangeIndexTotals,
    Storage, StorageError, WriteCondition,
};
use crate::protocol::{ColumnType, Key};
use std::{cmp::Ordering, sync::Arc};
use uuid::Uuid;

mod codec;
mod cursor;
mod keys;
mod write;

use codec::{Child, Leaf, Page};
pub use cursor::RangeIndexCursor;
use keys::{Bound, KeyView};

#[cfg(test)]
mod tests;

pub const MAX_RANGE_INDEX_PAGE_BYTES: usize = 64 * 1024;
const INVALID: StorageError = StorageError::InvalidCatalog;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocatedShard {
    /// Ordinal in the pinned root, including shards skipped by range pruning.
    pub ordinal: u64,
    pub shard: IndexedShard,
}

pub struct RangeIndex<'a, B> {
    io: IndexStore<'a, B>,
    head: RangeIndexHead,
    root: Arc<Page>,
}

struct IndexStore<'a, B> {
    storage: &'a Storage<B>,
    table_id: Uuid,
    key_type: ColumnType,
}

impl<B: ObjectStore> Storage<B> {
    /// Verify the root and retain it for point lookups or ordered traversal.
    pub async fn open_range_index(
        &self,
        table_id: Uuid,
        head: &RangeIndexHead,
        schema_key_type: ColumnType,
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
            height: head.height,
            totals: head.totals(),
        };
        let root = Arc::new(io.load(&node, &None).await?);
        if matches!(root.as_ref(), Page::Internal(children) if children.len() < 2) {
            return Err(INVALID);
        }
        Ok(RangeIndex {
            io,
            head: head.clone(),
            root,
        })
    }
}

impl<B: ObjectStore> RangeIndex<'_, B> {
    pub fn head(&self) -> &RangeIndexHead {
        &self.head
    }

    /// Find the owner of a point. Equality with a separator selects its right side.
    pub async fn route(&self, key: &Key) -> Result<Option<LocatedShard>, StorageError> {
        key.validate(self.io.key_type).map_err(|_| INVALID)?;
        let Some((ordinal, leaf)) = self.lookup(Seek::Key(key.into())).await? else {
            return Ok(None);
        };
        Ok(Some(leaf.resolve(&self.io, ordinal).await?))
    }

    /// Seek directly using subtree shard counts.
    pub async fn shard_at(&self, ordinal: u64) -> Result<Option<LocatedShard>, StorageError> {
        if ordinal >= self.head.shard_count {
            return Ok(None);
        }
        let (ordinal, leaf) = self.lookup(Seek::Ordinal(ordinal)).await?.ok_or(INVALID)?;
        Ok(Some(leaf.resolve(&self.io, ordinal).await?))
    }

    async fn lookup(&self, seek: Seek<'_>) -> Result<Option<(u64, Leaf)>, StorageError> {
        let mut page = self.root.clone();
        let mut ordinal = 0u64;
        let mut upper = None;
        loop {
            match page.as_ref() {
                Page::Leaf(entries) => {
                    if entries.is_empty() {
                        return Ok(None);
                    }
                    let index = match seek {
                        Seek::Key(key) => {
                            self.io
                                .predecessor(entries, key, |entry| &entry.lower)
                                .await?
                        }
                        Seek::Ordinal(target) => {
                            usize::try_from(target.checked_sub(ordinal).ok_or(INVALID)?)
                                .map_err(|_| INVALID)?
                        }
                    };
                    let entry = entries.get(index).ok_or(INVALID)?;
                    return Ok(Some((
                        ordinal.checked_add(index as u64).ok_or(INVALID)?,
                        entry.clone(),
                    )));
                }
                Page::Internal(children) => {
                    let child_index = match seek {
                        Seek::Key(key) => {
                            self.io
                                .predecessor(children, key, |child| &child.lower)
                                .await?
                        }
                        Seek::Ordinal(target) => {
                            let mut remaining = target.checked_sub(ordinal).ok_or(INVALID)?;
                            children
                                .iter()
                                .position(|child| {
                                    if remaining < child.totals.shard_count {
                                        return true;
                                    }
                                    remaining -= child.totals.shard_count;
                                    false
                                })
                                .ok_or(INVALID)?
                        }
                    };
                    for preceding in &children[..child_index] {
                        ordinal = ordinal
                            .checked_add(preceding.totals.shard_count)
                            .ok_or(INVALID)?;
                    }
                    upper = child_upper(children, child_index, &upper).clone();
                    page = Arc::new(self.io.load(&children[child_index], &upper).await?);
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Seek<'a> {
    Key(KeyView<'a>),
    Ordinal(u64),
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
        key: KeyView<'_>,
        lower: impl Fn(&T) -> &Bound,
    ) -> Result<usize, StorageError> {
        let mut first = 0;
        let mut end = entries.len();
        while first < end {
            let middle = first + (end - first) / 2;
            if let Some(bound) = lower(&entries[middle])
                && self.compare(bound.into(), key).await? == Ordering::Greater
            {
                end = middle;
            } else {
                first = middle + 1;
            }
        }
        first.checked_sub(1).ok_or(INVALID)
    }
}
