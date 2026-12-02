use super::{
    Bound, Child, INVALID, IndexStore, IndexedShard, Key, Leaf, MAX_RANGE_INDEX_PAGE_BYTES,
    ObjectHash, ObjectKey, ObjectStore, Page, RangeIndex, RangeIndexHead, RangeIndexTotals, Seek,
    Storage, StorageError, child_upper, codec::MAX_ENTRIES, keys::MAX_KEY_BYTES,
};
use crate::protocol::ColumnType;
use std::{cmp::Ordering, future::Future, ops::Range, pin::Pin};
use uuid::Uuid;

const LIMIT: StorageError = StorageError::LimitExceeded;

impl<B: ObjectStore> Storage<B> {
    /// Stage an initial index over a sorted, contiguous, full-domain manifest.
    /// The builder buffers one partial page per height.
    pub async fn build_range_index(
        &self,
        table_id: Uuid,
        key_type: ColumnType,
        shards: &[IndexedShard],
    ) -> Result<RangeIndexHead, StorageError> {
        if !matches!(key_type, ColumnType::Int64 | ColumnType::Utf8) {
            return Err(INVALID);
        }
        let io = IndexStore {
            storage: self,
            table_id,
            key_type,
        };
        io.validate_replacements(shards)?;
        if let (Some(first), Some(last)) = (shards.first(), shards.last())
            && (first.file.range.lower.is_some() || last.file.range.upper.is_some())
        {
            return Err(INVALID);
        }
        let mut replacement = Replacement {
            shards,
            lower: None,
            upper: None,
        };
        let mut levels = Vec::new();
        if shards.is_empty() {
            let root = io.write_page(Page::Leaf(Vec::new()), 0, None).await?;
            return Ok(io.head(root));
        }
        while !replacement.shards.is_empty() {
            let count = replacement.shards.len().min(MAX_ENTRIES);
            let mut leaves = Vec::with_capacity(count);
            for _ in 0..count {
                leaves.push(replacement.next(&io).await?);
            }
            let child = io.write_page(Page::Leaf(leaves), 0, None).await?;
            io.push_full_levels(&mut levels, child).await?;
        }
        // Flush the partial right edge in ascending height order.
        for height in 0..=usize::from(super::super::manifest::MAX_RANGE_INDEX_HEIGHT) {
            if levels.get(height).is_none_or(Vec::is_empty) {
                continue;
            }
            let mut children = std::mem::take(&mut levels[height]);
            if children.len() == 1 && levels[height + 1..].iter().all(Vec::is_empty) {
                return Ok(io.head(children.pop().ok_or(INVALID)?));
            }
            let child = io
                .write_page(Page::Internal(children), height as u8 + 1, None)
                .await?;
            io.push_full_levels(&mut levels, child).await?;
        }
        Err(LIMIT)
    }
}

impl<B: ObjectStore> RangeIndex<'_, B> {
    /// Stage a new root by replacing a contiguous span of shards. Replacements
    /// must preserve the span's outer fences. A deletion can include a neighbor
    /// and extend that shard's range without rewriting its Parquet object.
    ///
    /// The caller publishes this head under the CAS of the original snapshot.
    /// After a CAS conflict, reopen the winning root and compute the span again.
    pub async fn splice(
        &self,
        ordinals: Range<u64>,
        replacements: &[IndexedShard],
    ) -> Result<RangeIndexHead, StorageError> {
        if ordinals.start > ordinals.end || ordinals.end > self.head.shard_count {
            return Err(INVALID);
        }
        if ordinals.is_empty() && replacements.is_empty() {
            return Ok(self.head.clone());
        }
        if ordinals == (0..self.head.shard_count) {
            return self
                .io
                .storage
                .build_range_index(self.io.table_id, self.io.key_type, replacements)
                .await;
        }
        if ordinals.is_empty() || replacements.is_empty() {
            return Err(INVALID);
        }
        self.io.validate_replacements(replacements)?;
        let (_, first) = self
            .lookup(Seek::Ordinal(ordinals.start))
            .await?
            .ok_or(INVALID)?;
        let upper = if ordinals.end - ordinals.start == 1 {
            first.upper
        } else {
            let (_, last) = self
                .lookup(Seek::Ordinal(ordinals.end - 1))
                .await?
                .ok_or(INVALID)?;
            last.upper
        };
        let replacement_last = replacements.last().ok_or(INVALID)?;
        self.io
            .check_same_bound(&first.lower, replacements[0].file.range.lower.as_ref())
            .await?;
        self.io
            .check_same_bound(&upper, replacement_last.file.range.upper.as_ref())
            .await?;
        let root = Child {
            lower: None,
            hash: self.head.root,
            height: self.head.height,
            totals: self.head.totals(),
        };
        let mut rewrite = Rewrite {
            io: &self.io,
            ordinals,
            root_height: self.head.height,
            replacement: Replacement {
                shards: replacements,
                lower: first.lower,
                upper,
            },
        };
        let mut children = rewrite.page(&root, &self.root, &None, 0).await?;
        while children.len() > 1 {
            let height = children[0].height + 1;
            children = self.io.write_branches(children, height, None).await?;
        }
        let mut root = children.pop().ok_or(INVALID)?;
        // Deletions can leave a root with one child. Drop redundant root levels.
        while root.height > 0 && root.height < self.head.height {
            let Page::Internal(mut children) = self.io.load(&root, &None).await? else {
                return Err(INVALID);
            };
            if children.len() != 1 {
                break;
            }
            root = children.pop().ok_or(INVALID)?;
        }
        Ok(self.io.head(root))
    }
}

impl<B: ObjectStore> IndexStore<'_, B> {
    fn head(&self, root: Child) -> RangeIndexHead {
        RangeIndexHead::new(root.hash, root.height, root.totals, self.key_type)
    }

    fn validate_replacements(&self, shards: &[IndexedShard]) -> Result<(), StorageError> {
        let mut totals = RangeIndexTotals::default();
        for (index, shard) in shards.iter().enumerate() {
            let file = &shard.file;
            Leaf::check_object(self.table_id, &file.object, file.row_count, file.byte_size)?;
            file.range.validate(self.key_type)?;
            if file.range.lower.is_none()
                && match &file.range.upper {
                    Some(Key::Int64(value)) => *value == i64::MIN,
                    Some(Key::Utf8(value)) => value.is_empty(),
                    None => false,
                }
            {
                return Err(INVALID);
            }
            for bound in [&file.range.lower, &file.range.upper] {
                if matches!(bound, Some(Key::Utf8(key)) if key.len() > MAX_KEY_BYTES) {
                    return Err(LIMIT);
                }
            }
            if index > 0
                && (file.range.lower.is_none()
                    || file.range.lower != shards[index - 1].file.range.upper)
            {
                return Err(INVALID);
            }
            totals = totals.checked_add(shard.totals()).ok_or(LIMIT)?;
        }
        Ok(())
    }

    async fn check_same_bound(
        &self,
        stored: &Bound,
        given: Option<&Key>,
    ) -> Result<(), StorageError> {
        match (stored, given) {
            (None, None) => Ok(()),
            (Some(stored), Some(given))
                if self.compare(stored.into(), given.into()).await? == Ordering::Equal =>
            {
                Ok(())
            }
            _ => Err(INVALID),
        }
    }

    async fn write_page(
        &self,
        page: Page,
        height: u8,
        previous: Option<ObjectHash>,
    ) -> Result<Child, StorageError> {
        if height > super::super::manifest::MAX_RANGE_INDEX_HEIGHT {
            return Err(LIMIT);
        }
        let totals = page.totals().map_err(|_| LIMIT)?;
        let lower = page.lower().clone();
        let bytes = page.encode()?;
        let hash = ObjectHash::digest(&bytes);
        if Some(hash) != previous {
            let key = ObjectKey::range_index_page(self.table_id, hash.as_bytes());
            self.put_hashed(&key, hash, bytes, MAX_RANGE_INDEX_PAGE_BYTES)
                .await?;
        }
        Ok(Child {
            lower,
            hash,
            height,
            totals,
        })
    }

    async fn push_full_levels(
        &self,
        levels: &mut Vec<Vec<Child>>,
        mut child: Child,
    ) -> Result<(), StorageError> {
        loop {
            let height = child.height;
            if levels.len() <= usize::from(height) {
                levels.resize_with(usize::from(height) + 1, Vec::new);
            }
            let level = &mut levels[usize::from(height)];
            level.push(child);
            if level.len() < MAX_ENTRIES {
                return Ok(());
            }
            let page = Page::Internal(std::mem::take(level));
            child = self.write_page(page, height + 1, None).await?;
        }
    }

    async fn write_branches(
        &self,
        children: Vec<Child>,
        height: u8,
        previous: Option<ObjectHash>,
    ) -> Result<Vec<Child>, StorageError> {
        if children.is_empty() {
            return Ok(Vec::new());
        }
        let width = split_width(children.len());
        let mut input = children.into_iter();
        let mut result = Vec::new();
        while input.len() > 0 {
            let page = Page::Internal(input.by_ref().take(width).collect());
            result.push(self.write_page(page, height, previous).await?);
        }
        Ok(result)
    }
}

struct Replacement<'a> {
    shards: &'a [IndexedShard],
    lower: Bound,
    upper: Bound,
}

impl Replacement<'_> {
    async fn next<B: ObjectStore>(&mut self, io: &IndexStore<'_, B>) -> Result<Leaf, StorageError> {
        let (shard, rest) = self.shards.split_first().ok_or(INVALID)?;
        let upper = if rest.is_empty() {
            self.upper.clone()
        } else {
            io.encode_bound(shard.file.range.upper.as_ref()).await?
        };
        let lower = std::mem::replace(&mut self.lower, upper.clone());
        self.shards = rest;
        Ok(Leaf {
            lower,
            upper,
            object: shard.file.object.clone(),
            object_sha256: shard.object_sha256,
            row_count: shard.file.row_count,
            byte_size: shard.file.byte_size,
            payload_bytes: shard.file.payload_bytes,
        })
    }
}

/// For a normal one-entry overflow this produces two half-full pages.
/// Larger replacements are packed into a minimum number of bounded pages.
fn split_width(count: usize) -> usize {
    count.div_ceil(count.div_ceil(MAX_ENTRIES))
}

struct Rewrite<'a, 'b, B> {
    io: &'a IndexStore<'a, B>,
    ordinals: Range<u64>,
    root_height: u8,
    replacement: Replacement<'b>,
}

type RewriteFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<Child>, StorageError>> + Send + 'a>>;

impl<B: ObjectStore> Rewrite<'_, '_, B> {
    fn page<'a>(
        &'a mut self,
        node: &'a Child,
        page: &'a Page,
        upper: &'a Bound,
        start: u64,
    ) -> RewriteFuture<'a> {
        Box::pin(async move {
            match page {
                Page::Leaf(entries) => self.leaves(entries, node.hash, start).await,
                Page::Internal(children) => {
                    let mut output = Vec::new();
                    let mut ordinal = start;
                    for (index, child) in children.iter().enumerate() {
                        let end = ordinal
                            .checked_add(child.totals.shard_count)
                            .ok_or(INVALID)?;
                        if end <= self.ordinals.start || ordinal >= self.ordinals.end {
                            output.push(child.clone());
                        } else if !self.replacement.shards.is_empty()
                            || ordinal < self.ordinals.start
                            || end > self.ordinals.end
                        {
                            let upper = child_upper(children, index, upper);
                            let page = self.io.load(child, upper).await?;
                            output.extend(self.page(child, &page, upper, ordinal).await?);
                        }
                        ordinal = end;
                    }
                    if node.height == self.root_height && output.len() == 1 {
                        return Ok(output);
                    }
                    self.io
                        .write_branches(output, node.height, Some(node.hash))
                        .await
                }
            }
        })
    }

    async fn leaves(
        &mut self,
        entries: &[Leaf],
        previous: ObjectHash,
        start: u64,
    ) -> Result<Vec<Child>, StorageError> {
        let first =
            usize::try_from(self.ordinals.start.saturating_sub(start)).map_err(|_| INVALID)?;
        let end = (self.ordinals.end.checked_sub(start).ok_or(INVALID)?).min(entries.len() as u64)
            as usize;
        let mut prefix = entries[..first].iter().cloned();
        let mut suffix = entries[end..].iter().cloned();
        let total = prefix
            .len()
            .checked_add(suffix.len())
            .and_then(|retained| retained.checked_add(self.replacement.shards.len()))
            .ok_or(LIMIT)?;
        if total == 0 {
            return Ok(Vec::new());
        }
        let width = split_width(total);
        let mut children = Vec::with_capacity(total.div_ceil(width));
        let mut remaining = total;
        while remaining > 0 {
            let count = remaining.min(width);
            let mut leaves = Vec::with_capacity(count);
            for _ in 0..count {
                let entry = if let Some(leaf) = prefix.next() {
                    leaf
                } else if !self.replacement.shards.is_empty() {
                    self.replacement.next(self.io).await?
                } else {
                    suffix.next().ok_or(INVALID)?
                };
                leaves.push(entry);
            }
            children.push(
                self.io
                    .write_page(Page::Leaf(leaves), 0, Some(previous))
                    .await?,
            );
            remaining -= count;
        }
        Ok(children)
    }
}
