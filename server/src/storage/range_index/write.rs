use super::{
    Bound, Child, INVALID, IndexStore, IndexedShard, Key, KeyRange, Leaf,
    MAX_RANGE_INDEX_PAGE_BYTES, ObjectHash, ObjectKey, ObjectStore, Page, RangeIndex,
    RangeIndexHead, Seek, Storage, StorageError, child_upper, codec::MAX_ENTRIES,
    keys::MAX_KEY_BYTES,
};
use crate::protocol::ColumnType;
use std::{cmp::Ordering, collections::HashSet, sync::Arc};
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
            let root = io.write_page(Page::Leaf(Vec::new()), None).await?;
            return Ok(io.head(root));
        }
        while !replacement.shards.is_empty() {
            let count = replacement.shards.len().min(MAX_ENTRIES);
            let mut leaves = Vec::with_capacity(count);
            for _ in 0..count {
                leaves.push(replacement.next(&io).await?);
            }
            let child = io.write_page(Page::Leaf(leaves), None).await?;
            io.push_full_levels(&mut levels, 0, child).await?;
        }
        // Flush the partial right edge in ascending height order.
        let mut level = 0;
        while level < levels.len() {
            let mut children = std::mem::take(&mut levels[level]);
            if !children.is_empty() {
                if children.len() == 1 && levels[level + 1..].iter().all(Vec::is_empty) {
                    return Ok(io.head(children.pop().ok_or(INVALID)?));
                }
                let child = io.write_page(Page::Internal(children), None).await?;
                io.push_full_levels(&mut levels, level + 1, child).await?;
            }
            level += 1;
        }
        Err(INVALID)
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
        span: &KeyRange,
        replacements: &[IndexedShard],
    ) -> Result<RangeIndexHead, StorageError> {
        span.validate(self.io.key_type)?;
        if span.lower.is_none() && span.upper.is_none() {
            return self
                .io
                .storage
                .build_range_index(self.io.table_id, self.io.key_type, replacements)
                .await;
        }
        if replacements.is_empty() {
            return Err(INVALID);
        }
        self.io.validate_replacements(replacements)?;
        let start = span
            .lower
            .as_ref()
            .map_or(Seek::First, |key| Seek::Key(key.into(), false));
        let (first, _) = self.lookup(start).await?.ok_or(INVALID)?;
        self.io
            .check_same_bound(&first.lower, span.lower.as_ref())
            .await?;
        let upper = if self
            .io
            .same_bound(&first.upper, span.upper.as_ref())
            .await?
        {
            first.upper
        } else {
            let (last, _) = self
                .lookup(
                    span.upper
                        .as_ref()
                        .map_or(Seek::Last, |key| Seek::Key(key.into(), true)),
                )
                .await?
                .ok_or(INVALID)?;
            self.io
                .check_same_bound(&last.upper, span.upper.as_ref())
                .await?;
            last.upper
        };
        let replacement_last = replacements.last().ok_or(INVALID)?;
        self.io
            .check_same_bound(&first.lower, replacements[0].file.range.lower.as_ref())
            .await?;
        self.io
            .check_same_bound(&upper, replacement_last.file.range.upper.as_ref())
            .await?;
        let mut rewrite = Rewrite {
            io: &self.io,
            span,
            replacement: Replacement {
                shards: replacements,
                lower: first.lower,
                upper,
            },
        };
        let (mut children, collapsed) = rewrite.pages(self.head.root, self.root.clone()).await?;
        while children.len() > 1 {
            children = self.io.write_branches(children, None).await?;
        }
        let mut root = children.pop().ok_or(INVALID)?;
        // Deletions can leave a root with one child. Drop redundant root levels.
        if collapsed {
            let mut visited = HashSet::new();
            loop {
                if !visited.insert(root.hash) {
                    return Err(INVALID);
                }
                match self.io.load(&root, &None).await? {
                    Page::Internal(mut children) if children.len() == 1 => {
                        root = children.pop().ok_or(INVALID)?;
                    }
                    _ => break,
                }
            }
        }
        Ok(self.io.head(root))
    }
}

impl<B: ObjectStore> IndexStore<'_, B> {
    fn head(&self, root: Child) -> RangeIndexHead {
        RangeIndexHead::new(root.hash, root.totals, self.key_type)
    }

    fn validate_replacements(&self, shards: &[IndexedShard]) -> Result<(), StorageError> {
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
        }
        Ok(())
    }

    pub(super) async fn check_same_bound(
        &self,
        stored: &Bound,
        given: Option<&Key>,
    ) -> Result<(), StorageError> {
        if self.same_bound(stored, given).await? {
            Ok(())
        } else {
            Err(INVALID)
        }
    }

    async fn same_bound(&self, stored: &Bound, given: Option<&Key>) -> Result<bool, StorageError> {
        match (stored, given) {
            (None, None) => Ok(true),
            (Some(stored), Some(given)) => {
                Ok(self.compare(stored.into(), given.into()).await? == Ordering::Equal)
            }
            _ => Ok(false),
        }
    }

    async fn write_page(
        &self,
        page: Page,
        previous: Option<ObjectHash>,
    ) -> Result<Child, StorageError> {
        let totals = page.summarize(self, true).await?;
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
            totals,
        })
    }

    async fn push_full_levels(
        &self,
        levels: &mut Vec<Vec<Child>>,
        mut index: usize,
        mut child: Child,
    ) -> Result<(), StorageError> {
        loop {
            if levels.len() <= index {
                levels.resize_with(index + 1, Vec::new);
            }
            let level = &mut levels[index];
            level.push(child);
            if level.len() < MAX_ENTRIES {
                return Ok(());
            }
            let page = Page::Internal(std::mem::take(level));
            child = self.write_page(page, None).await?;
            index += 1;
        }
    }

    async fn write_branches(
        &self,
        children: Vec<Child>,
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
            result.push(self.write_page(page, previous).await?);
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
    span: &'b KeyRange,
    replacement: Replacement<'b>,
}

struct RewriteFrame {
    hash: ObjectHash,
    page: Arc<Page>,
    upper: Bound,
    index: usize,
    output: Vec<Child>,
}

impl RewriteFrame {
    fn new(hash: ObjectHash, page: Arc<Page>, upper: Bound) -> Self {
        Self {
            hash,
            page,
            upper,
            index: 0,
            output: Vec::new(),
        }
    }
}

impl<B: ObjectStore> Rewrite<'_, '_, B> {
    async fn pages(
        &mut self,
        root_hash: ObjectHash,
        root: Arc<Page>,
    ) -> Result<(Vec<Child>, bool), StorageError> {
        let mut stack = vec![RewriteFrame::new(root_hash, root, None)];
        let mut path = HashSet::new();
        path.insert(root_hash);
        while let Some(frame) = stack.last_mut() {
            if let Page::Internal(children) = frame.page.as_ref()
                && let Some(child) = children.get(frame.index)
            {
                let upper = child_upper(children, frame.index, &frame.upper);
                frame.index += 1;
                if !self.io.overlaps(self.span, &child.lower, upper).await? {
                    frame.output.push(child.clone());
                } else if !self.replacement.shards.is_empty()
                    || !self.covers(&child.lower, upper).await?
                {
                    if !path.insert(child.hash) {
                        return Err(INVALID);
                    }
                    let page = Arc::new(self.io.load(child, upper).await?);
                    let next = RewriteFrame::new(child.hash, page, upper.clone());
                    stack.push(next);
                }
                continue;
            }

            let frame = stack.pop().ok_or(INVALID)?;
            path.remove(&frame.hash);
            let is_root = stack.is_empty();
            let (output, collapsed) = match frame.page.as_ref() {
                Page::Leaf(entries) => (self.leaves(entries, frame.hash).await?, false),
                Page::Internal(_) if is_root && frame.output.len() == 1 => (frame.output, true),
                Page::Internal(_) => (
                    self.io
                        .write_branches(frame.output, Some(frame.hash))
                        .await?,
                    false,
                ),
            };
            if let Some(parent) = stack.last_mut() {
                parent.output.extend(output);
            } else {
                return Ok((output, collapsed));
            }
        }
        Err(INVALID)
    }

    async fn covers(&self, lower: &Bound, upper: &Bound) -> Result<bool, StorageError> {
        if let Some(start) = &self.span.lower {
            let Some(lower) = lower else {
                return Ok(false);
            };
            if self.io.compare(start.into(), lower.into()).await?.is_gt() {
                return Ok(false);
            }
        }
        if let Some(end) = &self.span.upper {
            let Some(upper) = upper else {
                return Ok(false);
            };
            if self.io.compare(upper.into(), end.into()).await?.is_gt() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn leaves(
        &mut self,
        entries: &[Leaf],
        previous: ObjectHash,
    ) -> Result<Vec<Child>, StorageError> {
        let mut first = None;
        let mut end = 0;
        for (index, entry) in entries.iter().enumerate() {
            if self
                .io
                .overlaps(self.span, &entry.lower, &entry.upper)
                .await?
            {
                first.get_or_insert(index);
                end = index + 1;
            } else if first.is_some() {
                break;
            }
        }
        let first = first.ok_or(INVALID)?;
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
                    .write_page(Page::Leaf(leaves), Some(previous))
                    .await?,
            );
            remaining -= count;
        }
        Ok(children)
    }
}
