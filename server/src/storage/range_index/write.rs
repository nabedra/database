use super::{
    Bound, Child, INVALID, IndexStore, IndexedShard, Key, KeyRange, Leaf,
    MAX_RANGE_INDEX_PAGE_BYTES, ObjectHash, ObjectKey, ObjectStore, Page, RangeIndex,
    RangeIndexHead, RangeIndexScratch, Storage, StorageError, child_upper,
    codec::MAX_ENTRIES,
    keys::{INLINE_KEY_BYTES, MAX_KEY_BYTES},
};
use crate::protocol::ColumnType;
use std::{cmp::Ordering, mem::size_of, sync::Arc};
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
        let bytes = rewrite_scratch_bytes(replacements.len()).ok_or(LIMIT)?;
        let _scratch = if let Some(scratch) = &self.scratch {
            if bytes > scratch.endpoints.max_bytes {
                return Err(LIMIT);
            }
            scratch
                .endpoints
                .reserve(bytes.saturating_sub(scratch.memory.bytes()))?
        } else {
            crate::scheduling::check_task_memory(bytes).map_err(|_| LIMIT)?;
            None
        };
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
        let root = RewriteNode {
            child: Child {
                lower: None,
                hash: self.head.root,
                totals: self.head.totals,
            },
            upper: None,
        };
        let mut rewrite = Rewrite {
            io: &self.io,
            root,
            root_page: &self.root,
            span,
            replacement: Replacement {
                shards: replacements,
                lower: None,
                upper: None,
            },
        };
        let first = rewrite.edge_leaf(Edge::Lower).await?;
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
            let last = rewrite.edge_leaf(Edge::Upper).await?;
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
        rewrite.replacement.lower = first.lower;
        rewrite.replacement.upper = upper;
        let (mut children, collapsed) = rewrite.pages().await?;
        while children.len() > 1 {
            children = self.io.write_branches(children, None).await?;
        }
        let mut root = children.pop().ok_or(INVALID)?;
        // Deletions can leave a root with one child. Drop redundant root levels.
        if collapsed {
            let mut path = Descent::new(root.hash);
            loop {
                match self.io.load(&root, &None).await? {
                    Page::Internal(mut children) if children.len() == 1 => {
                        root = children.pop().ok_or(INVALID)?;
                        path.advance(root.hash)?;
                    }
                    _ => break,
                }
            }
        }
        Ok(self.io.head(root))
    }
}

fn rewrite_scratch_bytes(replacements: usize) -> Option<u64> {
    // At most the captured root, one immediate ancestor, and the active
    // page are decoded at once. Allow another page for read and write I/O.
    const PAGES: usize = 8 * MAX_RANGE_INDEX_PAGE_BYTES;
    const CHILD: usize = size_of::<Child>() + INLINE_KEY_BYTES;
    let split_children = replacements.div_ceil(MAX_ENTRIES).checked_add(1)?;
    let merged_children = MAX_ENTRIES.checked_add(split_children)?.checked_add(1)?;
    let vectors = merged_children.checked_mul(2)?.checked_mul(CHILD)?;
    let bytes = PAGES.checked_add(vectors)?;
    Some(RangeIndexScratch::MINIMUM_BYTES.max(u64::try_from(bytes).ok()?))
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
        let mut result = Vec::with_capacity(input.len().div_ceil(width));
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
    root: RewriteNode,
    root_page: &'a Arc<Page>,
    span: &'b KeyRange,
    replacement: Replacement<'b>,
}

#[derive(Clone)]
struct RewriteNode {
    child: Child,
    upper: Bound,
}

impl RewriteNode {
    fn child_at(&self, entries: &[Child], index: usize) -> Self {
        Self {
            child: entries[index].clone(),
            upper: child_upper(entries, index, &self.upper).clone(),
        }
    }
}

struct RewriteParent {
    node: RewriteNode,
    page: Arc<Page>,
    index: usize,
}

#[derive(Clone, Copy)]
enum Edge {
    Lower,
    Upper,
}

#[derive(Clone, Copy)]
enum Keep {
    Both,
    Prefix,
    Suffix,
}

/// Detect a repeated page hash without holding the already-read path.
struct Descent {
    checkpoint: ObjectHash,
    window: usize,
    walked: usize,
}

impl Descent {
    fn new(checkpoint: ObjectHash) -> Self {
        Self {
            checkpoint,
            window: 1,
            walked: 0,
        }
    }

    fn advance(&mut self, next: ObjectHash) -> Result<(), StorageError> {
        if next == self.checkpoint {
            return Err(INVALID);
        }
        self.walked += 1;
        if self.walked == self.window {
            self.checkpoint = next;
            self.window = self.window.saturating_mul(2);
            self.walked = 0;
        }
        Ok(())
    }
}

impl<B: ObjectStore> Rewrite<'_, '_, B> {
    async fn load(&self, node: &RewriteNode) -> Result<Arc<Page>, StorageError> {
        if node.child.hash == self.root.child.hash {
            if node.child != self.root.child || node.upper.is_some() {
                return Err(INVALID);
            }
            return Ok(self.root_page.clone());
        }
        Ok(Arc::new(self.io.load(&node.child, &node.upper).await?))
    }

    async fn edge_index<T>(
        &self,
        entries: &[T],
        edge: Edge,
        lower: impl Fn(&T) -> &Bound,
    ) -> Result<usize, StorageError> {
        if entries.is_empty() {
            return Err(INVALID);
        }
        let (bound, strict) = match edge {
            Edge::Lower => (&self.span.lower, false),
            Edge::Upper => (&self.span.upper, true),
        };
        match bound {
            Some(key) => {
                self.io
                    .predecessor(entries, Some(key.into()), strict, lower)
                    .await
            }
            None if strict => Ok(entries.len() - 1),
            None => Ok(0),
        }
    }

    async fn edge_leaf(&self, edge: Edge) -> Result<Leaf, StorageError> {
        let mut node = self.root.clone();
        let mut path = Descent::new(node.child.hash);
        loop {
            match self.load(&node).await?.as_ref() {
                Page::Leaf(entries) => {
                    let index = self.edge_index(entries, edge, |entry| &entry.lower).await?;
                    return Ok(entries[index].clone());
                }
                Page::Internal(entries) => {
                    let index = self.edge_index(entries, edge, |entry| &entry.lower).await?;
                    node = node.child_at(entries, index);
                    path.advance(node.child.hash)?;
                }
            }
        }
    }

    /// Only the two boundary paths can contain surviving entries. Seek each
    /// boundary in the captured root and keep the intervening pages out of
    /// both the decoded working set and the replacement tree.
    async fn pages(&mut self) -> Result<(Vec<Child>, bool), StorageError> {
        let root = self.root.clone();
        let mut node = root.clone();
        let mut parent = None;
        let mut path = Descent::new(node.child.hash);
        loop {
            let page = self.load(&node).await?;
            let Page::Internal(entries) = page.as_ref() else {
                let Page::Leaf(entries) = page.as_ref() else {
                    return Err(INVALID);
                };
                let output = self.leaves(entries, node.child.hash).await?;
                drop(page);
                return self
                    .ascend(&root, node, parent, Edge::Lower, Keep::Both, output)
                    .await;
            };
            let first = self
                .edge_index(entries, Edge::Lower, |entry| &entry.lower)
                .await?;
            let last = self
                .edge_index(entries, Edge::Upper, |entry| &entry.lower)
                .await?;
            if first > last {
                return Err(INVALID);
            }
            let first_node = node.child_at(entries, first);
            path.advance(first_node.child.hash)?;
            if first == last {
                parent = Some(RewriteParent {
                    node,
                    page,
                    index: first,
                });
                node = first_node;
                continue;
            }

            let last_node = node.child_at(entries, last);
            // The immutable divergence page can be reloaded after both
            // children. Holding it here would add another retained page.
            drop(page);
            drop(parent.take());
            let left = self.boundary(first_node, Edge::Lower, Keep::Prefix).await?;
            let right = if self
                .covers(&last_node.child.lower, &last_node.upper)
                .await?
            {
                Vec::new()
            } else {
                self.boundary(last_node, Edge::Upper, Keep::Suffix).await?
            };
            let page = self.load(&node).await?;
            let Page::Internal(entries) = page.as_ref() else {
                return Err(INVALID);
            };
            let children = merge_children(&entries[..first], left, right, &entries[last + 1..])?;
            let (output, collapsed) = self.pack(&node, children).await?;
            drop(page);
            if collapsed {
                return Ok((output, true));
            }
            return self
                .ascend(&root, node, None, Edge::Lower, Keep::Both, output)
                .await;
        }
    }

    async fn boundary(
        &mut self,
        top: RewriteNode,
        edge: Edge,
        keep: Keep,
    ) -> Result<Vec<Child>, StorageError> {
        let mut node = top.clone();
        let mut parent = None;
        let mut path = Descent::new(node.child.hash);
        loop {
            let page = self.load(&node).await?;
            match page.as_ref() {
                Page::Leaf(entries) => {
                    let output = self.leaves(entries, node.child.hash).await?;
                    drop(page);
                    return self
                        .ascend(&top, node, parent, edge, keep, output)
                        .await
                        .map(|(output, _)| output);
                }
                Page::Internal(entries) => {
                    let index = self.edge_index(entries, edge, |entry| &entry.lower).await?;
                    let child = node.child_at(entries, index);
                    path.advance(child.child.hash)?;
                    parent = Some(RewriteParent { node, page, index });
                    node = child;
                }
            }
        }
    }

    async fn ascend(
        &self,
        top: &RewriteNode,
        mut node: RewriteNode,
        mut cached_parent: Option<RewriteParent>,
        edge: Edge,
        keep: Keep,
        mut output: Vec<Child>,
    ) -> Result<(Vec<Child>, bool), StorageError> {
        while node.child.hash != top.child.hash {
            let parent = match cached_parent.take() {
                Some(parent) => parent,
                None => self.parent_of(top, node.child.hash, edge).await?,
            };
            let Page::Internal(entries) = parent.page.as_ref() else {
                return Err(INVALID);
            };
            let prefix = match keep {
                Keep::Both | Keep::Prefix => &entries[..parent.index],
                Keep::Suffix => &[],
            };
            let suffix = match keep {
                Keep::Both | Keep::Suffix => &entries[parent.index + 1..],
                Keep::Prefix => &[],
            };
            let children = merge_children(prefix, output, Vec::new(), suffix)?;
            (output, node) = match self.pack(&parent.node, children).await? {
                (output, true) => return Ok((output, true)),
                (output, false) => (output, parent.node),
            };
        }
        Ok((output, false))
    }

    /// Deep rewrites retrace an immutable boundary path to recover the
    /// parent. The usual one- and two-level trees need no extra page reads.
    async fn parent_of(
        &self,
        top: &RewriteNode,
        target: ObjectHash,
        edge: Edge,
    ) -> Result<RewriteParent, StorageError> {
        let mut node = top.clone();
        let mut path = Descent::new(node.child.hash);
        loop {
            let page = self.load(&node).await?;
            let Page::Internal(entries) = page.as_ref() else {
                return Err(INVALID);
            };
            let index = self.edge_index(entries, edge, |entry| &entry.lower).await?;
            let child = node.child_at(entries, index);
            path.advance(child.child.hash)?;
            if child.child.hash == target {
                return Ok(RewriteParent { node, page, index });
            }
            node = child;
        }
    }

    async fn pack(
        &self,
        node: &RewriteNode,
        children: Vec<Child>,
    ) -> Result<(Vec<Child>, bool), StorageError> {
        if node.child.hash == self.root.child.hash && children.len() == 1 {
            return Ok((children, true));
        }
        Ok((
            self.io
                .write_branches(children, Some(node.child.hash))
                .await?,
            false,
        ))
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

fn merge_children(
    prefix: &[Child],
    left: Vec<Child>,
    right: Vec<Child>,
    suffix: &[Child],
) -> Result<Vec<Child>, StorageError> {
    let len = [prefix.len(), left.len(), right.len(), suffix.len()]
        .into_iter()
        .try_fold(0usize, usize::checked_add)
        .ok_or(LIMIT)?;
    let mut children = Vec::with_capacity(len);
    children.extend_from_slice(prefix);
    children.extend(left);
    children.extend(right);
    children.extend_from_slice(suffix);
    Ok(children)
}
