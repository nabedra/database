use super::{
    Bound, CACHED_PATH_PAGES, EndpointBudget, INVALID, IndexStore, Key, KeyRange, KeyView,
    LocatedShard, ObjectHash, ObjectKey, ObjectStore, Page, RangeIndex, RangeIndexPosition,
    RangeIndexTotals, StorageError, StoredRangeIndexTotals, child_upper,
    codec::{Leaf, MAX_ENTRIES},
    count::COUNT_OUTPUT_BYTES,
    keys::Endpoint,
};
use std::{
    collections::{HashSet, VecDeque},
    num::NonZeroUsize,
    sync::Arc,
};

const TARGET_SCAN_PAGE_BYTES: usize = 64 * 1024;

/// An ordered traversal tied to one immutable root. Deep paths retain a bounded
/// suffix of decoded pages and resume by inherited key when it is exhausted.
pub struct RangeIndexCursor<'a, B> {
    io: &'a IndexStore<'a, B>,
    query: &'a KeyRange,
    root: &'a Arc<Page>,
    root_hash: ObjectHash,
    endpoint_budget: Option<&'a EndpointBudget>,
    seek: Option<SeekKey<'a>>,
    restart_at: Bound,
    started: bool,
    cache_pages: usize,
    stack: VecDeque<Frame>,
}

#[derive(Clone)]
struct Frame {
    page: Arc<Page>,
    hash: ObjectHash,
    upper: Bound,
    index: usize,
}

#[derive(Clone)]
enum SeekKey<'a> {
    Input(&'a Key),
    Stored(Endpoint),
}

impl<'a> From<&'a SeekKey<'_>> for KeyView<'a> {
    fn from(key: &'a SeekKey<'_>) -> Self {
        match key {
            SeekKey::Input(key) => (*key).into(),
            SeekKey::Stored(key) => key.into(),
        }
    }
}

enum ScanEntry {
    Leaf(Leaf),
    Subtree(StoredRangeIndexTotals),
}

impl<B: ObjectStore> RangeIndex<'_, B> {
    pub fn cursor<'a>(
        &'a self,
        query: &'a KeyRange,
    ) -> Result<RangeIndexCursor<'a, B>, StorageError> {
        self.cursor_with_start(query, None)
    }

    /// Begin with the shard that owns this inclusive key, or the first shard
    /// overlapping the query if it comes later. Pass a preceding shard's upper
    /// fence to resume at its successor.
    pub fn cursor_from<'a>(
        &'a self,
        query: &'a KeyRange,
        start: &'a Key,
    ) -> Result<RangeIndexCursor<'a, B>, StorageError> {
        start.validate(self.io.key_type).map_err(|_| INVALID)?;
        self.cursor_with_start(query, Some(start))
    }

    fn cursor_with_start<'a>(
        &'a self,
        query: &'a KeyRange,
        start: Option<&'a Key>,
    ) -> Result<RangeIndexCursor<'a, B>, StorageError> {
        let start = match (start, query.lower.as_ref()) {
            (Some(Key::Int64(start)), Some(Key::Int64(lower))) if start < lower => {
                query.lower.as_ref()
            }
            (Some(Key::Utf8(start)), Some(Key::Utf8(lower))) if start < lower => {
                query.lower.as_ref()
            }
            (start, lower) => start.or(lower),
        };
        self.cursor_with_seek(query, start.map(SeekKey::Input))
    }

    pub(crate) fn cursor_from_position<'a>(
        &'a self,
        query: &'a KeyRange,
        position: &RangeIndexPosition,
    ) -> Result<RangeIndexCursor<'a, B>, StorageError> {
        position.validate(self.io.key_type)?;
        let start = position
            .endpoint
            .clone()
            .map(SeekKey::Stored)
            .or_else(|| query.lower.as_ref().map(SeekKey::Input));
        self.cursor_with_seek(query, start)
    }

    fn cursor_with_seek<'a>(
        &'a self,
        query: &'a KeyRange,
        seek: Option<SeekKey<'a>>,
    ) -> Result<RangeIndexCursor<'a, B>, StorageError> {
        query.validate(self.io.key_type)?;
        Ok(RangeIndexCursor {
            io: &self.io,
            query,
            root: &self.root,
            root_hash: self.head.root,
            endpoint_budget: self.endpoint_budget(),
            seek,
            restart_at: None,
            started: false,
            cache_pages: self
                .scratch
                .as_ref()
                .map_or(CACHED_PATH_PAGES, |scratch| scratch.cache_pages),
            stack: VecDeque::new(),
        })
    }

    /// Sum whole shards that overlap the query. A fully covered subtree uses
    /// its summary from the verified parent. Use verify_metadata to audit the
    /// contents of all such subtrees.
    pub async fn range_totals(&self, query: &KeyRange) -> Result<RangeIndexTotals, StorageError> {
        let mut cursor = self.cursor(query)?;
        if query.lower.is_none() && query.upper.is_none() {
            return self.totals().await;
        }
        let mut totals = RangeIndexTotals::default();
        while let Some(entry) = cursor.peek(true).await? {
            let item = match entry {
                ScanEntry::Leaf(leaf) => leaf.totals(),
                ScanEntry::Subtree(totals) => self.io.load_totals(&totals).await?,
            };
            totals.add(&item);
            if [
                &totals.shard_count,
                &totals.row_count,
                &totals.payload_bytes,
            ]
            .iter()
            .any(|count| count.heap_bytes() > COUNT_OUTPUT_BYTES as u64)
            {
                return Err(StorageError::LimitExceeded);
            }
            cursor.advance()?;
        }
        Ok(totals)
    }

    /// Verify every reachable page, including its inherited fences and counts,
    /// and authenticate and UTF-8 validate every external endpoint.
    /// This walks metadata only. IndexedShard::verify_bytes checks shard bytes.
    pub async fn verify_metadata(&self) -> Result<(), StorageError> {
        let query = KeyRange {
            lower: None,
            upper: None,
        };
        let mut cursor = self.cursor(&query)?;
        while let Some(leaf) = cursor.peek_leaf().await? {
            // Every finite lower fence equals the preceding leaf's upper fence.
            self.io.verify_bound(&leaf.upper).await?;
            cursor.advance()?;
        }
        Ok(())
    }
}

impl<B: ObjectStore> RangeIndexCursor<'_, B> {
    pub async fn next(&mut self) -> Result<Option<LocatedShard>, StorageError> {
        let Some(leaf) = self.peek_leaf().await? else {
            return Ok(None);
        };
        let shard = leaf.resolve(self.io, self.endpoint_budget).await?;
        self.advance()?;
        Ok(Some(shard))
    }

    pub(crate) async fn next_object(&mut self) -> Result<Option<ObjectKey>, StorageError> {
        let Some(leaf) = self.peek_leaf().await? else {
            return Ok(None);
        };
        let object = ObjectKey::parse_partition(&leaf.object, self.io.table_id)?;
        self.advance()?;
        Ok(Some(object))
    }

    /// Return up to the requested count and at most one encoded page's entry
    /// count. The output targets 64 KiB of materialized metadata, returning a
    /// single shard when its endpoints alone exceed that target.
    pub async fn next_page(
        &mut self,
        limit: NonZeroUsize,
    ) -> Result<Vec<LocatedShard>, StorageError> {
        // Commit cursor progress only after the whole result can be returned.
        let mut cursor = Self {
            io: self.io,
            query: self.query,
            root: self.root,
            root_hash: self.root_hash,
            endpoint_budget: self.endpoint_budget,
            seek: self.seek.clone(),
            restart_at: self.restart_at.clone(),
            started: self.started,
            cache_pages: self.cache_pages,
            stack: self.stack.clone(),
        };
        let mut shards = Vec::new();
        let mut bytes = 0;
        while shards.len() < limit.get().min(MAX_ENTRIES) {
            let Some(leaf) = cursor.peek_leaf().await? else {
                break;
            };
            let size = materialized_size(&leaf);
            if !shards.is_empty() && bytes + size > TARGET_SCAN_PAGE_BYTES {
                break;
            }
            shards.push(leaf.resolve(cursor.io, cursor.endpoint_budget).await?);
            bytes += size;
            cursor.advance()?;
        }
        *self = cursor;
        Ok(shards)
    }

    async fn peek_leaf(&mut self) -> Result<Option<Leaf>, StorageError> {
        match self.peek(false).await? {
            None => Ok(None),
            Some(ScanEntry::Leaf(leaf)) => Ok(Some(leaf)),
            Some(ScanEntry::Subtree(_)) => Err(INVALID),
        }
    }

    fn advance(&mut self) -> Result<(), StorageError> {
        self.stack.back_mut().ok_or(INVALID)?.index += 1;
        self.seek = None;
        Ok(())
    }

    async fn frame(
        &self,
        page: Arc<Page>,
        hash: ObjectHash,
        upper: Bound,
    ) -> Result<Frame, StorageError> {
        let mut key = self.seek.as_ref().map(KeyView::from);
        if let (Some(seek), Some(lower)) = (key, page.lower())
            && self.io.compare(seek, lower.into()).await?.is_lt()
        {
            // This child follows the original seek point.
            key = None;
        }
        let index = match page.as_ref() {
            Page::Internal(entries) => {
                self.io
                    .predecessor(entries, key, false, |entry| &entry.lower)
                    .await?
            }
            Page::Leaf(entries) if !entries.is_empty() => {
                self.io
                    .predecessor(entries, key, false, |entry| &entry.lower)
                    .await?
            }
            Page::Leaf(_) => 0,
        };
        Ok(Frame {
            page,
            hash,
            upper,
            index,
        })
    }

    async fn peek(&mut self, summarize: bool) -> Result<Option<ScanEntry>, StorageError> {
        let mut omitted = HashSet::new();
        loop {
            if self.stack.is_empty() {
                if self.started && self.restart_at.is_none() {
                    return Ok(None);
                }
                if self.started {
                    self.seek = self.restart_at.clone().map(SeekKey::Stored);
                }
                let root = self.frame(self.root.clone(), self.root_hash, None).await?;
                self.stack.push_back(root);
                self.restart_at = None;
                self.started = true;
            }
            let frame = self.stack.back().ok_or(INVALID)?;
            let child_frame = match frame.page.as_ref() {
                Page::Leaf(entries) => {
                    let Some(leaf) = entries.get(frame.index) else {
                        self.stack.pop_back();
                        omitted.clear();
                        continue;
                    };
                    if self
                        .io
                        .overlaps(self.query, &leaf.lower, &leaf.upper)
                        .await?
                    {
                        return Ok(Some(ScanEntry::Leaf(leaf.clone())));
                    }
                    self.advance()?;
                    continue;
                }
                Page::Internal(children) => {
                    let Some(child) = children.get(frame.index) else {
                        self.stack.pop_back();
                        omitted.clear();
                        continue;
                    };
                    let upper = child_upper(children, frame.index, &frame.upper);
                    if !self.io.overlaps(self.query, &child.lower, upper).await? {
                        self.advance()?;
                        continue;
                    }
                    if summarize && self.covers(&child.lower, upper).await? {
                        return Ok(Some(ScanEntry::Subtree(child.totals)));
                    }
                    if omitted.contains(&child.hash)
                        || self.stack.iter().any(|f| f.hash == child.hash)
                    {
                        return Err(INVALID);
                    }
                    let page = Arc::new(self.io.load(child, upper).await?);
                    self.frame(page, child.hash, upper.clone()).await?
                }
            };
            self.stack.back_mut().ok_or(INVALID)?.index += 1;
            if self.stack.len() == self.cache_pages {
                let frame = self.stack.pop_front().ok_or(INVALID)?;
                omitted.insert(frame.hash);
                let Page::Internal(children) = frame.page.as_ref() else {
                    return Err(INVALID);
                };
                self.restart_at = children
                    .get(frame.index)
                    .map_or(frame.upper, |next| next.lower.clone());
            }
            self.stack.push_back(child_frame);
        }
    }

    async fn covers(&self, lower: &Bound, upper: &Bound) -> Result<bool, StorageError> {
        let start = self
            .seek
            .as_ref()
            .map(KeyView::from)
            .or_else(|| self.query.lower.as_ref().map(KeyView::from));
        if let Some(start) = start {
            let Some(lower) = lower else {
                return Ok(false);
            };
            if self.io.compare(start, lower.into()).await?.is_gt() {
                return Ok(false);
            }
        }
        if let Some(end) = &self.query.upper {
            let Some(upper) = upper else {
                return Ok(false);
            };
            if self.io.compare(upper.into(), end.into()).await?.is_gt() {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

fn materialized_size(leaf: &Leaf) -> usize {
    let endpoints = [&leaf.lower, &leaf.upper]
        .into_iter()
        .map(|bound| match bound {
            Some(Endpoint::Text(text)) => text.len() * 2,
            Some(Endpoint::External(reference)) => reference.len as usize,
            _ => 0,
        });
    std::mem::size_of::<LocatedShard>() + leaf.object.len() + endpoints.sum::<usize>()
}
