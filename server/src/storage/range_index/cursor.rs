use super::{
    Bound, INVALID, IndexStore, KeyRange, LocatedShard, ObjectStore, Page, RangeIndex,
    RangeIndexTotals, StorageError, child_upper,
    codec::{Leaf, MAX_ENTRIES},
    keys::Endpoint,
};
use std::{cmp::Ordering, num::NonZeroUsize, sync::Arc};

const TARGET_SCAN_PAGE_BYTES: usize = 64 * 1024;

/// An ordered traversal tied to one immutable root. The stack holds at most
/// one decoded page at each height. Whole subtrees outside the query are pruned.
pub struct RangeIndexCursor<'a, B> {
    io: &'a IndexStore<'a, B>,
    query: &'a KeyRange,
    start: u64,
    stack: Vec<Frame>,
}

#[derive(Clone)]
struct Frame {
    page: Arc<Page>,
    upper: Bound,
    index: usize,
    ordinal: u64,
}

enum ScanEntry {
    Leaf(u64, Leaf),
    Subtree(RangeIndexTotals),
}

impl<B: ObjectStore> RangeIndex<'_, B> {
    pub fn cursor<'a>(
        &'a self,
        query: &'a KeyRange,
    ) -> Result<RangeIndexCursor<'a, B>, StorageError> {
        self.cursor_from(query, 0)
    }

    /// Resume at an absolute shard ordinal in the same captured root.
    pub fn cursor_from<'a>(
        &'a self,
        query: &'a KeyRange,
        start: u64,
    ) -> Result<RangeIndexCursor<'a, B>, StorageError> {
        query.validate(self.io.key_type)?;
        if start > self.head.shard_count {
            return Err(INVALID);
        }
        let stack = if start < self.head.shard_count {
            vec![Frame {
                page: self.root.clone(),
                upper: None,
                index: 0,
                ordinal: 0,
            }]
        } else {
            Vec::new()
        };
        Ok(RangeIndexCursor {
            io: &self.io,
            query,
            start,
            stack,
        })
    }

    /// Sum whole shards that overlap the query. A fully covered subtree uses
    /// its summary from the verified parent. Use verify_metadata to audit the
    /// contents of all such subtrees.
    pub async fn range_totals(&self, query: &KeyRange) -> Result<RangeIndexTotals, StorageError> {
        let mut cursor = self.cursor(query)?;
        if query.lower.is_none() && query.upper.is_none() {
            return Ok(self.head.totals());
        }
        let mut totals = RangeIndexTotals::default();
        while let Some(entry) = cursor.peek(true).await? {
            let item = match entry {
                ScanEntry::Leaf(_, leaf) => leaf.totals(),
                ScanEntry::Subtree(totals) => totals,
            };
            totals = totals.checked_add(item).ok_or(INVALID)?;
            cursor.advance(item.shard_count)?;
        }
        Ok(totals)
    }

    /// Verify every reachable page, including its inherited fences, height and
    /// counts, and authenticate and UTF-8 validate every external endpoint.
    /// This walks metadata only. IndexedShard::verify_bytes checks shard bytes.
    pub async fn verify_metadata(&self) -> Result<(), StorageError> {
        let query = KeyRange {
            lower: None,
            upper: None,
        };
        let mut cursor = self.cursor(&query)?;
        while let Some((_, leaf)) = cursor.peek_leaf().await? {
            // Every finite lower fence equals the preceding leaf's upper fence.
            self.io.verify_bound(&leaf.upper).await?;
            cursor.advance(1)?;
        }
        Ok(())
    }
}

impl<B: ObjectStore> RangeIndexCursor<'_, B> {
    pub async fn next(&mut self) -> Result<Option<LocatedShard>, StorageError> {
        let Some((ordinal, leaf)) = self.peek_leaf().await? else {
            return Ok(None);
        };
        let shard = leaf.resolve(self.io, ordinal).await?;
        self.advance(1)?;
        Ok(Some(shard))
    }

    /// Up to the requested count and at most one encoded page's entry count.
    /// The output also targets 64 KiB of materialized metadata, returning a
    /// single shard when its endpoints alone exceed that target.
    pub async fn next_page(
        &mut self,
        limit: NonZeroUsize,
    ) -> Result<Vec<LocatedShard>, StorageError> {
        // Commit cursor progress only after the whole result can be returned.
        let mut cursor = Self {
            io: self.io,
            query: self.query,
            start: self.start,
            stack: self.stack.clone(),
        };
        let mut shards = Vec::new();
        let mut bytes = 0;
        while shards.len() < limit.get().min(MAX_ENTRIES) {
            let Some((ordinal, leaf)) = cursor.peek_leaf().await? else {
                break;
            };
            let size = materialized_size(&leaf);
            if !shards.is_empty() && bytes + size > TARGET_SCAN_PAGE_BYTES {
                break;
            }
            shards.push(leaf.resolve(cursor.io, ordinal).await?);
            bytes += size;
            cursor.advance(1)?;
        }
        self.stack = cursor.stack;
        Ok(shards)
    }

    async fn peek_leaf(&mut self) -> Result<Option<(u64, Leaf)>, StorageError> {
        match self.peek(false).await? {
            None => Ok(None),
            Some(ScanEntry::Leaf(ordinal, leaf)) => Ok(Some((ordinal, leaf))),
            Some(ScanEntry::Subtree(_)) => Err(INVALID),
        }
    }

    fn advance(&mut self, count: u64) -> Result<(), StorageError> {
        let frame = self.stack.last_mut().ok_or(INVALID)?;
        frame.ordinal = frame.ordinal.checked_add(count).ok_or(INVALID)?;
        frame.index += 1;
        Ok(())
    }

    async fn peek(&mut self, summarize: bool) -> Result<Option<ScanEntry>, StorageError> {
        while let Some(frame) = self.stack.last() {
            let (page, upper, ordinal, count) = match frame.page.as_ref() {
                Page::Leaf(entries) => {
                    let Some(leaf) = entries.get(frame.index) else {
                        self.stack.pop();
                        continue;
                    };
                    if frame.ordinal >= self.start
                        && self
                            .io
                            .overlaps(self.query, &leaf.lower, &leaf.upper)
                            .await?
                    {
                        return Ok(Some(ScanEntry::Leaf(frame.ordinal, leaf.clone())));
                    }
                    self.advance(1)?;
                    continue;
                }
                Page::Internal(children) => {
                    let Some(child) = children.get(frame.index) else {
                        self.stack.pop();
                        continue;
                    };
                    let upper = child_upper(children, frame.index, &frame.upper);
                    let count = child.totals.shard_count;
                    if frame.ordinal.checked_add(count).ok_or(INVALID)? <= self.start
                        || !self.io.overlaps(self.query, &child.lower, upper).await?
                    {
                        self.advance(count)?;
                        continue;
                    }
                    if summarize && self.covers(&child.lower, upper).await? {
                        return Ok(Some(ScanEntry::Subtree(child.totals)));
                    }
                    (
                        self.io.load(child, upper).await?,
                        upper.clone(),
                        frame.ordinal,
                        count,
                    )
                }
            };
            self.advance(count)?;
            self.stack.push(Frame {
                page: Arc::new(page),
                upper,
                index: 0,
                ordinal,
            });
        }
        Ok(None)
    }

    async fn covers(&self, lower: &Bound, upper: &Bound) -> Result<bool, StorageError> {
        if let Some(start) = &self.query.lower {
            let Some(lower) = lower else {
                return Ok(false);
            };
            if self.io.compare(start.into(), lower.into()).await? == Ordering::Greater {
                return Ok(false);
            }
        }
        if let Some(end) = &self.query.upper {
            let Some(upper) = upper else {
                return Ok(false);
            };
            if self.io.compare(upper.into(), end.into()).await? == Ordering::Greater {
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
            Some(Endpoint::Text(text)) => text.len(),
            Some(Endpoint::External(reference)) => reference.len as usize,
            _ => 0,
        });
    std::mem::size_of::<LocatedShard>() + leaf.object.len() + endpoints.sum::<usize>()
}
