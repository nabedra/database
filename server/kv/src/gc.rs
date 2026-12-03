//! Journal segment retirement and journal-value GC planning (task NS5, plan section 2
//! "Journal values").
//!
//! A segment can return to the journal's free pool once nothing needs it:
//! - it is not the active segment and every record in it is durable;
//! - `flushed_seq` covers every record in it, so replay never needs it;
//! - no locator that any reader can still see points into it. There are two ways to
//!   know that:
//!   1. **Unreferenced.** Every live run and memtable, including those pinned by
//!      snapshots, registers the lowest segment its locators point into
//!      (`FileTracker`). A segment below that minimum holds nothing anyone can read.
//!   2. **Cleared by relocation.** Journal GC found every locator into the segment that
//!      was visible at its scan and relocated it with `Relocate` records, the last of
//!      which takes sequence `R`. Once `R` is visible and durable and every live
//!      snapshot is at or above `R`, no reader can reach the old locators: the current
//!      state never points into the segment again (new writes go to the active segment,
//!      and a relocation applies only while the key still holds the old locator), and
//!      every snapshot that could still see an old locator is gone. The old locators
//!      stay in runs, shadowed, until compaction drops them.
//!
//! Retired segments need not form a prefix: journal recovery starts at the last segment
//! whose first sequence is at or below `flushed_seq + 1` and never reads older ones.

use std::collections::BTreeMap;

use crate::journal::SegmentInfo;
use crate::types::Seq;

/// What the retirement rule looks at, read by the caller at one point in time.
#[derive(Clone, Debug, Default)]
pub(crate) struct RetireState<'a> {
    pub flushed_seq: Seq,
    pub durable_seq: Seq,
    pub visible_seq: Seq,
    /// Lowest segment any live run or memtable points into (rule 1).
    pub min_referenced: Option<u64>,
    /// Oldest live snapshot (rule 2).
    pub oldest_snapshot: Option<Seq>,
    /// Segments cleared by relocation, with the last relocation's sequence (rule 2).
    pub cleared: Option<&'a BTreeMap<u64, Seq>>,
}

impl RetireState<'_> {
    /// True when `segment`'s journal values can no longer be read by anyone.
    fn unreachable(&self, segment: u64) -> bool {
        if self.min_referenced.is_none_or(|m| segment < m) {
            return true;
        }
        let Some(&relocated) = self.cleared.and_then(|c| c.get(&segment)) else {
            return false;
        };
        relocated <= self.visible_seq
            && relocated <= self.durable_seq
            && self.oldest_snapshot.is_none_or(|s| s >= relocated)
    }
}

/// The segments of `segments` (sorted by number) that may retire.
pub(crate) fn retirable(segments: &[SegmentInfo], state: &RetireState<'_>) -> Vec<SegmentInfo> {
    segments
        .iter()
        .filter(|s| {
            !s.active
                && s.last_seq <= state.flushed_seq
                && s.last_seq <= state.durable_seq
                && state.unreachable(s.segment)
        })
        .cloned()
        .collect()
}

/// Journal GC picks the segments to relocate while the journal is over its budget:
/// oldest first, only segments whose state is flushed and durable (so replay never needs
/// them), never the active one, skipping `skip` (segments found too dense to be worth
/// relocating), and no more than `limit`. Returns nothing while the journal fits.
pub(crate) fn gc_candidates(
    segments: &[SegmentInfo],
    segment_bytes: u64,
    max_journal_bytes: u64,
    flushed_seq: Seq,
    durable_seq: Seq,
    skip: &dyn Fn(u64) -> bool,
    limit: usize,
) -> Vec<u64> {
    let total = segments.len() as u64 * segment_bytes;
    if total <= max_journal_bytes {
        return Vec::new();
    }
    let over = total - max_journal_bytes;
    let need = over.div_ceil(segment_bytes.max(1)) as usize;
    segments
        .iter()
        .filter(|s| {
            !s.active && s.last_seq <= flushed_seq && s.last_seq <= durable_seq && !skip(s.segment)
        })
        .map(|s| s.segment)
        .take(need.min(limit))
        .collect()
}

/// A segment whose live journal values fill more than this share of it is not relocated:
/// moving it would free little and, when the live set itself exceeds the budget, GC
/// would rewrite the same values forever.
pub(crate) fn too_dense(live_bytes: u64, segment_bytes: u64) -> bool {
    live_bytes.saturating_mul(4) > segment_bytes.saturating_mul(3)
}
