//! Gateway caches for the per-query rounds that are not the query itself
//! (contract-w2 2.4, gateway rules 4 and 5): table-wide BM25 counts per
//! (table, column, analyzed text), 5 s and 4 MiB; closed floors per range,
//! 500 ms while snapshot queries run.
use crate::oltp_replication::{
    search_rpc::TextStats,
    types::{ColumnId, CommitTs},
};
use std::{
    collections::HashMap,
    sync::Mutex,
    time::Duration,
};
use tokio::time::Instant;
use uuid::Uuid;

pub(crate) const STATS_TTL: Duration = Duration::from_secs(5);
const STATS_BYTES: usize = 4 << 20;
pub(crate) const FLOORS_TTL: Duration = Duration::from_millis(500);
const MAX_FLOORS: usize = 4096;

/// `(table, column, analyzed terms)`.
pub(crate) type StatsKey = (Uuid, ColumnId, Vec<String>);

#[derive(Default)]
pub(crate) struct StatsCache {
    inner: Mutex<StatsLru>,
}
#[derive(Default)]
struct StatsLru {
    entries: HashMap<StatsKey, StatsEntry>,
    bytes: usize,
    sequence: u64,
}
struct StatsEntry {
    stats: TextStats,
    inserted: Instant,
    bytes: usize,
    last_used: u64,
}
impl StatsEntry {
    fn live_at(&self, now: Instant) -> bool {
        now.saturating_duration_since(self.inserted) < STATS_TTL
    }
}
fn cost(key: &StatsKey, stats: &TextStats) -> usize {
    let terms: usize = key.2.iter().map(|t| t.len() + 24).sum();
    terms + stats.df.len() * 8 + 128
}
impl StatsCache {
    pub(crate) fn get(&self, key: &StatsKey) -> Option<TextStats> {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let sequence = inner.sequence.wrapping_add(1);
        let entry = inner.entries.get_mut(key)?;
        if !entry.live_at(nabedra_rt::time::now()) {
            return None;
        }
        entry.last_used = sequence;
        let stats = entry.stats.clone();
        inner.sequence = sequence;
        Some(stats)
    }
    pub(crate) fn put(&self, key: StatsKey, stats: TextStats) {
        let bytes = cost(&key, &stats);
        if bytes > STATS_BYTES {
            return;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let now = nabedra_rt::time::now();
        let sequence = inner.sequence.wrapping_add(1);
        inner.sequence = sequence;
        if let Some(old) = inner.entries.remove(&key) {
            inner.bytes -= old.bytes;
        }
        // Reclaim expired entries before evicting the least recently used live entry.
        while inner.bytes + bytes > STATS_BYTES {
            let victim = inner
                .entries
                .iter()
                .min_by_key(|(_, entry)| {
                    (entry.live_at(now), std::cmp::Reverse(sequence.wrapping_sub(entry.last_used)))
                })
                .map(|(k, _)| k.clone());
            let Some(victim) = victim else { break };
            if let Some(old) = inner.entries.remove(&victim) {
                inner.bytes -= old.bytes;
            }
        }
        inner.bytes += bytes;
        inner.entries.insert(key, StatsEntry {
            stats,
            inserted: now,
            bytes,
            last_used: sequence,
        });
    }
}

/// A range's closed floor `(ts, unix_ms)` and its bound, as one replica reported them.
pub(crate) type Floor = (Option<(CommitTs, u64)>, CommitTs);

#[derive(Default)]
pub(crate) struct FloorCache {
    inner: Mutex<HashMap<(Uuid, Uuid), (Floor, Instant)>>,
}
impl FloorCache {
    pub(crate) fn get(&self, table_id: Uuid, group_id: Uuid) -> Option<Floor> {
        let now = nabedra_rt::time::now();
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner
            .get(&(table_id, group_id))
            .filter(|(_, at)| now.saturating_duration_since(*at) < FLOORS_TTL)
            .map(|(floor, _)| *floor)
    }
    pub(crate) fn put(&self, table_id: Uuid, group_id: Uuid, floor: Floor) {
        let now = nabedra_rt::time::now();
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if inner.len() >= MAX_FLOORS {
            inner.retain(|_, (_, at)| now.saturating_duration_since(*at) < FLOORS_TTL);
            if inner.len() >= MAX_FLOORS {
                inner.clear();
            }
        }
        inner.insert((table_id, group_id), (floor, now));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn vs06_stats_eviction_tracks_reads_without_renewing_ttl() {
        let cache = StatsCache::default();
        let key = |column| (Uuid::nil(), column, Vec::new());
        let stats = TextStats { docs: 1, words: 1, df: vec![0; STATS_BYTES / 16 - 16] };
        cache.put(key(1), stats.clone());
        tokio::time::advance(Duration::from_secs(1)).await;
        cache.put(key(2), stats.clone());
        assert!(cache.get(&key(1)).is_some());
        cache.put(key(3), stats);
        assert!(cache.get(&key(2)).is_none());
        assert!(cache.get(&key(1)).is_some());
        assert!(cache.get(&key(3)).is_some());
        tokio::time::advance(Duration::from_secs(4)).await;
        assert!(cache.get(&key(1)).is_none());
        assert!(cache.get(&key(3)).is_some());
    }
}
