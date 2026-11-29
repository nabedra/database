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
    entries: HashMap<StatsKey, (TextStats, Instant, usize)>,
    bytes: usize,
}
fn cost(key: &StatsKey, stats: &TextStats) -> usize {
    let terms: usize = key.2.iter().map(|t| t.len() + 24).sum();
    terms + stats.df.len() * 8 + 128
}
impl StatsCache {
    pub(crate) fn get(&self, key: &StatsKey) -> Option<TextStats> {
        let now = nabedra_rt::time::now();
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner
            .entries
            .get(key)
            .filter(|(_, at, _)| now.saturating_duration_since(*at) < STATS_TTL)
            .map(|(stats, _, _)| stats.clone())
    }
    pub(crate) fn put(&self, key: StatsKey, stats: TextStats) {
        let bytes = cost(&key, &stats);
        if bytes > STATS_BYTES {
            return;
        }
        let now = nabedra_rt::time::now();
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((_, _, old)) = inner.entries.remove(&key) {
            inner.bytes -= old;
        }
        // Expired entries go first, then the oldest.
        while inner.bytes + bytes > STATS_BYTES {
            let victim = inner
                .entries
                .iter()
                .min_by_key(|(_, (_, at, _))| *at)
                .map(|(k, _)| k.clone());
            let Some(victim) = victim else { break };
            if let Some((_, _, old)) = inner.entries.remove(&victim) {
                inner.bytes -= old;
            }
        }
        inner.bytes += bytes;
        inner.entries.insert(key, (stats, now, bytes));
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
