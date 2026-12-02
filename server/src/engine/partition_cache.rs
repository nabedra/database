//! Process-local cache for admitted reads of captured immutable partitions.
mod decoded;
#[cfg(test)]
pub(super) mod tests;

pub(super) use decoded::{DecodedPartition, PartitionBuilder};

use crate::{
    protocol::{Key, ProtocolError, TableDescriptor},
    scheduling::MemoryCharge,
    storage::{Namespace, ObjectHash, ObjectKey, PartitionFile},
    worker_pool::{Job, WorkerPool},
};
use arrow_array::RecordBatch;
use std::{
    mem::size_of,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

const CEILING: u64 = 16 << 20;
const BYTES_PER_SLOT: usize = 4 << 10;
const ARC_HEADER: usize = 2 * size_of::<usize>();
// Arc allocation metadata and small fixed accounting structures.
const FIXED: usize = size_of::<PartitionCache>() + ARC_HEADER + 256;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct CacheKey {
    binding: Uuid,
    // The catalog's ordered schema map gives the exact descriptor a canonical
    // encoding. Equality compares all encoded bytes, including long UTF-8 keys.
    identity: Vec<u8>,
}

impl CacheKey {
    fn entry_overhead(&self) -> Option<usize> {
        self.identity
            .capacity()
            .checked_add(size_of::<Entry>() + ARC_HEADER)
    }
}

struct BoundedSize {
    cap: usize,
    bytes: usize,
}

impl std::io::Write for BoundedSize {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if data.len() > self.cap - self.bytes {
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        self.bytes += data.len();
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Entry {
    decoded: DecodedPartition,
}

struct Resident {
    key: CacheKey,
    entry: Arc<Entry>,
    used: u64,
    bytes: usize,
}

struct State {
    // Preallocated and sorted by the exact key. The slot array is charged once.
    entries: Vec<Resident>,
    used: usize,
    clock: u64,
}

impl State {
    fn touch(&mut self, index: usize) {
        self.clock = self.clock.saturating_add(1);
        self.entries[index].used = self.clock;
    }
}

pub(super) struct PartitionCache {
    binding: Uuid,
    namespace: Box<str>,
    limit: usize,
    fixed: usize,
    state: Mutex<State>,
    // Drop resident allocations before giving the working bytes back.
    charge: MemoryCharge,
}

impl PartitionCache {
    pub(super) fn envelope(total: u64, headroom: u64) -> u64 {
        CEILING.min(total / 8).min(headroom)
    }

    pub(super) fn new(namespace: &Namespace, charge: MemoryCharge) -> Option<Arc<Self>> {
        let limit = usize::try_from(charge.bytes()).ok()?;
        let slots = (limit / BYTES_PER_SLOT).max(1);
        let prefix_bytes = namespace.as_str().len();
        let base = FIXED.checked_add(prefix_bytes)?;
        if base.checked_add(slots.checked_mul(size_of::<Resident>())?)? >= limit {
            return None;
        }
        let mut entries = Vec::new();
        entries.try_reserve_exact(slots).ok()?;
        let fixed = base.checked_add(entries.capacity().checked_mul(size_of::<Resident>())?)?;
        if fixed >= limit {
            return None;
        }
        Some(Arc::new(Self {
            // Each instance represents one connected worker-owned storage
            // binding (endpoint, region, bucket, namespace, and authority).
            binding: nabedra_rt::ids::uuid_v4(),
            namespace: namespace.as_str().into(),
            limit,
            fixed,
            state: Mutex::new(State {
                entries,
                used: fixed,
                clock: 0,
            }),
            charge,
        }))
    }

    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.charge.bytes()
    }

    #[cfg(test)]
    pub(super) fn key(
        &self,
        table: &TableDescriptor,
        file: &PartitionFile,
        admitted_bytes: u64,
    ) -> Option<CacheKey> {
        self.key_with_hash(table, file, None, admitted_bytes)
    }

    pub(super) fn key_with_hash(
        &self,
        table: &TableDescriptor,
        file: &PartitionFile,
        digest: Option<ObjectHash>,
        admitted_bytes: u64,
    ) -> Option<CacheKey> {
        let cap = self
            .limit
            .checked_sub(self.fixed)?
            .min(usize::try_from(admitted_bytes).unwrap_or(usize::MAX));
        if cap < self.namespace.len().checked_add(file.object.len())? {
            return None;
        }
        let object = ObjectKey::parse_partition(&file.object, table.id).ok()?;
        // These are the two canonical components of the full S3 object key.
        let fields = (
            (self.namespace.as_ref(), object.as_str()),
            table,
            &file.range,
            file.row_count,
            file.byte_size,
            file.payload_bytes,
            digest,
        );
        // Measure the exact escaped encoding before allocating. A catalog
        // range can contain long UTF-8 bounds even when this file is small.
        let mut size = BoundedSize { cap, bytes: 0 };
        serde_json::to_writer(&mut size, &fields).ok()?;
        let mut identity = Vec::new();
        identity.try_reserve_exact(size.bytes).ok()?;
        serde_json::to_writer(&mut identity, &fields).ok()?;
        Some(CacheKey {
            binding: self.binding,
            identity,
        })
    }

    pub(super) fn lookup(self: &Arc<Self>, key: &CacheKey) -> Option<PartitionBorrow> {
        if key.binding != self.binding {
            return None;
        }
        let mut state = self.state.try_lock().ok()?;
        let index = state
            .entries
            .binary_search_by(|entry| entry.key.cmp(key))
            .ok()?;
        state.touch(index);
        Some(PartitionBorrow {
            entry: state.entries[index].entry.clone(),
            _cache: self.clone(),
        })
    }

    pub(super) fn fill_budget(
        &self,
        key: &CacheKey,
        table: &TableDescriptor,
        file: &PartitionFile,
        extra_task_bytes: u64,
    ) -> Option<usize> {
        if key.binding != self.binding {
            return None;
        }
        let key_bytes = key.entry_overhead()?;
        let cache_bytes = self.limit.checked_sub(self.fixed)?.checked_sub(key_bytes)?;
        let task_bytes = usize::try_from(extra_task_bytes)
            .ok()?
            .checked_sub(key_bytes)?
            // The async guard and worker permit share one allocation.
            .checked_sub(size_of::<Mutex<bool>>() + ARC_HEADER)?;
        let limit = cache_bytes.min(task_bytes);
        (decoded::minimum_bytes(table, file)? <= limit).then_some(limit)
    }

    pub(super) fn publish(
        self: &Arc<Self>,
        key: CacheKey,
        decoded: DecodedPartition,
        permit: &FillPermit,
    ) -> Option<PartitionBorrow> {
        if key.binding != self.binding {
            return None;
        }
        let bytes = key.entry_overhead()?.checked_add(decoded.bytes())?;
        if bytes > self.limit.checked_sub(self.fixed)? {
            return None;
        }
        let mut state = self.state.try_lock().ok()?;
        let insertion = state
            .entries
            .binary_search_by(|entry| entry.key.cmp(&key))
            .err()?;
        let missing = bytes.saturating_sub(self.limit - state.used);
        if missing > 0 {
            let evictable = state
                .entries
                .iter()
                .filter(|entry| Arc::strong_count(&entry.entry) == 1)
                .map(|entry| entry.bytes)
                .sum::<usize>();
            if evictable < missing {
                return None;
            }
        }
        // Linearize publication with cancellation only for the final cache
        // transition. The cancellation side never takes the cache lock.
        let cancelled = permit.0.lock().ok()?;
        if *cancelled {
            return None;
        }
        let mut index = insertion;
        while bytes > self.limit - state.used || state.entries.len() == state.entries.capacity() {
            let victim = state
                .entries
                .iter()
                .enumerate()
                .filter(|(_, entry)| Arc::strong_count(&entry.entry) == 1)
                .min_by_key(|(_, entry)| entry.used)
                .map(|(index, _)| index)?;
            let evicted = state.entries.remove(victim);
            state.used -= evicted.bytes;
            if victim < index {
                index -= 1;
            }
        }
        let entry = Arc::new(Entry { decoded });
        let pin = PartitionBorrow {
            entry: entry.clone(),
            _cache: self.clone(),
        };
        state.clock = state.clock.saturating_add(1);
        let used = state.clock;
        state.entries.insert(
            index,
            Resident {
                key,
                entry,
                used,
                bytes,
            },
        );
        state.used += bytes;
        Some(pin)
    }
}

/// A pin cannot be cloned and keeps the cache reservation alive even during
/// teardown. The entry reference always drops before that reservation.
pub(super) struct PartitionBorrow {
    entry: Arc<Entry>,
    _cache: Arc<PartitionCache>,
}

impl PartitionBorrow {
    pub(super) fn batches(&self) -> &[RecordBatch] {
        self.entry.decoded.batches()
    }

    pub(super) fn find(&self, key: &Key) -> Option<(&RecordBatch, usize)> {
        self.entry.decoded.find(key)
    }

    pub(super) fn row_count(&self) -> usize {
        self.entry.decoded.row_count()
    }

    pub(super) fn payload_bytes(&self) -> usize {
        self.entry.decoded.payload_bytes()
    }
}

/// Queue CPU work with its already-admitted inputs. The job owns the
/// closure and its charges in drop order, at every await and after enqueue.
pub(super) async fn submit_charged<T, F>(
    pool: &WorkerPool,
    request: u64,
    task: MemoryCharge,
    fill: Option<MemoryCharge>,
    work: F,
) -> Result<Job<(T, MemoryCharge)>, ProtocolError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, ProtocolError> + Send + 'static,
{
    let job = ChargedWork { work, fill, task };
    // These are precharged standalone tasks. Ask only for a CPU grant. The
    // normal task limit applies to the established cold/query path.
    pool.submit_request(request, 1, 0, move |_, _| job.run())
        .await
}

struct ChargedWork<F> {
    work: F,
    fill: Option<MemoryCharge>,
    task: MemoryCharge,
}

impl<F> ChargedWork<F> {
    fn run<T>(self) -> Result<(T, MemoryCharge), ProtocolError>
    where
        F: FnOnce() -> Result<T, ProtocolError>,
    {
        let Self { work, fill, task } = self;
        let result = crate::scheduling::with_task_limit(task.bytes(), work);
        drop(fill);
        let value = result?;
        task.retain_output();
        Ok((value, task))
    }
}

/// The submit/receive future owns the guard and sends only the permit into
/// the executor. Dropping the guard fences publication by late completions.
pub(super) struct FillGuard(Arc<Mutex<bool>>);
pub(super) struct FillPermit(Arc<Mutex<bool>>);

impl FillGuard {
    pub(super) fn new() -> (Self, FillPermit) {
        let cancelled = Arc::new(Mutex::new(false));
        (Self(cancelled.clone()), FillPermit(cancelled))
    }
}

impl Drop for FillGuard {
    fn drop(&mut self) {
        *self.0.lock().unwrap() = true;
    }
}
