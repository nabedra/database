//! The files that a server read last, as they are in the bucket, so that asking again reads nothing.
use crate::{
    scheduling::MemoryCharge,
    storage::{IndexedShard, ObjectHash},
};
use bytes::Bytes;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

#[cfg(any(test, feature = "s3"))]
const CEILING: u64 = 64 << 20;
/// What one file takes besides its bytes.
const EACH: usize = 512;

pub(crate) struct KeptFiles {
    limit: usize,
    state: Mutex<State>,
    /// Given back after the files.
    charge: MemoryCharge,
}

#[derive(Default)]
struct State {
    files: BTreeMap<Arc<str>, File>,
    /// The name of each file by when it was used.
    used: BTreeMap<u64, Arc<str>>,
    clock: u64,
    bytes: usize,
}

struct File {
    digest: ObjectHash,
    bytes: Bytes,
    used: u64,
}

impl KeptFiles {
    #[cfg(any(test, feature = "s3"))]
    pub fn envelope(total: u64, headroom: u64) -> u64 {
        CEILING.min(total / 8).min(headroom)
    }

    #[cfg(any(test, feature = "s3"))]
    pub fn new(charge: MemoryCharge) -> Arc<Self> {
        Arc::new(Self {
            limit: usize::try_from(charge.bytes()).unwrap_or(usize::MAX),
            state: Mutex::default(),
            charge,
        })
    }

    pub fn reserved_bytes(&self) -> u64 {
        self.charge.bytes()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn get(&self, shard: &IndexedShard) -> Option<Bytes> {
        let mut state = self.state();
        let state = &mut *state;
        let (name, _) = state.files.get_key_value(shard.file.object.as_str())?;
        let name = Arc::clone(name);
        let file = state.files.get_mut(&name)?;
        if file.digest != shard.object_sha256 {
            return None;
        }
        state.clock += 1;
        state.used.remove(&file.used);
        file.used = state.clock;
        state.used.insert(file.used, name);
        Some(file.bytes.clone())
    }

    /// Keeps a file that matches its digest, in the place of those that nobody used for longest.
    pub fn keep(&self, shard: &IndexedShard, bytes: &Bytes) {
        let size = bytes.len() + shard.file.object.len() + EACH;
        if size > self.limit / 2 {
            return;
        }
        let mut state = self.state();
        if state.files.contains_key(shard.file.object.as_str()) {
            return;
        }
        while state.bytes + size > self.limit {
            let Some((_, name)) = state.used.pop_first() else {
                return;
            };
            if let Some(old) = state.files.remove(&name) {
                state.bytes -= old.bytes.len() + name.len() + EACH;
            }
        }
        state.clock += 1;
        let (name, used): (Arc<str>, _) = (shard.file.object.as_str().into(), state.clock);
        state.bytes += size;
        state.used.insert(used, Arc::clone(&name));
        let file = File {
            digest: shard.object_sha256,
            bytes: bytes.clone(),
            used,
        };
        state.files.insert(name, file);
    }
}
