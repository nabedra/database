//! The parts of files that a server read last, as they are in the bucket, so that asking again reads
//! nothing.
use crate::{
    scheduling::MemoryCharge,
    storage::{IndexedShard, ObjectHash},
};
use bytes::Bytes;
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

#[cfg(any(test, feature = "s3"))]
const CEILING: u64 = 64 << 20;
/// What one part of a file takes besides its bytes.
const EACH: usize = 512;

pub(crate) struct KeptFiles {
    limit: usize,
    state: Mutex<State>,
    /// Given back after the files.
    charge: MemoryCharge,
}

#[derive(Default)]
struct State {
    parts: BTreeMap<Place, Part>,
    /// The place of each part by when it was used.
    used: BTreeMap<u64, Place>,
    clock: u64,
    bytes: usize,
}

/// The name of a file, and where the part starts.
type Place = (Arc<str>, u64);

struct Part {
    digest: ObjectHash,
    bytes: Bytes,
    used: u64,
}

fn size(name: &str, bytes: &Bytes) -> usize {
    bytes.len() + name.len() + EACH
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

    /// Bytes of a file that matched their checksums, when one part has them all.
    pub fn get(&self, shard: &IndexedShard, range: &Range<u64>) -> Option<Bytes> {
        let mut state = self.state();
        let state = &mut *state;
        let wanted: Place = (shard.file.object.as_str().into(), range.start);
        let (place, part) = state.parts.range_mut(..=&wanted).next_back()?;
        if place.0 != wanted.0 || part.digest != shard.object_sha256 {
            return None;
        }
        let from = usize::try_from(range.start - place.1).ok()?;
        let to = usize::try_from(range.end - place.1).ok()?;
        if to > part.bytes.len() {
            return None;
        }
        state.clock += 1;
        state.used.remove(&part.used);
        part.used = state.clock;
        state.used.insert(part.used, place.clone());
        Some(part.bytes.slice(from..to))
    }

    /// Keeps bytes that match their checksums, in the place of those that nobody used for longest.
    pub fn keep(&self, shard: &IndexedShard, start: u64, bytes: &Bytes) {
        let object = shard.file.object.as_str();
        let own = size(object, bytes);
        if own > self.limit / 2 {
            return;
        }
        let mut state = self.state();
        let place: Place = (object.into(), start);
        if let Some(there) = state.parts.get(&place) {
            if there.bytes.len() >= bytes.len() {
                return;
            }
            let used = there.used;
            state.forget(used);
        }
        while state.bytes + own > self.limit {
            let Some((used, _)) = state.used.first_key_value() else {
                return;
            };
            let used = *used;
            state.forget(used);
        }
        state.clock += 1;
        let used = state.clock;
        state.bytes += own;
        state.used.insert(used, place.clone());
        let part = Part {
            digest: shard.object_sha256,
            bytes: bytes.clone(),
            used,
        };
        state.parts.insert(place, part);
    }
}

impl State {
    fn forget(&mut self, used: u64) {
        if let Some(place) = self.used.remove(&used)
            && let Some(old) = self.parts.remove(&place)
        {
            self.bytes -= size(&place.0, &old.bytes);
        }
    }
}
