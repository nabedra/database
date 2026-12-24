use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{Error, Result};

/// The memory of a query. Operators ask before they grow.
pub trait Memory: Send + Sync {
    /// Whether the operator can hold this many bytes more. After `false` it uses temporary disk.
    fn grow(&self, bytes: usize) -> bool;
    /// Gives back bytes that `grow` granted.
    fn shrink(&self, bytes: usize);
}

/// The temporary disk of a query: a directory that exists, and how many bytes may be in it at once.
pub struct Disk {
    pub(super) dir: PathBuf,
    limit: u64,
    used: AtomicU64,
    written: AtomicU64,
    /// The disk this one is a part of, which has the limit.
    whole: Option<Arc<Disk>>,
    room: Option<Room>,
    /// Up to here the disk has been asked for room.
    asked: AtomicU64,
}

/// Is asked to have so many bytes free on the disk, by deleting what others keep there.
type Room = Box<dyn Fn(u64) + Send + Sync>;
/// How much room is asked for at once.
const AHEAD: u64 = 64 << 20;

impl std::fmt::Debug for Disk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Disk")
            .field("dir", &self.dir)
            .field("limit", &self.limit)
            .field("used", &self.used)
            .field("written", &self.written)
            .finish_non_exhaustive()
    }
}

impl Disk {
    pub fn new(dir: impl Into<PathBuf>, limit: u64) -> Self {
        Self {
            dir: dir.into(),
            limit,
            used: AtomicU64::new(0),
            written: AtomicU64::new(0),
            whole: None,
            room: None,
            asked: AtomicU64::new(0),
        }
    }

    /// `room` is asked before the bytes are written that it makes room for.
    pub fn with_room(self, room: Room) -> Self {
        Self {
            room: Some(room),
            ..self
        }
    }

    /// Counts what one step writes, under the limit of the whole query.
    pub fn part(whole: &Arc<Self>) -> Self {
        Self {
            whole: Some(Arc::clone(whole)),
            ..Self::new(whole.dir.clone(), u64::MAX)
        }
    }

    /// Bytes in temporary files now.
    pub fn used(&self) -> u64 {
        self.used.load(Ordering::Relaxed)
    }

    /// Bytes written to temporary files since the start.
    pub fn written(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }

    pub(super) fn take(&self, bytes: u64) -> Result<()> {
        let needed = self.used.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if needed > self.limit {
            self.used.fetch_sub(bytes, Ordering::Relaxed);
            return Err(Error::Resources { needed });
        }
        if let Some(whole) = &self.whole {
            whole.take(bytes).inspect_err(|_| {
                self.used.fetch_sub(bytes, Ordering::Relaxed);
            })?;
        }
        self.written.fetch_add(bytes, Ordering::Relaxed);
        if let Some(room) = &self.room
            && needed > self.asked.load(Ordering::Relaxed)
        {
            room(bytes + AHEAD);
            self.asked.store(needed + AHEAD / 2, Ordering::Relaxed);
        }
        Ok(())
    }

    pub(super) fn give(&self, bytes: u64) {
        self.used.fetch_sub(bytes, Ordering::Relaxed);
        if let Some(whole) = &self.whole {
            whole.give(bytes);
        }
    }
}

/// What an operator may use. Clones share the same memory and disk.
#[derive(Clone)]
pub struct Space {
    pub(super) memory: Arc<dyn Memory>,
    pub(super) disk: Arc<Disk>,
}

impl Space {
    pub fn new(memory: Arc<dyn Memory>, disk: Arc<Disk>) -> Self {
        Self { memory, disk }
    }

    pub(super) fn hold(&self) -> Held {
        Held {
            memory: Arc::clone(&self.memory),
            bytes: 0,
        }
    }
}

/// Granted bytes, given back when dropped.
pub(super) struct Held {
    memory: Arc<dyn Memory>,
    bytes: usize,
}

impl Held {
    /// Holds exactly `bytes`. When more is refused it keeps what it had.
    pub fn set(&mut self, bytes: usize) -> bool {
        if bytes > self.bytes {
            if !self.memory.grow(bytes - self.bytes) {
                return false;
            }
        } else if bytes < self.bytes {
            self.memory.shrink(self.bytes - bytes);
        }
        self.bytes = bytes;
        true
    }

    pub fn add(&mut self, bytes: usize) -> bool {
        self.set(self.bytes + bytes)
    }

    /// Bytes for something that can't be written to disk and read in parts.
    pub fn need(&mut self, bytes: usize) -> Result<()> {
        if self.set(bytes) {
            Ok(())
        } else {
            Err(Error::Resources {
                needed: bytes as u64,
            })
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.set(0);
    }
}
