use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{Error, Resource, Result};

/// The memory of a query. Operators ask before they grow.
///
/// There are two questions, so that a query with little memory is slow and doesn't stop. What can go to
/// the disk asks with `grow`. What can't, such as the batches in work, asks with `need`: it gets what
/// `grow` leaves free, and a refusal ends the query.
pub trait Memory: Send + Sync {
    /// Whether the operator can hold this many bytes more. After `false` it uses temporary disk.
    fn grow(&self, bytes: usize) -> bool;
    /// Holds this many bytes more, or says with [`Error::Resources`] what the query had.
    fn need(&self, bytes: usize) -> Result<()>;
    /// Gives back bytes that were granted.
    fn shrink(&self, bytes: usize);
}

/// The temporary disk of a query: a directory that exists, and how many bytes may be in it at once.
#[derive(Debug)]
pub struct Disk {
    pub(super) dir: PathBuf,
    limit: u64,
    used: AtomicU64,
    written: AtomicU64,
    /// The disk this one is a part of, which has the limit.
    whole: Option<Arc<Disk>>,
}

impl Disk {
    pub fn new(dir: impl Into<PathBuf>, limit: u64) -> Self {
        Self {
            dir: dir.into(),
            limit,
            used: AtomicU64::new(0),
            written: AtomicU64::new(0),
            whole: None,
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
            return Err(Error::Resources {
                what: Resource::Disk,
                needed,
                had: self.limit,
            });
        }
        if let Some(whole) = &self.whole {
            whole.take(bytes).inspect_err(|_| {
                self.used.fetch_sub(bytes, Ordering::Relaxed);
            })?;
        }
        self.written.fetch_add(bytes, Ordering::Relaxed);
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

    /// Memory that is given back when dropped. It has nothing yet.
    pub fn hold(&self) -> Held {
        Held {
            memory: Arc::clone(&self.memory),
            bytes: 0,
        }
    }
}

/// Bytes that an operator gathers before it writes a file.
const LEAST: usize = 8 << 20;

/// Granted bytes, given back when dropped.
pub struct Held {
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

    /// Holds exactly `bytes`, for something that can't be written to disk and read in parts.
    pub fn need(&mut self, bytes: usize) -> Result<()> {
        if bytes > self.bytes {
            self.memory.need(bytes - self.bytes)?;
            self.bytes = bytes;
        } else {
            self.set(bytes);
        }
        Ok(())
    }

    /// As `set`, but a little is taken even when nothing is left for `grow`. Without it an operator would
    /// write each batch to a file of its own, and reading thousands of files takes longer.
    pub(super) fn reach(&mut self, bytes: usize) -> bool {
        self.set(bytes) || bytes <= LEAST && self.need(bytes).is_ok()
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.set(0);
    }
}
