//! What a query may use: memory out of the worker's budget, and temporary files on its disk.
use crate::{
    scheduling::{MemoryCharge, ResourceScheduler},
    worker_pool::WorkerPool,
};
use nabedra_columnar::operators::{Disk, Memory, Space};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, PoisonError,
    atomic::{AtomicU64, Ordering},
};

/// Memory is asked of the worker in pieces of this size, so that steps don't ask it for every batch.
const PIECE: u64 = 8 << 20;

/// The memory of one query. It can hold its own grant, and more while the worker has it.
pub(super) struct Budget {
    scheduler: ResourceScheduler,
    node: u64,
    limit: u64,
    /// Left free on the worker, so that a query that is about to start can.
    headroom: u64,
    state: Mutex<Granted>,
}

#[derive(Default)]
struct Granted {
    used: u64,
    peak: u64,
    own: u64,
    more: Vec<MemoryCharge>,
}

impl Granted {
    fn total(&self) -> u64 {
        self.own + self.more.iter().map(MemoryCharge::bytes).sum::<u64>()
    }
}

impl Budget {
    /// `own` bytes are granted already, to the job that runs the query.
    fn new(
        scheduler: ResourceScheduler,
        node: u64,
        own: u64,
        limit: u64,
        headroom: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            scheduler,
            node,
            limit: limit.max(own),
            headroom,
            state: Mutex::new(Granted {
                own,
                ..Granted::default()
            }),
        })
    }

    /// For a job of the pool that has `own` bytes.
    pub fn of_job(pool: &WorkerPool, own: u64, threads: u64) -> Arc<Self> {
        let resources = pool.resources();
        let task = resources.task_memory_limit_bytes;
        // Each thread may hold what one task may, and one more task can always start beside them.
        let limit = task.saturating_mul(threads);
        let headroom = task.min(resources.working_bytes() / 8);
        Self::new(pool.scheduler().clone(), 0, own, limit, headroom)
    }

    fn state(&self) -> MutexGuard<'_, Granted> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn peak(&self) -> u64 {
        self.state().peak
    }

    /// The job that started the query ends, but its rows are still being read: what they hold is
    /// asked of the worker on its own account.
    pub fn outlive_job(&self) -> bool {
        let mut state = self.state();
        let missing = state.used.saturating_sub(state.total() - state.own);
        if missing > 0 {
            match self.scheduler.charge_memory(self.node, missing) {
                Ok(charge) => state.more.push(charge),
                Err(_) => return false,
            }
        }
        state.own = 0;
        true
    }
}

impl Memory for Budget {
    fn grow(&self, bytes: usize) -> bool {
        let mut state = self.state();
        let Some(used) = state.used.checked_add(bytes as u64) else {
            return false;
        };
        if used > self.limit {
            return false;
        }
        let total = state.total();
        if used > total {
            let missing = used - total;
            let piece = missing.max(PIECE).min(self.limit - total);
            let charge =
                self.scheduler
                    .charge_memory_with_headroom(self.node, piece, self.headroom);
            match charge {
                Ok(charge) => state.more.push(charge),
                Err(_) => return false,
            }
        }
        state.used = used;
        state.peak = state.peak.max(used);
        true
    }

    fn shrink(&self, bytes: usize) {
        let mut state = self.state();
        state.used = state.used.saturating_sub(bytes as u64);
        // Two pieces stay, so that a step that grows and shrinks around a limit doesn't ask each time.
        while let Some(last) = state.more.last().map(MemoryCharge::bytes) {
            if state.total() - last < state.used + 2 * PIECE {
                break;
            }
            state.more.pop();
        }
    }
}

/// Counts what one step holds, out of the budget of its query.
pub(super) struct Tally {
    whole: Arc<Budget>,
    now: AtomicU64,
    peak: AtomicU64,
}

impl Tally {
    pub fn peak(&self) -> u64 {
        self.peak.load(Ordering::Relaxed)
    }

    /// The same step held this much on another worker.
    pub fn saw(&self, bytes: u64) {
        self.peak.fetch_max(bytes, Ordering::Relaxed);
    }
}

impl Memory for Tally {
    fn grow(&self, bytes: usize) -> bool {
        if !self.whole.grow(bytes) {
            return false;
        }
        let now = self.now.fetch_add(bytes as u64, Ordering::Relaxed) + bytes as u64;
        self.peak.fetch_max(now, Ordering::Relaxed);
        true
    }

    fn shrink(&self, bytes: usize) {
        self.now.fetch_sub(bytes as u64, Ordering::Relaxed);
        self.whole.shrink(bytes);
    }
}

/// What one step of a query may use, and what it used.
#[derive(Clone)]
pub(super) struct StepSpace {
    pub space: Space,
    pub memory: Arc<Tally>,
    pub disk: Arc<Disk>,
}

impl StepSpace {
    pub fn new(budget: &Arc<Budget>, disk: &Arc<Disk>) -> Self {
        let memory = Arc::new(Tally {
            whole: Arc::clone(budget),
            now: AtomicU64::new(0),
            peak: AtomicU64::new(0),
        });
        let disk = Arc::new(Disk::part(disk));
        Self {
            space: Space::new(Arc::clone(&memory) as _, Arc::clone(&disk)),
            memory,
            disk,
        }
    }
}

/// Files that were read, in memory. When the budget has no room for one more, one at a time still
/// goes on, so that a query with little memory is slow and not stuck.
pub(super) struct Files {
    memory: Arc<Budget>,
    alone: Mutex<bool>,
    free: Condvar,
}

/// The memory of one file, given back when it is dropped.
pub(super) struct FileSpace {
    files: Arc<Files>,
    /// Nothing for the file that goes on alone.
    granted: Option<usize>,
}

impl FileSpace {
    /// Makes it as large as the bytes that came to be needed, if there is memory for that.
    pub fn fits(&mut self, bytes: usize) -> bool {
        let Some(granted) = &mut self.granted else {
            return false;
        };
        if bytes > *granted && !self.files.memory.grow(bytes - *granted) {
            return false;
        }
        if bytes < *granted {
            self.files.memory.shrink(*granted - bytes);
        }
        *granted = bytes;
        true
    }
}

impl Files {
    /// The most bytes of one file to have at once.
    pub fn at_once(&self) -> u64 {
        self.memory.limit / 8
    }

    pub fn new(memory: Arc<Budget>) -> Arc<Self> {
        Arc::new(Self {
            memory,
            alone: Mutex::new(false),
            free: Condvar::new(),
        })
    }

    pub fn space(self: &Arc<Self>, bytes: usize) -> FileSpace {
        let mut alone = self.alone.lock().unwrap_or_else(PoisonError::into_inner);
        let granted = loop {
            if self.memory.grow(bytes) {
                break Some(bytes);
            }
            if !*alone {
                *alone = true;
                break None;
            }
            alone = self
                .free
                .wait(alone)
                .unwrap_or_else(PoisonError::into_inner);
        };
        FileSpace {
            files: Arc::clone(self),
            granted,
        }
    }

    /// The same for a file that isn't needed yet, which has no reason to wait.
    pub fn space_now(self: &Arc<Self>, bytes: usize) -> Option<FileSpace> {
        // As much again stays free for the steps that work on the files.
        let enough = self.memory.grow(2 * bytes);
        if enough {
            self.memory.shrink(bytes);
        }
        enough.then(|| FileSpace {
            files: Arc::clone(self),
            granted: Some(bytes),
        })
    }
}

/// Memory of a step with a lower limit of its own.
pub(super) struct Capped {
    pub whole: Arc<dyn Memory>,
    pub limit: usize,
    pub used: std::sync::atomic::AtomicUsize,
}

impl Memory for Capped {
    fn grow(&self, bytes: usize) -> bool {
        let before = self.used.fetch_add(bytes, Ordering::Relaxed);
        if before.saturating_add(bytes) > self.limit || !self.whole.grow(bytes) {
            self.used.fetch_sub(bytes, Ordering::Relaxed);
            return false;
        }
        true
    }

    fn shrink(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::Relaxed);
        self.whole.shrink(bytes);
    }
}

impl Drop for FileSpace {
    fn drop(&mut self) {
        match self.granted {
            Some(bytes) => self.files.memory.shrink(bytes),
            None => {
                *self
                    .files
                    .alone
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = false;
            }
        }
        self.files.free.notify_all();
    }
}
