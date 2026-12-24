//! What a query may use: memory out of the worker's budget, and temporary files on its disk.
use crate::{
    protocol::{ErrorCode, Outcome, ProtocolError},
    scheduling::{MemoryCharge, ResourceScheduler},
    worker_pool::WorkerPool,
};
use nabedra_columnar::{
    Error, Resource, Result,
    operators::{Disk, Memory, Space},
};
use std::{
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

/// Memory is asked of the worker in pieces of this size, so that steps don't ask it for every batch.
const PIECE: u64 = 8 << 20;
/// Memory of the worker that long queries never take.
const APART: u64 = 256 << 20;
/// How long a query waits for memory that others hold, when it can't go on without it.
const WAIT: Duration = Duration::from_secs(30);
/// How long it waits for memory that its own threads hold.
const WAIT_OWN: Duration = Duration::from_secs(5);

/// The memory of one query. It can hold its own grant, and more while the worker has it.
///
/// Steps that can use the disk ask with `grow`. It stops some way before the limit of the query and that
/// of the worker, and what is left between them is for `need`: the batches in work, which are few.
pub(super) struct Budget {
    scheduler: ResourceScheduler,
    node: u64,
    threads: u64,
    limit: u64,
    /// All that the process can have.
    process: u64,
    /// Left free on the worker by steps that can use the disk, so that others can start, and by those
    /// that can't. The second is for short reads and for requests, which are over soon.
    headroom: u64,
    apart: u64,
    state: Mutex<Granted>,
}

impl Drop for Budget {
    fn drop(&mut self) {
        crate::process::tidy(self.process);
    }
}

/// The most memory of a short read. One that needs more runs again as a long one.
const SHORT_LIMIT: u64 = 256 << 20;

/// The three questions of [`Memory`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum Ask {
    Grow,
    Little,
    Need,
}

/// Why memory was refused.
enum Refused {
    /// The query has its limit.
    Limit,
    /// The worker has no more now.
    Worker,
}

#[derive(Default)]
struct Granted {
    used: u64,
    peak: u64,
    own: u64,
    more: Vec<MemoryCharge>,
    /// Granted since the memory of the process was last looked at.
    unseen: u64,
}

impl Granted {
    fn total(&self) -> u64 {
        self.own + self.more.iter().map(MemoryCharge::bytes).sum::<u64>()
    }
}

impl Budget {
    /// For a job of the pool that has `own` bytes.
    pub fn of_job(pool: &WorkerPool, own: u64, threads: u64) -> Arc<Self> {
        let resources = pool.resources();
        let task = resources.task_memory_limit_bytes;
        let working = resources.working_bytes();
        let apart = APART.min(working / 8);
        let most = working.saturating_sub(pool.kept_bytes() + apart);
        // Each thread may hold what one task may, and one more task can always start beside them.
        Arc::new(Self {
            scheduler: pool.scheduler().clone(),
            node: 0,
            threads,
            limit: task.saturating_mul(threads).min(most).max(own),
            process: resources.memory_limit_bytes,
            headroom: apart + task.min(working / 16),
            apart,
            state: Mutex::new(Granted {
                own,
                ..Granted::default()
            }),
        })
    }

    /// For a short read. It can use what long queries leave free, because that is what it is left for.
    pub fn of_short(pool: &WorkerPool, own: u64) -> Arc<Self> {
        let mut job = Self::of_job(pool, own, 1);
        let one = Arc::get_mut(&mut job).expect("nobody else has it yet");
        one.limit = one.limit.min(SHORT_LIMIT).max(own);
        (one.headroom, one.apart) = (0, 0);
        job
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

impl Budget {
    fn ask(&self, bytes: u64, ask: Ask) -> std::result::Result<(), Refused> {
        let needed = ask == Ask::Need;
        let mut state = self.state();
        let used = state.used.checked_add(bytes).ok_or(Refused::Limit)?;
        let (limit, headroom) = match ask {
            Ask::Need => (self.limit, self.apart),
            Ask::Little => (
                self.limit - self.limit / 8,
                self.headroom.midpoint(self.apart),
            ),
            Ask::Grow => (self.limit - self.limit / 4, self.headroom),
        };
        if used > limit {
            return Err(Refused::Limit);
        }
        // What the steps say is compared with what the process has. When it has more, they write to the
        // disk early: the system ends a process that passes its memory, with every query in it.
        state.unseen += bytes;
        if state.unseen >= PIECE || state.unseen > self.limit / 64 {
            let most = self.process + if needed { self.process / 8 } else { 0 };
            crate::process::tidy(self.process);
            if crate::process::held_bytes() + bytes > most {
                crate::process::give_back();
                return Err(Refused::Worker);
            }
            state.unseen = 0;
        }
        let total = state.total();
        if used > total {
            let missing = used - total;
            let piece = missing.max(PIECE).min(self.limit - total);
            let charge = |bytes| {
                let scheduler = &self.scheduler;
                scheduler.charge_memory_with_headroom(self.node, bytes, headroom)
            };
            let charge = charge(piece).or_else(|error| match needed && missing < piece {
                true => charge(missing),
                false => Err(error),
            });
            state.more.push(charge.map_err(|_| Refused::Worker)?);
        }
        state.used = used;
        state.peak = state.peak.max(used);
        Ok(())
    }
}

impl Memory for Budget {
    fn grow(&self, bytes: usize) -> bool {
        self.ask(bytes as u64, Ask::Grow).is_ok()
    }

    fn little(&self, bytes: usize) -> bool {
        self.ask(bytes as u64, Ask::Little).is_ok()
    }

    fn need(&self, bytes: usize) -> Result<()> {
        self.wait_for(bytes as u64)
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

impl Budget {
    /// Takes memory that the query can't go on without. It waits for what other queries have, and for a
    /// moment for what other threads of the same query have, which end a batch or a file meanwhile.
    fn wait_for(&self, bytes: u64) -> Result<()> {
        let started = nabedra_rt::time::now_std();
        loop {
            let Err(refused) = self.ask(bytes, Ask::Need) else {
                return Ok(());
            };
            let needed = self.state().used.saturating_add(bytes);
            let waited = nabedra_rt::time::elapsed(started);
            let late = !waits() || waited > WAIT;
            let alone = self.threads == 1 || bytes > self.limit;
            if matches!(refused, Refused::Limit) && (late || alone || waited > WAIT_OWN) {
                return Err(Error::Resources {
                    what: Resource::Memory,
                    needed,
                    had: self.limit,
                });
            }
            if late {
                return Err(Error::Source(Box::new(ProtocolError::new(
                    ErrorCode::Overloaded,
                    "other queries hold the memory of this worker. Run it again, run fewer at once, or \
                     give the worker more memory (memory_limit_bytes)",
                    Outcome::NotApplied,
                ))));
            }
            // Other queries write to the disk or end meanwhile, because nothing is left for them either.
            super::meter::idle(|| nabedra_rt::time::thread_sleep(Duration::from_millis(5)));
        }
    }
}

/// Threads of a simulation can't wait for each other this way.
fn waits() -> bool {
    #[cfg(feature = "sim")]
    if nabedra_rt::sim::world().is_some() {
        return false;
    }
    true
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

    fn count(&self, bytes: u64) {
        let now = self.now.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.peak.fetch_max(now, Ordering::Relaxed);
    }

    /// The same step held this much on another worker.
    pub fn saw(&self, bytes: u64) {
        self.peak.fetch_max(bytes, Ordering::Relaxed);
    }
}

impl Memory for Tally {
    fn grow(&self, bytes: usize) -> bool {
        let granted = self.whole.grow(bytes);
        if granted {
            self.count(bytes as u64);
        }
        granted
    }

    fn little(&self, bytes: usize) -> bool {
        let granted = self.whole.little(bytes);
        if granted {
            self.count(bytes as u64);
        }
        granted
    }

    fn need(&self, bytes: usize) -> Result<()> {
        self.whole.need(bytes)?;
        self.count(bytes as u64);
        Ok(())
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

/// Files that were read, in memory.
///
/// A reader never waits for another reader: one that has its bytes can itself wait for the rows of the
/// other, as the two sides of a join do. So each has a part that is small enough for all threads to have
/// one at once out of what is left for those who need it.
pub(super) struct Files {
    memory: Arc<Budget>,
}

/// The memory of one file, given back when it is dropped.
pub(super) struct FileSpace {
    memory: Arc<Budget>,
    granted: usize,
}

impl FileSpace {
    /// Makes it as large as the bytes that came to be needed, if there is memory for that.
    pub fn fits(&mut self, bytes: usize) -> bool {
        if bytes > self.granted && !self.memory.grow(bytes - self.granted) {
            return false;
        }
        self.memory.shrink(self.granted.saturating_sub(bytes));
        self.granted = bytes;
        true
    }
}

impl Drop for FileSpace {
    fn drop(&mut self) {
        self.memory.shrink(self.granted);
    }
}

/// Bytes of one file that are asked for together, at most.
const AT_ONCE: u64 = 256 << 20;

impl Files {
    /// The most bytes of one file to have at once.
    pub fn at_once(&self) -> u64 {
        (self.memory.limit / 16).min(AT_ONCE)
    }

    pub fn new(memory: Arc<Budget>) -> Arc<Self> {
        Arc::new(Self { memory })
    }

    pub fn space(self: &Arc<Self>, bytes: usize) -> Result<FileSpace> {
        if !self.memory.grow(bytes) {
            self.memory.need(bytes)?;
        }
        Ok(self.granted(bytes))
    }

    fn granted(&self, bytes: usize) -> FileSpace {
        FileSpace {
            memory: Arc::clone(&self.memory),
            granted: bytes,
        }
    }

    /// The same, or nothing when there is no room now.
    pub fn space_at_once(self: &Arc<Self>, bytes: usize) -> Option<FileSpace> {
        self.memory.grow(bytes).then(|| self.granted(bytes))
    }

    /// The same for a file that isn't needed yet, which has no reason to wait.
    pub fn space_now(self: &Arc<Self>, bytes: usize) -> Option<FileSpace> {
        // As much again stays free for the steps that work on the files.
        let enough = self.memory.grow(2 * bytes);
        if enough {
            self.memory.shrink(bytes);
        }
        enough.then(|| self.granted(bytes))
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

    fn little(&self, bytes: usize) -> bool {
        let granted = self.whole.little(bytes);
        if granted {
            self.used.fetch_add(bytes, Ordering::Relaxed);
        }
        granted
    }

    fn need(&self, bytes: usize) -> Result<()> {
        self.whole.need(bytes)?;
        self.used.fetch_add(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::Relaxed);
        self.whole.shrink(bytes);
    }
}
