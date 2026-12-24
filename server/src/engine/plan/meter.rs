//! What each step of a query did, for `explain`.
use super::budget::StepSpace;
use crate::engine::files::Outside;
use nabedra_columnar::{Result, operators::Rows};
use std::{
    cell::Cell,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

thread_local! {
    /// Nanoseconds that other steps took inside the one that runs now on this thread.
    static OTHERS: Cell<u64> = const { Cell::new(0) };
}

/// One step of the work, with the text that explains it.
pub(super) struct Step {
    /// How deep it is under the last one.
    pub depth: usize,
    pub text: String,
    /// The steps it takes rows from, by their number.
    pub from: Vec<usize>,
    pub space: StepSpace,
    pub seen: Counts,
}

#[derive(Default)]
pub(super) struct Counts {
    pub rows_in: AtomicU64,
    pub rows_out: AtomicU64,
    /// The rows of all the files that a scan reads.
    pub all: OnceLock<u64>,
    /// Time on all threads together.
    pub nanos: AtomicU64,
    pub requests: AtomicU64,
    pub bytes: AtomicU64,
    pub files: AtomicU64,
    /// Nanoseconds of waiting for the bucket.
    pub waited: AtomicU64,
    /// Bytes of temporary disk on other workers.
    pub away: AtomicU64,
    /// The files of other systems that it reads.
    pub outside: OnceLock<Arc<Outside>>,
}

impl Step {
    /// The temporary disk it wrote, here and on other workers.
    pub fn disk(&self) -> u64 {
        self.space.disk.written() + self.seen.away.load(Ordering::Relaxed)
    }

    /// The time of `work` without that of the steps inside it.
    pub fn time<T>(&self, work: impl FnOnce() -> T) -> T {
        let before = OTHERS.replace(0);
        let start = nabedra_rt::time::now_std();
        let result = work();
        let all = nabedra_rt::time::elapsed(start).as_nanos() as u64;
        let others = OTHERS.replace(before + all);
        self.seen
            .nanos
            .fetch_add(all.saturating_sub(others), Ordering::Relaxed);
        result
    }

    /// The same rows, with their number and the time to make them written down here.
    pub fn watch(self: &Arc<Self>, mut rows: Rows) -> Rows {
        let step = Arc::clone(self);
        let schema = Arc::clone(rows.schema());
        Rows::new(
            schema,
            std::iter::from_fn(move || {
                let next = step.time(|| rows.next());
                if let Some(Ok(batch)) = &next {
                    let rows = batch.num_rows() as u64;
                    step.seen.rows_out.fetch_add(rows, Ordering::Relaxed);
                }
                next
            }),
        )
    }

    /// Counts the rows that come in.
    pub fn enter(self: &Arc<Self>, rows: Rows) -> Rows {
        let step = Arc::clone(self);
        let schema = Arc::clone(rows.schema());
        let rows = rows.inspect(move |next| {
            if let Ok(batch) = next {
                let rows = batch.num_rows() as u64;
                step.seen.rows_in.fetch_add(rows, Ordering::Relaxed);
            }
        });
        Rows::new(schema, rows)
    }

    /// The rows of `work`, whose time to start counts too.
    pub fn open(self: &Arc<Self>, work: impl FnOnce() -> Result<Rows>) -> Result<Rows> {
        Ok(self.watch(self.time(work)?))
    }
}

/// Waiting for another thread, which is no step's work.
pub(super) fn idle<T>(work: impl FnOnce() -> T) -> T {
    let start = nabedra_rt::time::now_std();
    let result = work();
    let waited = nabedra_rt::time::elapsed(start).as_nanos() as u64;
    OTHERS.set(OTHERS.get() + waited);
    result
}
