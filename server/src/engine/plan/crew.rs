//! One query on several CPUs of its worker.
//!
//! The query is a job of the worker's pool, on one thread. It divides work into tasks, and other jobs
//! of the pool help with them while threads are free. The results come out in the order of the tasks,
//! so the number of threads never changes a result. A helper waits for nothing but its task: when it
//! finds none it leaves its thread to others, and the query always goes on alone.
use crate::worker_pool::WorkerPool;
use nabedra_columnar::{Error, Result};
use std::{
    collections::{BTreeMap, VecDeque},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
};

pub(super) type Task<T> = Box<dyn FnOnce() -> Result<T> + Send>;

#[derive(Clone)]
pub(super) struct Crew {
    /// Nobody helps without a pool.
    pool: Option<WorkerPool>,
    request: u64,
    threads: usize,
    /// What a decoder may take in one of these jobs.
    task_bytes: u64,
}

struct Shared<T> {
    state: Mutex<State<T>>,
    changed: Condvar,
}

struct State<T> {
    waiting: VecDeque<(usize, Task<T>)>,
    /// Results that nobody took yet.
    done: BTreeMap<usize, Result<T>>,
    /// The next result to give.
    next: usize,
    helpers: usize,
}

impl<T> Shared<T> {
    fn state(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The next task, unless its result would wait too long to be taken.
    fn claim(state: &mut State<T>, ahead: usize) -> Option<(usize, Task<T>)> {
        let index = state.waiting.front()?.0;
        (index < state.next.saturating_add(ahead))
            .then(|| state.waiting.pop_front())
            .flatten()
    }

    fn run(&self, index: usize, task: Task<T>) {
        let result = catch_unwind(AssertUnwindSafe(task)).unwrap_or_else(|_| {
            Err(Error::Source(
                "a part of the query stopped with an internal error".into(),
            ))
        });
        self.state().done.insert(index, result);
        self.changed.notify_all();
    }
}

impl Crew {
    pub fn new(pool: &WorkerPool, request: u64, task_bytes: u64) -> Self {
        let threads = pool.worker_count().get();
        #[cfg(feature = "sim")]
        let threads = if nabedra_rt::sim::world().is_some() {
            1
        } else {
            threads
        };
        Self {
            pool: (threads > 1).then(|| pool.clone()),
            request,
            threads,
            task_bytes,
        }
    }

    /// One thread, for a query that is over before others would come to help.
    pub fn alone(request: u64, task_bytes: u64) -> Self {
        Self {
            pool: None,
            request,
            threads: 1,
            task_bytes,
        }
    }

    pub fn threads(&self) -> usize {
        self.threads
    }

    /// Runs tasks, and gives their results in order as they are asked for.
    pub fn run<T: Send + 'static>(&self, tasks: Vec<Task<T>>) -> Ordered<T> {
        self.start(tasks, true)
    }

    /// As `run`, but helpers only start when a second result is asked for. For a query that may need
    /// only the first rows.
    pub fn run_as_asked<T: Send + 'static>(&self, tasks: Vec<Task<T>>) -> Ordered<T> {
        self.start(tasks, false)
    }

    fn start<T: Send + 'static>(&self, tasks: Vec<Task<T>>, eager: bool) -> Ordered<T> {
        let count = tasks.len();
        Ordered {
            crew: self.clone(),
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    waiting: tasks.into_iter().enumerate().collect(),
                    done: BTreeMap::new(),
                    next: 0,
                    helpers: 0,
                }),
                changed: Condvar::new(),
            }),
            count,
            eager,
        }
    }
}

pub(super) struct Ordered<T> {
    crew: Crew,
    shared: Arc<Shared<T>>,
    count: usize,
    eager: bool,
}

impl<T: Send + 'static> Ordered<T> {
    /// How many results can wait for the one before them.
    fn ahead(&self) -> usize {
        2 * self.crew.threads
    }

    fn call_helpers(&self) {
        let Some(pool) = &self.crew.pool else {
            return;
        };
        loop {
            {
                let mut state = self.shared.state();
                let reachable = state
                    .waiting
                    .iter()
                    .take_while(|task| task.0 < state.next.saturating_add(self.ahead()))
                    .count();
                // One task is for this thread.
                if state.helpers + 1 >= self.crew.threads || reachable <= state.helpers + 1 {
                    return;
                }
                state.helpers += 1;
            }
            let (shared, ahead, bytes) =
                (Arc::clone(&self.shared), self.ahead(), self.crew.task_bytes);
            let help = move || {
                crate::scheduling::with_task_limit(bytes, || {
                    loop {
                        let mut state = shared.state();
                        let Some((index, task)) = Shared::claim(&mut state, ahead) else {
                            state.helpers -= 1;
                            return;
                        };
                        drop(state);
                        shared.run(index, task);
                    }
                });
            };
            if !pool.try_help(self.crew.request, help) {
                self.shared.state().helpers -= 1;
                return;
            }
        }
    }
}

impl<T: Send + 'static> Iterator for Ordered<T> {
    type Item = Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        let wanted = self.shared.state().next;
        if wanted == self.count {
            return None;
        }
        if self.eager || wanted > 0 {
            self.call_helpers();
        }
        let mut state = self.shared.state();
        loop {
            if let Some(result) = state.done.remove(&wanted) {
                state.next += 1;
                if result.is_err() {
                    state.waiting.clear();
                    state.next = self.count;
                }
                return Some(result);
            }
            if let Some((index, task)) = Shared::claim(&mut state, self.ahead()) {
                drop(state);
                self.shared.run(index, task);
                state = self.shared.state();
            } else {
                // A helper has it, and helpers wait for nobody.
                state = super::meter::idle(|| {
                    self.shared
                        .changed
                        .wait(state)
                        .unwrap_or_else(PoisonError::into_inner)
                });
            }
        }
    }
}

impl<T> Drop for Ordered<T> {
    fn drop(&mut self) {
        // Nobody takes the other results, so their tasks don't start.
        let mut state = self.shared.state();
        let waiting = std::mem::take(&mut state.waiting);
        drop(state);
        drop(waiting);
    }
}
