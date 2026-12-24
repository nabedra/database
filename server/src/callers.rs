//! Who waits for a read. When its client closes the connection, nobody does, and the read can stop.
use nabedra_rt::time;
use std::{
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

/// How long a client has to come back for the same read over another connection.
const AGAIN: Duration = Duration::from_secs(3);
const STEP: Duration = Duration::from_millis(500);

/// One connection, on the side of the network.
pub(crate) struct Line(watch::Sender<bool>);

impl Default for Line {
    fn default() -> Self {
        Self(watch::Sender::new(false))
    }
}

impl Line {
    /// The client closed it. It is not the same as this server closing it, which happens after most
    /// answers and says nothing about the client.
    pub(crate) fn closed_by_client(&self) {
        self.0.send_replace(true);
    }

    pub(crate) fn caller(&self) -> Caller {
        Caller(self.0.subscribe())
    }
}

/// The same connection, as a request sees it.
#[derive(Clone)]
pub(crate) struct Caller(watch::Receiver<bool>);

tokio::task_local! {
    static CURRENT: Arc<Callers>;
}

/// The connections that wait for one read.
#[derive(Default)]
pub(crate) struct Callers(Mutex<Waiting>);

#[derive(Default)]
struct Waiting {
    callers: Vec<Caller>,
    gone_since: Option<Instant>,
}

impl Callers {
    /// Runs the work of a request, which can ask who waits for it.
    pub(crate) async fn with<F: Future>(caller: Option<Caller>, work: F) -> F::Output {
        let callers = Self::default();
        if let Some(caller) = caller {
            callers.add([caller]);
        }
        Arc::new(callers).scope(work).await
    }

    pub(crate) async fn scope<F: Future>(self: Arc<Self>, work: F) -> F::Output {
        CURRENT.scope(self, work).await
    }

    pub(crate) fn current() -> Arc<Self> {
        CURRENT.try_with(Arc::clone).unwrap_or_default()
    }

    /// Those of another request for the same read wait for it too.
    pub(crate) fn join(&self, others: &Self) {
        let others = others.waiting().callers.clone();
        self.add(others);
    }

    fn add(&self, callers: impl IntoIterator<Item = Caller>) {
        let mut waiting = self.waiting();
        waiting.callers.retain(|caller| !*caller.0.borrow());
        waiting.callers.extend(callers);
        waiting.gone_since = None;
    }

    fn waiting(&self) -> std::sync::MutexGuard<'_, Waiting> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether all have closed their connections and none has come back. A read that never had a
    /// connection, such as one that was accepted to be asked for later, goes on.
    pub(crate) fn are_gone(&self) -> bool {
        let mut waiting = self.waiting();
        if waiting.callers.iter().any(|caller| !*caller.0.borrow()) || waiting.callers.is_empty() {
            waiting.gone_since = None;
            return false;
        }
        let now = time::now();
        now - *waiting.gone_since.get_or_insert(now) >= AGAIN
    }

    /// Ends when they are gone.
    pub(crate) async fn leave(&self) {
        while !self.are_gone() {
            time::sleep(STEP).await;
        }
    }
}
