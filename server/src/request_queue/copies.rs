//! Accepted work is on the disks of three machines: the one that took it and two others. With fewer
//! machines it is on all of them.
//!
//! Only the leader is here. The two others are the first in an order that everybody calculates the same
//! way, in other zones when the zones are known. When one of them is lost, or doesn't answer, another
//! machine gets a copy. The copies are there until the bucket knows how the work ended. A new leader
//! asks every machine for the copies it has and goes on with that work. A copy proves nothing: whether
//! the work was done, and who may do it, is decided by the bucket, so an old copy does no harm.
use super::{
    RequestKey,
    shelf::{Named, NoRoom, Shelf, Work},
};
use crate::{cluster::home, storage::CatalogFence};
use futures_util::{StreamExt, stream::FuturesUnordered};
use nabedra_rt::time;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use uuid::Uuid;

/// Machines that have accepted work.
pub(crate) const COPIES: usize = 3;
/// How long a machine may take to keep small work before another one is asked too.
const LATE: Duration = Duration::from_millis(1_500);
/// Bytes that a slow machine still gets and writes in a second.
const SLOW: u64 = 16 << 20;
/// How long a caller waits for the copies.
const PATIENCE: Duration = Duration::from_secs(12);
/// How many copies are restored at the same time.
const AT_ONCE: usize = 16;
/// Work that ended is let go of together, this long after the first.
const GATHER: Duration = Duration::from_millis(100);

/// One process of a machine. The same machine is another one after it started again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Machine {
    pub node: Uuid,
    pub incarnation: Uuid,
    pub zone: Option<String>,
    /// Whether the others hear from it. It is advice, and may be wrong.
    pub answers: bool,
}
type Process = (Uuid, Uuid);
impl Machine {
    fn process(&self) -> Process {
        (self.node, self.incarnation)
    }
}

/// The cluster as the leader sees it.
#[derive(Clone, Debug)]
pub(crate) struct View {
    pub fence: CatalogFence,
    pub own: Uuid,
    /// Every machine that takes part, this one included.
    pub machines: Vec<Machine>,
}
impl View {
    fn wanted(&self) -> usize {
        self.machines.len().min(COPIES)
    }
    fn has(&self, process: &Process) -> bool {
        self.machines.iter().any(|one| one.process() == *process)
    }
}

/// Why there are too few copies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TooFew {
    /// The machines are full. No copy is left, so the work never runs.
    Full,
    /// Another leader has the work, or will find it.
    Stale,
    /// It isn't known who has a copy. The leader goes on trying.
    Unknown,
}

/// What became of a copy that was found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Found {
    /// The leader has the work now, with all its copies.
    Taken,
    /// The bucket knows how it ended, or never heard of it.
    Over,
    /// It can't be said now.
    Later,
}

/// How the leader reaches the other machines.
pub(crate) trait Reach: Send + Sync + 'static {
    /// Returns once the machine has the work on its disk.
    fn keep(
        &self,
        to: &Machine,
        fence: CatalogFence,
        work: Arc<Work>,
    ) -> impl Future<Output = Result<(), NoCopy>> + Send;
    fn kept(
        &self,
        from: &Machine,
        fence: CatalogFence,
        after: Option<RequestKey>,
    ) -> impl Future<Output = Option<(Vec<Named>, bool)>> + Send;
    fn take(&self, from: &Machine, named: Named) -> impl Future<Output = Option<Work>> + Send;
    fn let_go(&self, to: &Machine, which: Vec<Named>) -> impl Future<Output = bool> + Send;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoCopy {
    /// It said no and has none.
    Refused(NoRoom),
    /// There was no answer.
    Unknown,
}

struct Held {
    digest: String,
    on: BTreeSet<Process>,
    /// Those that were asked and didn't answer.
    perhaps: BTreeSet<Process>,
}

#[derive(Default)]
struct State {
    /// The leadership that the rest belongs to.
    fence: Option<CatalogFence>,
    held: BTreeMap<RequestKey, Held>,
    /// Those that are being placed now. One at a time for each.
    placing: BTreeMap<RequestKey, Arc<tokio::sync::Mutex<()>>>,
    /// The machines whose copies are known.
    asked: BTreeSet<Process>,
    /// Copies that turned up, and nobody knows yet what became of their work.
    found: BTreeMap<Named, BTreeSet<Process>>,
    leaving: BTreeMap<Process, BTreeSet<Named>>,
}

/// How many copies there are before work counts as accepted. The simulation makes one that is too few.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Promise {
    #[default]
    Kept,
    #[cfg(test)]
    OneTooFew,
}

pub(crate) struct Copies {
    shelf: Arc<Shelf>,
    promise: Promise,
    state: Mutex<State>,
    ended: tokio::sync::Notify,
}

impl Copies {
    pub fn new(shelf: Arc<Shelf>, promise: Promise) -> Arc<Self> {
        Arc::new(Self {
            shelf,
            promise,
            state: Mutex::default(),
            ended: tokio::sync::Notify::new(),
        })
    }

    pub fn shelf(&self) -> &Arc<Shelf> {
        &self.shelf
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// This machine leads from now on, or nobody it knows of does. What an earlier leadership knew
    /// about the copies is found out again.
    pub fn lead(&self, fence: Option<CatalogFence>) {
        let mut state = self.state();
        if state.fence != fence {
            *state = State {
                fence,
                ..State::default()
            };
        }
    }

    /// Whether every machine that takes part said what it has, and all of that is dealt with. Until
    /// then work can turn up that this leader doesn't know.
    pub fn knows_all(&self, view: &View) -> bool {
        let state = self.state();
        state.fence == Some(view.fence)
            && state.found.is_empty()
            && (view.machines.iter()).all(|one| state.asked.contains(&one.process()))
    }

    /// Whether nothing is left to do while nobody asks for anything.
    pub fn is_idle(&self) -> bool {
        let state = self.state();
        state.held.is_empty() && state.found.is_empty() && state.leaving.is_empty()
    }

    /// The work that has a copy on fewer machines than it should.
    pub fn short(&self, view: &View) -> Vec<RequestKey> {
        let there: BTreeSet<_> = (view.machines.iter())
            .filter(|one| one.answers || one.node == view.own)
            .map(Machine::process)
            .collect();
        let state = self.state();
        if state.fence != Some(view.fence) {
            return Vec::new();
        }
        (state.held.iter())
            .filter(|(_, held)| held.on.intersection(&there).count() < self.enough(view))
            .map(|(key, _)| key.clone())
            .collect()
    }

    fn enough(&self, view: &View) -> usize {
        match self.promise {
            Promise::Kept => view.wanted(),
            #[cfg(test)]
            Promise::OneTooFew => (view.wanted() - 1).max(1),
        }
    }

    /// Returns once the work is on the disks of as many machines as it should. Afterwards, and also
    /// when it isn't known, `short` says whether it lost a copy.
    pub async fn place<R: Reach>(
        self: &Arc<Self>,
        reach: &Arc<R>,
        view: &View,
        work: &Arc<Work>,
    ) -> Result<(), TooFew> {
        let turn = {
            let mut state = self.state();
            if state.fence != Some(view.fence) {
                return Err(TooFew::Stale);
            }
            let held = (state.held.entry(work.key.clone())).or_insert_with(|| Held {
                digest: work.digest.clone(),
                on: BTreeSet::new(),
                perhaps: BTreeSet::new(),
            });
            if held.digest != work.digest {
                return Err(TooFew::Unknown);
            }
            state.placing.entry(work.key.clone()).or_default().clone()
        };
        let placed = {
            let _turn = turn.lock().await;
            time::timeout(PATIENCE, self.place_now(reach, view, work))
                .await
                .unwrap_or(Err(TooFew::Unknown))
        };
        drop(turn);
        let mut state = self.state();
        if (state.placing.get(&work.key)).is_some_and(|turn| Arc::strong_count(turn) == 1) {
            state.placing.remove(&work.key);
        }
        placed
    }

    async fn place_now<R: Reach>(
        self: &Arc<Self>,
        reach: &Arc<R>,
        view: &View,
        work: &Arc<Work>,
    ) -> Result<(), TooFew> {
        let mut on: BTreeSet<Process> = {
            let state = self.state();
            let held = state.held.get(&work.key).ok_or(TooFew::Stale)?;
            (view.machines.iter())
                .filter(|one| one.answers || one.node == view.own)
                .map(Machine::process)
                .filter(|one| held.on.contains(one))
                .collect()
        };
        let mut left = order(view, &work.key, &on);
        let late = LATE + Duration::from_secs(work.body.len() as u64 / SLOW);
        let mut running = FuturesUnordered::new();
        // Those that were asked and are not late yet.
        let mut soon = 0;
        let mut unknown = false;
        let mut stale = false;
        loop {
            if on.len() >= self.enough(view) {
                return Ok(());
            }
            while on.len() + soon < view.wanted() && !left.is_empty() {
                let to = next(&mut left, view, &on);
                soon += 1;
                let asked = self.ask(reach, view, to.clone(), work.clone());
                running.push(async move {
                    let mut asked = std::pin::pin!(asked);
                    let answer = time::timeout(late, asked.as_mut()).await;
                    (to, answer.ok())
                });
            }
            match running.next().await {
                Some((to, Some(Ok(())))) => {
                    soon -= 1;
                    on.insert(to.process());
                }
                Some((_, Some(Err(NoCopy::Refused(why))))) => {
                    soon -= 1;
                    stale |= why == NoRoom::Stale;
                    unknown |= why == NoRoom::Broken || why == NoRoom::Conflict;
                }
                Some((_, Some(Err(NoCopy::Unknown)))) => {
                    soon -= 1;
                    unknown = true;
                }
                // It goes on by itself, and counts when it answers after all.
                Some((_, None)) => {
                    soon -= 1;
                    unknown = true;
                }
                None => break,
            }
        }
        if stale {
            return Err(TooFew::Stale);
        }
        if unknown || !self.forget(reach, view, work).await {
            return Err(TooFew::Unknown);
        }
        Err(TooFew::Full)
    }

    /// Has one machine keep the work. It goes on when nobody waits for it any more.
    async fn ask<R: Reach>(
        self: &Arc<Self>,
        reach: &Arc<R>,
        view: &View,
        to: Machine,
        work: Arc<Work>,
    ) -> Result<(), NoCopy> {
        let process = to.process();
        self.note(view.fence, &work.key, |held| {
            held.perhaps.insert(process);
        });
        let (copies, reach, fence) = (self.clone(), reach.clone(), view.fence);
        let own = to.node == view.own;
        let asked = nabedra_rt::task::spawn(async move {
            let answer = if own {
                (copies.shelf.keep(fence, &work).await).map_err(NoCopy::Refused)
            } else {
                reach.keep(&to, fence, work.clone()).await
            };
            let known = copies.note(fence, &work.key, |held| match answer {
                Ok(()) => {
                    held.perhaps.remove(&process);
                    held.on.insert(process);
                }
                Err(NoCopy::Refused(why)) if why != NoRoom::Broken => {
                    held.perhaps.remove(&process);
                }
                Err(_) => {}
            });
            if !known && answer.is_ok() {
                // The work ended in the meantime.
                copies.leave(fence, process, work.named());
            }
            answer
        });
        asked.await.unwrap_or(Err(NoCopy::Unknown))
    }

    fn note(&self, fence: CatalogFence, key: &RequestKey, change: impl FnOnce(&mut Held)) -> bool {
        let mut state = self.state();
        if state.fence != Some(fence) {
            return true;
        }
        state.held.get_mut(key).map(change).is_some()
    }

    fn leave(&self, fence: CatalogFence, process: Process, named: Named) {
        let mut state = self.state();
        if state.fence == Some(fence) {
            state.leaving.entry(process).or_default().insert(named);
            self.ended.notify_one();
        }
    }

    /// Takes work back that no caller was told about. Whether no copy is left.
    async fn forget<R: Reach>(&self, reach: &Arc<R>, view: &View, work: &Work) -> bool {
        let has = {
            let state = self.state();
            let Some(held) = state.held.get(&work.key) else {
                return false;
            };
            if !held.perhaps.is_empty() {
                return false;
            }
            held.on.clone()
        };
        let gone = has.iter().map(|process| async move {
            let Some(from) = view.machines.iter().find(|one| one.process() == *process) else {
                return false;
            };
            if from.node == view.own {
                self.shelf.let_go(&[work.named()]).await.is_ok()
            } else {
                reach.let_go(from, vec![work.named()]).await
            }
        });
        let gone = futures_util::future::join_all(gone).await;
        if gone.contains(&false) {
            return false;
        }
        self.state().held.remove(&work.key);
        true
    }

    /// The bucket knows how this work ended, so nobody has to keep it.
    pub fn end(&self, key: &RequestKey) {
        let mut state = self.state();
        let state = &mut *state;
        let Some(held) = state.held.remove(key) else {
            return;
        };
        let named = Named {
            key: key.clone(),
            digest: held.digest,
        };
        for process in held.on.into_iter().chain(held.perhaps) {
            (state.leaving.entry(process).or_default()).insert(named.clone());
        }
        self.ended.notify_one();
    }

    /// Tells the machines what ended, together and a little later, for as long as this runs.
    pub async fn let_go_of_ended<R: Reach>(
        self: &Arc<Self>,
        reach: &Arc<R>,
        view: impl Fn() -> Option<View>,
    ) {
        loop {
            if self.state().leaving.is_empty() {
                self.ended.notified().await;
            }
            time::sleep(GATHER).await;
            let Some(view) = view() else {
                time::sleep(GATHER).await;
                continue;
            };
            let leaving = {
                let mut state = self.state();
                if state.fence != Some(view.fence) {
                    continue;
                }
                // Who comes back as another process is asked what it has.
                state.leaving.retain(|process, _| view.has(process));
                state.leaving.clone()
            };
            let told = leaving.into_iter().map(|(process, which)| {
                let to = (view.machines.iter()).find(|one| one.process() == process);
                let own = process.0 == view.own;
                async move {
                    let mut gone = Vec::new();
                    for some in which
                        .into_iter()
                        .collect::<Vec<_>>()
                        .chunks(super::shelf::PAGE)
                    {
                        let is = if own {
                            self.shelf.let_go(some).await.is_ok()
                        } else if let Some(to) = to.filter(|to| to.answers) {
                            reach.let_go(to, some.to_vec()).await
                        } else {
                            false
                        };
                        if !is {
                            break;
                        }
                        gone.extend_from_slice(some);
                    }
                    (process, gone)
                }
            });
            let told = futures_util::future::join_all(told).await;
            let mut again = false;
            {
                let mut state = self.state();
                for (process, gone) in told {
                    if let Some(left) = state.leaving.get_mut(&process) {
                        for named in gone {
                            left.remove(&named);
                        }
                        if left.is_empty() {
                            state.leaving.remove(&process);
                        } else {
                            again = true;
                        }
                    }
                }
            }
            if again {
                time::sleep(Duration::from_secs(1)).await;
            }
        }
    }

    /// Asks the machines that are new to this leader what they have, and has `decide` say what becomes
    /// of the work that it doesn't know.
    pub async fn look<R: Reach, F>(
        self: &Arc<Self>,
        reach: &Arc<R>,
        view: &View,
        decide: impl Fn(Arc<Work>) -> F,
    ) where
        F: Future<Output = Found> + Send,
    {
        let new: Vec<_> = {
            let state = self.state();
            if state.fence != Some(view.fence) {
                return;
            }
            (view.machines.iter())
                .filter(|one| !state.asked.contains(&one.process()))
                .cloned()
                .collect()
        };
        let lists = new.into_iter().map(|from| async move {
            let mut after = None;
            loop {
                let page = if from.node == view.own {
                    self.shelf.kept(view.fence, after.as_ref()).await.ok()
                } else {
                    let asked = reach.kept(&from, view.fence, after);
                    time::timeout(Duration::from_secs(5), asked)
                        .await
                        .ok()
                        .flatten()
                };
                let Some((names, all)) = page else { return };
                after = names.last().map(|named| named.key.clone());
                let mut state = self.state();
                let state = &mut *state;
                if state.fence != Some(view.fence) {
                    return;
                }
                for named in names {
                    let held = state.held.get_mut(&named.key);
                    match held.filter(|held| held.digest == named.digest) {
                        Some(held) => {
                            held.on.insert(from.process());
                        }
                        None => {
                            (state.found.entry(named).or_default()).insert(from.process());
                        }
                    }
                }
                if all {
                    state.asked.insert(from.process());
                    return;
                }
            }
        });
        futures_util::future::join_all(lists).await;
        let found: Vec<_> = {
            let mut state = self.state();
            if state.fence != Some(view.fence) {
                return;
            }
            // Whoever is gone takes its copies along, and says so itself when it is back.
            for on in state.found.values_mut() {
                on.retain(|process| view.has(process));
            }
            state.found.retain(|_, on| !on.is_empty());
            state.found.clone().into_iter().collect()
        };
        let decided = found.into_iter().map(|(named, on)| {
            let decide = &decide;
            async move {
                let mut work = None;
                let mut damaged = 0;
                for from in view
                    .machines
                    .iter()
                    .filter(|one| on.contains(&one.process()))
                {
                    let taken = if from.node == view.own {
                        let taken = self.shelf.take(&named).await;
                        damaged += usize::from(taken.is_none());
                        taken
                    } else {
                        reach.take(from, named.clone()).await
                    };
                    if taken.is_some() {
                        work = taken;
                        break;
                    }
                }
                let found = match work {
                    Some(work) => decide(Arc::new(work)).await,
                    // The only copies are here, and they can't be read.
                    None if damaged == on.len() => Found::Over,
                    None => Found::Later,
                };
                self.settle(view.fence, &named, found);
            }
        });
        futures_util::stream::iter(decided)
            .buffer_unordered(AT_ONCE)
            .collect::<Vec<()>>()
            .await;
    }

    fn settle(&self, fence: CatalogFence, named: &Named, found: Found) {
        let mut state = self.state();
        let state = &mut *state;
        if state.fence != Some(fence) || found == Found::Later {
            return;
        }
        let Some(on) = state.found.remove(named) else {
            return;
        };
        match state.held.get_mut(&named.key) {
            Some(held) if held.digest == named.digest => held.on.extend(on),
            _ => {
                for process in on {
                    (state.leaving.entry(process).or_default()).insert(named.clone());
                }
                self.ended.notify_one();
            }
        }
    }
}

/// The machines that don't have a copy yet, in the order in which they get one: this machine, those
/// that answer, and the others.
fn order(view: &View, key: &RequestKey, on: &BTreeSet<Process>) -> Vec<Machine> {
    let name = key.request_id;
    let machines = view.machines.iter().map(|one| (one.node, one.clone()));
    let mut left = home::ranked(name.as_bytes(), machines);
    left.retain(|one| !on.contains(&one.process()));
    left.sort_by_key(|one| (one.node != view.own, !one.answers));
    left
}

/// Takes the next one: of those that answer, the first in a zone that has no copy yet.
fn next(left: &mut Vec<Machine>, view: &View, on: &BTreeSet<Process>) -> Machine {
    let first = &left[0];
    if first.node == view.own {
        return left.remove(0);
    }
    let zones: BTreeSet<_> = (view.machines.iter())
        .filter(|one| one.node == view.own || on.contains(&one.process()))
        .filter_map(|one| one.zone.as_ref())
        .collect();
    let answers = first.answers;
    let other = left.iter().position(|one| {
        one.answers == answers && (one.zone.as_ref()).is_some_and(|zone| !zones.contains(zone))
    });
    left.remove(other.unwrap_or(0))
}
