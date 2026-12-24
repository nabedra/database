//! Accepted changes. The coordinator accepts one when it is on the disks of three machines, does it by
//! itself, and lets go of the copies when the bucket knows how it ended. The next coordinator goes on
//! with what it finds on the disks. A client that was told "accepted" never sends its change again, so
//! a change that is lost here stays lost.
//!
//! Real: [`Copies`] and [`Shelf`], on a simulated disk that loses what was not synced when the power
//! fails, and what the bucket is asked about work that turned up. The harness plays the messages and
//! the queue, which is the [`Desk`].
use super::*;
use crate::{
    node::queue_runtime::{settled_refusal, still_wanted},
    request_queue::{
        RequestKey,
        copies::{Copies, Found, Machine as Seat, NoCopy, Reach, TooFew, View as Seats},
        shelf::{Named, Shelf, Work},
    },
};

pub(super) const DISK: &str = "/data";

/// What a coordinator knows about the changes of its term.
#[derive(Default)]
pub(super) struct Desk {
    fence: Option<CatalogFence>,
    work: BTreeMap<RequestKey, (Arc<Work>, Step)>,
}
#[derive(Clone)]
enum Step {
    /// It has too few copies, and nobody was told that it is accepted.
    Waits,
    Runs,
    Ended(Answer),
}

/// What the coordinator says about a change.
pub(super) enum Told {
    Runs,
    Ended(Answer),
    /// No machine that takes part has it, and the bucket does not know how it ended.
    Unknown,
}

/// Where the copies of a change really are.
#[derive(Default)]
pub(super) struct Whereabouts {
    pub on: BTreeSet<usize>,
    pub accepted: bool,
    pub ended: bool,
    pace: Duration,
    pub story: Vec<String>,
}

impl Machine {
    /// This process opens its disk, and from then on it takes part.
    pub(super) async fn tend(self: Arc<Self>) {
        let promise = match self.cluster.build {
            Build::OneCopyTooFew => crate::request_queue::copies::Promise::OneTooFew,
            _ => crate::request_queue::copies::Promise::Kept,
        };
        let fs = nabedra_rt::fs::real();
        let shelf = Shelf::open(fs, std::path::Path::new(DISK), 64 << 20, b"simulated");
        let copies = Copies::new(shelf.expect("the disk can be read"), promise);
        assert!(self.copies.set(copies.clone()).is_ok());
        let reach = Arc::new(Wire(self.clone()));
        let looking = async {
            loop {
                self.follow().await;
                match self.seats().filter(|seats| !copies.knows_all(seats)) {
                    Some(seats) => {
                        let decide = |work| self.revive(&reach, &seats, work);
                        copies.look(&reach, &seats, decide).await;
                        time::sleep(ms(500)).await;
                    }
                    None => time::sleep(ms(500)).await,
                }
            }
        };
        let repairing = async {
            loop {
                time::sleep(ms(500)).await;
                let Some(seats) = self.seats() else { continue };
                let short = copies.short(&seats).into_iter().map(|key| {
                    let known = self.desk.lock().unwrap().work.get(&key).cloned();
                    let (this, copies, reach, seats) = (&self, &copies, &reach, &seats);
                    async move {
                        match known {
                            None | Some((_, Step::Ended(_))) => copies.end(&key),
                            Some((work, _)) => {
                                let _ = this.place(reach, seats, work).await;
                            }
                        }
                    }
                });
                futures_util::future::join_all(short).await;
            }
        };
        tokio::select! {
            () = looking => {}
            () = repairing => {}
            () = copies.let_go_of_ended(&reach, || self.seats()) => {}
        }
    }

    /// Finds out whether this machine coordinates, and at which fence.
    async fn follow(&self) {
        let Some(root) = self.lead.seen() else { return };
        let copies = self.copies.get().unwrap();
        if !self.coordinates(&root) {
            self.desk.lock().unwrap().fence = None;
            return copies.lead(None);
        }
        let term = root.scheduler.scheduler_term;
        let known = self.desk.lock().unwrap().fence;
        if known.is_some_and(|known| known.scheduler_term == term) {
            return;
        }
        if let Ok(catalog) = self.storage.load_table_namespace().await
            && catalog.fence().scheduler_term == term
        {
            self.leads_at(catalog.fence());
        }
    }
    fn leads_at(&self, fence: CatalogFence) {
        let mut desk = self.desk.lock().unwrap();
        if desk.fence == Some(fence)
            || (desk.fence).is_some_and(|known| known.scheduler_term > fence.scheduler_term)
        {
            return;
        }
        *desk = Desk {
            fence: Some(fence),
            work: BTreeMap::new(),
        };
        self.copies.get().unwrap().lead(Some(fence));
    }
    pub(super) fn coordinates(&self, root: &Control) -> bool {
        root.scheduler.coordinator_node == Some(id(self.n)) && self.is_ready_in(root)
    }
    fn seats(&self) -> Option<Seats> {
        let root = self.lead.seen()?;
        let fence = self.desk.lock().unwrap().fence?;
        if !self.coordinates(&root) || fence.scheduler_term != root.scheduler.scheduler_term {
            return None;
        }
        let ready = members(&root);
        let machines = (root.nodes.iter())
            .filter(|node| ready.contains(&node.node_id))
            .map(|node| {
                let n = (0..self.cluster.count).find(|n| id(*n) == node.node_id)?;
                Some(Seat {
                    node: node.node_id,
                    incarnation: node.incarnation?,
                    zone: None,
                    answers: self.view.gets_work(n),
                })
            });
        Some(Seats {
            fence,
            own: id(self.n),
            machines: machines.collect::<Option<_>>()?,
        })
    }

    /// A change arrives. Says how it ended if that is known, and else that it is accepted.
    pub(super) async fn submit(
        self: Arc<Self>,
        body: Arc<Vec<u8>>,
        pace: Duration,
    ) -> Result<Told> {
        let (_, fence) = self.authority(true).await?;
        let request = parse_request(&body)?.request_id;
        match capture_request(&self.storage, fence, &body).await {
            Err(error) if error.code == ErrorCode::NotFound => {
                return Ok(Told::Ended(Answer::Refused));
            }
            captured => captured?,
        };
        if let Some(answer) = self.decided(request).await? {
            return Ok(Told::Ended(answer));
        }
        self.leads_at(fence);
        let work = Arc::new(Work {
            key: request.into(),
            digest: crate::node::http::digest(&body),
            context: None,
            body: body.to_vec(),
        });
        {
            let mut truth = self.cluster.truth.lock().unwrap();
            truth.work.entry(request).or_default().pace = pace;
        }
        let seats = self.seats().ok_or_else(unavailable)?;
        if !self.put_down(fence, &work) {
            return Err(unavailable());
        }
        let reach = Arc::new(Wire(self.clone()));
        match self.place(&reach, &seats, work).await {
            Ok(()) => {
                let mut truth = self.cluster.truth.lock().unwrap();
                truth.work.entry(request).or_default().accepted = true;
                Ok(Told::Runs)
            }
            Err(_) => Err(unavailable()),
        }
    }
    /// What became of a change that was accepted.
    pub(super) async fn look_up(self: Arc<Self>, request: Uuid) -> Result<Told> {
        let (_, fence) = self.authority(true).await?;
        let seats = self.seats().filter(|seats| seats.fence == fence);
        let seats = seats.ok_or_else(unavailable)?;
        let known = self.desk.lock().unwrap().work.get(&request.into()).cloned();
        match known {
            Some((_, Step::Ended(answer))) => return Ok(Told::Ended(answer)),
            Some(_) => return Ok(Told::Runs),
            None => {}
        }
        if let Some(answer) = self.decided(request).await? {
            return Ok(Told::Ended(answer));
        }
        if !self.copies.get().unwrap().knows_all(&seats) {
            return Ok(Told::Runs);
        }
        // It may have turned up in the meantime.
        let found = (self.desk.lock().unwrap().work).contains_key(&request.into());
        Ok(if found { Told::Runs } else { Told::Unknown })
    }
    async fn decided(&self, request: Uuid) -> Result<Option<Answer>> {
        let binding = match self.storage.load_table_request(request).await {
            Ok(binding) => binding,
            Err(StorageError::NotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let ended = super::super::olap::replay(&self.storage, &binding).await?;
        Ok(ended.map(|ended| match ended.response_status {
            200 => Answer::Done {
                table: binding.table_id(),
                status: 200,
            },
            _ => Answer::Refused,
        }))
    }

    fn tell(&self, key: &RequestKey, what: String) {
        let mut truth = self.cluster.truth.lock().unwrap();
        let at = truth.work.entry(key.request_id).or_default();
        at.story.push(format!(
            "{:.1} n{} {what}",
            time::elapsed(self.cluster.began).as_secs_f64(),
            self.n
        ));
    }
    fn put_down(&self, fence: CatalogFence, work: &Arc<Work>) -> bool {
        let mut desk = self.desk.lock().unwrap();
        if desk.fence != Some(fence) {
            return false;
        }
        (desk.work.entry(work.key.clone())).or_insert_with(|| (work.clone(), Step::Waits));
        true
    }
    /// Work of an earlier coordinator, or of this machine before it started again.
    async fn revive(self: &Arc<Self>, reach: &Arc<Wire>, seats: &Seats, work: Arc<Work>) -> Found {
        match still_wanted(&self.storage, &work, seats.fence).await {
            Ok(true) => {}
            Ok(false) => {
                // Over also covers work without a matching binding or from an earlier run.
                // Only a durable decision for these exact bytes counts as completion.
                let request = work.key.request_id;
                if let Ok(Some(ended)) =
                    super::super::olap::decision(&self.storage, request, Some(&work.body)).await
                    && ended.request_id == request
                    && ended.request_sha256 == work.digest
                {
                    let mut truth = self.cluster.truth.lock().unwrap();
                    truth.work.entry(request).or_default().ended = true;
                }
                self.tell(
                    &work.key,
                    format!("over at term {}", seats.fence.scheduler_term),
                );
                return Found::Over;
            }
            Err(_) => return Found::Later,
        }
        if capture_request(&self.storage, seats.fence, &work.body)
            .await
            .is_err_and(|error| error.code != ErrorCode::NotFound)
            || !self.put_down(seats.fence, &work)
        {
            return Found::Later;
        }
        self.cluster.truth.lock().unwrap().revived += 1;
        self.tell(
            &work.key,
            format!("revived at term {}", seats.fence.scheduler_term),
        );
        // From here on it is looked after like any other work, also when a copy is missing.
        let _ = self.place(reach, seats, work).await;
        Found::Taken
    }
    /// Gives a change its copies, and begins with it once it has them.
    async fn place(
        self: &Arc<Self>,
        reach: &Arc<Wire>,
        seats: &Seats,
        work: Arc<Work>,
    ) -> std::result::Result<(), TooFew> {
        let copies = self.copies.get().unwrap();
        let placed = copies.place(reach, seats, &work).await;
        let mut desk = self.desk.lock().unwrap();
        if desk.fence != Some(seats.fence) {
            return Err(TooFew::Stale);
        }
        if placed == Err(TooFew::Full) {
            desk.work.remove(&work.key);
        }
        placed?;
        let mut truth = self.cluster.truth.lock().unwrap();
        let truth = truth.work.entry(work.key.request_id).or_default();
        truth.on.insert(self.n);
        let pace = truth.pace;
        if let Some((_, step @ Step::Waits)) = desk.work.get_mut(&work.key) {
            *step = Step::Runs;
            truth.story.push(format!(
                "{:.1} n{} runs at term {}",
                time::elapsed(self.cluster.began).as_secs_f64(),
                self.n,
                seats.fence.scheduler_term
            ));
            let machine = self.clone();
            let world = &self.cluster.world;
            world.spawn_node(node(self.n), machine.perform(seats.fence, work, pace));
        }
        Ok(())
    }

    /// Does a change that was accepted, for as long as this machine leads at this fence.
    async fn perform(self: Arc<Self>, fence: CatalogFence, work: Arc<Work>, pace: Duration) {
        let request = work.key.request_id;
        let answer = loop {
            if self.desk.lock().unwrap().fence != Some(fence) {
                return;
            }
            let made = async {
                let (root, now) = self.authority(true).await?;
                if now != fence {
                    return Err(unavailable());
                }
                self.change(root.root(), &work.body, fence, pace).await
            };
            match made.await {
                Ok(Answer::Refused) => {
                    let said = String::from("{}");
                    let _ = settled_refusal(&self.storage, request, fence, 404, said).await;
                }
                Ok(Answer::Done { status, .. }) if status != 200 => break Answer::Refused,
                Ok(answer) => break answer,
                Err(_) => {}
            }
            time::sleep(ms(250)).await;
        };
        {
            let mut truth = self.cluster.truth.lock().unwrap();
            truth.work.entry(request).or_default().ended = true;
            drop(truth);
            self.tell(&work.key, format!("ended {answer:?}"));
        }
        let mut desk = self.desk.lock().unwrap();
        if desk.fence == Some(fence) {
            if let Some((_, step)) = desk.work.get_mut(&work.key) {
                *step = Step::Ended(answer);
            }
            self.copies.get().unwrap().end(&work.key);
        }
    }
}

/// The messages to the other machines.
struct Wire(Arc<Machine>);

impl Wire {
    async fn ask<T, F>(&self, to: &Seat, work: impl FnOnce(Arc<Machine>) -> F + Send) -> Option<T>
    where
        T: Send + 'static,
        F: Future<Output = Option<T>> + Send + 'static,
    {
        let n = (0..self.0.cluster.count).find(|n| id(*n) == to.node)?;
        let process = to.incarnation;
        let asked = self.0.cluster.call(self.0.n, n, secs(10), move |machine| {
            let is_it = *machine.incarnation.lock().unwrap() == Some(process);
            let work = work(machine);
            async move { if is_it { work.await } else { None } }
        });
        asked.await.flatten()
    }
}

impl Reach for Wire {
    async fn keep(
        &self,
        to: &Seat,
        fence: CatalogFence,
        work: Arc<Work>,
    ) -> std::result::Result<(), NoCopy> {
        let kept = self.ask(to, move |machine| async move {
            let kept = machine.copies.get()?.shelf().keep(fence, &work).await;
            if kept.is_ok() {
                let mut truth = machine.cluster.truth.lock().unwrap();
                let truth = truth.work.entry(work.key.request_id).or_default();
                truth.on.insert(machine.n);
            }
            Some(kept)
        });
        (kept.await.ok_or(NoCopy::Unknown)?).map_err(NoCopy::Refused)
    }
    async fn kept(
        &self,
        from: &Seat,
        fence: CatalogFence,
        after: Option<RequestKey>,
    ) -> Option<(Vec<Named>, bool)> {
        self.ask(from, move |machine| async move {
            let shelf = machine.copies.get()?.shelf().clone();
            shelf.kept(fence, after.as_ref()).await.ok()
        })
        .await
    }
    async fn take(&self, from: &Seat, named: Named) -> Option<Work> {
        self.ask(from, move |machine| async move {
            let shelf = machine.copies.get()?.shelf().clone();
            shelf.take(&named).await
        })
        .await
    }
    async fn let_go(&self, to: &Seat, which: Vec<Named>) -> bool {
        let gone = self.ask(to, move |machine| async move {
            let shelf = machine.copies.get()?.shelf().clone();
            shelf.let_go(&which).await.ok()
        });
        gone.await.is_some()
    }
}

impl Cluster {
    /// The changes that were accepted and are not done, by how many disks have them.
    pub(super) fn unfinished(&self) -> Vec<(Uuid, BTreeSet<usize>)> {
        let truth = self.truth.lock().unwrap();
        let open = truth.work.iter().filter(|(_, at)| at.accepted && !at.ended);
        open.map(|(request, at)| (*request, at.on.clone()))
            .collect()
    }

    fn stories(&self) -> Vec<(Uuid, BTreeSet<usize>, Vec<String>)> {
        let truth = self.truth.lock().unwrap();
        (truth
            .work
            .iter()
            .filter(|(_, at)| at.accepted && !at.ended && at.on.len() < 3))
        .map(|(id, at)| (*id, at.on.clone(), at.story.clone()))
        .collect()
    }
    /// Two machines that keep the same work lose their disks, one shortly after the other, and
    /// sometimes the third one stops for a while. No other disk is lost before everything has all its
    /// copies again.
    pub(super) async fn lose_disks(self: &Arc<Self>, random: &mut SplitMix64) {
        let mut open = Vec::new();
        for _ in 0..600 {
            open = self.unfinished();
            if !open.is_empty() {
                break;
            }
            time::sleep(ms(100)).await;
        }
        let mut holders: Vec<usize> = match open.is_empty() {
            true => (0..self.count).collect(),
            false => {
                let at = random.next_u64() as usize % open.len();
                open.swap_remove(at).1.into_iter().collect()
            }
        };
        holders.retain(|n| self.machine(*n).is_some());
        let first = random.next_u64() as usize % holders.len().max(1);
        holders.rotate_left(first);
        let lost: Vec<_> = holders.iter().take(2).copied().collect();
        let coordinator = (self.running.lock().unwrap().values())
            .find(|machine| (machine.lead.seen()).is_some_and(|root| machine.coordinates(&root)))
            .map(|machine| machine.n);
        for n in &lost {
            self.crash(*n);
            self.world.wipe(
                node(*n),
                std::path::Path::new(DISK),
                nabedra_rt::sim::Wipe::Replace,
            );
            for at in self.truth.lock().unwrap().work.values_mut() {
                at.on.remove(n);
            }
            time::sleep(ms(between(random, 0, 1_000))).await;
        }
        self.truth.lock().unwrap().disks_lost += lost.len() as u64;
        let mut began = time::now();
        let pauses = holders.get(2).filter(|_| random.next_u64() % 3 == 0);
        if let Some(n) = pauses.filter(|_| self.count > 3) {
            self.stop_and_start(*n, random).await;
            began = time::now();
        }
        while (self.unfinished().iter()).any(|(_, on)| on.len() < 3.min(self.count - lost.len())) {
            if time::elapsed(began) > secs(120) {
                self.problem(format!(
                    "accepted work fewer copies than it should for 120 s {:?}",
                    self.stories()
                ));
                break;
            }
            time::sleep(ms(50)).await;
        }
        let took = time::elapsed(began).as_millis() as u64;
        {
            let mut truth = self.truth.lock().unwrap();
            let led = coordinator.is_none_or(|n| lost.contains(&n));
            let most = match led {
                true => &mut truth.copies_by_next_ms,
                false => &mut truth.copies_ms,
            };
            *most = took.max(*most);
        }
        time::sleep(ms(between(random, 0, 30_000))).await;
        for n in &lost {
            self.world.restart(node(*n));
            self.boot(*n);
        }
        // With three machines the copies come back only now.
        let began = time::now();
        while (self.unfinished().iter()).any(|(_, on)| on.len() < 3) {
            if time::elapsed(began) > secs(120) {
                return self.problem(format!(
                    "accepted work never got its third copy again {:?}",
                    self.stories()
                ));
            }
            time::sleep(ms(50)).await;
        }
    }

    /// The power fails, and what was not synced is gone.
    pub(super) async fn stop_and_start(self: &Arc<Self>, n: usize, random: &mut SplitMix64) {
        self.crash(n);
        time::sleep(ms(between(random, 1_000, 60_000))).await;
        self.start_again(n, random);
    }
    pub(super) fn start_again(self: &Arc<Self>, n: usize, random: &mut SplitMix64) {
        let cut = nabedra_rt::sim::Cut::PowerLoss {
            seed: random.next_u64(),
        };
        self.world.restart_with(node(n), cut);
        self.boot(n);
    }
}
