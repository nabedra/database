use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    net::SocketAddr,
    ops::Bound,
};
use uuid::Uuid;

/// Claims in one message at most, so a packet stays below [`crate::MAX_PACKET`].
pub const MAX_CLAIMS: usize = 128;
/// Messages one machine sends in any second at most. What does not fit is dropped like a lost
/// packet; without losses a machine sends about four.
pub const MESSAGES_PER_SECOND: usize = 20;
/// Suspects probed again in one period at most.
const SUSPECT_PROBES: usize = 2;
/// Messages a second kept free for answers, so a machine that many ask at once does not look dead.
const KEPT_FOR_ANSWERS: usize = 2;
/// Relayed probes in flight at most.
const RELAYS: usize = 64;
/// Claims waiting to be told on at most. The most told goes first.
const QUEUE: usize = 4_096;
/// Periods between two comparisons of the dead with another machine.
const COMPARE_PERIODS: u64 = 8;
const RETRANSMIT: u32 = 3;
/// Of all machines that hear old news of a death, about this many ask that machine at once. If all
/// of them did, it could not answer in time and would look dead.
const DOUBTERS: usize = 4;
/// Failed probes of a suspect before it is dead. With a fifth of all packets lost, one probe in
/// thirteen fails for nothing.
const FAILED_PROBES: u32 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Liveness {
    Alive,
    Suspect,
    Dead,
    /// Said itself that it leaves.
    Left,
}

/// What one machine says about another, or about itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Claim {
    pub id: Uuid,
    pub incarnation: u64,
    pub liveness: Liveness,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub period_ms: u64,
    /// When the second ping and the ping through another machine leave.
    pub probe_timeout_ms: u64,
    /// When a probe without an answer has failed.
    pub probe_ms: u64,
    /// How long a suspect has to answer.
    pub suspicion_ms: u64,
    /// Machines asked to ping for this one.
    pub relays: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            period_ms: 500,
            probe_timeout_ms: 200,
            probe_ms: 1_000,
            suspicion_ms: 2_000,
            relays: 1,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Body {
    Ping {
        seq: u64,
    },
    Ack {
        seq: u64,
    },
    /// Ping `target` and send its answer back under `seq`.
    PingFor {
        seq: u64,
        target: Uuid,
    },
    /// The members with ids above `after` that the sender holds for dead are the claims. The
    /// answer is a `Compared` with the receiver's.
    Compare {
        after: Uuid,
    },
    /// The claims cover the ids above `after` up to `until`.
    Compared {
        after: Uuid,
        until: Uuid,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    /// The sender as it describes itself.
    pub from: Claim,
    /// The revision of the sender's list of members.
    pub revision: u64,
    pub body: Body,
    pub claims: Vec<Claim>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Input {
    Tick,
    /// A message whose signature was checked against the key of `message.from`.
    Receive(Message),
    /// The list of members from the bucket, this machine included or not.
    Members {
        revision: u64,
        members: Vec<(Uuid, SocketAddr)>,
    },
    /// Say goodbye.
    Leave,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Output {
    Send {
        to: SocketAddr,
        message: Message,
    },
    Changed(Claim),
    /// Another machine has a newer list of members.
    Refresh,
}

struct Peer {
    addr: SocketAddr,
    incarnation: u64,
    liveness: Liveness,
}

struct Probe {
    seq: u64,
    target: Uuid,
    sent_at: u64,
    widened: bool,
    suspect: bool,
}

struct Suspicion {
    deadline: u64,
    last_probe: u64,
    /// Probes that failed since the suspicion began.
    failed: u32,
    /// The window was extended because this machine heard nobody.
    extended: bool,
}

struct Relay {
    requester: Uuid,
    seq: u64,
    deadline: u64,
}

/// What this machine still has to tell on, and how often it told it.
#[derive(Default)]
struct Rumours {
    claims: BTreeMap<Uuid, (u32, Claim)>,
    least_told: BTreeSet<(u32, Uuid)>,
}

impl Rumours {
    fn tell(&mut self, claim: Claim) {
        self.forget(claim.id);
        if self.claims.len() == QUEUE
            && let Some((_, id)) = self.least_told.last().copied()
        {
            self.forget(id);
        }
        self.claims.insert(claim.id, (0, claim));
        self.least_told.insert((0, claim.id));
    }

    fn forget(&mut self, id: Uuid) {
        if let Some((told, _)) = self.claims.remove(&id) {
            self.least_told.remove(&(told, id));
        }
    }

    /// Up to `count` claims for a message to `to`, each told `limit` times at most.
    fn take(&mut self, count: usize, limit: u32, to: Uuid) -> Vec<Claim> {
        let next: Vec<_> = self
            .least_told
            .iter()
            .filter(|(_, id)| *id != to)
            .take(count)
            .copied()
            .collect();
        let mut taken = Vec::with_capacity(next.len());
        for (told, id) in next {
            let Some((_, claim)) = self.claims.get(&id).copied() else {
                continue;
            };
            taken.push(claim);
            self.forget(id);
            if told + 1 < limit {
                self.claims.insert(id, (told + 1, claim));
                self.least_told.insert((told + 1, id));
            }
        }
        taken
    }
}

/// The state of one machine. It has no clock, no socket and no randomness of its own.
pub struct Swim {
    config: Config,
    me: Claim,
    rng: u64,
    revision: u64,
    peers: BTreeMap<Uuid, Peer>,
    /// The order of the current round of probes.
    round: Vec<Uuid>,
    cursor: usize,
    /// Members that somebody holds for dead on older news than this machine has. Some machines
    /// probe them before their round goes on.
    doubted: BTreeSet<Uuid>,
    suspects: BTreeMap<Uuid, Suspicion>,
    probes: Vec<Probe>,
    relays: HashMap<u64, Relay>,
    rumours: Rumours,
    /// Where the running comparison stands; `None` between two of them.
    comparing: Option<Uuid>,
    next_compare: u64,
    seq: u64,
    next_period: u64,
    last_step: Option<u64>,
    last_heard: u64,
    /// Messages sent in the previous and in the current second.
    sent: [usize; 2],
    second: u64,
}

impl Swim {
    /// `seed` drives every random choice.
    pub fn new(config: Config, id: Uuid, seed: u64) -> Self {
        Self {
            config,
            me: Claim {
                id,
                incarnation: 0,
                liveness: Liveness::Alive,
            },
            rng: seed,
            revision: 0,
            peers: BTreeMap::new(),
            round: Vec::new(),
            cursor: 0,
            doubted: BTreeSet::new(),
            suspects: BTreeMap::new(),
            probes: Vec::new(),
            relays: HashMap::new(),
            rumours: Rumours::default(),
            comparing: Some(Uuid::nil()),
            next_compare: 0,
            seq: 0,
            next_period: 0,
            last_step: None,
            last_heard: 0,
            sent: [0; 2],
            second: 0,
        }
    }

    /// `now` is milliseconds on any clock that only goes forward.
    pub fn step(&mut self, now: u64, input: Input) -> Vec<Output> {
        let mut out = Vec::new();
        self.thaw(now);
        match input {
            Input::Tick => self.tick(now, &mut out),
            Input::Receive(message) => self.receive(now, message, &mut out),
            Input::Members { revision, members } => self.members(now, revision, members, &mut out),
            Input::Leave => self.leave(now, &mut out),
        }
        out
    }

    /// What this machine holds for `id`; `None` if it is not on the list.
    pub fn liveness(&self, id: Uuid) -> Option<Liveness> {
        if id == self.me.id {
            return Some(self.me.liveness);
        }
        self.peers.get(&id).map(|peer| peer.liveness)
    }

    /// Every other member on the list, in the order of the ids.
    pub fn claims(&self) -> impl Iterator<Item = Claim> + '_ {
        self.peers.iter().map(|(id, peer)| peer.claim(*id))
    }

    pub fn me(&self) -> Claim {
        self.me
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// When the next `Tick` has something to do.
    pub fn due(&self) -> u64 {
        self.probes
            .iter()
            .filter(|probe| !probe.widened)
            .map(|probe| probe.sent_at + self.config.probe_timeout_ms)
            .fold(self.next_period, u64::min)
    }

    /// A machine that did not run for a while blames nobody for the answers it missed.
    fn thaw(&mut self, now: u64) {
        let gap = now.saturating_sub(self.last_step.unwrap_or(now));
        self.last_step = Some(now);
        if gap <= self.config.probe_ms {
            return;
        }
        self.probes.clear();
        self.relays.clear();
        for suspicion in self.suspects.values_mut() {
            suspicion.deadline = now + self.config.suspicion_ms;
            suspicion.failed = 0;
        }
        self.last_heard = now;
        self.comparing = Some(Uuid::nil());
    }

    fn tick(&mut self, now: u64, out: &mut Vec<Output>) {
        self.widen(now, out);
        self.expire(now, out);
        if now >= self.next_period {
            self.next_period = now + self.config.period_ms.max(1);
            self.period(now, out);
        }
    }

    /// At the probe timeout: ping once more and through other machines. Where there are too few
    /// other machines, this one pings again in their place.
    fn widen(&mut self, now: u64, out: &mut Vec<Output>) {
        let timeout = self.config.probe_timeout_ms;
        let due: Vec<(u64, Uuid)> = self
            .probes
            .iter_mut()
            .filter(|probe| !probe.widened && now >= probe.sent_at + timeout)
            .map(|probe| {
                probe.widened = true;
                (probe.seq, probe.target)
            })
            .collect();
        for (seq, target) in due {
            let relays = self.some_alive(self.config.relays, target);
            for _ in relays.len()..=self.config.relays {
                self.send(now, target, Body::Ping { seq }, out);
            }
            for relay in relays {
                self.send(now, relay, Body::PingFor { seq, target }, out);
            }
        }
    }

    fn expire(&mut self, now: u64, out: &mut Vec<Output>) {
        let window = self.config.suspicion_ms;
        let hears = now.saturating_sub(self.last_heard) < window;
        let mut dead = Vec::new();
        for (id, suspicion) in &mut self.suspects {
            if now < suspicion.deadline {
                continue;
            }
            if !hears && !suspicion.extended {
                suspicion.deadline = now + window;
                suspicion.extended = true;
            } else if suspicion.failed >= FAILED_PROBES {
                dead.push(*id);
            }
        }
        for id in dead {
            self.hold(id, Liveness::Dead, None, true, out);
        }
    }

    fn period(&mut self, now: u64, out: &mut Vec<Output>) {
        let life = self.config.probe_ms;
        let (failed, open): (Vec<_>, Vec<_>) = std::mem::take(&mut self.probes)
            .into_iter()
            .partition(|probe| now >= probe.sent_at + life);
        self.probes = open;
        for probe in failed {
            if probe.suspect {
                if let Some(suspicion) = self.suspects.get_mut(&probe.target) {
                    suspicion.failed += 1;
                }
            } else if self.liveness(probe.target) == Some(Liveness::Alive) {
                self.hold(probe.target, Liveness::Suspect, None, false, out);
                self.suspects.insert(
                    probe.target,
                    Suspicion {
                        deadline: now + self.config.suspicion_ms,
                        last_probe: 0,
                        failed: 0,
                        extended: false,
                    },
                );
            }
        }
        self.relays.retain(|_, relay| relay.deadline > now);
        if self.me.liveness == Liveness::Left {
            return;
        }
        if let Some(target) = self.next_target() {
            self.probe(now, target, false, out);
        }
        let mut suspects: Vec<_> = self
            .suspects
            .iter()
            .map(|(id, suspicion)| (suspicion.last_probe, *id))
            .collect();
        suspects.sort_unstable();
        for (_, id) in suspects.into_iter().take(SUSPECT_PROBES) {
            if let Some(suspicion) = self.suspects.get_mut(&id) {
                suspicion.last_probe = now;
            }
            self.probe(now, id, true, out);
        }
        if self.comparing.is_none() && now >= self.next_compare {
            self.comparing = Some(Uuid::nil());
        }
        // Without an answer the same page is asked for again, from another machine.
        if let Some(after) = self.comparing
            && let Some(peer) = self.some_alive(1, self.me.id).pop()
        {
            let (claims, _) = self.dead(after);
            self.send_with(now, peer, Body::Compare { after }, claims, out);
        }
    }

    fn probe(&mut self, now: u64, target: Uuid, suspect: bool, out: &mut Vec<Output>) {
        let seq = self.next_seq();
        let before = out.len();
        self.send(now, target, Body::Ping { seq }, out);
        // Nobody can fail to answer a ping that did not leave.
        if out.len() > before {
            self.probes.push(Probe {
                seq,
                target,
                sent_at: now,
                widened: false,
                suspect,
            });
        }
    }

    /// The next member of the round, dead ones too, so one that is back is found again. Suspects
    /// have their own probes.
    fn next_target(&mut self) -> Option<Uuid> {
        while let Some(id) = self.doubted.pop_first() {
            if self.liveness(id) == Some(Liveness::Alive) {
                return Some(id);
            }
        }
        for _ in 0..2 {
            while let Some(id) = self.round.get(self.cursor).copied() {
                self.cursor += 1;
                if matches!(self.liveness(id), Some(Liveness::Alive | Liveness::Dead)) {
                    return Some(id);
                }
            }
            self.round = self.peers.keys().copied().collect();
            self.cursor = 0;
            for i in (1..self.round.len()).rev() {
                let j = self.below(i + 1);
                self.round.swap(i, j);
            }
        }
        None
    }

    /// Up to `count` different members held for alive, other than `except`.
    fn some_alive(&mut self, count: usize, except: Uuid) -> Vec<Uuid> {
        let mut picked = Vec::with_capacity(count);
        for _ in 0..count * 4 {
            if picked.len() == count || self.round.is_empty() {
                break;
            }
            let index = self.below(self.round.len());
            let id = self.round[index];
            if id != except && !picked.contains(&id) && self.liveness(id) == Some(Liveness::Alive) {
                picked.push(id);
            }
        }
        picked
    }

    fn receive(&mut self, now: u64, message: Message, out: &mut Vec<Output>) {
        if message.from.id == self.me.id {
            return;
        }
        if message.revision > self.revision {
            out.push(Output::Refresh);
        }
        if !self.peers.contains_key(&message.from.id) {
            return;
        }
        let from = message.from.id;
        self.last_heard = now;
        self.hear(message.from, out);
        for claim in message.claims.iter().take(MAX_CLAIMS) {
            self.merge(*claim, out);
        }
        match message.body {
            Body::Ping { seq } => self.send(now, from, Body::Ack { seq }, out),
            Body::Ack { seq } => {
                if let Some(relay) = self.relays.remove(&seq) {
                    self.send(now, relay.requester, Body::Ack { seq: relay.seq }, out);
                } else if let Some(index) = self.probes.iter().position(|p| p.seq == seq) {
                    // An answer on any path proves the target alive.
                    let target = self.probes.swap_remove(index).target;
                    if self.liveness(target) == Some(Liveness::Suspect) {
                        self.hold(target, Liveness::Alive, None, false, out);
                    }
                }
            }
            Body::PingFor { seq, target } => {
                if target == self.me.id {
                    self.send(now, from, Body::Ack { seq }, out);
                } else if self.peers.contains_key(&target) && self.relays.len() < RELAYS {
                    let relayed = self.next_seq();
                    self.relays.insert(
                        relayed,
                        Relay {
                            requester: from,
                            seq,
                            deadline: now + self.config.probe_ms,
                        },
                    );
                    self.send(now, target, Body::Ping { seq: relayed }, out);
                }
            }
            Body::Compare { after } => {
                let (mut claims, until) = self.dead(after);
                // What the other holds for dead and this machine knows better.
                for claim in &message.claims {
                    let known = self.peers.get(&claim.id).map(|peer| peer.claim(claim.id));
                    let known = (claim.id == self.me.id).then_some(self.me).or(known);
                    if let Some(known) = known
                        && known.liveness == Liveness::Alive
                        && known.incarnation > claim.incarnation
                        && claims.len() < MAX_CLAIMS
                    {
                        claims.push(known);
                    }
                }
                self.send_with(now, from, Body::Compared { after, until }, claims, out);
            }
            Body::Compared { after, until } => {
                if self.comparing == Some(after) {
                    self.comparing = (until != Uuid::max()).then_some(until);
                    self.next_compare = now + COMPARE_PERIODS * self.config.period_ms;
                }
            }
        }
    }

    /// The members above `after` held for dead, and the id up to which that is all of them.
    fn dead(&self, after: Uuid) -> (Vec<Claim>, Uuid) {
        let mut claims = Vec::new();
        for (id, peer) in self.peers.range((Bound::Excluded(after), Bound::Unbounded)) {
            if matches!(peer.liveness, Liveness::Dead | Liveness::Left) {
                claims.push(peer.claim(*id));
                // Room for what the other side has to be corrected on.
                if claims.len() == MAX_CLAIMS / 2 {
                    return (claims, *id);
                }
            }
        }
        (claims, Uuid::max())
    }

    /// `from` itself spoke.
    fn hear(&mut self, from: Claim, out: &mut Vec<Output>) {
        let Some(peer) = self.peers.get_mut(&from.id) else {
            return;
        };
        if from.liveness == Liveness::Left {
            self.merge(from, out);
        } else if from.incarnation > peer.incarnation {
            let back = matches!(peer.liveness, Liveness::Dead | Liveness::Left);
            self.hold(from.id, Liveness::Alive, Some(from.incarnation), back, out);
        } else if peer.liveness == Liveness::Suspect {
            self.hold(from.id, Liveness::Alive, None, false, out);
        }
    }

    fn merge(&mut self, claim: Claim, out: &mut Vec<Output>) {
        if claim.id == self.me.id {
            self.refute(claim);
            return;
        }
        let Some(peer) = self.peers.get(&claim.id) else {
            return;
        };
        let news = match claim.liveness {
            Liveness::Alive => claim.incarnation > peer.incarnation,
            // Suspicion belongs to the one who suspects.
            Liveness::Suspect => false,
            Liveness::Dead => {
                claim.incarnation > peer.incarnation
                    || claim.incarnation == peer.incarnation
                        && matches!(peer.liveness, Liveness::Alive | Liveness::Suspect)
            }
            Liveness::Left => {
                claim.incarnation > peer.incarnation
                    || claim.incarnation == peer.incarnation && peer.liveness != Liveness::Left
            }
        };
        let doubt = claim.liveness == Liveness::Dead && claim.incarnation < peer.incarnation;
        if doubt && self.below(self.peers.len()) < DOUBTERS {
            self.doubted.insert(claim.id);
        }
        if news {
            self.hold(claim.id, claim.liveness, Some(claim.incarnation), true, out);
        }
    }

    fn refute(&mut self, claim: Claim) {
        if self.me.liveness != Liveness::Left
            && matches!(claim.liveness, Liveness::Dead | Liveness::Left)
            && claim.incarnation >= self.me.incarnation
        {
            self.me.incarnation = claim.incarnation + 1;
            self.rumours.tell(self.me);
        }
    }

    fn hold(
        &mut self,
        id: Uuid,
        liveness: Liveness,
        incarnation: Option<u64>,
        tell: bool,
        out: &mut Vec<Output>,
    ) {
        let Some(peer) = self.peers.get_mut(&id) else {
            return;
        };
        if liveness != Liveness::Suspect {
            self.suspects.remove(&id);
        }
        let changed = peer.liveness != liveness;
        peer.liveness = liveness;
        peer.incarnation = incarnation.unwrap_or(peer.incarnation);
        let claim = peer.claim(id);
        if tell {
            self.rumours.tell(claim);
        }
        if changed {
            out.push(Output::Changed(claim));
        }
    }

    fn members(
        &mut self,
        now: u64,
        revision: u64,
        members: Vec<(Uuid, SocketAddr)>,
        out: &mut Vec<Output>,
    ) {
        if revision < self.revision {
            return;
        }
        self.revision = revision;
        let mut previous = std::mem::take(&mut self.peers);
        for (id, addr) in members {
            if id == self.me.id {
                continue;
            }
            let peer = match previous.remove(&id) {
                Some(peer) => Peer { addr, ..peer },
                None => {
                    self.round.push(id);
                    let at = self.cursor + self.below(self.round.len() - self.cursor);
                    let last = self.round.len() - 1;
                    self.round.swap(at, last);
                    out.push(Output::Changed(Claim {
                        id,
                        incarnation: 0,
                        liveness: Liveness::Alive,
                    }));
                    Peer {
                        addr,
                        incarnation: 0,
                        liveness: Liveness::Alive,
                    }
                }
            };
            self.peers.insert(id, peer);
        }
        for (id, peer) in previous {
            self.suspects.remove(&id);
            self.rumours.forget(id);
            out.push(Output::Changed(Claim {
                liveness: Liveness::Left,
                ..peer.claim(id)
            }));
        }
        self.next_period = self.next_period.min(now);
    }

    fn leave(&mut self, now: u64, out: &mut Vec<Output>) {
        if self.me.liveness == Liveness::Left {
            return;
        }
        self.me.incarnation += 1;
        self.me.liveness = Liveness::Left;
        self.probes.clear();
        self.rumours.tell(self.me);
        for id in self.some_alive(4, self.me.id) {
            let seq = self.next_seq();
            self.send(now, id, Body::Ping { seq }, out);
        }
    }

    /// Sends with the claims that were told least, and first the one the receiver may refute.
    fn send(&mut self, now: u64, to: Uuid, body: Body, out: &mut Vec<Output>) {
        let mut claims = Vec::new();
        if let Some(peer) = self.peers.get(&to)
            && peer.liveness == Liveness::Dead
        {
            claims.push(peer.claim(to));
        }
        let limit = RETRANSMIT * (u64::BITS - (self.peers.len() as u64 + 2).leading_zeros());
        let room = MAX_CLAIMS - claims.len();
        claims.extend(self.rumours.take(room, limit, to));
        self.send_with(now, to, body, claims, out);
    }

    fn send_with(
        &mut self,
        now: u64,
        to: Uuid,
        body: Body,
        claims: Vec<Claim>,
        out: &mut Vec<Output>,
    ) {
        let Some(peer) = self.peers.get(&to) else {
            return;
        };
        let second = now / 1_000;
        if second != self.second {
            self.sent = [
                if second == self.second + 1 {
                    self.sent[1]
                } else {
                    0
                },
                0,
            ];
            self.second = second;
        }
        // The previous second counts for the part of it that is less than a second ago.
        let previous = self.sent[0] * (1_000 - (now % 1_000) as usize) / 1_000;
        let kept = if matches!(body, Body::Ack { .. }) {
            0
        } else {
            KEPT_FOR_ANSWERS
        };
        if previous + self.sent[1] + kept >= MESSAGES_PER_SECOND {
            return;
        }
        self.sent[1] += 1;
        out.push(Output::Send {
            to: peer.addr,
            message: Message {
                from: self.me,
                revision: self.revision,
                body,
                claims,
            },
        });
    }

    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    /// SplitMix64.
    fn below(&mut self, n: usize) -> usize {
        self.rng = self.rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % n.max(1) as u64) as usize
    }
}

impl Peer {
    fn claim(&self, id: Uuid) -> Claim {
        Claim {
            id,
            incarnation: self.incarnation,
            liveness: self.liveness,
        }
    }
}
