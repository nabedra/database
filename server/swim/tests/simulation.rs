//! Many machines in one thread, with a network that loses, splits and freezes them. The same
//! seed gives the same run: `SWIM_SEED=7 SWIM_RUNS=1 cargo test -p nabedra-swim --release`.
#![allow(clippy::disallowed_methods)] // The test measures its own real time.
use nabedra_swim::{Config, Input, Liveness, Message, Output, Swim, decode, encode};
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    net::SocketAddr,
};
use uuid::Uuid;

const DEAD_WITHIN: u64 = 10_000;
const AGREE_WITHIN: u64 = 30_000;
const MESSAGES: u32 = 20;
const LOSS: u64 = 20;

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn between(&mut self, low: u64, high: u64) -> u64 {
        low + self.next() % (high - low + 1)
    }
}

struct Machine {
    swim: Swim,
    /// `None` when it has crashed.
    running: bool,
    frozen_until: u64,
    /// What arrived while it was frozen, as a socket buffer keeps it.
    waiting: Vec<Message>,
    side: u8,
    second: u64,
    sent_in_second: u32,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Event {
    Tick(usize),
    Arrive(usize, u64),
}

struct Net {
    now: u64,
    random: Random,
    machines: Vec<Machine>,
    events: BinaryHeap<Reverse<(u64, u64, Event)>>,
    order: u64,
    flying: BTreeMap<u64, Message>,
    revision: u64,
    listed: BTreeSet<usize>,
    keys: Vec<Ed25519KeyPair>,
    sent: u64,
    most_in_a_second: u32,
    /// The negative control: a build that throws away what others say.
    deaf: bool,
}

fn id(machine: usize) -> Uuid {
    Uuid::from_u128((machine as u128 + 1) * 0x5851_F42D_4C95_7F2D_1405_7B7E_F767_814F % (1 << 127))
}

fn addr(machine: usize) -> SocketAddr {
    let [_, _, a, b] = (machine as u32).to_be_bytes();
    SocketAddr::from(([10, 0, a, b], 8000))
}

fn machine_at(addr: SocketAddr) -> usize {
    match addr {
        SocketAddr::V4(v4) => u32::from_be_bytes(v4.ip().octets()) as usize & 0xffff,
        SocketAddr::V6(_) => unreachable!(),
    }
}

impl Net {
    fn new(count: usize, seed: u64, signed: bool) -> Self {
        let mut net = Self {
            now: 1_000,
            random: Random(seed),
            machines: Vec::new(),
            events: BinaryHeap::new(),
            order: 0,
            flying: BTreeMap::new(),
            revision: 1,
            listed: (0..count).collect(),
            keys: Vec::new(),
            sent: 0,
            most_in_a_second: 0,
            deaf: false,
        };
        for machine in 0..count {
            if signed {
                let mut secret = [7; 32];
                secret[..8].copy_from_slice(&(machine as u64).to_be_bytes());
                net.keys
                    .push(Ed25519KeyPair::from_seed_unchecked(&secret).unwrap());
            }
            net.boot(machine);
        }
        net
    }

    /// Starts a machine, for the first time or after a crash.
    fn boot(&mut self, machine: usize) {
        let fresh = Machine {
            swim: Swim::new(Config::default(), id(machine), self.random.next()),
            running: true,
            frozen_until: 0,
            waiting: Vec::new(),
            side: 0,
            second: 0,
            sent_in_second: 0,
        };
        if machine == self.machines.len() {
            self.machines.push(fresh);
        } else {
            self.machines[machine] = fresh;
        }
        self.reload(machine);
        let at = self.now + self.random.between(0, 500);
        self.schedule(at, Event::Tick(machine));
    }

    fn reload(&mut self, machine: usize) {
        let members = self.listed.iter().map(|m| (id(*m), addr(*m))).collect();
        let input = Input::Members {
            revision: self.revision,
            members,
        };
        self.step(machine, input);
    }

    fn schedule(&mut self, at: u64, event: Event) {
        self.order += 1;
        self.events.push(Reverse((at, self.order, event)));
    }

    fn step(&mut self, machine: usize, input: Input) {
        for output in self.machines[machine].swim.step(self.now, input) {
            match output {
                Output::Send { to, message } => self.send(machine, machine_at(to), message),
                Output::Refresh => self.reload(machine),
                Output::Changed(_) => {}
            }
        }
    }

    fn send(&mut self, from: usize, to: usize, mut message: Message) {
        self.sent += 1;
        let reachable = self.machines[to].side == self.machines[from].side;
        let sender = &mut self.machines[from];
        if sender.second != self.now / 1_000 {
            sender.second = self.now / 1_000;
            sender.sent_in_second = 0;
        }
        sender.sent_in_second += 1;
        self.most_in_a_second = self.most_in_a_second.max(sender.sent_in_second);
        if self.random.between(1, 100) <= LOSS || !reachable {
            return;
        }
        if !self.keys.is_empty() && self.sent.is_multiple_of(16) {
            let database = Uuid::from_u128(5);
            let packet = encode(database, &self.keys[from], self.now, &message);
            let keys: BTreeMap<_, _> = self
                .keys
                .iter()
                .enumerate()
                .map(|(m, key)| (id(m), key.public_key().as_ref().try_into().unwrap()))
                .collect();
            assert_eq!(
                decode(database, self.now, &packet, &keys).as_ref(),
                Some(&message)
            );
            assert_eq!(
                decode(Uuid::from_u128(6), self.now, &packet, &keys),
                None,
                "a packet of another database"
            );
        }
        if self.deaf {
            message.claims.clear();
        }
        let at = self.now + self.random.between(1, 30);
        self.order += 1;
        self.flying.insert(self.order, message);
        let event = Event::Arrive(to, self.order);
        self.schedule(at, event);
    }

    /// Runs until `until`, or until `done`, which is asked ten times a second.
    fn run(&mut self, until: u64, done: impl Fn(&Self) -> bool) -> Option<u64> {
        let start = self.now;
        let mut next_check = self.now;
        while let Some(Reverse((at, _, _))) = self.events.peek() {
            let at = *at;
            while next_check <= at.min(until) {
                if done(self) {
                    return Some(next_check - start);
                }
                next_check += 100;
            }
            if at > until {
                break;
            }
            let Some(Reverse((_, _, event))) = self.events.pop() else {
                break;
            };
            self.now = at;
            match event {
                Event::Tick(machine) => {
                    if !self.machines[machine].running {
                        continue;
                    }
                    let thaw = self.machines[machine].frozen_until;
                    if at < thaw {
                        self.schedule(thaw, Event::Tick(machine));
                        continue;
                    }
                    self.step(machine, Input::Tick);
                    for message in std::mem::take(&mut self.machines[machine].waiting) {
                        self.step(machine, Input::Receive(message));
                    }
                    let due = self.machines[machine].swim.due().max(at + 1);
                    self.schedule(due, Event::Tick(machine));
                }
                Event::Arrive(machine, message) => {
                    let message = self.flying.remove(&message).unwrap();
                    let target = &mut self.machines[machine];
                    if !target.running {
                        continue;
                    }
                    if at < target.frozen_until {
                        if target.waiting.len() < 256 {
                            target.waiting.push(message);
                        }
                        continue;
                    }
                    self.step(machine, Input::Receive(message));
                }
            }
        }
        self.now = until;
        None
    }

    /// Every running machine offers work to every running one and to no other.
    fn agree(&self) -> bool {
        self.views().all(|right| right)
    }

    fn wrong(&self) -> usize {
        self.views().filter(|right| !right).count()
    }

    fn views(&self) -> impl Iterator<Item = bool> + '_ {
        let listed = || self.listed.iter().map(|m| &self.machines[*m]);
        listed().filter(|m| m.running).flat_map(move |machine| {
            listed().map(|other| {
                let held = machine.swim.liveness(other.swim.me().id);
                let offered = matches!(held, Some(Liveness::Alive | Liveness::Suspect));
                offered == other.running
            })
        })
    }

    fn known_dead(&self, dead: usize) -> bool {
        self.listed.iter().all(|m| {
            !self.machines[*m].running
                || self.machines[*m].swim.liveness(id(dead)) == Some(Liveness::Dead)
        })
    }

    fn pick(&mut self) -> usize {
        loop {
            let n = self.random.between(0, self.machines.len() as u64 - 1) as usize;
            if self.machines[n].running && self.listed.contains(&n) {
                return n;
            }
        }
    }
}

#[derive(Default, Debug)]
struct Worst {
    agree_ms: u64,
    dead_ms: u64,
    mean_messages: f64,
    messages_in_a_second: u32,
}

impl Worst {
    fn agreed(&mut self, seed: u64, what: &str, after: Option<u64>) {
        let after = after.unwrap_or_else(|| panic!("seed {seed}: no agreement after {what}"));
        self.agree_ms = self.agree_ms.max(after);
    }
}

fn history(seed: u64, deaf: bool, worst: &mut Worst) {
    let mut random = Random(seed ^ 0xA5A5);
    let count = random.between(3, 50) as usize;
    let mut net = Net::new(count, seed, true);
    net.deaf = deaf;
    let first = net.run(net.now + AGREE_WITHIN, Net::agree);
    worst.agreed(seed, "the start", first);
    for _ in 0..4 {
        let calm = random.between(0, 20_000);
        net.run(net.now + calm, |_| false);
        match random.between(0, 3) {
            0 => {
                let sides = random.between(2, 3);
                for machine in &mut net.machines {
                    machine.side = random.between(0, sides - 1) as u8;
                }
                let long = random.between(1_000, 120_000);
                net.run(net.now + long, |_| false);
                for machine in &mut net.machines {
                    machine.side = 0;
                }
            }
            1 => {
                let until = net.now + random.between(1_000, 600_000);
                for _ in 0..random.between(1, 1 + count as u64 / 3) {
                    let machine = net.pick();
                    net.machines[machine].frozen_until = until;
                }
                net.run(until, |_| false);
            }
            2 => {
                let dead = net.pick();
                net.machines[dead].running = false;
                let known = net.run(net.now + DEAD_WITHIN, |net| net.known_dead(dead));
                let known = known.unwrap_or_else(|| {
                    panic!("seed {seed}: a dead machine of {count} got work after 10 s")
                });
                worst.dead_ms = worst.dead_ms.max(known);
                let agreed = net.run(net.now + AGREE_WITHIN, Net::agree);
                worst.agreed(seed, "a crash", agreed);
                net.boot(dead);
            }
            _ => {
                // One machine joins and another one is removed, and only one machine is told.
                let new = net.machines.len();
                net.listed.insert(new);
                net.revision += 1;
                if !net.keys.is_empty() {
                    let secret = [new as u8; 32];
                    net.keys
                        .push(Ed25519KeyPair::from_seed_unchecked(&secret).unwrap());
                }
                net.boot(new);
                if net.listed.len() > 4 {
                    let gone = net.pick();
                    net.step(gone, Input::Leave);
                    net.machines[gone].running = false;
                    net.listed.remove(&gone);
                    net.revision += 1;
                }
                let told = net.pick();
                net.reload(told);
            }
        }
        let healed = net.run(net.now + AGREE_WITHIN, Net::agree);
        worst.agreed(seed, "the network was whole again", healed);
    }
    let seconds = (net.now - 1_000) as f64 / 1_000.0;
    worst.mean_messages = worst
        .mean_messages
        .max(net.sent as f64 / seconds / count as f64);
    worst.messages_in_a_second = worst.messages_in_a_second.max(net.most_in_a_second);
}

fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().unwrap())
}

#[test]
fn three_to_fifty_machines_agree() {
    let start = std::time::Instant::now();
    let first = setting("SWIM_SEED", 1);
    let runs = setting("SWIM_RUNS", 200);
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(8)) as u64;
    let worst: Vec<Worst> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|thread| {
                scope.spawn(move || {
                    let mut worst = Worst::default();
                    for seed in (first..first + runs).filter(|s| s % threads == thread) {
                        history(seed, false, &mut worst);
                    }
                    worst
                })
            })
            .collect();
        workers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    for worst in &worst {
        assert!(worst.messages_in_a_second <= MESSAGES, "{worst:?}");
    }
    println!(
        "seeds {first} to {}: agreed after at most {} ms, a dead machine known after at most {} ms, \
         {:.1} messages for each machine and second on average in the busiest run, at most {} ({:?})",
        first + runs - 1,
        worst.iter().map(|w| w.agree_ms).max().unwrap(),
        worst.iter().map(|w| w.dead_ms).max().unwrap(),
        worst.iter().map(|w| w.mean_messages).fold(0.0, f64::max),
        worst.iter().map(|w| w.messages_in_a_second).max().unwrap(),
        start.elapsed(),
    );
}

#[test]
fn two_thousand_machines_agree() {
    let count = setting("SWIM_MACHINES", 2_000) as usize;
    let mut net = Net::new(count, setting("SWIM_SEED", 1), false);
    let mut worst = Worst::default();
    let started = net.run(net.now + AGREE_WITHIN, Net::agree);
    worst.agreed(1, "the start", started);
    net.run(net.now + 10_000, |_| false);
    let dead = net.pick();
    net.machines[dead].running = false;
    let known = net
        .run(net.now + DEAD_WITHIN, |net| net.known_dead(dead))
        .expect("a dead machine got work after 10 s");
    for (index, machine) in net.machines.iter_mut().enumerate() {
        machine.side = u8::from(index % 3 == 0);
    }
    net.run(net.now + 20_000, |_| false);
    let while_split = net.wrong();
    for machine in &mut net.machines {
        machine.side = 0;
    }
    let healed = net.run(net.now + AGREE_WITHIN, Net::agree);
    let left = net.wrong();
    let mean = net.sent as f64 / ((net.now - 1_000) as f64 / 1_000.0) / count as f64;
    println!(
        "{count} machines: a dead machine known after {known} ms, {while_split} wrong views while \
         split, agreed {healed:?} ms after it ({left} wrong views left), {mean:.1} messages for \
         each machine and second on average, at most {}",
        net.most_in_a_second
    );
    assert!(healed.is_some());
    assert!(net.most_in_a_second <= MESSAGES);
}

/// The check can fail: machines that do not listen to what others say never agree again.
#[test]
fn a_build_that_ignores_claims_is_caught() {
    let caught = (1..=20).filter(|seed| {
        std::panic::catch_unwind(|| history(*seed, true, &mut Worst::default())).is_err()
    });
    assert!(caught.count() >= 10);
}
