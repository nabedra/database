//! Resource rules: ExactlyOnceRelease, ReleaseAfterWork and the form of ResourceBaseline that
//! the `resources` overlay adds. Each is a pure state machine over probes or samples.
//!
//! # Text
//!
//! - All of them: OLTP register, OLTP-G09: "Resources stay within budgets and each reservation
//!   settles exactly once." Its hazard: "Work can fail, panic, cancel, or time out while it owns
//!   a reservation."
//! - ExactlyOnceRelease. Design 3.7 (`plans/testing/phase-10-11-oltp-sim.md`): "one release
//!   per acquire". Scheduler contract, F03: "All owned work settles once; compute and byte
//!   counters return to baseline; no dependency is abandoned while still active." OLTP
//!   contract, O05/F03: "assert every charge returns to baseline once". O05/O11/F03: "release
//!   every retained charge once".
//! - ReleaseAfterWork. Design 3.7: "every `GuardReleased` follows its `WorkDone` on the
//!   trace". OLTP contract, O05/F03: "abort the awaiting future, and assert its CPU/memory and
//!   native execution ownership remain charged while native work is still live". The execution
//!   ownership is the slot's permit: work runs under its lease and its slot, so the slots that
//!   are free and the work that runs never exceed the slots.
//! - ResourceBaseline/overlay. Design 3.7: "at quiescence, every `WorkerSharedResources`
//!   ledger (charged bytes per class, native leases, pending guards, scratch leases, disk
//!   reservations) and every `RangeClock` pending set is back at baseline". F03 as above.
//!   OLTP contract, O13: "No reservation leaks". The rule named ResourceBaseline
//!   ([`super::Invariants::check_resources`]) is unchanged and still judges the whole run.
//!
//! # What they cannot see
//!
//! - Guards without probes: compute grants, byte charges, scratch leases, disk reservations and
//!   the permits of HTTP, transport lanes and direct admission are only counted, by the ledgers
//!   of ResourceBaseline. HTTP and transport lane permits are in no ledger.
//! - A release whose ledger is wrong for less than the time between two ledger snapshots, and
//!   ledgers while nobody takes a snapshot.
//! - Guards of a dead incarnation: they end with their process, whatever its destructors do.
//! - A guard that is held for ever is seen only at a quiescent point that began after it was
//!   acquired. Two guards that swap their releases look right.
//! - A charge that the point before the overlay already held, and one that the overlay's point
//!   after it does not hold for three samples in a row.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use nabedra_oltp_types::sim_probe::{GuardKind, Ledger, Probe};

use super::{
    SETTLED_PASSES, next_pass,
    protocol::{EXACTLY_ONCE_RELEASE, Ledgers, Violation},
};

pub const RELEASE_AFTER_WORK: &str = "ReleaseAfterWork";
pub const OVERLAY_BASELINE: &str = "ResourceBaseline/overlay";

/// The guards of a run, from `GuardAcquired`, `WorkStarted`, `WorkDone` and `GuardReleased`.
#[derive(Default)]
pub struct Guards {
    /// The state of each named guard, by its name.
    states: BTreeMap<u64, State>,
    /// Those that a live process holds.
    open: BTreeSet<u64>,
    counts: GuardCounts,
}

/// How often something happened to a guard of a live process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GuardCounts {
    pub acquired: u64,
    pub released: u64,
    /// Native leases released without work: the caller gave up before it was dispatched.
    pub unstarted: u64,
    /// The caller was cancelled before its work returned.
    pub abandoned: u64,
}

#[derive(Clone, Copy, Debug)]
struct State {
    node: Option<u64>,
    kind: GuardKind,
    t_ns: u64,
    /// Whether the process that acquired it ended.
    dead: bool,
    started: bool,
    done: bool,
    released: bool,
}

impl Guards {
    /// Checks one probe of a live process. Other probes change nothing.
    pub fn observe(&mut self, node: Option<u64>, t_ns: u64, probe: &Probe) -> Vec<Violation> {
        let mut out = Vec::new();
        let mut violate = |rule, detail: String| out.push((rule, detail));
        let at = node.map_or_else(|| "a process".to_owned(), |node| format!("n{node}"));
        match *probe {
            Probe::GuardAcquired { guard, kind, class } => {
                self.counts.acquired += 1;
                let state = State {
                    node,
                    kind,
                    t_ns,
                    dead: false,
                    started: false,
                    done: false,
                    released: false,
                };
                self.open.insert(guard);
                if self.states.insert(guard, state).is_some() {
                    violate(
                        EXACTLY_ONCE_RELEASE,
                        format!("{at} acquired {class} guard {guard} twice"),
                    );
                }
            }
            Probe::WorkStarted { guard } => {
                let Some(state) = self.states.get_mut(&guard) else {
                    violate(
                        RELEASE_AFTER_WORK,
                        format!("{at} started work under guard {guard}, which nobody acquired"),
                    );
                    return out;
                };
                if state.released && !state.dead {
                    violate(
                        RELEASE_AFTER_WORK,
                        format!("{at} started work under {state} {guard} after its release"),
                    );
                }
                state.started = true;
            }
            Probe::WorkDone { guard, abandoned } => {
                if let Some(state) = self.states.get_mut(&guard) {
                    state.done = true;
                }
                self.counts.abandoned += u64::from(abandoned);
            }
            Probe::GuardReleased { guard } => {
                let Some(state) = self.states.get_mut(&guard) else {
                    violate(
                        EXACTLY_ONCE_RELEASE,
                        format!("{at} released guard {guard}, which nobody acquired"),
                    );
                    return out;
                };
                self.counts.released += 1;
                if state.released {
                    violate(
                        EXACTLY_ONCE_RELEASE,
                        format!("{at} released {state} {guard} twice"),
                    );
                } else if state.started && !state.done && !state.dead {
                    violate(
                        RELEASE_AFTER_WORK,
                        format!("{at} released {state} {guard} before its work was done"),
                    );
                }
                let unstarted = !state.released && !state.started;
                self.counts.unstarted +=
                    u64::from(unstarted && state.kind == GuardKind::NativeLease);
                state.released = true;
                self.open.remove(&guard);
            }
            _ => {}
        }
        out
    }

    /// The node's process ended, and its guards with it.
    pub fn crashed(&mut self, node: u64) {
        let states = &mut self.states;
        self.open.retain(|guard| {
            let Some(state) = states.get_mut(guard) else {
                return false;
            };
            state.dead |= state.node == Some(node);
            !state.dead
        });
    }

    pub fn counts(&self) -> GuardCounts {
        self.counts
    }

    /// Guards of one kind that `node`'s live process holds.
    pub fn held(&self, node: u64, kind: GuardKind) -> u64 {
        self.outstanding(node)
            .filter(|(_, state)| state.kind == kind)
            .count() as u64
    }

    fn outstanding(&self, node: u64) -> impl Iterator<Item = (u64, &State)> {
        self.open.iter().filter_map(move |guard| {
            let state = self.states.get(guard)?;
            (state.node == Some(node)).then_some((*guard, state))
        })
    }

    /// One release per acquire: a ledger that counts guards holds exactly those acquired and
    /// not released. Returns whether there was something to compare, and what differs.
    pub fn counted(&self, node: u64, ledgers: &Ledgers) -> (u64, Vec<Violation>) {
        let mut compared = 0;
        let mut out = Vec::new();
        for (ledger, kind) in [
            (Ledger::NativeLeases, GuardKind::NativeLease),
            (Ledger::PendingWrites, GuardKind::PendingWrite),
        ] {
            let Some(count) = ledgers.get(&(ledger, None)) else {
                continue;
            };
            compared += 1;
            let held = self.held(node, kind);
            if *count != held {
                out.push((
                    EXACTLY_ONCE_RELEASE,
                    format!("n{node} counts {count} in {ledger:?} and holds {held} guards"),
                ));
            }
        }
        (compared, out)
    }

    /// At a quiescent point that began at `since_ns`: a guard from before it must have been
    /// released.
    pub fn lost(&self, node: u64, since_ns: u64) -> Vec<Violation> {
        self.outstanding(node)
            .filter(|(_, state)| state.t_ns < since_ns)
            .map(|(guard, state)| {
                (
                    EXACTLY_ONCE_RELEASE,
                    format!(
                        "n{node} never released {state} {guard}, acquired at {} ns{}",
                        state.t_ns,
                        if state.done { ", after its work" } else { "" }
                    ),
                )
            })
            .collect()
    }
}

impl std::fmt::Display for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self.kind {
            GuardKind::NativeLease => "native lease",
            GuardKind::NativeSlot => "native slot",
            GuardKind::PendingWrite => "pending write",
        })
    }
}

/// The resource point before the overlay's quiet stage, and the samples after it.
#[derive(Default)]
pub struct Stage {
    nodes: BTreeMap<u64, Point>,
}

/// One node's point before the stage and its samples after it, up to the last one.
#[derive(Default)]
struct Point {
    before: Option<Ledgers>,
    steady: u32,
    at: Duration,
    /// Samples in a row equal to `before`, up to and including the last one.
    passes: u32,
    off: Vec<String>,
}

impl Stage {
    /// Samples `node` before the stage. True once the last [`SETTLED_PASSES`] samples, each at
    /// least a step after the one before, were equal, so that no message in flight is in them.
    pub fn before(&mut self, node: u64, at: Duration, ledgers: &Ledgers) -> bool {
        let point = self.nodes.entry(node).or_default();
        (point.at, point.steady) = match &point.before {
            Some(before) if before == ledgers => next_pass(at, point.at, point.steady),
            _ => (at, 1),
        };
        point.before = Some(ledgers.clone());
        point.steady >= SETTLED_PASSES
    }

    /// Samples `node` after the stage. True once the last [`SETTLED_PASSES`] samples, each at
    /// least a step after the one before, equalled the point before the stage, and no sample
    /// between them differed.
    pub fn after(&mut self, node: u64, at: Duration, ledgers: &Ledgers) -> bool {
        let point = self.nodes.entry(node).or_default();
        let off = match &point.before {
            Some(before) => differences(before, ledgers),
            None => vec!["no point before the stage".into()],
        };
        if off.is_empty() {
            (point.at, point.passes) = next_pass(at, point.at, point.passes);
        } else {
            point.passes = 0;
            point.off = off;
        }
        point.passes >= SETTLED_PASSES
    }

    /// What keeps `node` from being back at its point before the stage.
    pub fn judge(&self, node: u64) -> Option<Violation> {
        let point = self.nodes.get(&node);
        let settled = point.is_some_and(|point| point.passes >= SETTLED_PASSES);
        let last = point.map_or_else(
            || "no sample".to_owned(),
            |point| format!("last off by {}", point.off.join(", ")),
        );
        (!settled).then(|| {
            (
                OVERLAY_BASELINE,
                format!("n{node} is not back at its point before the overlay's stage: {last}"),
            )
        })
    }
}

/// The ledgers that differ. One that only one side has is zero on the other. The route cache
/// is judged by its bounds alone ([`super::split_route_cache`]).
fn differences(before: &Ledgers, after: &Ledgers) -> Vec<String> {
    let (before, after) = match super::split_route_cache(before, after) {
        Ok(split) => split,
        Err(off) => return vec![off],
    };
    let (before, after) = (&before, &after);
    let keys: BTreeSet<_> = before.keys().chain(after.keys()).collect();
    keys.into_iter()
        .filter_map(|key| {
            let at = |ledgers: &Ledgers| ledgers.get(key).copied().unwrap_or(0);
            let group = key
                .1
                .map_or_else(String::new, |group| format!(" of group {group}"));
            (at(before) != at(after))
                .then(|| format!("{:?}{group} {} (before {})", key.0, at(after), at(before)))
        })
        .collect()
}
