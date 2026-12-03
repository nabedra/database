//! Which scenario clauses a `queued` run executed, and how much work it did.
//!
//! A clause is named only when its assertion ran: the fault met a request that was really open,
//! or the rule that judges the clause had something to compare. A fault that met nothing names
//! nothing.

use std::collections::{BTreeMap, BTreeSet};

use uuid::Uuid;

use crate::{
    bootstrap::WORKERS,
    invariants::queued::{
        Answer, Body, Holder, Log, Lookup, Route, Seen, Submission, Terminal, changed,
    },
};

/// A submission into a frozen window counts when it waited at least this long in it.
const HELD_MS: u64 = 100;
/// How far past its retention a result is looked up as an expired one.
const PAST_MS: u64 = 1_000;

/// A fault of the queued workload that happened, and when it took effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mark {
    /// The first API stopped, and both were restarted.
    ApiRestart,
    WorkerKilled,
    /// A gateway, or a worker, stopped with submissions in flight.
    CoordinatorKilled {
        gateway: Option<u64>,
    },
    /// Every worker stopped once, and the last one was ready at `end`.
    Rolling {
        end: u64,
    },
    /// A link fault of the shared nemesis.
    Partition,
    /// A connection that the shared nemesis reset before a reply, between these nodes.
    LostReply {
        ends: [Option<u64>; 2],
    },
}

/// A complete stop of the workload's own finale, after which every step of R04 was taken.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Stop {
    pub run: Uuid,
    pub at: u64,
    /// The rows were read again in the new run.
    pub reread: bool,
}

/// What [`clauses`] reads besides the log.
pub(crate) struct Facts<'a> {
    pub log: &'a Log,
    /// The run's `direct_oltp`.
    pub direct: bool,
    pub marks: &'a [(Mark, u64)],
    pub stop: Option<Stop>,
}

fn decided(seen: &Seen) -> bool {
    matches!(seen, Seen::Terminal(terminal) if terminal.decided())
}

impl Facts<'_> {
    fn lookups(&self, run: Uuid, id: Uuid) -> impl Iterator<Item = &Lookup> {
        self.log
            .lookups
            .iter()
            .filter(move |lookup| lookup.run == run && lookup.id == id)
    }

    /// When a body first got a definite result after `at`: an answer, or a receipt of an
    /// acceptance.
    fn resolved(&self, body: &Body, at: u64) -> Option<u64> {
        let answered = self
            .log
            .submissions
            .iter()
            .filter(|s| s.body == *body && s.completed > at)
            .filter(|s| matches!(&s.answer, Answer::Terminal(terminal) if terminal.decided()))
            .map(|s| s.completed)
            .min();
        let received = self
            .log
            .submissions
            .iter()
            .filter(|s| s.body == *body)
            .filter_map(|s| match s.answer {
                Answer::Accepted(run) => Some(run),
                _ => None,
            })
            .flat_map(|run| self.lookups(run, body.id))
            .filter(|lookup| lookup.completed > at && decided(&lookup.seen))
            .map(|lookup| lookup.completed)
            .min();
        answered.into_iter().chain(received).min()
    }

    pub(crate) fn clauses(&self) -> BTreeSet<&'static str> {
        let mut out = BTreeSet::new();
        for &(mark, at) in self.marks {
            self.mark(mark, at, &mut out);
        }
        self.frozen(&mut out);
        self.holders(&mut out);
        self.identities(&mut out);
        if self.expired() {
            out.insert("Q06:expired-receipt");
        }
        self.stopped(&mut out);
        out
    }

    fn mark(&self, mark: Mark, at: u64, out: &mut BTreeSet<&'static str>) {
        let open = self.log.open_across(at).is_some();
        match mark {
            Mark::ApiRestart if open => {
                out.insert("Q04:api-restart");
            }
            Mark::WorkerKilled if open => {
                out.insert("R01:worker-killed");
            }
            Mark::CoordinatorKilled { gateway } => {
                // An accepted request, or a submission that the killed gateway never answered
                // and that was resolved afterwards.
                let unanswered = || {
                    self.log.submissions.iter().any(|s| {
                        Some(s.gateway) == gateway
                            && s.route == Route::Queued
                            && s.invoked < at
                            && s.completed > at
                            && s.answer == Answer::Unknown
                            && self.resolved(&s.body, s.completed).is_some()
                    })
                };
                if open || unanswered() {
                    out.insert("Q03:coordinator-killed");
                }
            }
            // R03 and O14: the run and the receipt outlived every worker that held it first.
            Mark::Rolling { end } if open => {
                let kept = self.log.accepted().into_iter().any(|((run, id), s)| {
                    s.completed <= at
                        && self.lookups(run, id).any(|lookup| {
                            lookup.invoked >= end
                                && (lookup.seen == Seen::Pending || decided(&lookup.seen))
                        })
                });
                if kept {
                    out.extend(["R03:queued-rolling-restart", "O14:rolling-restart"]);
                }
            }
            Mark::Partition if open => {
                out.insert("R05:partition");
            }
            Mark::LostReply { ends } => {
                let lost = |gateway: u64, invoked: u64, completed: u64| {
                    ends.contains(&Some(gateway)) && invoked <= at && completed >= at
                };
                // The lost answer was certainly terminal, or the mutation had to be reconciled.
                let receipt = self.log.lookups.iter().any(|l| {
                    l.seen == Seen::Unknown
                        && lost(l.gateway, l.invoked, l.completed)
                        && self
                            .lookups(l.run, l.id)
                            .any(|early| early.completed <= l.invoked && decided(&early.seen))
                        && self
                            .lookups(l.run, l.id)
                            .any(|late| late.invoked >= l.completed && decided(&late.seen))
                });
                let mutation = || {
                    self.log.submissions.iter().any(|s| {
                        s.body.mutation
                            && s.answer == Answer::Unknown
                            && lost(s.gateway, s.invoked, s.completed)
                            && self.resolved(&s.body, s.completed).is_some()
                    })
                };
                if receipt || mutation() {
                    out.insert("Q06:lost-terminal");
                }
            }
            _ => {}
        }
    }

    /// A window is executed when a submission waited in it and was resolved after it.
    fn frozen(&self, out: &mut BTreeSet<&'static str>) {
        for submission in &self.log.submissions {
            if let Some(window) = self.log.frozen_window(submission)
                && submission.invoked + HELD_MS <= window.to
                && submission.completed >= submission.invoked + HELD_MS
                && self.resolved(&submission.body, window.to).is_some()
            {
                out.insert(match (window.nodes.len(), self.log.scoped) {
                    (1, _) => "Q03:one-frozen",
                    (_, false) => "Q03:two-frozen",
                    (_, true) => "O30:two-holders-delayed",
                });
            }
            // O30: two copies suffice, so a request sent with a third holder frozen is
            // acknowledged before it thaws, and its result is visible.
            let delayed = self.log.frozen.iter().any(|window| {
                window.nodes.len() == 1
                    && submission.invoked >= window.from
                    && submission.completed <= window.to
            });
            if self.log.scoped
                && delayed
                && submission.fresh
                && submission.route == Route::Queued
                && matches!(submission.answer, Answer::Accepted(_))
                && self
                    .resolved(&submission.body, submission.completed)
                    .is_some()
            {
                out.insert("O30:third-holder-delayed");
            }
        }
    }

    fn holders(&self, out: &mut BTreeSet<&'static str>) {
        let judged = |holder| {
            self.log
                .retained
                .iter()
                .filter(move |held| held.holder == holder && held.required > 0)
        };
        // Three workers of one count: two halves of two counts are no whole.
        let mut counts: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
        for held in judged(Holder::Ready) {
            counts.entry(held.at).or_default().insert(held.node);
        }
        if counts.values().any(|nodes| nodes.len() == WORKERS.len()) {
            out.insert("Q03:copies-on-every-ready-worker");
        }
        // R02 asks for queued and running requests on the holder.
        if judged(Holder::Last).any(|held| held.pending > 0 && held.compared == WORKERS.len()) {
            out.extend(["R02:last-holder", "O14:last-copy"]);
        }
    }

    /// The Q05 clauses and the closed socket of Q04.
    fn identities(&self, out: &mut BTreeSet<&'static str>) {
        let mut by_body: BTreeMap<&Body, Vec<&Submission>> = BTreeMap::new();
        let mut by_id: BTreeMap<Uuid, Vec<&Submission>> = BTreeMap::new();
        for submission in &self.log.submissions {
            by_body
                .entry(&submission.body)
                .or_default()
                .push(submission);
            by_id
                .entry(submission.body.id)
                .or_default()
                .push(submission);
        }
        for (body, sent) in by_body {
            for (index, one) in sent.iter().enumerate() {
                if one.closed
                    && one.answer == Answer::Unknown
                    && sent.iter().any(|s| {
                        s.gateway != one.gateway
                            && s.invoked >= one.completed
                            && matches!(s.answer, Answer::Accepted(run)
                                if self.lookups(run, body.id).any(|l| decided(&l.seen)))
                    })
                {
                    out.insert("Q04:closed-socket");
                }
                for two in &sent[..index] {
                    if !one.answer.executed() || !two.answer.executed() || !body.mutation {
                        continue;
                    }
                    let later = one.completed.max(two.completed);
                    let known = self.resolved(body, later).is_some()
                        || [one, two]
                            .iter()
                            .any(|s| matches!(s.answer, Answer::Terminal(_)));
                    if !known {
                        continue;
                    }
                    let overlap = one.invoked < two.completed && two.invoked < one.completed;
                    if one.gateway != two.gateway && overlap {
                        out.insert("Q05:same-id-two-apis");
                    }
                    // One answer from each API, with the direct path on. `200` from a
                    // submission means that the direct path had committed.
                    let synchronous =
                        |s: &Submission| !s.asynchronous && s.route == Route::MaybeDirect;
                    if self.direct
                        && (synchronous(one) && two.asynchronous
                            || synchronous(two) && one.asynchronous)
                    {
                        out.insert("Q05:path-boundary");
                    }
                }
            }
        }
        for sent in by_id.values() {
            let refused = sent.iter().any(|refused| {
                refused.answer.conflict()
                    && sent.iter().any(|first| {
                        first.body != refused.body
                            && first.body.mutation
                            && first.completed <= refused.invoked
                            && first.answer.executed()
                    })
            });
            if refused {
                out.insert("Q05:other-body");
            }
        }
    }

    /// Q06: a result expired explicitly, and the identity of a mutation was sent again past the
    /// retention of its own result. Its receipt may then come from the durable decision. Its
    /// value, which a newer one had replaced, was looked for after that.
    fn expired(&self) -> bool {
        let explicit = self.log.lookups.iter().any(|missing| {
            missing.seen == Seen::Missing
                && self
                    .lookups(missing.run, missing.id)
                    .any(|l| l.completed <= missing.invoked && decided(&l.seen))
        });
        explicit
            && self
                .log
                .accepted()
                .into_iter()
                .any(|((run, id), first)| self.resent(run, id, first))
    }

    fn resent(&self, run: Uuid, id: Uuid, first: &Submission) -> bool {
        let settled = self
            .lookups(run, id)
            .filter(|lookup| decided(&lookup.seen))
            .map(|lookup| lookup.completed)
            .min();
        let Some(settled) = settled else {
            return false;
        };
        let past = settled + self.log.retention_ms + PAST_MS;
        let late = self
            .lookups(run, id)
            .filter(|l| l.invoked >= past && (l.seen == Seen::Missing || decided(&l.seen)))
            .map(|l| l.completed)
            .min();
        let Some(late) = late else {
            return false;
        };
        let Some(&(key, value)) = first.body.writes.first() else {
            return false;
        };
        let reads = || self.log.reads.iter().filter(move |read| read.key == key);
        let seen = reads()
            .filter(|read| read.value == Some(value))
            .map(|read| read.completed)
            .min();
        let Some(seen) = seen else {
            return false;
        };
        self.log
            .submissions
            .iter()
            .filter(|again| {
                again.body == first.body && again.invoked >= late && again.answer != Answer::Unknown
            })
            .any(|again| {
                let replaced = reads().any(|read| {
                    read.invoked > seen
                        && read.completed < again.invoked
                        && read.value != Some(value)
                });
                let done = match again.answer {
                    Answer::Accepted(run) => self
                        .lookups(run, id)
                        .filter(|l| !matches!(l.seen, Seen::Pending | Seen::Unknown))
                        .map(|l| l.completed)
                        .filter(|at| *at > again.completed)
                        .min(),
                    _ => Some(again.completed),
                };
                replaced && done.is_some_and(|at| reads().any(|read| read.invoked > at))
            })
    }

    /// R04: a request that was open at the stop is reported abandoned in the next run. The
    /// counters of the new run exist for the legacy queue only.
    fn stopped(&self, out: &mut BTreeSet<&'static str>) {
        let Some(stop) = self.stop else { return };
        let accepted = self.log.accepted();
        let abandoned: Vec<_> = self
            .log
            .lookups
            .iter()
            .filter(|l| l.run == stop.run && l.invoked >= stop.at && l.seen == Seen::Abandoned)
            .filter_map(|l| accepted.get(&(l.run, l.id)))
            .collect();
        if abandoned.is_empty() || !stop.reread {
            return;
        }
        if abandoned.iter().any(|s| s.body.mutation) {
            out.insert("R04:abandoned");
        }
        if self.log.scoped {
            out.insert("O32:full-stop");
            return;
        }
        let counted: BTreeSet<u64> = self
            .log
            .fresh_runs
            .iter()
            .filter(|fresh| fresh.at >= stop.at)
            .map(|fresh| fresh.node)
            .collect();
        if counted.len() == WORKERS.len() {
            out.insert("R04:full-stop");
        }
    }
}

/// The work that clients completed in a window, all of it sent in that window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Work {
    pub attempts: u64,
    /// Mutations that changed rows.
    pub writes: u64,
    pub reads: u64,
    /// Accepted requests whose receipt became definite.
    pub settled: u64,
    /// The longest time without any of them, or an acceptance.
    pub gap_ms: u64,
}

impl Work {
    pub(crate) fn of(log: &Log, from: u64, to: u64) -> Self {
        let mut work = Self::default();
        let mut sent: BTreeMap<Uuid, u64> = BTreeMap::new();
        for submission in &log.submissions {
            let first = sent.entry(submission.body.id).or_insert(u64::MAX);
            *first = submission.invoked.min(*first);
        }
        let accepted = log.accepted();
        let (mut writes, mut reads, mut settled) =
            (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
        let mut times = vec![from, to];
        let mut done = |body: &Body, result: &Terminal, at: u64| {
            if sent.get(&body.id).is_none_or(|first| *first < from) || at > to {
                return false;
            }
            if let Terminal::Succeeded(value) = result {
                if !body.mutation {
                    reads.insert(body.id);
                } else if changed(value) {
                    writes.insert(body.id);
                }
                times.push(at);
            }
            result.decided()
        };
        for submission in &log.submissions {
            let inside = submission.invoked >= from && submission.completed <= to;
            work.attempts += u64::from(submission.invoked >= from && submission.invoked < to);
            if let Answer::Terminal(result) = &submission.answer
                && inside
            {
                done(&submission.body, result, submission.completed);
            }
        }
        for lookup in &log.lookups {
            if let Seen::Terminal(result) = &lookup.seen
                && let Some(acceptance) = accepted.get(&(lookup.run, lookup.id))
                && done(&acceptance.body, result, lookup.completed)
            {
                settled.insert(lookup.id);
            }
        }
        times.extend(
            log.submissions
                .iter()
                .filter(|s| matches!(s.answer, Answer::Accepted(_)))
                .map(|s| s.completed)
                .filter(|at| (from..=to).contains(at)),
        );
        times.sort_unstable();
        work.gap_ms = times
            .windows(2)
            .map(|pair| pair[1].saturating_sub(pair[0]))
            .max()
            .unwrap_or(0);
        work.writes = writes.len() as u64;
        work.reads = reads.len() as u64;
        work.settled = settled.len() as u64;
        work
    }
}
