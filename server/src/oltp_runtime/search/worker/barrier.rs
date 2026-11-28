//! The barrier client (SearchLatest `JoinBarrier`, `SendBarrier`, `RetryBarrier`, `SpuriousRetry`,
//! `RecvReply`; plan section 4 step 2). Queries of one range share a barrier RPC, but a query joins
//! only a barrier that has not been sent yet: one in flight may have been answered before the query
//! began. Ranges whose leader is the same data worker go in one RPC per table. A reply counts only
//! for the `CallId` of the RPC it answers, which names this process's start, so a late reply to an
//! earlier try is dropped. When an RPC's deadline passes, it is sent again under a new identity,
//! with its waiters; the old reply, if it still comes, answers nothing.
use super::Mutants;
use crate::oltp_replication::search_rpc::{
    BarrierAnswer, BarrierRange, BarrierReply, BarrierRequest, CallId,
};
use crate::oltp_runtime::search::ports::{LeaderClient, VoterAddr};
use crate::protocol::ProtocolError;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::oneshot;
use uuid::Uuid;

type Waiter = oneshot::Sender<BarrierAnswer>;

struct Flight {
    call: CallId,
    waiters: Vec<Waiter>,
}

struct Slot {
    table: Uuid,
    leader: VoterAddr,
    range: BarrierRange,
    /// Queries that joined a barrier that is not sent yet.
    waiting: Vec<Waiter>,
    flight: Option<Flight>,
}

/// One RPC to send: its identity, its node and its ranges in order.
struct Send {
    call: CallId,
    node: VoterAddr,
    req: BarrierRequest,
}

pub(crate) struct Barriers {
    leader: Arc<dyn LeaderClient>,
    process: Uuid,
    seq: AtomicU64,
    retry: Duration,
    slots: Mutex<BTreeMap<Uuid, Slot>>,
    mutants: Mutants,
}

impl Barriers {
    pub(crate) fn new(
        leader: Arc<dyn LeaderClient>,
        process: Uuid,
        retry: Duration,
        mutants: Mutants,
    ) -> Arc<Self> {
        Arc::new(Barriers {
            leader,
            process,
            seq: AtomicU64::new(0),
            retry,
            slots: Mutex::new(BTreeMap::new()),
            mutants,
        })
    }

    fn slots(&self) -> std::sync::MutexGuard<'_, BTreeMap<Uuid, Slot>> {
        self.slots.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn call(&self) -> CallId {
        CallId {
            process: self.process,
            seq: self.seq.fetch_add(1, Ordering::Relaxed) + 1,
        }
    }

    /// Joins the next barrier of each range at its leader and waits for the answers, in order. A
    /// receiver whose RPC is never answered waits for good: the caller bounds it by its deadline.
    pub(crate) async fn wait(
        self: &Arc<Self>,
        table: Uuid,
        ranges: Vec<(VoterAddr, BarrierRange)>,
    ) -> Vec<Option<BarrierAnswer>> {
        let mut answers = Vec::with_capacity(ranges.len());
        let sends = {
            let mut slots = self.slots();
            for (leader, range) in ranges {
                let (tx, rx) = oneshot::channel();
                let slot = slots.entry(range.group.group_id).or_insert_with(|| Slot {
                    table,
                    leader: leader.clone(),
                    range: range.clone(),
                    waiting: Vec::new(),
                    flight: None,
                });
                match &mut slot.flight {
                    Some(f) if self.mutants.on("join_inflight_barrier") => f.waiters.push(tx),
                    _ => {
                        if slot.waiting.is_empty() {
                            (slot.leader, slot.range, slot.table) = (leader, range, table);
                        }
                        slot.waiting.push(tx);
                    }
                }
                answers.push(rx);
            }
            self.pump(&mut slots)
        };
        self.start(sends);
        let mut out = Vec::with_capacity(answers.len());
        for rx in answers {
            out.push(rx.await.ok());
        }
        out
    }

    /// Sends every barrier that has waiters and none in flight, one RPC per leader and table.
    fn pump(&self, slots: &mut BTreeMap<Uuid, Slot>) -> Vec<Send> {
        let mut by_node: BTreeMap<(u64, Uuid, Uuid), Vec<Uuid>> = BTreeMap::new();
        for (group, slot) in slots.iter() {
            if slot.flight.is_none() && !slot.waiting.is_empty() {
                let key = (
                    slot.leader.node_id,
                    slot.leader.worker.worker_id,
                    slot.table,
                );
                by_node.entry(key).or_default().push(*group);
            }
        }
        let mut sends = Vec::new();
        for groups in by_node.into_values() {
            let call = self.call();
            let mut ranges = Vec::with_capacity(groups.len());
            let mut first = None;
            for g in groups {
                let Some(slot) = slots.get_mut(&g) else {
                    continue;
                };
                slot.flight = Some(Flight {
                    call,
                    waiters: std::mem::take(&mut slot.waiting),
                });
                ranges.push(slot.range.clone());
                first.get_or_insert((slot.leader.clone(), slot.table));
            }
            if let Some((node, table_id)) = first {
                sends.push(Send {
                    call,
                    node,
                    req: BarrierRequest { table_id, ranges },
                });
            }
        }
        sends
    }

    fn start(self: &Arc<Self>, sends: Vec<Send>) {
        for s in sends {
            let (me, timer) = (self.clone(), self.clone());
            let groups: Vec<Uuid> = s.req.ranges.iter().map(|r| r.group.group_id).collect();
            let retry_groups = groups.clone();
            let call = s.call;
            nabedra_rt::task::spawn(async move {
                let reply = me.leader.barrier(&s.node, s.call, s.req).await;
                me.on_reply(call, &groups, reply);
            });
            nabedra_rt::task::spawn(async move {
                nabedra_rt::time::sleep(timer.retry).await;
                timer.on_deadline(call, &retry_groups);
            });
        }
    }

    /// `RecvReply`: answers the waiters of each range whose RPC this reply answers.
    fn on_reply(
        self: &Arc<Self>,
        call: CallId,
        groups: &[Uuid],
        reply: Result<BarrierReply, ProtocolError>,
    ) {
        let Ok(reply) = reply else {
            // The deadline sends it again.
            return;
        };
        let sends = {
            let mut slots = self.slots();
            for (i, g) in groups.iter().enumerate() {
                let Some(slot) = slots.get_mut(g) else {
                    continue;
                };
                let ours = slot
                    .flight
                    .as_ref()
                    .is_some_and(|f| f.call == call || self.mutants.on("uncorrelated_reply"));
                if !ours {
                    continue;
                }
                let answer = reply
                    .ranges
                    .get(i)
                    .cloned()
                    .unwrap_or(BarrierAnswer::Unavailable);
                for w in slot.flight.take().map(|f| f.waiters).unwrap_or_default() {
                    let _ = w.send(answer.clone());
                }
            }
            slots.retain(|_, s| s.flight.is_some() || !s.waiting.is_empty());
            self.pump(&mut slots)
        };
        self.start(sends);
    }

    /// `RetryBarrier`/`SpuriousRetry`: the RPC is still the one in flight when its deadline passes.
    fn on_deadline(self: &Arc<Self>, call: CallId, groups: &[Uuid]) {
        if self.mutants.on("no_barrier_retry") {
            return;
        }
        let mut sends: BTreeMap<(u64, Uuid, Uuid), Send> = BTreeMap::new();
        {
            let mut slots = self.slots();
            for g in groups {
                let Some(slot) = slots.get_mut(g) else {
                    continue;
                };
                let Some(flight) = slot.flight.as_mut().filter(|f| f.call == call) else {
                    continue;
                };
                let key = (
                    slot.leader.node_id,
                    slot.leader.worker.worker_id,
                    slot.table,
                );
                let send = sends.entry(key).or_insert_with(|| Send {
                    call: CallId {
                        process: self.process,
                        seq: self.seq.fetch_add(1, Ordering::Relaxed) + 1,
                    },
                    node: slot.leader.clone(),
                    req: BarrierRequest {
                        table_id: slot.table,
                        ranges: Vec::new(),
                    },
                });
                flight.call = send.call;
                send.req.ranges.push(slot.range.clone());
            }
        }
        self.start(sends.into_values().collect());
    }
}
