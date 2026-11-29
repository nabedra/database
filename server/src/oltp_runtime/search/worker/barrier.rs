//! The barrier client (SearchLatest `JoinBarrier`, `SendBarrier`, `RetryBarrier`, `SpuriousRetry`,
//! `RecvReply`; plan section 4 step 2). Queries of one range share a barrier RPC, but a query joins
//! only a barrier that has not been sent yet: one in flight may have been answered before the query
//! began. Ranges of one table at the same data worker share bounded RPCs. A reply counts only
//! for the `CallId` of the RPC it answers, which names this process's start, so a late reply to an
//! earlier try is dropped. When an RPC's deadline passes, it is sent again under a new identity,
//! with its waiters; the old reply, if it still comes, answers nothing.
use super::{
    Mutants,
    rpc::{range_too_large, record_batch_refusal, request_batches},
};
use crate::oltp_replication::search_rpc::{
    BarrierAnswer, BarrierRange, BarrierReply, BarrierRequest, CallId, MethodName, SearchMethod,
};
use crate::oltp_runtime::search::ports::{LeaderClient, VoterAddr};
use crate::protocol::{ErrorCode, ProtocolError};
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
type LeaderTable = (u64, Uuid, Uuid);

struct Flight {
    call: CallId,
    waiters: Vec<Waiter>,
    refused: bool,
}

struct Slot {
    table: Uuid,
    leader: VoterAddr,
    range: BarrierRange,
    /// Queries that joined a barrier that is not sent yet.
    waiting: Vec<Waiter>,
    flight: Option<Flight>,
}

impl Slot {
    fn bucket(&self) -> LeaderTable {
        (
            self.leader.node_id,
            self.leader.worker.worker_id,
            self.table,
        )
    }
}

/// One RPC to send: its identity, its node and its ranges in order.
struct Send {
    call: CallId,
    node: VoterAddr,
    req: BarrierRequest,
    fits: bool,
}

pub(crate) struct Barriers {
    leader: Arc<dyn LeaderClient>,
    process: Uuid,
    seq: AtomicU64,
    pub(super) refused_batches: AtomicU64,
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
            refused_batches: AtomicU64::new(0),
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

    /// Sends every barrier that has waiters and none in flight.
    fn pump(&self, slots: &mut BTreeMap<Uuid, Slot>) -> Vec<Send> {
        let mut by_node: BTreeMap<LeaderTable, Vec<BarrierRange>> = BTreeMap::new();
        for slot in slots.values_mut().filter(|slot| slot.flight.is_none()) {
            slot.waiting.retain(|w| !w.is_closed());
            if !slot.waiting.is_empty() {
                by_node
                    .entry(slot.bucket())
                    .or_default()
                    .push(slot.range.clone());
            }
        }
        by_node
            .into_values()
            .flat_map(|ranges| self.batch_sends(slots, &ranges, false))
            .collect()
    }

    fn batch_sends(
        &self,
        slots: &mut BTreeMap<Uuid, Slot>,
        ranges: &[BarrierRange],
        split_refused: bool,
    ) -> Vec<Send> {
        let Some(first) = ranges.first().and_then(|r| slots.get(&r.group.group_id)) else {
            return Vec::new();
        };
        let table_id = first.table;
        let empty = SearchMethod::Barrier(BarrierRequest {
            table_id,
            ranges: Vec::new(),
        });
        let mut sends = Vec::new();
        for batch in request_batches(ranges, empty, split_refused) {
            let Some(first) = slots.get(&batch.ranges[0].group.group_id) else {
                continue;
            };
            let node = first.leader.clone();
            let call = self.call();
            for range in batch.ranges {
                if let Some(slot) = slots.get_mut(&range.group.group_id) {
                    let flight = slot.flight.get_or_insert_with(|| Flight {
                        call,
                        waiters: std::mem::take(&mut slot.waiting),
                        refused: false,
                    });
                    flight.call = call;
                    flight.refused = false;
                }
            }
            sends.push(Send {
                call,
                node,
                req: BarrierRequest {
                    table_id,
                    ranges: batch.ranges.to_vec(),
                },
                fits: batch.fits,
            });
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
                let table = s.req.table_id;
                let reply = if s.fits {
                    me.leader.barrier(&s.node, s.call, s.req).await
                } else {
                    Err(range_too_large())
                };
                if let Err(error) = &reply {
                    record_batch_refusal(
                        &me.refused_batches,
                        MethodName::Barrier,
                        &s.node,
                        table,
                        groups.len(),
                        error,
                    );
                }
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
        let sends = {
            let mut slots = self.slots();
            let reply = match reply {
                Ok(reply) => reply,
                Err(error)
                    if groups.len() == 1
                        && matches!(
                            error.code,
                            ErrorCode::ValidationError | ErrorCode::LimitExceeded
                        ) =>
                {
                    // An invalid singleton cannot be split further.
                    BarrierReply {
                        ranges: vec![BarrierAnswer::Unavailable],
                    }
                }
                Err(_) => {
                    for g in groups {
                        if let Some(flight) = slots
                            .get_mut(g)
                            .and_then(|s| s.flight.as_mut())
                            .filter(|f| f.call == call)
                        {
                            flight.refused = true;
                        }
                    }
                    return;
                }
            };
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
        let sends = {
            let mut slots = self.slots();
            let mut by_node: BTreeMap<LeaderTable, (bool, Vec<BarrierRange>)> = BTreeMap::new();
            let mut canceled = false;
            for g in groups {
                let Some(slot) = slots.get_mut(g) else {
                    continue;
                };
                let Some(flight) = slot.flight.as_mut().filter(|f| f.call == call) else {
                    continue;
                };
                flight.waiters.retain(|w| !w.is_closed());
                if flight.waiters.is_empty() {
                    slot.flight = None;
                    canceled = true;
                    continue;
                }
                let refused = flight.refused;
                let batch = by_node.entry(slot.bucket()).or_default();
                batch.0 |= refused;
                batch.1.push(slot.range.clone());
            }
            let mut sends: Vec<_> = by_node
                .into_values()
                .flat_map(|(refused, ranges)| self.batch_sends(&mut slots, &ranges, refused))
                .collect();
            if canceled {
                sends.extend(self.pump(&mut slots));
                slots.retain(|_, s| s.flight.is_some() || !s.waiting.is_empty());
            }
            sends
        };
        self.start(sends);
    }
}
