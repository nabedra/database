//! Assignments, reports and background work (SearchAssign `RecvAssign`, `Sync`, `Report`,
//! `RecvDrop`; IndexLifecycle `StartSync`, `FinishSync`, `ReportAgain`). Every `poll` the worker
//! reads each table's assignment and routes, starts a feed for every range of a shard it is a
//! replica of (or is being added to), keeps serving a draining replica until its grace ends, and
//! then drops it only if the drop names the epoch it holds: a late drop of an earlier assignment
//! never deletes a later one. An assignment at or below the largest epoch it dropped is ignored.
//! The report is a heartbeat: it repeats every poll until Control has it.
use super::{Phase, RangeInfo, TableState, Voter, Worker, convert};
use crate::oltp_replication::{
    search_rpc::{CloseInterest, ColumnState, RangeReport, RoutesRequest, SearchReport},
    types::{AppliedPosition, Text},
};
use nabedra_vector::{runtime::Class, types::RangeId, worker::ColumnSpec};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
};
use tokio::sync::watch;
use uuid::Uuid;

/// How the worker enrolls with Control (J builds the `SearchMember` from it).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Enrollment {
    pub worker_id: Uuid,
    pub database: String,
    pub zone: String,
    pub budget_bytes: u64,
}

/// A range this worker should hold, from its assignment and the table's routes.
struct Wanted {
    group: crate::oltp_replication::types::GroupIdentity,
    span: crate::oltp::mvcc::store::KeySpan,
    routing_epoch: u64,
    epoch: u64,
    draining: Option<crate::oltp_replication::search_rpc::Draining>,
}

fn inside(
    outer: &crate::oltp::mvcc::store::KeySpan,
    inner: &crate::oltp::mvcc::store::KeySpan,
) -> bool {
    let (o, i) = (convert::span_bytes(outer), convert::span_bytes(inner));
    let start = match (&o.0, &i.0) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(a), Some(b)) => a <= b,
    };
    let end = match (&o.1, &i.1) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(a), Some(b)) => b <= a,
    };
    start && end
}

impl Worker {
    /// Enrolls with Control under the search role.
    pub(crate) async fn enroll(&self) -> Result<(), crate::protocol::ProtocolError> {
        let c = &self.config;
        let member = Enrollment {
            worker_id: c.worker_id,
            database: c.database.clone(),
            zone: c.zone.clone(),
            budget_bytes: c.budget_bytes,
        };
        self.ports.directory.enroll(member).await
    }

    /// Enrolls, then runs the poll loop until the worker shuts down.
    pub(crate) fn spawn_loops(self: &Arc<Self>) {
        let me = self.clone();
        let mut stopped = self.stopped.subscribe();
        nabedra_rt::task::spawn(async move {
            let run = async move {
                while me.enroll().await.is_err() {
                    nabedra_rt::time::sleep(me.config.poll).await;
                }
                let mut last_checkpoint = nabedra_rt::time::now();
                loop {
                    me.poll().await;
                    if nabedra_rt::time::elapsed(last_checkpoint) >= me.config.checkpoint {
                        me.checkpoint_all().await;
                        last_checkpoint = nabedra_rt::time::now();
                    }
                    nabedra_rt::time::sleep(me.config.poll).await;
                }
            };
            tokio::select! {
                _ = run => {}
                _ = stopped.wait_for(|stopped| *stopped) => {}
            }
        });
    }

    /// One round: assignments, close interest, background work, reports.
    pub(crate) async fn poll(self: &Arc<Self>) {
        for table in self.config.tables.clone() {
            let _ = self.poll_table(table).await;
        }
        self.send_interest().await;
        let now = nabedra_rt::time::unix_ms();
        for table in self.config.tables.clone() {
            let _ = self
                .on_core(table, Class::Maintenance, move |t| {
                    t.retain(now);
                    t.maintain(8)
                })
                .await;
            self.report(table).await;
        }
    }

    pub(crate) async fn checkpoint_all(&self) {
        if self.config.data_dir.is_none() {
            return;
        }
        for table in self.config.tables.clone() {
            let _ = self
                .on_core(table, Class::Maintenance, |t| t.checkpoint())
                .await;
        }
    }

    async fn voters(&self, group: &crate::oltp_replication::types::GroupIdentity) -> Vec<Voter> {
        let mut voters = self.ports.directory.voters(group).await.unwrap_or_default();
        voters.sort_by_key(|v| (v.zone != self.config.zone, v.addr.node_id));
        voters
    }

    async fn poll_table(
        self: &Arc<Self>,
        table: Uuid,
    ) -> Result<(), crate::protocol::ProtocolError> {
        let routes = self
            .ports
            .control
            .routes(RoutesRequest {
                table_id: table,
                after: None,
                max: 1024,
            })
            .await?;
        if !self.tables().contains_key(&table) {
            let descriptor = self.ports.directory.descriptor(table).await?;
            self.open_table(&descriptor, &routes.columns).await?;
        }
        let assignment = self.ports.control.assignment(table).await?;
        let me = self.config.worker_id;
        let dropped = self.tables().get(&table).map_or(0, |t| t.dropped);
        let mut wanted: BTreeMap<RangeId, Wanted> = BTreeMap::new();
        if let Some(a) = assignment.filter(|a| a.epoch > dropped) {
            let moving = a.next.filter(|m| m.add == me);
            for (i, shard) in a.shards.iter().enumerate() {
                let replica = shard.replicas.iter().find(|r| r.worker_id == me);
                let adding = moving.filter(|m| m.shard as usize == i);
                let (epoch, draining) = match (replica, adding) {
                    (Some(r), _) => (a.epoch.max(r.since_epoch), r.draining),
                    (None, Some(m)) => (m.epoch, None),
                    (None, None) => continue,
                };
                for route in &routes.shards {
                    if shard.spans.iter().any(|s| inside(s, &route.span)) {
                        let id = convert::range_id(&route.group);
                        wanted.insert(
                            id,
                            Wanted {
                                group: route.group.clone(),
                                span: route.span.clone(),
                                routing_epoch: route.routing_epoch,
                                epoch,
                                draining,
                            },
                        );
                    }
                }
            }
        }
        if let Some(t) = self.tables().get_mut(&table) {
            t.names = routes
                .columns
                .iter()
                .map(|c| (c.id, c.name.as_str().to_owned()))
                .collect();
        }
        let held: Vec<RangeId> = self
            .tables()
            .get(&table)
            .map(|t| t.ranges.keys().copied().collect())
            .unwrap_or_default();
        let now = nabedra_rt::time::unix_ms();
        for id in held {
            match wanted.remove(&id) {
                Some(w) => {
                    let ended = w
                        .draining
                        .filter(|d| d.until_unix_ms <= now)
                        .map(|d| d.ended_epoch);
                    self.update(table, id, |r| {
                        r.draining = w.draining;
                        if w.draining.is_none() {
                            r.epoch = r.epoch.max(w.epoch);
                        }
                        if r.routing_epoch != w.routing_epoch {
                            r.span = w.span;
                            (r.routing_epoch, r.phase) = (w.routing_epoch, Phase::Install);
                        }
                    });
                    if let Some(ended) = ended {
                        self.recv_drop(table, id, ended).await;
                    }
                }
                None => {
                    // No longer listed at all: the assignment ended without a grace period.
                    let epoch = self.range(table, id).map_or(0, |r| r.epoch);
                    self.recv_drop(table, id, epoch).await;
                }
            }
        }
        for (id, w) in wanted {
            if w.draining.is_some() {
                continue;
            }
            let voters = self.voters(&w.group).await;
            let tag = (w.group.group_format_version, w.routing_epoch);
            let recovered = self
                .on_core(table, Class::Maintenance, move |t| {
                    t.status(id).map(|s| {
                        (s.tag.group_format_version, s.tag.routing_epoch) == tag
                            && s.damage.is_none()
                    })
                })
                .await;
            let phase = match recovered {
                Ok(Ok(true)) => Phase::CatchingUp,
                _ => Phase::Install,
            };
            let (stop, rx) = watch::channel(false);
            let info = RangeInfo {
                group: w.group,
                span: w.span,
                routing_epoch: w.routing_epoch,
                voters,
                voter: 0,
                leader: None,
                phase,
                epoch: w.epoch,
                draining: None,
                interest_until: 0,
                interest_sent: 0,
                lag_ms: 0,
                seen: 0,
                from_start: false,
                stop: Arc::new(stop),
            };
            if let Some(t) = self.tables().get_mut(&table) {
                t.ranges.insert(id, info);
            }
            self.follow(table, id, rx);
        }
        Ok(())
    }

    /// `RecvDrop`: the drop names the epoch it ends. It deletes the range only if that is the
    /// epoch the worker holds it under; a late drop of an earlier epoch is only remembered.
    pub(crate) async fn recv_drop(&self, table: Uuid, range: RangeId, ended: u64) {
        let Some(info) = self.range(table, range) else {
            return;
        };
        let ours = ended >= info.epoch || self.mutants.on("drop_without_epoch");
        if let Some(t) = self.tables().get_mut(&table) {
            t.dropped = t.dropped.max(ended);
            if ours {
                t.ranges.remove(&range);
            }
        }
        if !ours {
            return;
        }
        let _ = info.stop.send(true);
        let _ = self
            .on_core(table, Class::Maintenance, move |t| {
                t.set_dropped_epoch(ended);
                t.drop_range(range)
            })
            .await;
    }

    /// Asks each leader to keep closing timestamps while snapshot queries read its ranges, at most
    /// every 10 s per range.
    async fn send_interest(&self) {
        let now = nabedra_rt::time::unix_ms();
        let mut asks: BTreeMap<
            (Uuid, u64),
            (crate::oltp_runtime::search::ports::VoterAddr, CloseInterest),
        > = BTreeMap::new();
        {
            let mut tables = self.tables();
            for (table, t) in tables.iter_mut() {
                for r in t.ranges.values_mut() {
                    if r.interest_until <= now || r.interest_sent.saturating_add(10_000) > now {
                        continue;
                    }
                    let Some(leader) = self.leader(r) else {
                        continue;
                    };
                    r.interest_sent = now;
                    let ask = asks.entry((*table, leader.node_id)).or_insert_with(|| {
                        (
                            leader,
                            CloseInterest {
                                table_id: *table,
                                ranges: Vec::new(),
                                until_unix_ms: 0,
                            },
                        )
                    });
                    ask.1.ranges.push((r.group.clone(), r.routing_epoch));
                    ask.1.until_unix_ms = ask.1.until_unix_ms.max(r.interest_until);
                }
            }
        }
        for (_, (leader, ask)) in asks {
            let _ = self.ports.leader.close_interest(&leader, ask).await;
        }
    }

    /// The ready report and heartbeat of a table (IndexLifecycle `FinishSync`, `ReportAgain`).
    pub(crate) async fn report(&self, table: Uuid) {
        let ranges: Vec<(RangeId, RangeInfo)> = match self.tables().get(&table) {
            Some(TableState { ranges, .. }) => {
                ranges.iter().map(|(id, r)| (*id, r.clone())).collect()
            }
            None => return,
        };
        let ids: Vec<RangeId> = ranges.iter().map(|(id, _)| *id).collect();
        let got = self.on_core(table, Class::Maintenance, move |t| {
            let columns: Vec<u16> = t.spec().columns.iter().map(ColumnSpec::id).collect();
            let status: Vec<_> = ids.iter().map(|r| t.status(*r).ok()).collect();
            (columns, status, t.memory_used())
        });
        let Ok((columns, status, memory_used)) = got.await else {
            return;
        };
        let mut reports = Vec::new();
        let mut epoch = 0;
        for ((id, info), s) in ranges.into_iter().zip(status) {
            epoch = epoch.max(info.epoch);
            let Some(s) = s else { continue };
            let state = |c: &u16| match (&s.damage, info.phase) {
                (Some(why), _) => Text::new(why.chars().take(200).collect())
                    .map_or(ColumnState::Syncing, ColumnState::Failed),
                (None, Phase::Ready) if !s.syncing.contains(c) => ColumnState::Ready,
                _ => ColumnState::Syncing,
            };
            reports.push(RangeReport {
                group_id: Uuid::from_u128(id.0),
                routing_epoch: info.routing_epoch,
                applied: AppliedPosition {
                    term: s.term,
                    node_id: 0,
                    index: s.applied,
                },
                lag_ms: info.lag_ms,
                columns: columns.iter().map(|c| (*c, state(c))).collect(),
            });
        }
        let queue = self
            .tables()
            .get(&table)
            .map_or(0, |t| self.cores.queued(t.core) as u32);
        let report = SearchReport {
            worker_id: self.config.worker_id,
            process: self.process,
            table_id: table,
            assignment_epoch: epoch,
            shard: 0,
            report_id: self.report_id.fetch_add(1, Ordering::Relaxed) + 1,
            page: 0,
            pages: 1,
            ranges: reports,
            queue,
            memory_used,
        };
        let _ = self.ports.control.report(report).await;
    }
}
