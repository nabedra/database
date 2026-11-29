//! Assignments, reports and background work (SearchAssign `RecvAssign`, `Sync`, `Report`,
//! `RecvDrop`; IndexLifecycle `StartSync`, `FinishSync`, `ReportAgain`). Every `poll` the worker
//! reads each table's assignment and routes, starts a feed for every range of a shard it is a
//! replica of (or is being added to), keeps serving a draining replica until its grace ends, and
//! then drops it only if the drop names the epoch it holds: a late drop of an earlier assignment
//! never deletes a later one. An assignment at or below the largest epoch it dropped is ignored.
//! The report is a heartbeat: it repeats every poll until Control has it.
use super::{
    Config, Directory, Phase, RangeInfo, Voter, Worker, convert,
    process::retry_control,
    refused,
    rpc::{RequestBatch, range_too_large, record_batch_refusal, request_batches},
};
use crate::oltp_replication::{
    search_rpc::{
        CloseInterest, ColumnState, MAX_REPORT_RANGES, MethodName, RangeReport, RoutesReply,
        RoutesRequest, SearchMethod, SearchReport,
    },
    types::{AppliedPosition, Text},
};
use nabedra_vector::{runtime::Class, types::RangeId};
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
    shard: u32,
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

impl Config {
    /// Enrolls with Control under the search role.
    pub(super) async fn enroll(
        &self,
        directory: &dyn Directory,
    ) -> Result<(), crate::protocol::ProtocolError> {
        let member = Enrollment {
            worker_id: self.worker_id,
            database: self.database.clone(),
            zone: self.zone.clone(),
            budget_bytes: self.budget_bytes,
        };
        retry_control("enrollment", || directory.enroll(member.clone()))
            .await
            .inspect_err(|error| {
                tracing::warn!(worker=%self.worker_id, code=?error.code, message=%error.message, "search worker enrollment refused");
            })?;
        tracing::debug!(worker=%self.worker_id, "search worker enrolled");
        Ok(())
    }
}

impl Worker {
    /// Runs the poll loop for an enrolled worker until it shuts down.
    pub(crate) fn spawn_loops(self: &Arc<Self>) {
        let me = self.clone();
        let mut stopped = self.stopped.subscribe();
        nabedra_rt::task::spawn(async move {
            let run = async move {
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
        let mut reconciled = Vec::new();
        for &table in &self.config.tables {
            match self.poll_table(table).await {
                Ok(()) => reconciled.push(table),
                Err(error) => tracing::debug!(%table, code=?error.code, message=%error.message, "search assignment poll interrupted"),
            }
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
            if reconciled.contains(&table) {
                self.report(table).await;
            }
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

    async fn table_routes(
        &self,
        table: Uuid,
    ) -> Result<RoutesReply, crate::protocol::ProtocolError> {
        let mut request = RoutesRequest {
            table_id: table,
            after: None,
            max: 1024,
        };
        let mut routes = self.ports.control.routes(request.clone()).await?;
        while let Some(next) = routes.next.take() {
            let changed = || {
                refused(
                    crate::protocol::ErrorCode::StorageUnavailable,
                    "search routes changed while paging",
                )
            };
            if request.after.as_ref() == Some(&next) {
                return Err(changed());
            }
            request.after = Some(next);
            let page = self.ports.control.routes(request.clone()).await?;
            let next_start = routes
                .shards
                .last()
                .and_then(|shard| shard.span.end.as_ref())
                .ok_or_else(changed)?;
            if (page.schema_epoch, page.routing_epoch)
                != (routes.schema_epoch, routes.routing_epoch)
                || page.columns != routes.columns
                || page.descriptor != routes.descriptor
                || page.shards.first().and_then(|shard| shard.span.start.as_ref())
                    != Some(next_start)
            {
                return Err(changed());
            }
            routes.shards.extend(page.shards);
            routes.next = page.next;
        }
        Ok(routes)
    }

    async fn poll_table(
        self: &Arc<Self>,
        table: Uuid,
    ) -> Result<(), crate::protocol::ProtocolError> {
        let routes = self.table_routes(table).await?;
        if !self.tables().contains_key(&table) {
            let descriptor = self.ports.directory.descriptor(table).await?;
            self.open_table(&descriptor, &routes.columns).await?;
        }
        let assignment = self.ports.control.assignment(table).await?;
        let me = self.config.worker_id;
        let dropped = self.tables().get(&table).map_or(0, |t| t.dropped);
        let mut wanted: BTreeMap<RangeId, Wanted> = BTreeMap::new();
        if let Some(a) = assignment {
            // An initial move has a pending epoch even when the table has
            // never had a published assignment (epoch zero).
            let moving = a.next.filter(|m| m.add == me && m.epoch > dropped);
            for (i, shard) in a.shards.iter().enumerate() {
                let replica = shard.replicas.iter().find(|r| r.worker_id == me);
                let adding = moving.filter(|m| m.shard as usize == i);
                let (epoch, draining) = match (replica, adding) {
                    (Some(r), _) if a.epoch > dropped => (a.epoch.max(r.since_epoch), r.draining),
                    (None, Some(m)) => (m.epoch, None),
                    _ => continue,
                };
                let shard_index = i as u32; // Control bounds an assignment to 1024 shards.
                for route in &routes.shards {
                    if shard.spans.iter().any(|s| inside(s, &route.span)) {
                        let id = convert::range_id(&route.group);
                        wanted.insert(
                            id,
                            Wanted {
                                group: route.group.clone(),
                                span: route.span.clone(),
                                routing_epoch: route.routing_epoch,
                                shard: shard_index,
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
                        r.shard = w.shard;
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
            if voters.is_empty() {
                return Err(refused(
                    crate::protocol::ErrorCode::StorageUnavailable,
                    "search range has no enrolled voters",
                ));
            }
            let tag = (w.group.group_format_version, w.routing_epoch);
            let recovered = self
                .on_core(table, Class::Maintenance, move |t| {
                    t.status(id).map(|s| {
                        (s.tag.group_format_version, s.tag.routing_epoch) == tag
                            && s.damage.is_none()
                            && t.catch_up_columns(id)
                                .iter()
                                .all(|id| t.spec().columns.iter().any(|column| column.id() == *id))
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
                shard: w.shard,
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
            tracing::debug!(%table, ?id, ?phase, "search worker following range");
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
            (Uuid, u64, Uuid),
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
                    let key = (*table, leader.node_id, leader.worker.worker_id);
                    let ask = asks.entry(key).or_insert_with(|| {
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
        for (mut leader, mut ask) in asks.into_values() {
            let ranges = std::mem::take(&mut ask.ranges);
            let empty = SearchMethod::Close(ask.clone());
            let mut pending = request_batches(&ranges, empty, false);
            pending.reverse();
            while let Some(batch) = pending.pop() {
                leader.group = batch.ranges[0].0.clone();
                let reply = if batch.fits {
                    let req = CloseInterest {
                        ranges: batch.ranges.to_vec(),
                        ..ask
                    };
                    self.ports.leader.close_interest(&leader, req).await
                } else {
                    Err(range_too_large())
                };
                if let Err(error) = reply {
                    record_batch_refusal(
                        &self.close_refused_batches,
                        MethodName::Close,
                        &leader,
                        ask.table_id,
                        batch.ranges.len(),
                        &error,
                    );
                    if batch.ranges.len() > 1 {
                        let (left, right) = batch.ranges.split_at(batch.ranges.len().div_ceil(2));
                        pending.push(RequestBatch {
                            ranges: right,
                            fits: true,
                        });
                        pending.push(RequestBatch {
                            ranges: left,
                            fits: true,
                        });
                    }
                }
            }
        }
    }

    /// The ready report and heartbeat of a table (IndexLifecycle `FinishSync`, `ReportAgain`).
    pub(crate) async fn report(&self, table: Uuid) {
        let ids = match self.tables().get(&table) {
            Some(t) => t.ranges.keys().copied().collect::<Vec<_>>(),
            None => return,
        };
        let got = self.on_core(table, Class::Maintenance, move |t| {
            let status: BTreeMap<_, _> = ids
                .into_iter()
                .filter_map(|id| {
                    t.status(id)
                        .ok()
                        .map(|status| (id, (status, t.catch_up_columns(id))))
                })
                .collect();
            (status, t.memory_used())
        });
        let Ok((status, memory_used)) = got.await else {
            return;
        };
        let (queue, mut pending, snapshots) = {
            let mut tables = self.tables();
            let Some(t) = tables.get_mut(&table) else {
                return;
            };
            let mut snapshots = BTreeMap::<_, Vec<_>>::new();
            for (id, info) in &t.ranges {
                let range = status
                    .get(id)
                    .filter(|(s, _)| {
                        (s.tag.group_format_version, s.tag.routing_epoch)
                            == (info.group.group_format_version, info.routing_epoch)
                    })
                    .map(|(s, columns)| {
                        // Keep the repeated diagnostic short even when every column failed.
                        let damage = s
                            .damage
                            .as_ref()
                            .and_then(|why| Text::new(why.chars().take(30).collect()).ok());
                        let state = |c: &u16| match &damage {
                            Some(why) => ColumnState::Failed(why.clone()),
                            None if info.phase == Phase::Ready
                                && s.serving
                                && !s.syncing.contains(c) =>
                            {
                                ColumnState::Ready
                            }
                            None => ColumnState::Syncing,
                        };
                        RangeReport {
                            group_id: Uuid::from_u128(id.0),
                            routing_epoch: info.routing_epoch,
                            applied: AppliedPosition {
                                term: s.term,
                                node_id: 0,
                                index: s.applied,
                            },
                            lag_ms: info.lag_ms,
                            columns: columns.iter().map(|c| (*c, state(c))).collect(),
                        }
                    });
                snapshots
                    .entry((info.shard, info.epoch))
                    .or_default()
                    .push(range);
            }
            (
                self.cores.queued(t.core) as u32,
                std::mem::take(&mut t.pending_reports),
                snapshots,
            )
        };

        let mut failed = BTreeMap::new();
        for ((shard, epoch), snapshot) in snapshots {
            let Some(ranges) = snapshot.into_iter().collect::<Option<Vec<_>>>() else {
                continue;
            };
            let pages = if let Some(pages) = pending.remove(&(shard, epoch)).filter(|pages| {
                // Applied positions and lag can advance while a page is retried.
                let previous = pages.iter().flat_map(|page| &page.ranges);
                previous
                    .map(report_readiness)
                    .eq(ranges.iter().map(report_readiness))
            }) {
                pages
            } else {
                let Ok(previous) =
                    self.report_id
                        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
                else {
                    return;
                };
                let report = SearchReport {
                    worker_id: self.config.worker_id,
                    process: self.process,
                    table_id: table,
                    assignment_epoch: epoch,
                    shard,
                    report_id: previous + 1,
                    page: u16::MAX,
                    pages: u16::MAX,
                    ranges: Vec::new(),
                    queue,
                    memory_used,
                };
                let Some(pages) = report_pages(report, ranges) else {
                    continue;
                };
                pages
            };

            let mut retry = false;
            for page in &pages {
                if let Err(error) = self.ports.control.report(page.clone()).await {
                    tracing::debug!(%table, code=?error.code, message=%error.message, "search readiness report retry");
                    retry = true;
                }
            }
            if retry {
                failed.insert((shard, epoch), pages);
            }
        }
        if let Some(t) = self.tables().get_mut(&table) {
            t.pending_reports = failed;
        }
    }
}

fn report_readiness(range: &RangeReport) -> (Uuid, u64, &[(u16, ColumnState)]) {
    (range.group_id, range.routing_epoch, &range.columns)
}

fn report_pages(mut report: SearchReport, ranges: Vec<RangeReport>) -> Option<Vec<SearchReport>> {
    const MAX_HEADER_BYTES: usize = 4 * 1024;
    // Control encodes ReadRequest::Search(SearchRequest::Report(..)) in its header.
    const CONTROL_WRAPPER_BYTES: usize = r#"{"search":{"report":}}"#.len();
    // Size using the widest page and page count, then fill in both for each page.
    let base = serde_json::to_vec(&report).ok()?.len() + CONTROL_WRAPPER_BYTES;
    let mut bytes = base;
    let mut pages = Vec::new();
    for range in ranges {
        let size = serde_json::to_vec(&range).ok()?.len();
        if base + size > MAX_HEADER_BYTES {
            return None;
        }
        if report.ranges.len() == MAX_REPORT_RANGES
            || bytes + usize::from(!report.ranges.is_empty()) + size > MAX_HEADER_BYTES
        {
            pages.push(std::mem::take(&mut report.ranges));
            bytes = base;
        }
        bytes += usize::from(!report.ranges.is_empty()) + size;
        report.ranges.push(range);
    }
    if !report.ranges.is_empty() {
        pages.push(std::mem::take(&mut report.ranges));
    }
    let total = u16::try_from(pages.len()).ok()?;
    Some(
        pages
            .into_iter()
            .enumerate()
            .map(|(page, ranges)| SearchReport {
                page: page as u16,
                pages: total,
                ranges,
                ..report.clone()
            })
            .collect(),
    )
}

#[cfg(test)]
#[test]
fn vs14_report_pages_fit_the_encoded_control_header() {
    let report = SearchReport {
        worker_id: Uuid::from_u128(1),
        process: Uuid::from_u128(2),
        table_id: Uuid::from_u128(3),
        assignment_epoch: u64::MAX,
        shard: 0,
        report_id: u64::MAX,
        page: u16::MAX,
        pages: u16::MAX,
        ranges: Vec::new(),
        queue: u32::MAX,
        memory_used: u64::MAX,
    };
    let ranges = (1..=MAX_REPORT_RANGES)
        .map(|id| RangeReport {
            group_id: Uuid::from_u128(id as u128),
            routing_epoch: u64::MAX,
            applied: AppliedPosition {
                term: u64::MAX,
                node_id: u64::MAX,
                index: u64::MAX,
            },
            lag_ms: u32::MAX,
            columns: (1..=8)
                .map(|id| {
                    (
                        id,
                        ColumnState::Failed(Text::new("\\estimation".repeat(3)).unwrap()),
                    )
                })
                .collect(),
        })
        .collect::<Vec<_>>();
    let pages = report_pages(report, ranges.clone()).unwrap();
    assert!(pages.len() > 1);
    assert_eq!(
        pages
            .iter()
            .flat_map(|page| &page.ranges)
            .cloned()
            .collect::<Vec<_>>(),
        ranges
    );
    for page in pages {
        let header = serde_json::json!({"search": {"report": page}});
        assert!(serde_json::to_vec(&header).unwrap().len() <= 4 * 1024);
    }
}
