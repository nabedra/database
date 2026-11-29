//! One feed client per range (SearchLatest `TakePage`, `StartInstall`, `FinishInstall`;
//! SearchSnapshot `PullFeed`; SearchAssign `Sync`, `Pull`; plan section 3). It tails a voter of the
//! range's group, own zone first, and goes to the next voter on `Behind`, an error, quarantine, or
//! when the voter is `lag_entries` behind the best position any voter showed. `SnapshotRequired`, a
//! page that breaks a rule, or a range out of service installs a range snapshot: the old
//! generation is dropped first (Q8), and the range catches up to a barrier taken after the install
//! before it serves.
use super::{Phase, RangeInfo, Worker, convert::Column};
use crate::{
    oltp::mvcc::{store::search::SearchSchema, vector::VectorKind},
    oltp_replication::search_rpc::{
        BarrierAnswer, BarrierRange, SnapshotClose, SnapshotOpen, SnapshotOpenReply,
        SnapshotPageReply, SnapshotPageRequest, TailFrom, TailReply, TailRequest,
    },
    oltp_replication::types::AppliedPosition,
};
use nabedra_resources::decode_budget::MAX_FIXED_COMMAND_BYTES;
use nabedra_vector::{
    runtime::Class,
    types::{Error as IndexError, RangeId},
    worker::{ColumnSpec, FeedChange, RangeTag},
};
use std::sync::Arc;
use tokio::sync::watch;
use uuid::Uuid;

const MAX_ENTRIES: u16 = 256;
/// The page a feed call asks for.
const MAX_BYTES: u32 = 4 << 20;
/// The page asked again when one log entry's changes or one image row do not fit `MAX_BYTES`:
/// the largest a voter serves, so a big entry never stops the range (a page holds whole entries).
const MAX_PAGE_BYTES: u32 = MAX_FIXED_COMMAND_BYTES as u32;
const PAGE_ROWS: u16 = 256;

/// The voter refused the page because one entry or row is larger than the page asked for.
fn too_large<T>(reply: &Result<T, crate::protocol::ProtocolError>) -> bool {
    matches!(reply, Err(e) if e.code == crate::protocol::ErrorCode::LimitExceeded)
}

/// Why a pass of the loop ended.
#[derive(Debug, PartialEq, Eq)]
enum Pass {
    /// It took something: go on at once.
    Progress,
    /// Nothing new, or a refusal: wait a little.
    Idle,
}

impl RangeInfo {
    fn same_step(&self, started: &Self) -> bool {
        (self.routing_epoch, self.phase) == (started.routing_epoch, started.phase)
            && Arc::ptr_eq(&self.stop, &started.stop)
    }
}

impl Worker {
    pub(crate) fn range(&self, table: Uuid, range: RangeId) -> Option<RangeInfo> {
        self.tables().get(&table)?.ranges.get(&range).cloned()
    }

    pub(crate) fn update(&self, table: Uuid, range: RangeId, f: impl FnOnce(&mut RangeInfo)) {
        if let Some(r) = self
            .tables()
            .get_mut(&table)
            .and_then(|t| t.ranges.get_mut(&range))
        {
            f(r);
        }
    }

    fn update_current(
        &self,
        table: Uuid,
        range: RangeId,
        started: &RangeInfo,
        f: impl FnOnce(&mut RangeInfo),
    ) {
        self.update(table, range, |r| {
            if r.same_step(started) {
                f(r);
            }
        });
    }

    fn next_voter(&self, table: Uuid, range: RangeId) {
        self.update(table, range, |r| {
            r.voter = (r.voter + 1) % r.voters.len().max(1)
        });
    }

    /// Follows a range until it is stopped or dropped.
    pub(crate) fn follow(
        self: &Arc<Self>,
        table: Uuid,
        range: RangeId,
        mut stop: watch::Receiver<bool>,
    ) {
        let me = self.clone();
        nabedra_rt::task::spawn(async move {
            let mut best = 0u64;
            let mut target: Option<u64> = None;
            while !*stop.borrow() {
                let Some(info) = me.range(table, range) else {
                    return;
                };
                let pass = match info.phase {
                    Phase::Install => {
                        target = None;
                        match me.install(table, range, &info).await {
                            Ok(()) => Pass::Progress,
                            Err(error) => {
                                tracing::debug!(%table, ?range, ?error, "search snapshot install retry");
                                me.next_voter(table, range);
                                Pass::Idle
                            }
                        }
                    }
                    Phase::CatchingUp | Phase::Ready => me.tail(table, range, &mut best).await,
                };
                if info.phase == Phase::CatchingUp {
                    me.catch_up(table, range, &info, &mut target).await;
                }
                if pass == Pass::Idle {
                    tokio::select! {
                        _ = nabedra_rt::time::sleep(me.config.poll / 20) => {}
                        _ = stop.changed() => {}
                    }
                }
            }
        });
    }

    /// One tail call and its page.
    async fn tail(&self, table: Uuid, range: RangeId, best: &mut u64) -> Pass {
        let Some(info) = self.range(table, range) else {
            return Pass::Idle;
        };
        let Some(voter) = info.voters.get(info.voter).map(|v| v.addr.clone()) else {
            return Pass::Idle;
        };
        let Ok(status) = self
            .on_core(table, Class::Apply, move |t| t.status(range))
            .await
        else {
            self.update(table, range, |r| r.phase = Phase::Install);
            return Pass::Idle;
        };
        let Ok(status) = status else {
            self.update(table, range, |r| r.phase = Phase::Install);
            return Pass::Idle;
        };
        if status.damage.is_some() {
            self.update(table, range, |r| r.phase = Phase::Install);
            return Pass::Progress;
        }
        let after = status.applied;
        let from = if info.from_start && after == 0 {
            TailFrom::Start
        } else {
            TailFrom::After(AppliedPosition {
                term: status.term,
                node_id: 0,
                index: after,
            })
        };
        let req = TailRequest {
            group: info.group.clone(),
            routing_epoch: info.routing_epoch,
            assignment_epoch: info.epoch,
            from,
            max_entries: MAX_ENTRIES,
            max_bytes: MAX_BYTES,
        };
        let mut reply = self.ports.feed.tail(&voter, req.clone()).await;
        if too_large(&reply) {
            let req = TailRequest {
                max_bytes: MAX_PAGE_BYTES,
                ..req
            };
            reply = self.ports.feed.tail(&voter, req).await;
        }
        match reply {
            Ok((
                TailReply::Changes {
                    entries, through, ..
                },
                section,
            )) => {
                *best = (*best).max(through.index).max(info.seen);
                let entries = match self
                    .tables()
                    .get(&table)
                    .map(|t| t.layout.entries(&entries, &section))
                {
                    Some(Ok(e)) => e,
                    _ => {
                        self.update(table, range, |r| r.phase = Phase::Install);
                        return Pass::Progress;
                    }
                };
                let through = through.index;
                if through + self.config.lag_entries < *best {
                    self.next_voter(table, range);
                }
                if through <= after && entries.is_empty() {
                    return Pass::Idle;
                }
                let now = nabedra_rt::time::unix_ms();
                let applied = self
                    .on_core(table, Class::Apply, move |t| {
                        let fenced = t.catch_up_columns(range);
                        // A newly fenced column needs the image's definition and existing rows.
                        if entries
                            .iter()
                            .filter(|entry| entry.at > after)
                            .flat_map(|entry| &entry.changes)
                            .any(|change| {
                                matches!(change, FeedChange::Schema { fenced: next, .. }
                                if next.iter().any(|id| !fenced.contains(id)))
                            })
                        {
                            return Err(IndexError::InvalidFeed(
                                "a new search column needs a snapshot",
                            ));
                        }
                        t.apply(range, after, through, &entries, now)
                    })
                    .await;
                match applied {
                    Ok(Ok(_)) => Pass::Progress,
                    Ok(Err(IndexError::Gap { .. } | IndexError::Busy))
                    | Err(IndexError::Overloaded) => Pass::Idle,
                    _ => {
                        self.update(table, range, |r| r.phase = Phase::Install);
                        Pass::Progress
                    }
                }
            }
            Ok((TailReply::SnapshotRequired { .. }, _)) => {
                self.update(table, range, |r| r.phase = Phase::Install);
                Pass::Progress
            }
            Ok((TailReply::StaleRoute { .. } | TailReply::Inactive, _)) => Pass::Idle,
            Ok((TailReply::Behind { applied }, _)) => {
                *best = (*best).max(applied.index);
                self.next_voter(table, range);
                Pass::Idle
            }
            Ok((TailReply::NotHosted | TailReply::Quarantined, _)) | Err(_) => {
                self.next_voter(table, range);
                Pass::Idle
            }
        }
    }

    /// Registers the columns of a snapshot's search schema that the table does not index yet.
    async fn columns(&self, table: Uuid, schema: &SearchSchema) -> Result<(), IndexError> {
        let mut new = Vec::new();
        {
            let mut tables = self.tables();
            let t = tables
                .get_mut(&table)
                .ok_or(IndexError::NotHeld(RangeId(0)))?;
            for c in &schema.columns {
                let col = Column::Vector {
                    kind: c.kind,
                    dim: c.dim,
                };
                if t.layout.columns.insert(c.id, col).is_none() {
                    let seed = super::convert::column_seed(table, c.id);
                    let dim = c.dim as usize;
                    new.push(match c.kind {
                        VectorKind::Dense => ColumnSpec::Dense {
                            id: c.id,
                            dim,
                            seed,
                        },
                        VectorKind::Sparse => ColumnSpec::Sparse { id: c.id },
                        VectorKind::Multi => ColumnSpec::Multi {
                            id: c.id,
                            dim,
                            seed,
                        },
                    });
                }
            }
            for c in &schema.text {
                let col = Column::Text {
                    column: c.column.as_str().to_owned(),
                    language: c.language.as_str().to_owned(),
                };
                if t.layout.columns.insert(c.id, col).is_none() {
                    new.push(ColumnSpec::Text {
                        id: c.id,
                        language: c.language.as_str().to_owned(),
                    });
                }
            }
        }
        if new.is_empty() {
            return Ok(());
        }
        self.on_core(table, Class::Maintenance, move |t| {
            let known: Vec<u16> = t.spec().columns.iter().map(ColumnSpec::id).collect();
            new.into_iter()
                .filter(|c| !known.contains(&c.id()))
                .try_for_each(|c| t.add_column(c))
        })
        .await?
    }

    /// `StartInstall`/`FinishInstall`: drops the range, loads a snapshot of the voter's applied
    /// state, and leaves the range catching up.
    async fn install(
        &self,
        table: Uuid,
        range: RangeId,
        info: &RangeInfo,
    ) -> Result<(), IndexError> {
        let fail = |_| IndexError::Store("snapshot".into());
        let voter = info
            .voters
            .get(info.voter)
            .map(|v| v.addr.clone())
            .ok_or(IndexError::NotHeld(range))?;
        let open = SnapshotOpen {
            group: info.group.clone(),
            routing_epoch: info.routing_epoch,
            assignment_epoch: info.epoch,
        };
        let SnapshotOpenReply::Opened {
            cursor,
            at,
            bound,
            schema,
            ..
        } = self
            .ports
            .feed
            .snapshot_open(&voter, open)
            .await
            .map_err(fail)?
        else {
            return Err(IndexError::Busy);
        };
        self.columns(table, &schema).await?;
        let fenced = schema.fenced_columns();
        let serving = schema.serving.clone();
        let text: Vec<u16> = schema
            .text
            .iter()
            .filter(|c| c.serving)
            .map(|c| c.id)
            .collect();
        let tag = RangeTag {
            group_format_version: info.group.group_format_version,
            routing_epoch: info.routing_epoch,
        };
        let (index, bound) = (at.index, bound.get());
        self.on_core(table, Class::Apply, move |t| {
            t.begin_install(range, index, bound)?;
            t.set_schema(range, schema.epoch, serving, text, fenced)?;
            t.set_tag(range, tag)
        })
        .await??;
        let close = SnapshotClose {
            group: info.group.clone(),
            cursor,
        };
        let mut after = None;
        let loaded = loop {
            let req = SnapshotPageRequest {
                group: info.group.clone(),
                cursor,
                after: after.clone(),
                max_items: PAGE_ROWS,
                max_bytes: MAX_BYTES,
            };
            let mut page = self.ports.feed.snapshot_page(&voter, req.clone()).await;
            if too_large(&page) {
                let req = SnapshotPageRequest {
                    max_bytes: MAX_PAGE_BYTES,
                    ..req
                };
                page = self.ports.feed.snapshot_page(&voter, req).await;
            }
            let (rows, next, done) = match page {
                Ok((SnapshotPageReply::Rows { rows, next, done }, section)) => {
                    let converted: Result<Vec<_>, _> = match self.tables().get(&table) {
                        Some(t) => rows
                            .iter()
                            .map(|r| {
                                t.layout
                                    .row(&r.key, &r.row, &section)
                                    .map(|(k, row)| (k, r.commit_ts.get(), row))
                            })
                            .collect(),
                        None => break Err(IndexError::NotHeld(range)),
                    };
                    match converted {
                        Ok(rows) => (rows, next, done),
                        Err(_) => {
                            break Err(IndexError::InvalidFeed(
                                "a snapshot row does not fit the table",
                            ));
                        }
                    }
                }
                Ok((SnapshotPageReply::Expired, _)) => break Err(IndexError::Busy),
                Err(_) => break Err(IndexError::Busy),
            };
            self.on_core(table, Class::Apply, move |t| t.install_rows(range, &rows))
                .await??;
            if done || next.is_none() {
                break Ok(());
            }
            after = next;
        };
        let _ = self.ports.feed.snapshot_close(&voter, close).await;
        loaded?;
        self.on_core(table, Class::Apply, move |t| t.finish_install(range))
            .await??;
        self.update_current(table, range, info, |r| r.phase = Phase::CatchingUp);
        Ok(())
    }

    /// The leader of a range as far as this worker knows: the hinted node, else the first voter.
    pub(crate) fn leader(
        &self,
        info: &RangeInfo,
    ) -> Option<crate::oltp_runtime::search::ports::VoterAddr> {
        let hinted = info
            .leader
            .and_then(|n| info.voters.iter().find(|v| v.addr.node_id == n));
        hinted.or(info.voters.first()).map(|v| v.addr.clone())
    }

    /// `NotLeader`: the hinted node, or else the voter after the one asked.
    pub(crate) fn not_leader(&self, table: Uuid, range: RangeId, hint: Option<u64>) {
        self.update(table, range, |r| {
            let asked = r
                .leader
                .and_then(|n| r.voters.iter().position(|v| v.addr.node_id == n))
                .unwrap_or(0);
            let next = r
                .voters
                .get((asked + 1) % r.voters.len().max(1))
                .map(|v| v.addr.node_id);
            r.leader = hint.or(next);
        });
    }

    /// Asks a fresh barrier once, then serves the range when it applied it.
    async fn catch_up(
        &self,
        table: Uuid,
        range: RangeId,
        info: &RangeInfo,
        target: &mut Option<u64>,
    ) {
        if !self.range(table, range).is_some_and(|r| r.same_step(info)) {
            return;
        }
        if target.is_none() {
            let Some(leader) = self.leader(info) else {
                return;
            };
            // FinishSync uses the installed fence, including columns pending publication.
            let columns = self
                .on_core(table, Class::Apply, move |t| t.catch_up_columns(range))
                .await
                .unwrap_or_default();
            if columns.is_empty() {
                return;
            }
            let barrier = BarrierRange {
                group: info.group.clone(),
                routing_epoch: info.routing_epoch,
                columns,
            };
            let wait = self.barriers.wait(table, vec![(leader, barrier)]);
            match nabedra_rt::time::timeout(self.config.barrier_retry * 4, wait).await {
                Ok(answers) => match answers.into_iter().next().flatten() {
                    Some(BarrierAnswer::At(p)) => {
                        *target = Some(p.index);
                        self.update_current(table, range, info, |r| r.seen = r.seen.max(p.index));
                    }
                    Some(BarrierAnswer::NotLeader { hint }) => self.not_leader(table, range, hint),
                    None => self.not_leader(table, range, None),
                    _ => {}
                },
                // No answer: the asked node may be down; ask the next voter.
                Err(_) => self.not_leader(table, range, None),
            }
        }
        let Some(barrier) = *target else { return };
        if !self.range(table, range).is_some_and(|r| r.same_step(info)) {
            return;
        }
        if let Ok(Ok(())) = self
            .on_core(table, Class::Apply, move |t| t.caught_up(range, barrier))
            .await
        {
            self.update_current(table, range, info, |r| r.phase = Phase::Ready);
        }
    }
}
