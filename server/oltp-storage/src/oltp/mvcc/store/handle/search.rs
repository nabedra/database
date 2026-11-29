//! The search leader of a Data range (task F, `plans/oltp-vector.md` sections 3
//! and 4, contract-w2 2.3 and 2.8): the barrier a `latest` query waits for
//! (spec `SearchLatest` `LeaderGetsBarrier`, `AnswerBarrier`, `OldLeaderAnswers`,
//! `SearchRoute` `Barrier`, `IndexLifecycle` DB-9), and the leader memory the
//! barrier endpoint and the closer share on one data worker.
use super::*;
use crate::oltp::mvcc::store::search as schema;
use crate::oltp::{
    mvcc::{store::search::SearchSchema, vector::ColumnId},
    pool::WorkerSharedResources,
};
use std::{
    collections::HashMap,
    sync::{Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio::time::Instant;

/// How the leader confirms that it still leads when it gets a barrier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Confirm {
    /// A quorum round (ReadIndex).
    ReadIndex,
    /// The hosted lease read. Only with the RANGES-3 drift margin.
    Lease,
}

/// The answer for one range, as `BarrierAnswer` on the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SearchBarrier {
    /// Every write acknowledged before the barrier arrived is at or below it.
    At(AppliedPosition),
    NotLeader {
        hint: Option<u64>,
    },
    StaleRoute {
        routing_epoch: u64,
    },
    SchemaChanged {
        epoch: u64,
    },
    /// Status (or the Catalog, or a split child's copy) cannot answer now.
    Unavailable,
}

/// What the barrier needs from outside the range.
pub trait SearchServices: Send + Sync {
    /// Returns once `txn`'s intents on `handle` need no wait: Status has not
    /// decided the transaction, or aborted it, or it committed and `handle`
    /// applied its resolution (through the existing transaction resolver).
    /// An error means Status is unavailable.
    fn settle<'a>(
        &'a self,
        handle: &'a ParticipantHandle,
        authority: Authority,
        txn: TxnId,
        manifest: ManifestRef,
    ) -> ParticipantFuture<'a, ()>;
    /// A linearizable Catalog read: `None` while the table's routes still name
    /// `group` at `routing_epoch` (its split is unpublished), else the table's
    /// current routing epoch.
    fn moved<'a>(
        &'a self,
        group: &'a GroupIdentity,
        authority: Authority,
        routing_epoch: u64,
    ) -> ParticipantFuture<'a, Option<u64>>;
}

/// DB-9: the barrier requires at least one column from the installed fence.
/// Catch-up can name building columns before Catalog publication.
pub fn serves(schema: &SearchSchema, columns: &[ColumnId]) -> bool {
    !columns.is_empty()
        && columns.iter().all(|id| {
            schema.columns.iter().any(|column| column.id == *id)
                || schema.text.iter().any(|column| column.id == *id)
        })
}

/// Intents read per page of the barrier's scan.
const INTENT_RECORDS: usize = 1024;
/// Distinct transactions per page.
const INTENT_TXNS: usize = 64;
const PAUSE: Duration = Duration::from_millis(1);

#[derive(Serialize, Deserialize)]
struct BarrierState {
    applied: AppliedPosition,
    authority: Authority,
    routing_epoch: u64,
    schema: Option<SearchSchema>,
    source: bool,
    /// A split child that has not finished its copy.
    copying: bool,
}

#[derive(Serialize, Deserialize)]
struct IntentPage {
    txns: Vec<(TxnId, ManifestRef)>,
    next: Option<Vec<u8>>,
}

#[derive(Deserialize)]
struct IntentHead {
    txn: TxnId,
    manifest: ManifestRef,
}

#[derive(Serialize, Deserialize)]
struct CollectionContinuation(Option<OwnedCommand<ParticipantCommand>>);
impl OwnedPayload for CollectionContinuation {
    fn heap_bytes(&self) -> Result<usize, ProtocolError> {
        Ok(0)
    }
    fn attach_fields(&self, _: Arc<crate::oltp::pool::ScratchLease>) -> Result<(), ProtocolError> {
        Ok(())
    }
    fn fields_attached(&self) -> bool {
        true
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct CollectionProbe {
    pub eligible: bool,
    pub next: Option<OwnedCommand<ParticipantCommand>>,
}
impl OwnedPayload for CollectionProbe {
    fn heap_bytes(&self) -> Result<usize, ProtocolError> {
        Ok(0)
    }
    fn attach_fields(&self, _: Arc<crate::oltp::pool::ScratchLease>) -> Result<(), ProtocolError> {
        Ok(())
    }
    fn fields_attached(&self) -> bool {
        true
    }
}

impl ParticipantHandle {
    /// The barrier of one range (plan section 4 step 3). `columns` are the
    /// query's vector and text incarnations. Answers only on a local replica
    /// that leads and applied an entry of its term.
    pub async fn search_barrier(
        &self,
        routing_epoch: u64,
        columns: &[ColumnId],
        confirm: Confirm,
        services: &dyn SearchServices,
        deadline: Instant,
    ) -> Result<SearchBarrier, ProtocolError> {
        if self.remote.is_some() || !matches!(self.identity.kind, GroupKind::Data { .. }) {
            return Err(invalid());
        }
        let not_leader = || {
            let (leader, local) = self.direct_leadership();
            SearchBarrier::NotLeader {
                hint: leader.filter(|leader| Some(*leader) != local),
            }
        };
        let clock = self.local_machine().range_clock();
        // A new leader knows the committed index only once it applied the
        // first entry of its term (`new_leader_skips_term_entry`).
        let Some(token) = clock.leader_token() else {
            return Ok(not_leader());
        };
        // A deposed leader's confirmation fails or never completes
        // (`barrier_without_lease`).
        let consensus = self.local_consensus();
        let confirmed = async {
            match confirm {
                Confirm::ReadIndex => consensus.ensure_linearizable().await.map(|b| b.applied),
                Confirm::Lease => consensus.lease_read_position().await,
            }
        };
        let Ok(Ok(captured)) = nabedra_rt::time::timeout_at(deadline, confirmed).await else {
            return Ok(not_leader());
        };
        // A follower may have applied, and fed a worker, up to the committed
        // index before this leader did (`prefix_applied_not_committed`).
        let state = loop {
            let state = self.barrier_state().await?;
            if state.applied.index >= captured.index {
                break state;
            }
            if nabedra_rt::time::now() >= deadline {
                return Ok(SearchBarrier::Unavailable);
            }
            nabedra_rt::time::sleep(PAUSE).await;
        };
        if state.routing_epoch != routing_epoch {
            return Ok(SearchBarrier::StaleRoute {
                routing_epoch: state.routing_epoch,
            });
        }
        match &state.schema {
            Some(schema) if schema.epoch != 0 && serves(schema, columns) => {}
            schema => {
                return Ok(SearchBarrier::SchemaChanged {
                    epoch: schema.as_ref().map_or(0, |schema| schema.epoch),
                });
            }
        }
        if state.copying {
            return Ok(SearchBarrier::Unavailable);
        }
        // A frozen source serves only while its split is unpublished.
        if state.source {
            match nabedra_rt::time::timeout_at(
                deadline,
                services.moved(&self.identity, state.authority, state.routing_epoch),
            )
            .await
            {
                Ok(Ok(None)) => {}
                Ok(Ok(Some(routing_epoch))) => {
                    return Ok(SearchBarrier::StaleRoute { routing_epoch });
                }
                _ => return Ok(SearchBarrier::Unavailable),
            }
        }
        // Every committed intent at or below the answer is resolved first
        // (`skip_intents`). New intents can appear while it pages; the scan
        // ends at a read with no intent it has not settled.
        let mut settled: Vec<TxnId> = Vec::new();
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let page = self.intent_page(cursor.take()).await?;
            for (txn, manifest) in page.txns {
                if settled.contains(&txn) {
                    continue;
                }
                if nabedra_rt::time::now() >= deadline
                    || !matches!(
                        nabedra_rt::time::timeout_at(
                            deadline,
                            services.settle(self, state.authority, txn, manifest),
                        )
                        .await,
                        Ok(Ok(()))
                    )
                {
                    return Ok(SearchBarrier::Unavailable);
                }
                settled.push(txn);
            }
            match page.next {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }
        // Read after the resolutions applied (`position_before_resolve`).
        let answer = self.barrier_state().await?.applied;
        if clock.leader_token() != Some(token) {
            return Ok(not_leader());
        }
        Ok(SearchBarrier::At(answer))
    }

    /// The worker id of the pool that holds this local replica.
    pub fn search_worker(&self) -> Option<Uuid> {
        self.machine
            .as_ref()
            .map(|machine| machine.store.pool().identity().worker_id)
    }

    /// Binds the hosted range's authenticated replica-log reader.
    pub fn with_collection_log(
        mut self,
        read: impl Fn() -> consensus::ConsensusFuture<'static, feed::CollectionLog>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.collection_log = Some(Arc::new(read));
        self
    }

    pub async fn collection_log(&self) -> Result<feed::CollectionLog, ProtocolError> {
        self.collection_log.as_ref().ok_or_else(invalid)?().await
    }

    /// The local search range's authority, if it is eligible for collection.
    /// The replicated transition validates it again in log order.
    pub async fn collection_authority(&self) -> Result<Option<Authority>, ProtocolError> {
        if self.remote.is_some() || !matches!(self.identity.kind, GroupKind::Data { .. }) {
            return Ok(None);
        }
        let raw = self
            .local_machine()
            .store
            .read_metadata(META, |view| {
                let raw = view.pinned(CONFIG)?.ok_or_else(invalid)?;
                if raw.len() > METADATA_BYTES {
                    return Err(recovery_unknown());
                }
                let config: Config =
                    serde_json::from_slice(&raw).map_err(|_| recovery_unknown())?;
                let eligible =
                    schema::has_search_columns(&config) && !schema::copy_in_progress(&config);
                view.encode(&eligible.then_some(config.authority))
            })
            .await?;
        serde_json::from_slice(raw.as_slice()).map_err(|_| recovery_unknown())
    }

    /// Plans the next bounded collection page against the leader's current
    /// native snapshot. An empty page returns the first row still to check.
    pub async fn probe_collection(
        &self,
        mut command: schema::CollectVersions,
    ) -> Result<CollectionProbe, ProtocolError> {
        use crate::oltp::pool::ByteClass;

        if self.remote.is_some()
            || !(1..=schema::COLLECT_ROWS).contains(&command.max_rows)
            || !matches!(self.identity.kind, GroupKind::Data { table_id, .. } if table_id == command.table_id)
        {
            return Err(invalid());
        }
        let store = &self.local_machine().store;
        let owner = Arc::new(
            self.resources
                .reserve_scratch_wait(ByteClass::Data, crate::protocol::MAX_BODY_BYTES + 4096, 0)
                .await?,
        );
        let probe = store
            .read_owned(
                TransactionBudget {
                    scratch_bytes: APPLY.scratch_bytes,
                    batch_bytes: 0,
                    output_bytes: 0,
                },
                owner,
                move |view, owner| {
                    let page = row::scan_collection(view, &command)?;
                    let eligible = page.has_deletes();
                    let next = if eligible {
                        None
                    } else {
                        page.next
                            .map(|key| {
                                command.after = Some(key);
                                command.vector_after = page.vector_after;
                                OwnedCommand::new_with_owner(
                                    ParticipantCommand::CollectVersions(command),
                                    owner.clone(),
                                )
                            })
                            .transpose()?
                    };
                    OwnedCommand::new_with_owner(CollectionProbe { eligible, next }, owner)
                },
            )
            .await?;
        Ok(probe.payload()?.clone())
    }

    /// Re-reads a wide continuation that would exceed the fixed apply reply
    /// budget, and returns the next command with the key charged to Data.
    pub async fn wide_collection_command(
        &self,
        mut command: schema::CollectVersions,
        rows: u16,
        digest: Digest,
    ) -> Result<Option<OwnedCommand<ParticipantCommand>>, ProtocolError> {
        use crate::oltp::pool::ByteClass;

        if self.remote.is_some()
            || rows > schema::COLLECT_ROWS
            || !matches!(self.identity.kind, GroupKind::Data { table_id, .. } if table_id == command.table_id)
        {
            return Err(invalid());
        }
        let store = &self.local_machine().store;
        let owner = Arc::new(
            self.resources
                .reserve_scratch_wait(ByteClass::Data, crate::protocol::MAX_BODY_BYTES + 4096, 0)
                .await?,
        );
        let next = store
            .read_owned(
                TransactionBudget {
                    scratch_bytes: APPLY.scratch_bytes,
                    batch_bytes: 0,
                    output_bytes: 0,
                },
                owner,
                move |view, owner| {
                    let key = row::wide_cursor(
                        view,
                        command.table_id,
                        command.after.take(),
                        rows,
                        digest,
                    )?;
                    let next = key
                        .map(|(key, matched)| {
                            command.after = Some(key);
                            if !matched {
                                command.vector_after = None;
                            }
                            OwnedCommand::new_with_owner(
                                ParticipantCommand::CollectVersions(command),
                                owner.clone(),
                            )
                        })
                        .transpose()?;
                    OwnedCommand::new_with_owner(CollectionContinuation(next), owner)
                },
            )
            .await?;
        Ok(next.payload()?.0.clone())
    }

    /// This replica's applied position and the parts of its config the
    /// barrier checks, from one snapshot.
    async fn barrier_state(&self) -> Result<BarrierState, ProtocolError> {
        let store = self.local_machine().store.clone();
        let raw = self
            .local_machine()
            .store
            .read_metadata(META, move |view| {
                let applied = store.applied_position_in(view)?.ok_or_else(invalid)?;
                let raw = view.pinned(CONFIG)?.ok_or_else(invalid)?;
                if raw.len() > METADATA_BYTES {
                    return Err(recovery_unknown());
                }
                let config: Config =
                    serde_json::from_slice(&raw).map_err(|_| recovery_unknown())?;
                view.encode(&BarrierState {
                    applied,
                    authority: config.authority,
                    routing_epoch: config.routing_epoch,
                    source: config.split_source.is_some(),
                    copying: config.split_child.is_some_and(|child| !child.complete),
                    schema: config.search,
                })
            })
            .await?;
        serde_json::from_slice(raw.as_slice()).map_err(|_| recovery_unknown())
    }

    /// The distinct transactions of the open intents from `cursor` on, one
    /// bounded page.
    async fn intent_page(&self, cursor: Option<Vec<u8>>) -> Result<IntentPage, ProtocolError> {
        let raw = self
            .local_machine()
            .store
            .read_metadata(META, move |view| {
                let mut cursor = cursor.unwrap_or_else(|| vec![INTENT]);
                let mut page = IntentPage {
                    txns: Vec::new(),
                    next: None,
                };
                for _ in 0..INTENT_RECORDS {
                    let Some(record) = view.first_from(&[INTENT], &cursor)? else {
                        return view.encode(&page);
                    };
                    if record.value().len() > crate::oltp::mvcc::MAX_FIXED_COMMAND_BYTES {
                        return Err(recovery_unknown());
                    }
                    let head: IntentHead =
                        serde_json::from_slice(record.value()).map_err(|_| recovery_unknown())?;
                    cursor = record.key().to_vec();
                    cursor.push(0);
                    if !page.txns.iter().any(|(txn, _)| *txn == head.txn) {
                        if page.txns.len() == INTENT_TXNS {
                            page.next = Some(record.key().to_vec());
                            return view.encode(&page);
                        }
                        page.txns.push((head.txn, head.manifest));
                    }
                }
                page.next = Some(cursor);
                view.encode(&page)
            })
            .await?;
        serde_json::from_slice(raw.as_slice()).map_err(|_| recovery_unknown())
    }
}

/// How long a close interest holds at most (contract-w2 2.3).
pub const MAX_INTEREST: Duration = Duration::from_secs(60);
/// Leader memory of a range is dropped this long after its interest ended.
const FORGET: Duration = Duration::from_secs(3600);

#[derive(Clone, Copy, Debug, Default)]
struct Range {
    until_unix_ms: u64,
    closed: Option<(CommitTs, u64)>,
}

/// One data worker's search leader memory: the services the barrier needs,
/// the close interest per range and the floor its closer last applied. Never
/// in a log entry (contract-w2 2.7).
pub struct SearchLeader {
    worker_id: Uuid,
    resources: Weak<WorkerSharedResources>,
    services: Arc<dyn SearchServices>,
    ranges: Mutex<HashMap<Uuid, Range>>,
}

type Leaders = Mutex<Vec<Weak<SearchLeader>>>;
fn leaders() -> &'static Leaders {
    static LEADERS: OnceLock<Leaders> = OnceLock::new();
    LEADERS.get_or_init(Default::default)
}

impl SearchLeader {
    /// Installs the search leader of the worker that owns `resources`,
    /// replacing an earlier one. Held weakly: it stays while the caller keeps
    /// the `Arc`.
    pub fn install(
        resources: &Arc<WorkerSharedResources>,
        services: Arc<dyn SearchServices>,
    ) -> Result<Arc<Self>, ProtocolError> {
        let worker_id = resources.worker_id().ok_or_else(invalid)?;
        let leader = Arc::new(Self {
            worker_id,
            resources: Arc::downgrade(resources),
            services,
            ranges: Mutex::default(),
        });
        let mut all = leaders().lock().unwrap_or_else(|p| p.into_inner());
        all.retain(|other| other.upgrade().is_some_and(|o| o.worker_id != worker_id));
        all.push(Arc::downgrade(&leader));
        Ok(leader)
    }
    /// Withdraws this leader's registration if it is still current.
    pub fn uninstall(&self) {
        leaders()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|leader| !std::ptr::eq(leader.as_ptr(), self));
    }

    /// The search leader installed for `worker_id`, if any.
    pub fn of(worker_id: Uuid) -> Option<Arc<Self>> {
        leaders()
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter_map(Weak::upgrade)
            .find(|leader| leader.worker_id == worker_id)
    }
    pub fn resources(&self) -> Option<Arc<WorkerSharedResources>> {
        self.resources.upgrade()
    }
    pub fn services(&self) -> &dyn SearchServices {
        self.services.as_ref()
    }
    fn ranges(&self) -> std::sync::MutexGuard<'_, HashMap<Uuid, Range>> {
        self.ranges.lock().unwrap_or_else(|p| p.into_inner())
    }
    /// A worker serves `snapshot` queries on `group` until `until_unix_ms`:
    /// `closing_until = max(closing_until, min(until, now + 60 s))`.
    pub fn interest(&self, group: Uuid, until_unix_ms: u64, now_unix_ms: u64) {
        let cap = now_unix_ms.saturating_add(MAX_INTEREST.as_millis() as u64);
        let mut ranges = self.ranges();
        let range = ranges.entry(group).or_default();
        range.until_unix_ms = range.until_unix_ms.max(until_unix_ms.min(cap));
    }
    /// The ranges with interest at `now_unix_ms`. A range keeps its floor
    /// while its interest pauses, and is forgotten `FORGET` after it ended.
    pub fn wanted(&self, now_unix_ms: u64) -> Vec<Uuid> {
        let forget = now_unix_ms.saturating_sub(FORGET.as_millis() as u64);
        let mut ranges = self.ranges();
        ranges.retain(|_, range| range.until_unix_ms > forget);
        ranges
            .iter()
            .filter(|(_, range)| range.until_unix_ms > now_unix_ms)
            .map(|(group, _)| *group)
            .collect()
    }
    /// The closer applied `Closed { ts, unix_ms }` on `group`.
    pub fn closed(&self, group: Uuid, ts: CommitTs, unix_ms: u64) {
        if let Some(range) = self.ranges().get_mut(&group) {
            range.closed = Some((ts, unix_ms));
        }
    }
    /// The floor this leader's closer last applied on `group`.
    pub fn floor(&self, group: Uuid) -> Option<(CommitTs, u64)> {
        self.ranges().get(&group).and_then(|range| range.closed)
    }
}

#[cfg(test)]
#[path = "search/tests.rs"]
mod tests;
