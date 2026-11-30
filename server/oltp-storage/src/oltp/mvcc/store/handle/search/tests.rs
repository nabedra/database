//! The barrier of one range over a real participant machine and a modelled
//! consensus (`specs/vector/latest/SearchLatest.tla` `LeaderGetsBarrier`,
//! `AnswerBarrier`, `OldLeaderAnswers`; `route/SearchRoute.tla` `Barrier`;
//! `lifecycle/IndexLifecycle.tla` `ServeRange`). Each test names the spec
//! mutant it catches.
use super::*;
use crate::oltp::{
    mvcc::{
        Change, PreparedWrite,
        store::{
            consensus::{Applied, Consensus, ConsensusFuture, ReadBarrier},
            direct::{DirectSchemaChange, DirectSchemaFence},
            lifecycle::{GuardMode, LifecycleBinding, VerifiedLifecycleGuard},
            lineage::SplitBinding,
            search::{Closed, SearchFence, SearchReply, SearchSchema, TextColumn, VectorName},
        },
        vector::{SearchColumn, VectorKind},
    },
    pool::{
        ApplyMeta, ByteClass, OltpPool, PoolIdentity, SharedResourceConfig, TransactionBudget,
        Transition,
    },
};
use nabedra_oltp_types::{
    authority::SealedStatusDecision,
    owned::OwnedCommand,
    types::{AbortReason, DecisionStatement, Page, Text, Timestamp, TxnDecision},
};
use nabedra_resources::config::WorkerResources;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const BUDGET: TransactionBudget = TransactionBudget {
    scratch_bytes: 32 << 20,
    batch_bytes: 32 << 20,
    output_bytes: 64 << 10,
};

struct Dir(std::path::PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn ts(value: u64) -> Timestamp {
    Timestamp::new(value).unwrap()
}
fn digest(byte: u8) -> Digest {
    Digest::from_bytes([byte; 32])
}
fn full() -> KeySpan {
    KeySpan {
        start: None,
        end: None,
    }
}
fn far() -> Instant {
    nabedra_rt::time::now() + Duration::from_secs(10)
}

/// The consensus of one replica: entries apply in order through the real
/// machine. `behind` holds committed entries this replica has not applied;
/// the confirmation answers the committed index before they apply, as a
/// read index does.
struct Model {
    machine: ParticipantMachine,
    shared: Arc<WorkerSharedResources>,
    term: AtomicU64,
    index: AtomicU64,
    deposed: AtomicBool,
    behind: Mutex<Vec<ParticipantCommand>>,
    gate: tokio::sync::Mutex<()>,
}
impl Model {
    fn position(&self, index: u64) -> AppliedPosition {
        AppliedPosition {
            term: self.term.load(Ordering::SeqCst),
            node_id: 1,
            index,
        }
    }
    async fn apply(&self, command: ParticipantCommand) -> ParticipantReply {
        let _gate = self.gate.lock().await;
        let index = self.index.fetch_add(1, Ordering::SeqCst) + 1;
        let command = OwnedCommand::new_owned(command, &self.shared, ByteClass::Data).unwrap();
        let command_digest = nabedra_oltp_types::owned::serialized_digest(&command).unwrap();
        let meta = ApplyMeta {
            position: self.position(index),
            command_digest,
            membership: None,
        };
        let raw = self.machine.apply(meta, command).await.unwrap();
        serde_json::from_slice(raw.as_slice()).unwrap()
    }
    fn applied(&self) -> u64 {
        self.index.load(Ordering::SeqCst)
    }
    fn committed(&self) -> u64 {
        self.applied() + self.behind.lock().unwrap().len() as u64
    }
    /// Commits `command` without applying it here yet.
    fn commit_behind(&self, command: ParticipantCommand) {
        self.behind.lock().unwrap().push(command);
    }
    async fn catch_up(&self) {
        let behind = std::mem::take(&mut *self.behind.lock().unwrap());
        for command in behind {
            self.apply(command).await;
        }
    }
    /// Rewrites the group's config as one applied entry.
    async fn tamper(&self, change: impl FnOnce(&mut Config) + Send + 'static) {
        self.write_raw(move |tx| {
            let raw = tx.pinned(CONFIG)?.unwrap();
            let mut config: Config = serde_json::from_slice(&raw).unwrap();
            change(&mut config);
            tx.put_serialized(CONFIG, &config)
        })
        .await;
    }
    async fn write_raw(
        &self,
        change: impl FnOnce(&mut GroupTransaction<'_>) -> Result<(), ProtocolError> + Send + 'static,
    ) {
        let _gate = self.gate.lock().await;
        let index = self.index.fetch_add(1, Ordering::SeqCst) + 1;
        self.machine
            .store()
            .transaction(
                ApplyMeta {
                    position: self.position(index),
                    command_digest: digest(99),
                    membership: None,
                },
                TransactionBudget {
                    output_bytes: BUDGET.output_bytes,
                    ..APPLY
                },
                move |tx| {
                    change(tx)?;
                    Ok(Transition::Commit(tx.copy_output(b"null")?))
                },
            )
            .await
            .unwrap();
    }
}
impl Consensus<ParticipantCommand, ParticipantReply> for Model {
    fn propose(
        &self,
        _: OwnedCommand<ParticipantCommand>,
    ) -> ConsensusFuture<'_, Applied<ParticipantReply>> {
        unreachable!("the barrier proposes nothing; the fixture applies through the machine")
    }
    fn ensure_linearizable(&self) -> ConsensusFuture<'_, ReadBarrier> {
        Box::pin(async move {
            if self.deposed.load(Ordering::SeqCst) {
                return Err(recovery_unknown());
            }
            Ok(ReadBarrier {
                applied: self.position(self.committed()),
            })
        })
    }
    fn current_leader(&self) -> Option<u64> {
        Some(if self.deposed.load(Ordering::SeqCst) {
            2
        } else {
            1
        })
    }
    fn local_node(&self) -> Option<u64> {
        Some(1)
    }
}

/// What Status decided, and every settle the barrier asked for.
#[derive(Default)]
struct Services {
    model: OnceLock<Arc<Model>>,
    decided: Mutex<HashMap<TxnId, (DecisionStatement, bool)>>,
    asked: Mutex<Vec<TxnId>>,
    status_down: AtomicBool,
    /// `None`: the Catalog still routes the source; `Some(Err)`: unavailable.
    moved: Mutex<Option<Result<u64, ()>>>,
}
impl SearchServices for Services {
    fn settle<'a>(
        &'a self,
        _: &'a ParticipantHandle,
        authority: Authority,
        txn: TxnId,
        _: ManifestRef,
    ) -> ParticipantFuture<'a, ()> {
        Box::pin(async move {
            self.asked.lock().unwrap().push(txn);
            if self.status_down.load(Ordering::SeqCst) {
                return Err(recovery_unknown());
            }
            let decided = self.decided.lock().unwrap().get(&txn).cloned();
            if let Some((statement, false)) = decided {
                let proof = SealedStatusDecision::seal(statement).unwrap();
                let model = self.model.get().unwrap();
                let reply = model
                    .apply(ParticipantCommand::Resolve {
                        authority,
                        proof,
                        max_items: 128,
                    })
                    .await;
                assert!(matches!(
                    reply,
                    ParticipantReply::Resolved { complete: true, .. }
                ));
                self.decided.lock().unwrap().get_mut(&txn).unwrap().1 = true;
            }
            Ok(())
        })
    }
    fn moved<'a>(
        &'a self,
        _: &'a GroupIdentity,
        _: Authority,
        _: u64,
    ) -> ParticipantFuture<'a, Option<u64>> {
        Box::pin(async move {
            match *self.moved.lock().unwrap() {
                None => Ok(None),
                Some(Ok(epoch)) => Ok(Some(epoch)),
                Some(Err(())) => Err(recovery_unknown()),
            }
        })
    }
}

struct Range {
    model: Arc<Model>,
    handle: ParticipantHandle,
    services: Arc<Services>,
    group: GroupIdentity,
    authority: Authority,
    table: Uuid,
    catalog_group_id: Uuid,
    _pool: OltpPool,
    _dir: Dir,
}
struct Txn {
    txn: TxnId,
    request: RequestBinding,
    manifest: ManifestRef,
}

impl Range {
    /// A fenced search range whose leader serves term 1.
    async fn new() -> Self {
        let shared = WorkerSharedResources::new(
            1,
            WorkerResources::default(),
            SharedResourceConfig::default(),
        )
        .unwrap();
        let dir = Dir(
            std::env::temp_dir().join(format!("search-barrier-{}", nabedra_rt::ids::uuid_v4()))
        );
        let identity = PoolIdentity {
            engine: "oltp".into(),
            pool_format_version: crate::oltp::pool::POOL_FORMAT_VERSION,
            cluster_id: nabedra_rt::ids::uuid_v4(),
            worker_id: nabedra_rt::ids::uuid_v4(),
            pool_id: nabedra_rt::ids::uuid_v4(),
        };
        let pool = OltpPool::open_development(&dir.0, identity.clone(), shared.clone()).unwrap();
        let table = nabedra_rt::ids::uuid_v4();
        let group = GroupIdentity {
            cluster_id: identity.cluster_id,
            database: Text::try_from("default").unwrap(),
            group_id: nabedra_rt::ids::uuid_v4(),
            kind: GroupKind::Data {
                table_id: table,
                shard_id: nabedra_rt::ids::uuid_v4(),
            },
            group_format_version: 1,
        };
        let store = pool.group(group.clone()).await.unwrap();
        let machine = ParticipantMachine::new(store).unwrap();
        let model = Arc::new(Model {
            machine: machine.clone(),
            shared,
            term: AtomicU64::new(1),
            index: AtomicU64::new(0),
            deposed: AtomicBool::new(false),
            behind: Mutex::default(),
            gate: tokio::sync::Mutex::new(()),
        });
        let services = Arc::new(Services::default());
        let _ = services.model.set(model.clone());
        let handle = ParticipantHandle::new(machine, model.clone());
        let range = Self {
            model,
            handle,
            services,
            group,
            authority: Authority {
                run_id: nabedra_rt::ids::uuid_v4(),
                owner_term: 1,
            },
            table,
            catalog_group_id: nabedra_rt::ids::uuid_v4(),
            _pool: pool,
            _dir: dir,
        };
        let fence = ParticipantCommand::Fence {
            transition_id: nabedra_rt::ids::uuid_v4(),
            expected: None,
            next: range.authority,
            schema_epoch: 1,
            routing_epoch: 1,
            span: full(),
            catalog_group_id: range.catalog_group_id,
        };
        assert!(matches!(
            range.model.apply(fence).await,
            ParticipantReply::Fenced(_)
        ));
        let activate = ParticipantCommand::DirectSchema(DirectSchemaFence {
            authority: range.authority,
            table_id: table,
            change: DirectSchemaChange::Activate { lifecycle: table },
        });
        range.model.apply(activate).await;
        let search = ParticipantCommand::SearchFence(SearchFence {
            authority: range.authority,
            table_id: table,
            epoch: 1,
            expected_epoch: Some(0),
            lifecycle: Some(table),
            columns: vec![SearchColumn {
                id: 1,
                kind: VectorKind::Dense,
                dim: 2,
                source: None,
            }],
            serving: vec![1],
            text: Vec::new(),
            names: vec![VectorName {
                id: 1,
                name: "v".try_into().unwrap(),
                model: None,
            }],
        });
        let fenced = range.model.apply(search).await;
        assert!(
            matches!(fenced, ParticipantReply::Search(SearchReply::Fenced { .. })),
            "{fenced:?}"
        );
        range.clock().lead(1);
        assert!(range.clock().leader_token().is_some());
        range
    }
    fn clock(&self) -> &Arc<crate::oltp::mvcc::store::direct::RangeClock> {
        self.handle.direct_clock().unwrap()
    }
    async fn barrier(&self, routing_epoch: u64, columns: &[ColumnId]) -> SearchBarrier {
        self.handle
            .search_barrier(
                routing_epoch,
                columns,
                Confirm::ReadIndex,
                self.services.as_ref(),
                far(),
            )
            .await
            .unwrap()
    }
    fn closed(&self, at: u64) -> ParticipantCommand {
        ParticipantCommand::Closed(Closed {
            authority: self.authority,
            ts: ts(at),
            unix_ms: at,
        })
    }
    /// Prepares one row write of a new transaction: an open intent.
    async fn prepare(&self, key: i64) -> Txn {
        let txn = TxnId {
            request_id: nabedra_rt::ids::uuid_v4(),
            attempt: 0,
        };
        let request = RequestBinding {
            run_id: self.authority.run_id,
            request_id: txn.request_id,
            digest: digest(1),
            accepted_context: digest(2),
        };
        let manifest = ManifestRef {
            status_group_id: nabedra_rt::ids::uuid_v4(),
            digest: digest(3),
            participant_count: 1,
        };
        let value = crate::oltp::mvcc::CanonicalJson::from_serializable(
            &self.model.shared,
            &serde_json::json!({"id": key}),
            crate::protocol::MAX_BODY_BYTES,
        )
        .unwrap();
        let writes = vec![PreparedWrite {
            key: MvccKey::Row {
                table_id: self.table,
                primary_key: Key::Int64(key),
            },
            expected_version: None,
            change: Change::PutRow {
                value,
                search: Box::default(),
            },
        }];
        let mut plan = ParticipantPlan {
            group: self.group.clone(),
            schema_epoch: 1,
            routing_epoch: 1,
            read_ts: ts(20),
            write_root: digest(0),
            write_count: 1,
            page_count: 1,
        };
        let root = initial_root(txn, &plan).unwrap();
        plan.write_root = page_root(root, 0, &writes).unwrap();
        let guard = VerifiedLifecycleGuard::model_for_test(
            LifecycleBinding {
                guard_id: nabedra_rt::ids::uuid_v4(),
                catalog_group_id: self.catalog_group_id,
                table_id: self.table,
                lifecycle_version: None,
                schema_epoch: 1,
                txn,
                request,
                read_ts: plan.read_ts,
                authority: self.authority,
            },
            GuardMode::Shared,
        )
        .into_sealed();
        let reply = self
            .model
            .apply(ParticipantCommand::PreparePage {
                authority: self.authority,
                txn,
                request,
                manifest,
                plan,
                page_index: 0,
                previous_root: root,
                guards: Page::new(vec![guard]).unwrap(),
                writes: Page::new(writes).unwrap(),
            })
            .await;
        assert!(
            matches!(reply, ParticipantReply::PreparedPage { .. }),
            "{reply:?}"
        );
        let sealed = self
            .model
            .apply(ParticipantCommand::Seal {
                authority: self.authority,
                txn,
                manifest,
                result_digest: digest(4),
            })
            .await;
        assert!(matches!(sealed, ParticipantReply::Sealed(_)), "{sealed:?}");
        Txn {
            txn,
            request,
            manifest,
        }
    }
    /// Status decides `txn`: a commit at `commit_ts`, or an abort.
    fn decide(&self, txn: &Txn, commit_ts: Option<u64>) {
        let decision = match commit_ts {
            Some(at) => TxnDecision::Commit { commit_ts: ts(at) },
            None => TxnDecision::Abort {
                reason: AbortReason::Conflict,
            },
        };
        let statement = DecisionStatement {
            txn: txn.txn,
            request: txn.request,
            manifest: txn.manifest,
            decided_at: AppliedPosition {
                term: 1,
                node_id: 1,
                index: 1,
            },
            decision,
        };
        // An abort leaves the intent invisible: nothing to resolve first.
        self.services
            .decided
            .lock()
            .unwrap()
            .insert(txn.txn, (statement, commit_ts.is_none()));
    }
    async fn intents(&self) -> usize {
        let mut count = 0;
        let mut cursor = None;
        loop {
            let page = self.handle.intent_page(cursor).await.unwrap();
            count += page.txns.len();
            match page.next {
                Some(next) => cursor = Some(next),
                None => return count,
            }
        }
    }
}

fn at(answer: SearchBarrier) -> u64 {
    match answer {
        SearchBarrier::At(position) => position.index,
        other => panic!("expected an answer, got {other:?}"),
    }
}

/// Mutant `prefix_applied_not_committed`: the leader answers only once it
/// applied the index committed when it confirmed, which a follower may have
/// fed a worker already.
#[tokio::test]
async fn vs01_the_barrier_waits_for_the_committed_index() {
    let range = Range::new().await;
    for close in [10, 11, 12] {
        range.model.commit_behind(range.closed(close));
    }
    let committed = range.model.committed();
    assert!(range.model.applied() < committed);
    let model = range.model.clone();
    let late = nabedra_rt::task::spawn(async move {
        nabedra_rt::time::sleep(Duration::from_millis(50)).await;
        model.catch_up().await;
    });
    assert_eq!(at(range.barrier(1, &[1]).await), committed);
    late.await.unwrap();
}

/// Mutant `new_leader_skips_term_entry`: a new leader answers nothing until
/// an entry of its term applied, because before that it does not know the
/// committed index.
#[tokio::test]
async fn vs01_a_new_leader_answers_after_an_entry_of_its_term() {
    let range = Range::new().await;
    range.clock().lead(2);
    assert_eq!(
        range.barrier(1, &[1]).await,
        SearchBarrier::NotLeader { hint: None }
    );
    range.model.term.store(2, Ordering::SeqCst);
    range.model.apply(range.closed(5)).await;
    assert_eq!(at(range.barrier(1, &[1]).await), range.model.applied());
}

/// Mutant `barrier_without_lease`: a deposed leader whose confirmation fails
/// refuses, with the leader it saw as a hint, and never answers from what it
/// applied.
#[tokio::test]
async fn vs01_an_isolated_old_leader_refuses() {
    let range = Range::new().await;
    range.model.deposed.store(true, Ordering::SeqCst);
    assert_eq!(
        range.barrier(1, &[1]).await,
        SearchBarrier::NotLeader { hint: Some(2) }
    );
    // The same replica, once its confirmation passes again, answers.
    range.model.deposed.store(false, Ordering::SeqCst);
    assert_eq!(at(range.barrier(1, &[1]).await), range.model.applied());
}

/// Mutant `skip_intents`: a committed batch whose resolution this leader has
/// not applied is resolved before the answer, so a worker at the answer sees
/// it whole.
#[tokio::test]
async fn vs03_a_committed_intent_is_resolved_before_the_answer() {
    let range = Range::new().await;
    let txn = range.prepare(1).await;
    range.decide(&txn, Some(30));
    assert_eq!(range.intents().await, 1);
    range.barrier(1, &[1]).await;
    assert_eq!(*range.services.asked.lock().unwrap(), vec![txn.txn]);
    assert_eq!(range.intents().await, 0);
}

/// Mutant `position_before_resolve`: the answer is read after the
/// resolution applied, never the position of the capture.
#[tokio::test]
async fn vs03_the_answer_includes_the_resolution() {
    let range = Range::new().await;
    let txn = range.prepare(1).await;
    range.decide(&txn, Some(30));
    let captured = range.model.committed();
    let answer = at(range.barrier(1, &[1]).await);
    assert_eq!(answer, captured + 1, "the resolve entry is in the answer");
}

/// Undecided and aborted transactions are invisible and are not waited for;
/// Status unavailable answers `Unavailable`.
#[tokio::test]
async fn vs03_undecided_and_aborted_intents_need_no_wait() {
    let range = Range::new().await;
    let undecided = range.prepare(1).await;
    let aborted = range.prepare(2).await;
    range.decide(&aborted, None);
    let captured = range.model.committed();
    assert_eq!(at(range.barrier(1, &[1]).await), captured);
    let mut asked = range.services.asked.lock().unwrap().clone();
    asked.sort_by_key(|txn| txn.request_id);
    let mut want = vec![undecided.txn, aborted.txn];
    want.sort_by_key(|txn| txn.request_id);
    assert_eq!(asked, want);
    assert_eq!(range.intents().await, 2);
    range.services.status_down.store(true, Ordering::SeqCst);
    assert_eq!(range.barrier(1, &[1]).await, SearchBarrier::Unavailable);
}

/// Random mixes of committed, aborted and undecided transactions, more than
/// one page of them: every committed one is resolved at the answer, each is
/// asked once, the others stay open.
#[tokio::test]
async fn vs03_random_intents_are_settled_across_pages() {
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move |n: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % n
    };
    for round in 0..3 {
        let range = Range::new().await;
        let count = INTENT_TXNS as u64 + 1 + next(40);
        let mut open = 0;
        for key in 0..count {
            let txn = range.prepare(key as i64).await;
            match next(3) {
                0 => range.decide(&txn, Some(100 + key)),
                1 => {
                    range.decide(&txn, None);
                    open += 1;
                }
                _ => open += 1,
            }
        }
        range.barrier(1, &[1]).await;
        let asked = range.services.asked.lock().unwrap().clone();
        assert_eq!(asked.len() as u64, count, "round {round}");
        let mut unique = asked.clone();
        unique.sort_by_key(|txn| txn.request_id);
        unique.dedup();
        assert_eq!(unique.len(), asked.len(), "round {round}: asked twice");
        assert_eq!(range.intents().await, open, "round {round}");
    }
}

/// DB-9 over hand-built schemas with vector and full-text incarnations in the fence.
#[test]
fn vs14_serves_the_installed_fence_incarnations() {
    let text = |id, serving| TextColumn {
        id,
        column: Text::try_from("body").unwrap(),
        language: Text::try_from("english").unwrap(),
        serving,
    };
    let mut seed = 7u64;
    for _ in 0..500 {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let bits = seed >> 33;
        let vectors: Vec<_> = (1..=4)
            .filter(|id| bits >> id & 1 == 1)
            .map(|id| SearchColumn {
                id,
                kind: VectorKind::Dense,
                dim: 2,
                source: None,
            })
            .collect();
        let serving = vectors
            .iter()
            .filter(|v| bits >> (v.id + 20) & 1 == 1)
            .map(|v| v.id)
            .collect();
        let texts: Vec<_> = (5..=8)
            .filter(|id| bits >> id & 1 == 1)
            .map(|id| text(id, bits >> (id + 20) & 1 == 1))
            .collect();
        let schema = SearchSchema {
            epoch: 3,
            columns: vectors.clone(),
            high: 8,
            serving,
            text: texts.clone(),
            names: Vec::new(),
        };
        let asked: Vec<ColumnId> = (1..=9).filter(|id| bits >> (id + 10) & 1 == 1).collect();
        let want = !asked.is_empty()
            && asked
                .iter()
                .all(|id| vectors.iter().any(|v| v.id == *id) || texts.iter().any(|t| t.id == *id));
        assert_eq!(serves(&schema, &asked), want, "{schema:?} {asked:?}");
    }
    let empty = SearchSchema {
        epoch: 1,
        columns: Vec::new(),
        high: 0,
        serving: Vec::new(),
        text: Vec::new(),
        names: Vec::new(),
    };
    assert!(!serves(&empty, &[]));
    assert!(!serves(&empty, &[1]));
}

/// Mutant `prefix_barrier_without_schema`: the leader answers only for
/// column incarnations its `SearchSchema` serves, read in the same snapshot
/// as the answer.
#[tokio::test]
async fn vs14_the_barrier_refuses_a_column_the_range_does_not_serve() {
    let range = Range::new().await;
    range
        .model
        .tamper(|config| config.search.as_mut().unwrap().serving.clear())
        .await;
    assert_eq!(at(range.barrier(1, &[1]).await), range.model.applied());
    assert_eq!(
        range.barrier(1, &[2]).await,
        SearchBarrier::SchemaChanged { epoch: 1 }
    );
    range
        .model
        .tamper(|config| {
            let schema = config.search.as_mut().unwrap();
            schema.serving = vec![1];
            schema.text = vec![TextColumn {
                id: 2,
                column: Text::try_from("body").unwrap(),
                language: Text::try_from("english").unwrap(),
                serving: false,
            }];
            schema.high = 2;
        })
        .await;
    assert_eq!(at(range.barrier(1, &[1]).await), range.model.applied());
    assert_eq!(at(range.barrier(1, &[1, 2]).await), range.model.applied());
    // A restored range (epoch 0) serves nothing until its first fence.
    range
        .model
        .tamper(|config| config.search.as_mut().unwrap().epoch = 0)
        .await;
    assert_eq!(
        range.barrier(1, &[1]).await,
        SearchBarrier::SchemaChanged { epoch: 0 }
    );
}

/// A routing epoch the range does not have is a stale route.
#[tokio::test]
async fn vs08_another_routing_epoch_is_a_stale_route() {
    let range = Range::new().await;
    assert_eq!(
        range.barrier(2, &[1]).await,
        SearchBarrier::StaleRoute { routing_epoch: 1 }
    );
}

/// Mutant `frozen_source_serves` (SearchRoute `Barrier`): a frozen split
/// source answers only after a Catalog read shows the split unpublished.
#[tokio::test]
async fn vs08_a_frozen_source_answers_while_its_split_is_unpublished() {
    let range = Range::new().await;
    let split = nabedra_rt::ids::uuid_v4();
    let freeze = ParticipantCommand::SplitFreeze {
        authority: range.authority,
        children: Box::new(range.bindings(split, 40)),
    };
    let frozen = range.model.apply(freeze).await;
    assert!(
        matches!(frozen, ParticipantReply::SplitSourceFrozen(_)),
        "{frozen:?}"
    );
    assert_eq!(at(range.barrier(1, &[1]).await), range.model.applied());
    *range.services.moved.lock().unwrap() = Some(Ok(2));
    assert_eq!(
        range.barrier(1, &[1]).await,
        SearchBarrier::StaleRoute { routing_epoch: 2 }
    );
    *range.services.moved.lock().unwrap() = Some(Err(()));
    assert_eq!(range.barrier(1, &[1]).await, SearchBarrier::Unavailable);
    // An unfrozen range never asks the Catalog.
    let plain = Range::new().await;
    *plain.services.moved.lock().unwrap() = Some(Ok(2));
    assert_eq!(at(plain.barrier(1, &[1]).await), plain.model.applied());
}

#[derive(Default)]
struct StuckServices {
    settling: AtomicBool,
    reading_catalog: AtomicBool,
}

impl SearchServices for StuckServices {
    fn settle<'a>(
        &'a self,
        _: &'a ParticipantHandle,
        _: Authority,
        _: TxnId,
        _: ManifestRef,
    ) -> ParticipantFuture<'a, ()> {
        self.settling.store(true, Ordering::SeqCst);
        Box::pin(std::future::pending())
    }

    fn moved<'a>(
        &'a self,
        _: &'a GroupIdentity,
        _: Authority,
        _: u64,
    ) -> ParticipantFuture<'a, Option<u64>> {
        self.reading_catalog.store(true, Ordering::SeqCst);
        Box::pin(std::future::pending())
    }
}

#[tokio::test]
async fn vs03_vs08_a_stuck_status_or_catalog_read_obeys_the_barrier_deadline() {
    for frozen in [false, true] {
        let range = Range::new().await;
        if frozen {
            let split = nabedra_rt::ids::uuid_v4();
            let reply = range
                .model
                .apply(ParticipantCommand::SplitFreeze {
                    authority: range.authority,
                    children: Box::new(range.bindings(split, 40)),
                })
                .await;
            assert!(matches!(reply, ParticipantReply::SplitSourceFrozen(_)));
        } else {
            range.prepare(1).await;
        }

        let services = StuckServices::default();
        let deadline = nabedra_rt::time::now() + Duration::from_millis(200);
        let barrier = range
            .handle
            .search_barrier(1, &[1], Confirm::ReadIndex, &services, deadline);
        let reply = nabedra_rt::time::timeout(Duration::from_secs(2), barrier)
            .await
            .expect("barrier stayed blocked after its deadline")
            .unwrap();
        assert_eq!(reply, SearchBarrier::Unavailable);
        assert!(nabedra_rt::time::now() >= deadline);
        assert_eq!(services.reading_catalog.load(Ordering::SeqCst), frozen);
        assert_eq!(services.settling.load(Ordering::SeqCst), !frozen);
    }
}

impl Range {
    fn bindings(&self, split_id: Uuid, cut: u64) -> [SplitBinding; 2] {
        let txn = TxnId {
            request_id: split_id,
            attempt: 1,
        };
        let guard = VerifiedLifecycleGuard::model_for_test(
            LifecycleBinding {
                guard_id: split_id,
                catalog_group_id: self.catalog_group_id,
                table_id: self.table,
                lifecycle_version: Some(ts(1)),
                schema_epoch: 1,
                txn,
                request: RequestBinding {
                    run_id: self.authority.run_id,
                    request_id: split_id,
                    digest: digest(1),
                    accepted_context: digest(2),
                },
                read_ts: ts(2),
                authority: self.authority,
            },
            GuardMode::Exclusive,
        )
        .into_sealed();
        let spans = [
            KeySpan {
                start: None,
                end: Some(Key::Int64(3)),
            },
            KeySpan {
                start: Some(Key::Int64(3)),
                end: None,
            },
        ];
        [0, 1].map(|i| {
            let mut target = self.group.clone();
            target.group_id = Uuid::from_u128(split_id.as_u128() ^ (i as u128 + 1));
            target.kind = GroupKind::Data {
                table_id: self.table,
                shard_id: Uuid::from_u128(split_id.as_u128() ^ (i as u128 + 11)),
            };
            SplitBinding {
                split_id,
                source: self.group.clone(),
                source_schema_epoch: 1,
                source_routing_epoch: 1,
                source_span: full(),
                target,
                target_span: spans[i].clone(),
                read_ts: ts(cut),
                guard: guard.clone(),
            }
        })
    }
}

/// Close interest in leader memory: `max(closing_until, min(until, now +
/// 60 s))`, forgotten once it ended; the floor is per range.
#[test]
fn vs04_close_interest_is_capped_and_expires() {
    let shared = WorkerSharedResources::new(
        1,
        WorkerResources::default(),
        SharedResourceConfig::default(),
    )
    .unwrap();
    shared.bind_worker(nabedra_rt::ids::uuid_v4()).unwrap();
    let leader = SearchLeader::install(&shared, Arc::new(Services::default())).unwrap();
    assert!(Arc::ptr_eq(
        &SearchLeader::of(shared.worker_id().unwrap()).unwrap(),
        &leader
    ));
    let (a, b) = (nabedra_rt::ids::uuid_v4(), nabedra_rt::ids::uuid_v4());
    leader.interest(a, 5_000, 1_000);
    leader.interest(a, 2_000, 1_000);
    leader.interest(b, u64::MAX, 1_000);
    let mut wanted = leader.wanted(4_999);
    wanted.sort();
    let mut both = vec![a, b];
    both.sort();
    assert_eq!(wanted, both);
    assert_eq!(leader.wanted(5_000), vec![b]);
    assert_eq!(leader.wanted(61_000), Vec::<Uuid>::new());
    leader.interest(a, 70_000, 61_000);
    leader.closed(a, ts(9), 123);
    let stranger = nabedra_rt::ids::uuid_v4();
    leader.closed(stranger, ts(9), 123);
    assert_eq!(leader.floor(a), Some((ts(9), 123)));
    assert_eq!(
        leader.floor(stranger),
        None,
        "a range never asked for keeps no floor"
    );
    // The floor outlives a pause of the interest, not an hour without it.
    assert!(leader.wanted(71_000).is_empty());
    assert_eq!(leader.floor(a), Some((ts(9), 123)));
    leader.wanted(70_000 + FORGET.as_millis() as u64);
    assert_eq!(leader.floor(a), None);
    drop(leader);
    assert!(SearchLeader::of(shared.worker_id().unwrap()).is_none());
}

#[test]
fn vs16_c2b_collection_envelopes_carry_only_their_nested_owner() {
    let probe = CollectionProbe {
        eligible: false,
        next: None,
    };
    let continuation = CollectionContinuation(None);
    assert_eq!(probe.heap_bytes().unwrap(), 0);
    assert_eq!(continuation.heap_bytes().unwrap(), 0);
    assert!(probe.fields_attached());
    assert!(continuation.fields_attached());
}

#[test]
fn vs04_c2b_search_leader_replacement_keeps_other_workers_registered() {
    fn worker() -> Arc<WorkerSharedResources> {
        let shared = WorkerSharedResources::new(
            1,
            WorkerResources::default(),
            SharedResourceConfig::default(),
        )
        .unwrap();
        shared.bind_worker(nabedra_rt::ids::uuid_v4()).unwrap();
        shared
    }

    let primary = worker();
    let other = worker();
    let primary_id = primary.worker_id().unwrap();
    let other_id = other.worker_id().unwrap();
    let services = Arc::new(Services::default());
    let first = SearchLeader::install(&primary, services.clone()).unwrap();
    let independent = SearchLeader::install(&other, services.clone()).unwrap();
    let replacement = SearchLeader::install(&primary, services).unwrap();
    assert!(Arc::ptr_eq(&replacement.resources().unwrap(), &primary));
    assert!(Arc::ptr_eq(
        &SearchLeader::of(primary_id).unwrap(),
        &replacement
    ));
    assert!(Arc::ptr_eq(
        &SearchLeader::of(other_id).unwrap(),
        &independent
    ));
    first.uninstall();
    assert!(Arc::ptr_eq(
        &SearchLeader::of(primary_id).unwrap(),
        &replacement
    ));
    replacement.uninstall();
    assert!(SearchLeader::of(primary_id).is_none());
    assert!(Arc::ptr_eq(
        &SearchLeader::of(other_id).unwrap(),
        &independent
    ));
    drop(other);
    assert!(independent.resources().is_none());
    independent.uninstall();
}

#[tokio::test]
async fn vs01_c2b_search_barrier_and_collection_authority_require_a_data_range() {
    let range = Range::new().await;
    assert_eq!(
        range.handle.search_worker(),
        Some(range._pool.identity().worker_id)
    );
    assert_eq!(
        range.handle.collection_authority().await.unwrap(),
        Some(range.authority)
    );
    let group = GroupIdentity {
        group_id: range.catalog_group_id,
        kind: GroupKind::Catalog,
        ..range.group.clone()
    };
    let machine = ParticipantMachine::new(range._pool.group(group).await.unwrap()).unwrap();
    let catalog = ParticipantHandle::new(machine, range.model.clone());
    assert!(
        catalog
            .search_barrier(1, &[1], Confirm::ReadIndex, range.services.as_ref(), far())
            .await
            .is_err()
    );
    assert_eq!(catalog.collection_authority().await.unwrap(), None);
}

#[tokio::test]
async fn vs08_c2b_search_barrier_and_collection_observe_the_copy_state() {
    use crate::oltp::mvcc::store::lineage::SplitChildVisibility;

    let range = Range::new().await;
    for complete in [false, true] {
        range
            .model
            .tamper(move |config| {
                config.split_child = Some(SplitChildVisibility {
                    read_ts: ts(10),
                    complete,
                    published_at: None,
                });
            })
            .await;
        let expected = if complete {
            SearchBarrier::At(range.model.position(range.model.applied()))
        } else {
            SearchBarrier::Unavailable
        };
        assert_eq!(range.barrier(1, &[1]).await, expected);
        assert_eq!(
            range.handle.collection_authority().await.unwrap(),
            complete.then_some(range.authority)
        );
    }
    range
        .model
        .tamper(|config| {
            config.search = None;
            config.split_child = None;
        })
        .await;
    assert_eq!(range.handle.collection_authority().await.unwrap(), None);
}

#[tokio::test]
async fn vs01_c2b_search_handles_validate_stored_config_at_the_metadata_limit() {
    let range = Range::new().await;
    for size in [METADATA_BYTES, METADATA_BYTES + 1] {
        range
            .model
            .write_raw(move |tx| {
                let mut bytes = tx.pinned(CONFIG)?.unwrap().to_vec();
                bytes.resize(size, b' ');
                tx.put(CONFIG, &bytes)
            })
            .await;
        assert_eq!(
            range.handle.barrier_state().await.is_ok(),
            size == METADATA_BYTES
        );
        assert_eq!(
            range.handle.collection_authority().await.is_ok(),
            size == METADATA_BYTES
        );
    }
}

#[tokio::test]
async fn vs01_c2b_barrier_intent_records_honour_the_exact_decode_limit() {
    use crate::oltp::mvcc::MAX_FIXED_COMMAND_BYTES;

    let range = Range::new().await;
    let prepared = range.prepare(1).await;
    for size in [MAX_FIXED_COMMAND_BYTES, MAX_FIXED_COMMAND_BYTES + 1] {
        let bytes =
            serde_json::json!({"txn": prepared.txn, "manifest": prepared.manifest}).to_string();
        range
            .model
            .write_raw(move |tx| {
                let index = tx.first_from(&[INTENT], &[INTENT])?.unwrap().key().to_vec();
                let mut raw = bytes.into_bytes();
                raw.resize(size, b' ');
                tx.put(&index, &raw)
            })
            .await;
        let page = range.handle.intent_page(None).await;
        if size == MAX_FIXED_COMMAND_BYTES {
            assert_eq!(page.unwrap().txns, vec![(prepared.txn, prepared.manifest)]);
        } else {
            assert!(page.is_err());
        }
    }
}

fn continuation(command: &OwnedCommand<ParticipantCommand>) -> &schema::CollectVersions {
    let ParticipantCommand::CollectVersions(command) = command.payload().unwrap() else {
        panic!("expected a collection command")
    };
    command
}

#[tokio::test]
async fn vs16_c2b_collection_handle_admits_only_matching_bounded_page_requests() {
    let range = Range::new().await;
    let command = schema::CollectVersions {
        authority: range.authority,
        table_id: range.table,
        safe_ts: ts(20),
        through: range.model.applied(),
        after: None,
        vector_after: None,
        max_rows: 1,
    };
    let wrong = schema::CollectVersions {
        table_id: Uuid::from_u128(42),
        ..command.clone()
    };
    for bad in [
        wrong.clone(),
        schema::CollectVersions {
            max_rows: 0,
            ..command.clone()
        },
        schema::CollectVersions {
            max_rows: schema::COLLECT_ROWS + 1,
            ..command.clone()
        },
    ] {
        assert!(range.handle.probe_collection(bad).await.is_err());
    }
    assert!(
        range
            .handle
            .wide_collection_command(wrong, 0, digest(0))
            .await
            .is_err()
    );
    assert!(
        range
            .handle
            .wide_collection_command(command.clone(), schema::COLLECT_ROWS + 1, digest(0))
            .await
            .is_err()
    );

    let table_id = range.table;
    range
        .model
        .write_raw(move |tx| {
            let value = serde_json::value::RawValue::from_string("{}".into()).unwrap();
            for id in 0..=i64::from(schema::COLLECT_ROWS) {
                let key = MvccKey::Row {
                    table_id,
                    primary_key: Key::Int64(id),
                };
                row::put_version(
                    tx,
                    &row::logical_key(&key)?,
                    ts(10),
                    &row::Version::plain(Some(&value)),
                )?;
            }
            Ok(())
        })
        .await;
    let result = range
        .handle
        .probe_collection(command.clone())
        .await
        .unwrap();
    assert!(!result.eligible);
    let probe_next = result.next.unwrap();
    assert_eq!(continuation(&probe_next).after, Some(Key::Int64(1)));
    let owner_bytes = crate::protocol::MAX_BODY_BYTES + 4096;
    assert_eq!(probe_next.decode_owner().unwrap().bytes(), owner_bytes);

    let anchor = Key::Int64(i64::from(schema::COLLECT_ROWS));
    let same = hash(b"nabedra/row-collection-cursor/v1\0", &anchor).unwrap();
    let vector_after = Some(schema::CollectionVectorCursor { column: 1, at: 10 });
    let command = schema::CollectVersions {
        after: Some(Key::Int64(0)),
        vector_after,
        ..command
    };
    for (digest, resume) in [(same, vector_after), (digest(0), None)] {
        let wide = range
            .handle
            .wide_collection_command(command.clone(), schema::COLLECT_ROWS, digest)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(continuation(&wide).after, Some(anchor.clone()));
        assert_eq!(continuation(&wide).vector_after, resume);
        assert_eq!(wide.decode_owner().unwrap().bytes(), owner_bytes);
    }

    range
        .model
        .write_raw(move |tx| {
            let value = serde_json::value::RawValue::from_string("{}".into()).unwrap();
            let key = MvccKey::Row {
                table_id,
                primary_key: Key::Int64(0),
            };
            row::put_version(
                tx,
                &row::logical_key(&key)?,
                ts(11),
                &row::Version::plain(Some(&value)),
            )
        })
        .await;
    let result = range
        .handle
        .probe_collection(schema::CollectVersions {
            vector_after: None,
            ..command
        })
        .await
        .unwrap();
    assert!(result.eligible);
    assert!(result.next.is_none());
}
