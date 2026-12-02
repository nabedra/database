//! Catalog planning through the real lifecycle guard and storage handle.
use super::*;
use crate::oltp::mvcc::{
    catalog::PinnedCatalog,
    planner::{
        MutationPlan, PlanError,
        search_ddl::{EmbedModelDimensions, RangeReadiness, SearchReadiness},
    },
    store::{consensus::AppliedReplyProof, embed::EmbedCounts, search::SearchProbe},
};
use crate::protocol::{
    AddColumnPayload, AddFullTextPayload, ColumnPayload, ColumnType, Embed, FullTextPayload,
    TablePayload,
};
use std::{collections::VecDeque, sync::Mutex};

pub(super) struct TestApply {
    machine: ParticipantMachine,
    next: AtomicU64,
}
impl TestApply {
    pub(super) fn new(machine: ParticipantMachine, next: u64) -> Self {
        Self {
            machine,
            next: AtomicU64::new(next),
        }
    }
}

struct ReplyProof(AppliedPosition, ParticipantReply, Arc<ScratchLease>);
impl AppliedReplyProof<ParticipantReply> for ReplyProof {
    fn into_parts(self) -> (AppliedPosition, ParticipantReply, Arc<ScratchLease>) {
        (self.0, self.1, self.2)
    }
}
impl Consensus<ParticipantCommand, ParticipantReply> for TestApply {
    fn propose(
        &self,
        command: OwnedCommand<ParticipantCommand>,
    ) -> ParticipantFuture<'_, Applied<ParticipantReply>> {
        Box::pin(async move {
            let at = position(self.next.fetch_add(1, AtomicOrdering::Relaxed));
            let owner = command.decode_owner()?;
            let command_digest = nabedra_oltp_types::owned::serialized_digest(&command)?;
            let raw = self
                .machine
                .apply(
                    ApplyMeta {
                        position: at,
                        command_digest,
                        membership: None,
                    },
                    command,
                )
                .await?;
            let reply = serde_json::from_slice(raw.as_slice()).unwrap();
            Ok(Applied::from_proof(ReplyProof(at, reply, owner)))
        })
    }
    fn ensure_linearizable(&self) -> ParticipantFuture<'_, ReadBarrier> {
        Box::pin(async {
            Ok(ReadBarrier {
                applied: position(self.next.load(AtomicOrdering::Relaxed) - 1),
            })
        })
    }
}

struct Participants(Vec<Arc<ParticipantHandle>>);
impl ParticipantResolver for Participants {
    fn participant<'a>(
        &'a self,
        group: &'a GroupIdentity,
    ) -> ResolveFuture<'a, Arc<ParticipantHandle>> {
        Box::pin(async move {
            Ok(self
                .0
                .iter()
                .find(|handle| handle.identity() == group)
                .unwrap()
                .clone())
        })
    }
    fn create_data<'a>(
        &'a self,
        _: &'a TableDescriptor,
        _: &'a PinnedCatalog,
    ) -> ResolveFuture<'a, ShardRoute> {
        unreachable!("these DDL cases operate on existing tables")
    }
}

struct Models(BTreeMap<String, u32>);
impl EmbedModelDimensions for Models {
    fn dimensions(&self) -> ResolveFuture<'_, BTreeMap<String, u32>> {
        Box::pin(async { Ok(self.0.clone()) })
    }
}

struct Readiness(Vec<RangeReadiness>);
impl SearchReadiness for Readiness {
    fn readiness(&self, _: Uuid) -> ResolveFuture<'_, Vec<RangeReadiness>> {
        Box::pin(async { Ok(self.0.clone()) })
    }
    fn embedding_counts<'a>(
        &'a self,
        _: &'a GroupIdentity,
        _: u64,
        _: &'a [ColumnId],
    ) -> ResolveFuture<'a, BTreeMap<ColumnId, EmbedCounts>> {
        Box::pin(async { Ok(BTreeMap::new()) })
    }
}

struct Ddl {
    s: S,
    catalog: CatalogHandle,
    planner: NativePlanner,
    data: Arc<ParticipantHandle>,
}
impl Ddl {
    async fn new(mut s: S, edit: impl FnOnce(&mut TableRecord)) -> Self {
        let mut table = table_record(&s);
        edit(&mut table);
        let template = table
            .search
            .as_ref()
            .unwrap()
            .template(Some(table.lifecycle_id));
        let reply =
            s.f.submit(ParticipantCommand::SearchFence(SearchFence {
                authority: s.f.authority,
                table_id: s.f.table,
                epoch: 1,
                expected_epoch: Some(0),
                lifecycle: template.lifecycle,
                columns: template.columns,
                serving: template.serving,
                text: template.text,
                names: template.names,
            }))
            .await;
        assert!(
            matches!(
                reply,
                ParticipantReply::Search(SearchReply::Fenced { epoch: 1, .. })
            ),
            "{reply:?}"
        );
        let catalog = catalog_fixture(&s, table, vec![fixture_route(&s)], None, true).await;
        let data = Arc::new(ParticipantHandle::new(
            s.f.machine().clone(),
            Arc::new(TestApply::new(s.f.machine().clone(), s.f.replica.index)),
        ));
        let planner =
            NativePlanner::new(catalog.clone(), Arc::new(Local(data.clone())), 4).unwrap();
        Self {
            s,
            catalog,
            planner,
            data,
        }
    }
    fn table_id(&self) -> Uuid {
        self.s.f.table
    }
    fn pin(&self) -> PinnedCatalog {
        self.catalog.snapshot(ts(8), self.s.f.authority).unwrap()
    }
    fn request(&self) -> (TxnId, RequestBinding, Arc<ScratchLease>) {
        let request = RequestBinding {
            run_id: self.s.f.authority.run_id,
            request_id: nabedra_rt::ids::uuid_v4(),
            digest: digest(1),
            accepted_context: digest(2),
        };
        let txn = TxnId {
            request_id: request.request_id,
            attempt: 0,
        };
        let owner = Arc::new(
            self.s
                .f
                .shared()
                .reserve_scratch(ByteClass::Data, 1 << 20)
                .unwrap(),
        );
        (txn, request, owner)
    }
    async fn plan(&self, operation: Operation) -> Result<PlannedOperation, PlanError> {
        let (txn, request, owner) = self.request();
        self.planner
            .plan(operation, &self.pin(), txn, request, owner, None)
            .await
    }
    async fn publish(&self, column: ColumnId) -> Result<MutationPlan, PlanError> {
        let (txn, request, owner) = self.request();
        self.planner
            .plan_search_publish(&self.pin(), txn, request, self.table_id(), column, owner)
            .await
    }
}

fn record(plan: &MutationPlan) -> TableRecord {
    let [catalog] = plan.participants.as_slice() else {
        panic!("expected one Catalog write")
    };
    let [write] = catalog.writes.as_slice() else {
        panic!("expected one TableRecord")
    };
    let Change::Put(value) = &write.change else {
        panic!("expected a TableRecord write")
    };
    assert_eq!(write.expected_version, Some(ts(2)));
    serde_json::from_str(value.as_str()).unwrap()
}

fn protocol_error(error: PlanError) -> ProtocolError {
    match error {
        PlanError::Protocol(error) => error,
        PlanError::Guarded { cause, .. } => protocol_error(*cause),
        other => panic!("{other:?}"),
    }
}

fn set_building(table: &mut TableRecord, column: &str) {
    table
        .search
        .as_mut()
        .unwrap()
        .columns
        .iter_mut()
        .find(|c| c.name.as_str() == column)
        .unwrap()
        .state = ColumnLife::Building;
}

fn add_vector(table_id: Uuid, model: Option<&str>) -> Operation {
    Operation::AddColumn(AddColumnPayload {
        table_id,
        name: "fresh".into(),
        r#type: ColumnType::Vector(3),
        embed: model.map(|model| Embed {
            source: "body".into(),
            model: model.into(),
        }),
    })
}

#[tokio::test]
async fn vs14_c2b_ddl_plans_vector_and_full_text_add_and_drop() {
    for action in 0..4 {
        let fixture = Ddl::new(S::plain(Some(&FaultFs::new())).await, |table| {
            if action == 3 {
                table
                    .descriptor
                    .search
                    .full_text
                    .insert("tag".into(), "english".into());
                table.search = Some(
                    table
                        .search
                        .as_ref()
                        .unwrap()
                        .add_text("tag", "english", ColumnLife::Ready)
                        .unwrap(),
                );
            }
        })
        .await;
        let table_id = fixture.table_id();
        let op = match action {
            0 => add_vector(table_id, None),
            1 => Operation::DropColumn(ColumnPayload {
                table_id,
                name: "v".into(),
            }),
            2 => Operation::AddFullText(AddFullTextPayload {
                table_id,
                column: "body".into(),
                language: "english".into(),
            }),
            _ => Operation::DropFullText(FullTextPayload {
                table_id,
                column: "tag".into(),
            }),
        };
        let PlannedOperation::Mutation(plan) = fixture.plan(op).await.unwrap() else {
            panic!("expected DDL mutation")
        };
        let record = record(&plan);
        let search = record.search.unwrap();
        match action {
            0 => {
                assert_eq!(record.descriptor.schema["fresh"], ColumnType::Vector(3));
                assert_eq!(
                    search.named("fresh", false).unwrap().state,
                    ColumnLife::Building
                );
            }
            1 => {
                assert!(!record.descriptor.schema.contains_key("v"));
                assert!(search.named("v", false).is_none());
            }
            2 => {
                assert_eq!(record.descriptor.search.full_text["body"], "english");
                assert_eq!(
                    search.named("body", true).unwrap().state,
                    ColumnLife::Building
                );
            }
            _ => {
                assert!(!record.descriptor.search.full_text.contains_key("tag"));
                assert!(search.named("tag", true).is_none());
            }
        }
        let schema = fixture.data.search_probe().await.unwrap().unwrap();
        assert_eq!(search.epoch, 2);
        assert_eq!(schema.epoch, search.epoch);
        assert_eq!(schema.fenced_columns(), search.schema().fenced_columns());
    }
}

#[tokio::test]
async fn vs14_c2b_ddl_validates_only_the_new_embedding_binding() {
    for (registry, model, expected) in [
        (
            None,
            Some("fresh_model"),
            Some(ErrorCode::SearchUnavailable),
        ),
        (
            Some(4),
            Some("fresh_model"),
            Some(ErrorCode::ValidationError),
        ),
        (Some(3), Some("fresh_model"), None),
        (Some(3), None, None),
    ] {
        let fixture = Ddl::new(S::plain(Some(&FaultFs::new())).await, |_| {}).await;
        if let Some(dim) = registry {
            let dims = BTreeMap::from([("fresh_model".into(), dim), ("small".into(), 9)]);
            fixture
                .planner
                .set_embed_models(Arc::new(Models(dims)))
                .unwrap();
            assert_eq!(
                fixture
                    .planner
                    .set_embed_models(Arc::new(Models(BTreeMap::new())))
                    .unwrap_err()
                    .code,
                ErrorCode::Conflict
            );
        }
        let actual = fixture.plan(add_vector(fixture.table_id(), model)).await;
        if let Some(expected) = expected {
            let Err(error) = actual else {
                panic!("the binding should have been rejected")
            };
            assert_eq!(protocol_error(error).code, expected);
        } else {
            let PlannedOperation::Mutation(plan) = actual.unwrap() else {
                panic!("expected DDL mutation")
            };
            assert_eq!(
                record(&plan)
                    .descriptor
                    .search
                    .embed
                    .get("fresh")
                    .map(|binding| binding.model.as_str()),
                model,
            );
        }
    }
}

#[tokio::test]
async fn vs14_c2b_ddl_build_sweep_and_publication_use_the_current_incarnation() {
    for (column, name, ready, permitted) in [
        (PLAIN, "v", false, false),
        (PLAIN, "v", true, true),
        (EMBEDDED, "e", true, false),
    ] {
        let fixture = Ddl::new(S::plain(Some(&FaultFs::new())).await, |table| {
            set_building(table, name)
        })
        .await;
        let group_id = fixture.data.identity().group_id;
        let building = fixture
            .planner
            .search_building(&fixture.pin(), fixture.table_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(building.building, vec![column]);
        assert_eq!(building.groups, vec![group_id]);

        let reports = vec![RangeReadiness {
            group_id,
            ready: if ready { vec![column] } else { vec![MULTI] },
            lag_ms: Some(17),
        }];
        fixture
            .planner
            .set_search_readiness(Arc::new(Readiness(reports)))
            .unwrap();
        assert_eq!(
            fixture
                .planner
                .set_search_readiness(Arc::new(Readiness(Vec::new())))
                .unwrap_err()
                .code,
            ErrorCode::Conflict
        );
        let result = fixture.publish(column).await;
        if permitted {
            let plan = result.unwrap();
            let record = record(&plan);
            let search = record.search.unwrap();
            assert_eq!(search.named(name, false).unwrap().state, ColumnLife::Ready);
            assert!(
                fixture
                    .data
                    .search_probe()
                    .await
                    .unwrap()
                    .unwrap()
                    .serving
                    .contains(&column)
            );
        } else {
            let Err(error) = result else {
                panic!("the column should remain Building")
            };
            let error = protocol_error(error);
            assert_eq!(error.code, ErrorCode::Conflict);
            let detail = if ready {
                "backfilling"
            } else {
                "no ready replica"
            };
            assert!(error.message.contains(detail), "{error:?}");
            assert_eq!(fixture.data.search_probe().await.unwrap().unwrap().epoch, 1);
        }
    }
}

#[tokio::test]
async fn vs14_c2b_ddl_status_reports_only_ready_current_range_and_column() {
    let fixture = Ddl::new(S::plain(Some(&FaultFs::new())).await, |table| {
        set_building(table, "e")
    })
    .await;
    let group_id = fixture.data.identity().group_id;
    let op = Operation::SearchStatus(TablePayload {
        table_id: fixture.table_id(),
    });
    let status = |bytes: ChargedBytes| serde_json::from_slice::<Value>(bytes.as_slice()).unwrap();
    let PlannedOperation::Read(result) = fixture.plan(op.clone()).await.unwrap() else {
        panic!("expected status")
    };
    assert_eq!(status(result)["unavailable_ranges"], json!([group_id]));
    fixture
        .planner
        .set_search_readiness(Arc::new(Readiness(vec![
            RangeReadiness {
                group_id: Uuid::from_u128(9),
                ready: vec![PLAIN, EMBEDDED],
                lag_ms: Some(2),
            },
            RangeReadiness {
                group_id,
                ready: vec![PLAIN],
                lag_ms: Some(17),
            },
        ])))
        .unwrap();
    let PlannedOperation::Read(result) = fixture.plan(op).await.unwrap() else {
        panic!("expected status")
    };
    let result = status(result);
    assert!(result.get("unavailable_ranges").is_none());
    assert_eq!(result["columns"]["v"]["lag_ms"], 17);
    assert_eq!(result["columns"]["e"]["lag_ms"], Value::Null);
    assert_eq!(result["columns"]["e"]["state"], "building");
}

#[tokio::test]
async fn vs14_c2b_index_lifecycle_fences_search_ranges_before_returning() {
    let fixture = Ddl::new(S::plain(Some(&FaultFs::new())).await, |_| {}).await;
    let lifecycle = Uuid::from_u128(76);
    let record = fixture
        .planner
        .fence_index_source(&fixture.pin(), fixture.table_id(), lifecycle)
        .await
        .unwrap();
    assert_eq!(record.lifecycle_id, lifecycle);
    let probe = fixture.data.search_lifecycle_probe().await.unwrap();
    assert_eq!(probe.lifecycle, Some(lifecycle));
    assert_eq!(probe.schema.unwrap().epoch, record.search.unwrap().epoch);
}

/// Applies a run fence between the handle's authority read and the first
/// `moves` search proposals, using the same log as the search fence.
struct MovingAuthority {
    inner: ParticipantHandle,
    initial: Authority,
    moves: u64,
    proposals: AtomicU64,
}

impl Consensus<ParticipantCommand, ParticipantReply> for MovingAuthority {
    fn propose(
        &self,
        command: OwnedCommand<ParticipantCommand>,
    ) -> ParticipantFuture<'_, Applied<ParticipantReply>> {
        Box::pin(async move {
            let attempt = self.proposals.fetch_add(1, AtomicOrdering::Relaxed);
            assert!(attempt < 3, "search fence made a fourth proposal");
            let ParticipantCommand::SearchFence(fence) = command.payload()? else {
                panic!("expected a search fence");
            };
            let current = Authority {
                owner_term: self.initial.owner_term + attempt,
                ..self.initial
            };
            assert_eq!(
                fence.authority, current,
                "proposal must use refreshed authority"
            );
            if attempt < self.moves {
                let next = Authority {
                    owner_term: current.owner_term + 1,
                    ..current
                };
                self.inner
                    .fence_current(Uuid::from_u128(u128::from(attempt + 1)), current, next)
                    .await?;
            }
            self.inner.propose(command).await
        })
    }

    fn ensure_linearizable(&self) -> ParticipantFuture<'_, ReadBarrier> {
        self.inner.local_consensus().ensure_linearizable()
    }
}

async fn search_fence_with_moving_authority(moves: u64) -> SearchReply {
    let s = S::plain(Some(&FaultFs::new())).await;
    let machine = s.f.machine();
    let consensus = Arc::new(MovingAuthority {
        inner: ParticipantHandle::new(
            machine.clone(),
            Arc::new(TestApply::new(machine.clone(), s.f.replica.index)),
        ),
        initial: s.f.authority,
        moves,
        proposals: AtomicU64::new(0),
    });
    let handle = ParticipantHandle::new(machine.clone(), consensus.clone());
    let ParticipantCommand::SearchFence(mut fence) = s.fence_command(1, columns()) else {
        unreachable!();
    };
    fence.authority.owner_term = 0;
    let reply = handle.search_fence(fence).await.unwrap();
    assert_eq!(consensus.proposals.load(AtomicOrdering::Relaxed), 3);
    reply
}

#[tokio::test]
async fn vs14_search_fence_refreshes_authority_and_succeeds_on_third_attempt() {
    assert!(matches!(
        search_fence_with_moving_authority(2).await,
        SearchReply::Fenced { epoch: 1, .. }
    ));
}

#[tokio::test]
async fn vs14_search_fence_returns_stale_authority_after_three_attempts() {
    assert!(matches!(
        search_fence_with_moving_authority(3).await,
        SearchReply::Rejected(Fault::StaleAuthority)
    ));
}

struct Script {
    probes: Mutex<VecDeque<SearchProbe>>,
    refuse_fence: bool,
}
impl Script {
    fn new(probes: Vec<SearchProbe>, refuse_fence: bool) -> Arc<Self> {
        Arc::new(Self {
            probes: Mutex::new(probes.into()),
            refuse_fence,
        })
    }
}
impl Consensus<ParticipantCommand, ParticipantReply> for Script {
    fn propose(
        &self,
        command: OwnedCommand<ParticipantCommand>,
    ) -> ParticipantFuture<'_, Applied<ParticipantReply>> {
        Box::pin(async move {
            let ParticipantCommand::SearchFence(fence) = command.payload()? else {
                panic!("data fixture received another command");
            };
            let reply = if fence.expected_epoch.is_none() {
                SearchReply::Schema(Box::new(
                    self.probes
                        .lock()
                        .unwrap()
                        .pop_front()
                        .expect("unexpected extra search probe"),
                ))
            } else {
                assert!(self.refuse_fence, "unexpected search fence");
                SearchReply::Rejected(Fault::Conflict)
            };
            Ok(Applied::from_proof(ReplyProof(
                position(1),
                ParticipantReply::Search(reply),
                command.decode_owner()?,
            )))
        })
    }
    fn ensure_linearizable(&self) -> ParticipantFuture<'_, ReadBarrier> {
        Box::pin(async {
            Ok(ReadBarrier {
                applied: position(1),
            })
        })
    }
}

async fn scripted_fixture(s: S, scripts: &[Arc<Script>]) -> Ddl {
    let mut handles = Vec::new();
    let mut routes = Vec::new();
    for (index, script) in scripts.iter().enumerate() {
        let mut route = fixture_route(&s);
        let machine = if index == 0 {
            s.f.machine().clone()
        } else {
            route.group.group_id = Uuid::from_u128(100 + index as u128);
            route.group.kind = GroupKind::Data {
                table_id: s.f.table,
                shard_id: Uuid::from_u128(200 + index as u128),
            };
            let machine =
                ParticipantMachine::new(s.f.pool.group(route.group.clone()).await.unwrap())
                    .unwrap();
            let ParticipantCommand::Fence {
                catalog_group_id,
                next,
                ..
            } = s.f.first_fence.clone()
            else {
                unreachable!()
            };
            let reply = apply_at(
                &machine,
                s.f.shared(),
                0,
                ParticipantCommand::Fence {
                    transition_id: Uuid::from_u128(index as u128),
                    expected: None,
                    next,
                    schema_epoch: 1,
                    routing_epoch: 1,
                    span: full_span(),
                    catalog_group_id,
                },
            )
            .await;
            assert!(matches!(reply, ParticipantReply::Fenced(_)));
            machine
        };
        routes.push(route);
        handles.push(Arc::new(ParticipantHandle::new(machine, script.clone())));
    }
    let catalog = catalog_fixture(&s, table_record(&s), routes, None, true).await;
    let data = handles[0].clone();
    let planner = NativePlanner::new(catalog.clone(), Arc::new(Participants(handles)), 4).unwrap();
    Ddl {
        s,
        catalog,
        planner,
        data,
    }
}

fn probe(s: &S, epoch: u64, lifecycle: Option<Uuid>) -> SearchProbe {
    let mut schema = table_record(s).search.unwrap().schema();
    schema.epoch = epoch;
    SearchProbe {
        schema: Some(schema),
        lifecycle,
        unfinished_backfill: Vec::new(),
    }
}

#[tokio::test]
async fn vs14_c2b_repair_detection_reprobes_ambiguity_and_requires_a_lifecycle() {
    use crate::oltp::mvcc::planner::search_ddl::FENCE_TRIES;

    for (epoch, lifecycle, expected) in [
        (1, Some(Uuid::from_u128(2)), Ok(None)),
        (9, Some(Uuid::from_u128(2)), Ok(Some(9))),
        (9, None, Err(ErrorCode::Conflict)),
    ] {
        let s = S::new().await;
        let script = Script::new(vec![probe(&s, epoch, lifecycle)], false);
        let fixture = scripted_fixture(s, &[script]).await;
        let result = fixture
            .planner
            .search_repair_epoch(&fixture.pin(), fixture.table_id())
            .await;
        assert_eq!(result.map_err(|error| protocol_error(error).code), expected);
    }

    for resolves in [true, false] {
        let s = S::new().await;
        let a = probe(&s, 9, Some(Uuid::from_u128(2)));
        let b = probe(&s, 9, Some(Uuid::from_u128(3)));
        let tries = FENCE_TRIES as usize;
        let left = Script::new(vec![a.clone(); tries], false);
        let right = Script::new(if resolves { vec![b, a] } else { vec![b; tries] }, false);
        let fixture = scripted_fixture(s, &[left, right]).await;
        let result = fixture
            .planner
            .search_repair_epoch(&fixture.pin(), fixture.table_id())
            .await;
        if resolves {
            assert_eq!(result.unwrap(), Some(9));
        } else {
            assert!(
                protocol_error(result.unwrap_err())
                    .message
                    .contains("different search lifecycles")
            );
        }
    }
}

#[tokio::test]
async fn vs14_c2b_repair_plan_distinguishes_drop_ambiguity_and_overtaking() {
    use crate::oltp::mvcc::planner::search_ddl::FENCE_TRIES;

    for case in ["drop", "resolved", "ambiguous", "overtaken"] {
        let s = S::new().await;
        let a = probe(&s, 9, Some(Uuid::from_u128(2)));
        let b = probe(&s, 9, Some(Uuid::from_u128(3)));
        let old = probe(&s, 1, Some(s.f.table));
        let tries = FENCE_TRIES as usize;
        let scripts = match case {
            "drop" => vec![Script::new(vec![probe(&s, 9, None)], false)],
            "resolved" => vec![
                Script::new(vec![a.clone(); 2], false),
                Script::new(vec![b, a], false),
            ],
            "ambiguous" => vec![
                Script::new(vec![a; tries], false),
                Script::new(vec![b; tries], false),
            ],
            _ => vec![
                Script::new(vec![a; tries], false),
                Script::new(vec![old; 2 * tries], true),
            ],
        };
        let fixture = scripted_fixture(s, &scripts).await;
        let (txn, request, owner) = fixture.request();
        let result = fixture
            .planner
            .plan_search_repair(&fixture.pin(), txn, request, fixture.table_id(), owner)
            .await;
        if case == "resolved" {
            let record = record(&result.unwrap());
            assert_eq!(record.lifecycle_id, Uuid::from_u128(2));
            assert_eq!(record.search.unwrap().epoch, 9);
        } else {
            let Err(error) = result else {
                panic!("expected {case} repair to stop")
            };
            let error = protocol_error(error);
            let detail = match case {
                "drop" => "interrupted table.drop",
                "ambiguous" => "different search lifecycles",
                _ => "during recovery",
            };
            assert_eq!(error.code, ErrorCode::Conflict);
            assert!(error.message.contains(detail), "{case}: {error:?}");
        }
        for script in scripts {
            assert!(script.probes.lock().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn vs14_c2b_ddl_build_sweep_accepts_a_full_routing_budget() {
    let s = S::new().await;
    let limit = 1 << 16;
    let mut table = table_record(&s);
    set_building(&mut table, "v");
    let routes = vec![fixture_route(&s); limit];
    let catalog = catalog_fixture(&s, table, routes, None, false).await;
    let planner =
        NativePlanner::new(catalog.clone(), Arc::new(Participants(Vec::new())), 4).unwrap();
    let pin = catalog.snapshot(ts(8), s.f.authority).unwrap();
    let building = planner
        .search_building(&pin, s.f.table)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(building.groups.len(), limit);
}

mod planner_checks;
