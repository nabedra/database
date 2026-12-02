use super::*;
use crate::{
    oltp::mvcc::{
        catalog::IntentRef,
        index::build::{IndexAttempt, IndexBackend, IndexCommitOutcome, IndexService},
        store::{
            index::VerifiedIndexAttemptClosed,
            lifecycle::{GuardMode, LifecycleBinding, VerifiedLifecycleGuard},
        },
    },
    protocol::{RowPayload, UpdatePayload, decode_row},
};
use nabedra_oltp_types::types::{MaintenanceOwnerRef, StoragePin};

async fn with_catalog(
    s: S,
    table: TableRecord,
    routes: Vec<ShardRoute>,
    index: Option<IndexRecord>,
) -> Ddl {
    let catalog = catalog_fixture(&s, table, routes, index, true).await;
    let machine = s.f.machine();
    let data = Arc::new(ParticipantHandle::new(
        machine.clone(),
        Arc::new(TestApply::new(machine.clone(), s.f.replica.index)),
    ));
    let planner = NativePlanner::new(catalog.clone(), Arc::new(Local(data.clone())), 4).unwrap();
    Ddl {
        s,
        catalog,
        planner,
        data,
    }
}

fn ready_index(table: Uuid) -> IndexRecord {
    IndexRecord {
        definition: IndexDefinition {
            index_id: Uuid::from_u128(41),
            table_id: table,
            name: Text::try_from("by_tag").unwrap(),
            columns: Page::new(vec![Text::try_from("tag").unwrap()]).unwrap(),
            covering: Page::new(Vec::new()).unwrap(),
        },
        schema_epoch: 1,
        routing_epoch: 1,
        phase: IndexPhase::Ready {
            build_id: Uuid::from_u128(42),
            attempt: 1,
            pin: StoragePin {
                pin_id: Uuid::from_u128(43),
                allocator_epoch: 1,
                read_ts: ts(2),
            },
        },
    }
}

#[tokio::test]
async fn vs18_queued_insert_plans_both_the_row_and_its_ready_index_entry() {
    let s = S::new().await;
    let table = table_record(&s);
    let route = fixture_route(&s);
    let fixture = with_catalog(
        s,
        table.clone(),
        vec![route],
        Some(ready_index(table.descriptor.id)),
    )
    .await;
    let PlannedOperation::Mutation(planned) = fixture
        .plan(Operation::Insert(RowPayload {
            table_id: fixture.table_id(),
            row: decode_row(r#"{"id":1,"tag":"blue","body":"words","v":null,"s":null,"m":null}"#)
                .unwrap(),
        }))
        .await
        .unwrap()
    else {
        panic!("expected insert plan")
    };
    let [participant] = planned.participants.as_slice() else {
        panic!("expected one range")
    };
    assert_eq!(participant.writes.len(), 2);
    assert!(
        participant
            .writes
            .iter()
            .any(|write| write.key == fixture.s.f.key(1)
                && matches!(write.change, Change::PutRow { .. }))
    );
    assert!(participant.writes.iter().any(|write| matches!(
        &write.key, MvccKey::IndexEntry { index_id, primary_key: Key::Int64(1), .. } if *index_id == Uuid::from_u128(41)
    )));
}

#[tokio::test]
async fn vs18_queued_update_preserves_the_old_vector_reference_and_binds_the_row_version() {
    let mut s = S::new().await;
    let write = s.write(
        1,
        None,
        Some(json!({"id":1,"tag":"before"})),
        vec![s.set(PLAIN, s.dense(1))],
    );
    assert_eq!(s.direct(5, write).await, applied(5));
    let table = table_record(&s);
    let route = fixture_route(&s);
    let fixture = with_catalog(s, table, vec![route], None).await;
    let PlannedOperation::Mutation(planned) = fixture
        .plan(Operation::Update(UpdatePayload {
            table_id: fixture.table_id(),
            key: Key::Int64(1),
            values: decode_row(r#"{"tag":"after"}"#).unwrap(),
        }))
        .await
        .unwrap()
    else {
        panic!("expected update plan")
    };
    let [participant] = planned.participants.as_slice() else {
        panic!("expected one range")
    };
    let [write] = participant.writes.as_slice() else {
        panic!("expected one row write")
    };
    assert_eq!(write.key, fixture.s.f.key(1));
    assert_eq!(write.expected_version, Some(ts(5)));
    let Change::PutRow { value, search } = &write.change else {
        panic!("expected search-aware row write")
    };
    let json: Value = serde_json::from_str(value.as_str()).unwrap();
    assert_eq!(json["tag"], "after");
    assert!(search.vectors.iter().all(|change| change.column != PLAIN));
}

#[tokio::test]
async fn vs18_drop_fences_search_staged_before_the_catalog_ever_published_it() {
    let s = S::new().await;
    let route = fixture_route(&s);
    let mut table = table_record(&s);
    table.descriptor = serde_json::from_value(json!({
        "id": s.f.table, "name": "docs", "format": "parquet", "key": "id",
        "schema": {"id":"int64", "body":"utf8", "tag":"utf8"},
    }))
    .unwrap();
    table.search = None;
    let fixture = with_catalog(s, table, vec![route], None).await;
    let before = fixture.data.search_probe().await.unwrap().unwrap();
    assert!(!before.columns.is_empty());
    let PlannedOperation::Mutation(plan) = fixture
        .plan(Operation::Drop(TablePayload {
            table_id: fixture.table_id(),
        }))
        .await
        .unwrap()
    else {
        panic!("expected a drop plan")
    };
    assert_eq!(plan.participants[0].writes.len(), 3);
    let after = fixture.data.search_probe().await.unwrap().unwrap();
    assert!(after.epoch > before.epoch);
    assert!(after.columns.is_empty());
}

#[tokio::test]
async fn vs18_search_status_keeps_the_complete_unavailable_range_inventory() {
    let s = S::new().await;
    let table = table_record(&s);
    let route = fixture_route(&s);
    let count = 1800u128;
    let routes: Vec<_> = (0..count)
        .map(|row| ShardRoute {
            span: KeySpan {
                start: (row > 0).then_some(Key::Int64(row as i64)),
                end: (row + 1 < count).then_some(Key::Int64(row as i64 + 1)),
            },
            group: GroupIdentity {
                group_id: Uuid::from_u128(100 + row),
                kind: GroupKind::Data {
                    table_id: s.f.table,
                    shard_id: Uuid::from_u128(2000 + row),
                },
                ..route.group.clone()
            },
            ..route.clone()
        })
        .collect();
    let expected: Vec<_> = routes.iter().map(|route| route.group.group_id).collect();
    let fixture = with_catalog(s, table, routes, None).await;
    let PlannedOperation::Read(status) = fixture
        .plan(Operation::SearchStatus(TablePayload {
            table_id: fixture.table_id(),
        }))
        .await
        .unwrap()
    else {
        panic!("expected status")
    };
    let status: Value = serde_json::from_slice(status.as_slice()).unwrap();
    assert_eq!(status["unavailable_ranges"], json!(expected));
}

#[tokio::test]
async fn vs18_catalog_creation_plans_the_name_table_and_initial_route() {
    let s = S::new().await;
    let table = table_record(&s);
    let route = fixture_route(&s);
    let fixture = with_catalog(s, table.clone(), vec![route.clone()], None).await;
    let (txn, request, _) = fixture.request();
    let guard = VerifiedLifecycleGuard::model_for_test(
        LifecycleBinding {
            guard_id: Uuid::from_u128(44),
            catalog_group_id: fixture.s.f.catalog_group_id,
            table_id: fixture.table_id(),
            lifecycle_version: None,
            schema_epoch: 1,
            txn,
            request,
            read_ts: ts(8),
            authority: fixture.s.f.authority,
        },
        GuardMode::Exclusive,
    );
    let page_id = Uuid::from_u128(45);
    let writes = fixture
        .catalog
        .create_writes(table.descriptor, route, page_id, &guard, table.search)
        .unwrap();
    assert_eq!(writes.len(), 4);
    let keys: Vec<_> = writes.iter().map(|write| write.key.clone()).collect();
    let table_id = fixture.table_id();
    assert_eq!(
        keys,
        [
            MvccKey::CatalogName {
                name: Text::try_from("docs").unwrap()
            },
            MvccKey::CatalogTable { table_id },
            MvccKey::CatalogRoutingRoot { table_id },
            MvccKey::CatalogRoutingPage { table_id, page_id },
        ]
    );
    assert!(writes.iter().all(|write| write.expected_version.is_none() && matches!(write.change, Change::Put(_))));
}

struct RepairUnavailable {
    planner: NativePlanner,
}

impl IndexBackend for RepairUnavailable {
    fn planner(&self) -> &NativePlanner {
        &self.planner
    }
    fn repair_search_ddl(&self, _: Uuid) -> ResolveFuture<'_, ()> {
        Box::pin(async {
            Err(crate::oltp::failure(
                ErrorCode::StorageUnavailable,
                "repair unavailable for test",
            ))
        })
    }
    fn begin(
        &self,
        _: Uuid,
        _: Digest,
        _: MaintenanceOwnerRef,
        _: Option<Uuid>,
    ) -> ResolveFuture<'_, IndexAttempt> {
        unreachable!("no metadata transaction can begin")
    }
    fn commit(&self, _: IndexAttempt, _: MutationPlan) -> ResolveFuture<'_, IndexCommitOutcome> {
        unreachable!("no metadata transaction can commit")
    }
    fn source_pin(
        &self,
        _: Authority,
        _: MaintenanceOwnerRef,
    ) -> ResolveFuture<'_, (StoragePin, PinnedCatalog)> {
        unreachable!("a repair failure forbids a new pin")
    }
    fn refresh(&self, _: Uuid, _: Key, _: Uuid) -> ResolveFuture<'_, ()> {
        unreachable!("a repair failure forbids refreshing a row")
    }
    fn close_source(&self, _: Authority, _: VerifiedIndexAttemptClosed) -> ResolveFuture<'_, ()> {
        unreachable!("a repair failure leaves the existing source alone")
    }
    fn help(&self, _: IntentRef) -> ResolveFuture<'_, ()> {
        unreachable!()
    }
    fn help_lifecycle(&self, _: LifecycleBinding) -> ResolveFuture<'_, ()> {
        unreachable!()
    }
    fn fail(
        &self,
        _: IndexAttempt,
        _: Vec<VerifiedLifecycleGuard>,
        _: Option<LifecycleBinding>,
        _: ProtocolError,
    ) -> ResolveFuture<'_, ()> {
        unreachable!("no attempt started")
    }
}

#[tokio::test]
async fn vs18_index_service_rejects_ready_restarts_and_propagates_retirement_repair_failure() {
    let s = S::new().await;
    let index = ready_index(s.f.table);
    let (catalog, planner) = planner(&s, Some(index.clone())).await;
    let service = IndexService::new(Arc::new(RepairUnavailable { planner }));
    let error = service.restart(&index, 2).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::ValidationError);
    let error = service.retire(&index).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::StorageUnavailable);
    assert_eq!(error.message, "repair unavailable for test");
    drop(catalog);
}
