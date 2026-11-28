use super::*;
use crate::oltp::mvcc::{
    catalog::{
        CatalogHandle, CatalogSearch, CatalogSearchColumn, CatalogSearchKind, ColumnLife,
        RoutingPage, RoutingRoot, ShardRoute, TableRecord,
    },
    planner::{NativePlanner, ParticipantResolver, PlannedOperation, ResolveFuture},
    store::{
        ParticipantFuture, ParticipantHandle,
        consensus::{Applied, Consensus, ReadBarrier},
        row::{self, Version},
    },
};
use crate::protocol::{
    Comparison, ComparisonOp, KeyPayload, Operation, Predicate, Query, QueryPayload, Scalar,
    TableDescriptor, Vector,
};
use serde_json::{Value, json};

struct Local(Arc<ParticipantHandle>);

impl ParticipantResolver for Local {
    fn participant<'a>(
        &'a self,
        group: &'a GroupIdentity,
    ) -> ResolveFuture<'a, Arc<ParticipantHandle>> {
        Box::pin(async move {
            assert_eq!(self.0.identity(), group);
            Ok(self.0.clone())
        })
    }

    fn create_data<'a>(
        &'a self,
        _: &'a TableDescriptor,
        _: &'a crate::oltp::mvcc::catalog::PinnedCatalog,
    ) -> ResolveFuture<'a, ShardRoute> {
        unreachable!("the read fixture already has its range")
    }
}

struct ReadOnly;
impl Consensus<ParticipantCommand, ParticipantReply> for ReadOnly {
    fn propose(
        &self,
        _: OwnedCommand<ParticipantCommand>,
    ) -> ParticipantFuture<'_, Applied<ParticipantReply>> {
        unreachable!("the read fixture applies commands before planning its reads")
    }

    fn ensure_linearizable(&self) -> ParticipantFuture<'_, ReadBarrier> {
        Box::pin(async {
            Ok(ReadBarrier {
                applied: position(1),
            })
        })
    }
}

async fn planner(s: &S) -> (CatalogHandle, NativePlanner) {
    let table_id = s.f.table;
    let group = GroupIdentity {
        group_id: s.f.catalog_group_id,
        kind: GroupKind::Catalog,
        ..s.f.group.clone()
    };
    let machine = ParticipantMachine::new(s.f.pool.group(group.clone()).await.unwrap()).unwrap();
    let fence = ParticipantCommand::Fence {
        transition_id: nabedra_rt::ids::uuid_v4(),
        expected: None,
        next: s.f.authority,
        schema_epoch: 1,
        routing_epoch: 1,
        span: full_span(),
        catalog_group_id: group.group_id,
    };
    assert!(matches!(
        apply_at(&machine, s.f.shared(), 0, fence).await,
        ParticipantReply::Fenced(_)
    ));
    let descriptor = serde_json::from_value(json!({
        "id": table_id, "name": "docs", "key": "id", "format": "parquet",
        "schema": {"id": "int64", "body": "utf8", "tag": "utf8", "v": {"type": "vector", "dim": 2},
            "e": {"type": "vector", "dim": 2}, "s": {"type": "vector", "sparse": true},
            "m": {"type": "list", "item": {"type": "vector", "dim": 1}}},
        "embed": {"e": {"source": "body", "model": "small"}}
    }))
    .unwrap();
    let record = TableRecord {
        descriptor,
        schema_epoch: 1,
        routing_epoch: 1,
        lifecycle_id: table_id,
        search: Some(CatalogSearch {
            epoch: 1,
            high: MULTI,
            columns: columns()
                .into_iter()
                .zip(["v", "e", "s", "m"])
                .map(|(definition, name)| CatalogSearchColumn {
                    id: definition.id,
                    name: Text::try_from(name).unwrap(),
                    kind: CatalogSearchKind::Vector(definition),
                    state: ColumnLife::Ready,
                })
                .collect(),
        }),
    };
    let page_id = nabedra_rt::ids::uuid_v4();
    let root = RoutingRoot {
        first_page: Some(page_id),
        schema_epoch: 1,
        routing_epoch: 1,
    };
    let page = RoutingPage {
        shards: Page::new(vec![ShardRoute {
            group: s.f.group.clone(),
            span: full_span(),
            schema_epoch: 1,
            routing_epoch: 1,
        }])
        .unwrap(),
        next_page: None,
    };
    // Seed the pinned catalog metadata the DDL coordinator will publish.
    let values = [
        (
            MvccKey::CatalogTable { table_id },
            serde_json::value::to_raw_value(&record).unwrap(),
        ),
        (
            MvccKey::CatalogRoutingRoot { table_id },
            serde_json::value::to_raw_value(&root).unwrap(),
        ),
        (
            MvccKey::CatalogRoutingPage { table_id, page_id },
            serde_json::value::to_raw_value(&page).unwrap(),
        ),
    ];
    machine
        .store()
        .transaction(
            ApplyMeta {
                position: position(1),
                command_digest: digest(1),
                membership: None,
            },
            BUDGET,
            move |tx| {
                for (key, value) in values {
                    row::put_version(
                        tx,
                        &row::logical_key(&key)?,
                        ts(2),
                        &Version::plain(Some(&value)),
                    )?;
                }
                Ok(Transition::Commit(tx.copy_output(b"")?))
            },
        )
        .await
        .unwrap();
    let catalog = CatalogHandle::new(Arc::new(ParticipantHandle::new(
        machine,
        Arc::new(ReadOnly),
    )))
    .unwrap();
    let data = Arc::new(ParticipantHandle::new(
        s.f.machine().clone(),
        Arc::new(ReadOnly),
    ));
    let planner = NativePlanner::new(catalog.clone(), Arc::new(Local(data)), 4).unwrap();
    (catalog, planner)
}

#[tokio::test]
async fn vs18_queued_get_point_query_and_scan_read_the_pinned_vectors() {
    let mut s = S::new().await;
    let named = |column, kind, bytes: &[u8]| VectorChange {
        column,
        value: Some(VectorValue::new(s.f.shared(), kind, bytes).unwrap()),
    };
    let dense = named(PLAIN, VectorKind::Dense, &[0, 0, 128, 63, 0, 0, 0, 64]);
    let sparse = named(SPARSE, VectorKind::Sparse, &[9, 0, 0, 0, 0, 0, 0, 64]);
    let multi = named(MULTI, VectorKind::Multi, &[]);
    let row = json!({"id":1,"body":"a cat","tag":"first"});
    let write = s.put_row(1, None, row.clone(), vec![dense, sparse, multi]);
    let plan = s.f.queued_plan(9, std::slice::from_ref(&write));
    assert!(matches!(
        s.f.prepare(&plan, vec![write]).await,
        ParticipantReply::PreparedPage { .. }
    ));
    s.f.seal_and_resolve(&plan, 10).await;
    let mut newer = row.clone();
    newer["tag"] = json!("second");
    let write = s.write(
        1,
        Some(10),
        Some(newer.clone()),
        vec![VectorChange {
            column: PLAIN,
            value: None,
        }],
    );
    assert_eq!(s.direct(11, write).await, applied(11));
    let embedded = VectorValue::new(
        s.f.shared(),
        VectorKind::Dense,
        &[0, 0, 64, 64, 0, 0, 128, 64],
    )
    .unwrap();
    let set = SetVector {
        value: embedded,
        ..s.set_vector(1, 11, 10, 12)
    };
    assert_eq!(s.embed(set).await, SearchReply::Set { commit_ts: ts(12) });

    let (catalog, planner) = planner(&s).await;
    let get = Operation::Get(KeyPayload {
        table_id: s.f.table,
        key: Key::Int64(1),
    });
    let query = |filter| {
        Operation::Collect(QueryPayload {
            table_id: s.f.table,
            query: Query {
                select: None,
                filter,
                order_by: None,
                limit: None,
            },
        })
    };
    for (at, mut want) in [(10, row), (12, newer)] {
        let pin = catalog.snapshot(ts(at), s.f.authority).unwrap();
        want["v"] = if at == 10 {
            json!(Vector::Dense(vec![1.0, 2.0]))
        } else {
            Value::Null
        };
        want["s"] = json!(Vector::Sparse {
            indices: vec![9],
            weights: vec![2.0]
        });
        want["m"] = json!(Vector::Multi {
            values: Vec::new(),
            count: 0
        });
        if at == 12 {
            want["e"] = json!(Vector::Dense(vec![3.0, 4.0]));
        }
        let point = query(Some(Predicate::Comparison(Comparison {
            op: ComparisonOp::Eq,
            column: "id".to_owned(),
            value: Scalar::Int64(1),
        })));
        for (op, want) in [
            (get.clone(), want.clone()),
            (point, json!([want.clone()])),
            (query(None), json!([want])),
        ] {
            let request = RequestBinding {
                run_id: s.f.authority.run_id,
                request_id: nabedra_rt::ids::uuid_v4(),
                digest: digest(1),
                accepted_context: digest(2),
            };
            let owner = Arc::new(
                s.f.shared()
                    .reserve_scratch(ByteClass::Data, 1 << 20)
                    .unwrap(),
            );
            let txn = TxnId {
                request_id: request.request_id,
                attempt: 0,
            };
            let PlannedOperation::Read(result) = planner
                .plan(op, &pin, txn, request, owner, None)
                .await
                .unwrap()
            else {
                panic!("expected a planned read")
            };
            assert_eq!(
                serde_json::from_slice::<Value>(result.as_slice()).unwrap(),
                want,
                "cut {at}"
            );
        }
    }
}

/// rv-x2: a change of the source text removes the embedding from the new
/// version only. A read at the embedding's cut still answers it, and a
/// read at the new cut answers no stale vector, on get, point query and scan.
#[tokio::test]
async fn rv_x2_a_changed_source_drops_the_embedding_only_from_the_new_version() {
    let mut s = S::new().await;
    let dense = VectorChange {
        column: PLAIN,
        value: Some(VectorValue::new(s.f.shared(), VectorKind::Dense, &[0, 0, 128, 63, 0, 0, 0, 64]).unwrap()),
    };
    let row = json!({"id":1,"body":"a cat","tag":"first"});
    let write = s.write(1, None, Some(row.clone()), vec![dense]);
    assert_eq!(s.direct(10, write).await, applied(10));
    let embedded = VectorValue::new(s.f.shared(), VectorKind::Dense, &[0, 0, 64, 64, 0, 0, 128, 64]).unwrap();
    let set = SetVector {
        value: embedded,
        ..s.set_vector(1, 10, 10, 12)
    };
    assert_eq!(s.embed(set).await, SearchReply::Set { commit_ts: ts(12) });
    let mut changed = row.clone();
    changed["body"] = json!("a dog");
    let write = s.write(1, Some(12), Some(changed.clone()), Vec::new());
    assert_eq!(s.direct(13, write).await, applied(13));
    assert!(!s.at(1, 13).await.vectors.contains_key(&EMBEDDED));

    let (catalog, planner) = planner(&s).await;
    let get = Operation::Get(KeyPayload {
        table_id: s.f.table,
        key: Key::Int64(1),
    });
    let query = |filter| {
        Operation::Collect(QueryPayload {
            table_id: s.f.table,
            query: Query {
                select: None,
                filter,
                order_by: None,
                limit: None,
            },
        })
    };
    for (at, mut want) in [(12, row), (13, changed)] {
        let pin = catalog.snapshot(ts(at), s.f.authority).unwrap();
        want["v"] = json!(Vector::Dense(vec![1.0, 2.0]));
        want["s"] = Value::Null;
        want["m"] = Value::Null;
        if at == 12 {
            want["e"] = json!(Vector::Dense(vec![3.0, 4.0]));
        }
        let point = query(Some(Predicate::Comparison(Comparison {
            op: ComparisonOp::Eq,
            column: "id".to_owned(),
            value: Scalar::Int64(1),
        })));
        for (op, want) in [
            (get.clone(), want.clone()),
            (point, json!([want.clone()])),
            (query(None), json!([want])),
        ] {
            let request = RequestBinding {
                run_id: s.f.authority.run_id,
                request_id: nabedra_rt::ids::uuid_v4(),
                digest: digest(1),
                accepted_context: digest(2),
            };
            let owner = Arc::new(s.f.shared().reserve_scratch(ByteClass::Data, 1 << 20).unwrap());
            let txn = TxnId {
                request_id: request.request_id,
                attempt: 0,
            };
            let PlannedOperation::Read(result) = planner
                .plan(op, &pin, txn, request, owner, None)
                .await
                .unwrap()
            else {
                panic!("expected a planned read")
            };
            assert_eq!(
                serde_json::from_slice::<Value>(result.as_slice()).unwrap(),
                want,
                "cut {at}"
            );
        }
    }
}
