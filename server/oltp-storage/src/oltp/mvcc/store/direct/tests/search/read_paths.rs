use super::*;
use crate::oltp::mvcc::{
    catalog::{
        CatalogHandle, CatalogSearch, CatalogSearchColumn, CatalogSearchKind, ColumnLife,
        RoutingPage, RoutingRoot, ShardRoute, TableRecord,
    },
    index::{IndexDefinition, IndexPage, IndexPhase, IndexRecord, IndexRoot},
    planner::{NativePlanner, ParticipantResolver, PlannedOperation, ResolveFuture},
    store::{
        LatestRead, ParticipantFuture, ParticipantHandle,
        consensus::{Applied, Consensus, ReadBarrier},
        row,
        scan::{ScanDomain, ScanPage, ScanRecord, ScanRequest},
    },
};
use crate::protocol::{
    Comparison, ComparisonOp, KeyPayload, Operation, Predicate, Query, QueryPayload, Scalar,
    TableDescriptor, Vector,
};
use serde_json::{Value, json};

mod ddl;
mod storage;

#[tokio::test]
async fn vs17_search_row_reads_admit_the_exact_row_and_request_budgets() {
    let mut s = S::new().await;
    let raw = json!({"id": 1});
    let write = s.write(1, None, Some(raw.clone()), Vec::new());
    assert_eq!(s.direct(10, write).await, applied(10));
    let machine = s.f.machine();
    let budget =
        2048 + crate::oltp::mvcc::vector::MAX_SEARCH_COLUMNS * 768 + raw.to_string().len() + 256;
    let latest = machine.clock.max_read_ts();
    let row = machine
        .read_search_row(ts(u64::MAX), s.f.key(1), budget)
        .await
        .unwrap();
    assert!(
        matches!(row.payload().unwrap(), SearchRow::Row { version: Some(at), .. } if *at == ts(10))
    );
    assert_eq!(machine.clock.max_read_ts(), latest);
    assert_eq!(row.decode_owner().unwrap().bytes(), 2 * budget + (64 << 10));
    assert_eq!(
        machine
            .read_search_row(ts(12), s.f.key(1), budget - 1)
            .await
            .unwrap_err()
            .code,
        ErrorCode::LimitExceeded
    );
    assert_eq!(machine.clock.max_read_ts(), Some(ts(12)));

    let limit = crate::oltp::mvcc::MAX_FIXED_COMMAND_BYTES;
    assert!(
        machine
            .read_search_row(ts(20), s.f.key(2), limit)
            .await
            .is_ok()
    );
    assert!(
        machine
            .read_search_row(ts(21), s.f.key(2), limit + 1)
            .await
            .is_err()
    );
    assert_eq!(machine.clock.max_read_ts(), Some(ts(20)));
    assert!(machine.read_search_row(ts(22), s.f.key(2), 0).await.is_ok());
}

#[tokio::test]
async fn vs17_search_row_reads_validate_config_at_the_metadata_limit() {
    let mut s = S::new().await;
    for len in [METADATA_BYTES, METADATA_BYTES + 1] {
        s.tamper(move |tx| {
            let mut raw = tx.pinned(CONFIG)?.unwrap().to_vec();
            raw.resize(len, b' ');
            tx.put(CONFIG, &raw)
        })
        .await;
        let row = s.f.machine().read_search_row(ts(10), s.f.key(1), 0).await;
        assert_eq!(row.is_ok(), len == METADATA_BYTES);
    }
}

#[test]
fn vs18_scan_page_requires_charged_row_and_vector_values() {
    let shared = shared();
    let owner = Arc::new(shared.reserve_scratch(ByteClass::Data, 8 << 10).unwrap());
    for (row_charged, vector_charged) in
        [(true, true), (true, false), (false, true), (false, false)]
    {
        let value: CanonicalJson = serde_json::from_str(r#"{"id":1}"#).unwrap();
        let vector: VectorValue =
            serde_json::from_str(r#"{"kind":"dense","data":"AAAAAAAAAAA="}"#).unwrap();
        if row_charged {
            value.attach_charge(owner.clone()).unwrap();
        }
        if vector_charged {
            vector.attach_charge(owner.clone()).unwrap();
        }
        // Use the capacity of a full scan page so the envelope has room to
        // attach a raw field if the already-charged check is bypassed.
        let mut records = Vec::with_capacity(128);
        records.push(ScanRecord {
            key: MvccKey::Row {
                table_id: Uuid::from_u128(1),
                primary_key: Key::Int64(1),
            },
            version: Some(ts(10)),
            value: Some(value),
            vectors: vec![row::VectorImage {
                column: PLAIN,
                value: vector,
            }],
        });
        let page = ScanPage::Records {
            records: Page::new(records).unwrap(),
            exhausted: true,
        };
        let result = OwnedCommand::new_owned(page, &shared, ByteClass::Data);
        assert_eq!(
            result.is_ok(),
            row_charged && vector_charged,
            "row charged: {row_charged}, vector charged: {vector_charged}"
        );
    }
}

#[tokio::test]
async fn vs18_scan_page_counts_retained_vectors_against_its_byte_limit() {
    let mut s = S::new().await;
    let entries = 1024u32;
    let bytes: Vec<_> = (0..entries)
        .flat_map(u32::to_le_bytes)
        .chain((0..entries).flat_map(|_| 1.0f32.to_le_bytes()))
        .collect();
    let write = s.write(
        1,
        None,
        Some(json!({"id": 1})),
        vec![s.set(SPARSE, s.value(VectorKind::Sparse, &bytes))],
    );
    assert_eq!(s.direct(10, write).await, applied(10));
    let request = |max_bytes| ScanRequest {
        domain: ScanDomain::Rows {
            table_id: s.f.table,
        },
        read_ts: ts(10),
        after: None,
        after_owner: None,
        lower: None,
        upper: None,
        max_items: 1,
        max_bytes,
    };
    let machine = s.f.machine();
    // The row fits in 6 KiB without its vector, which alone uses 8 KiB.
    let error = machine.scan_page(request(6 << 10)).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::LimitExceeded);

    let page = machine.scan_page(request(32 << 10)).await.unwrap();
    let ScanPage::Records { records, .. } = page.payload().unwrap() else {
        panic!("expected a scan page");
    };
    assert_eq!(records.len(), 1);
    let vectors = &records.iter().next().unwrap().vectors;
    assert_eq!(vectors.len(), 1);
    assert_eq!(vectors[0].column, SPARSE);
    assert_eq!(vectors[0].value.to_bytes().unwrap(), bytes);
}

#[tokio::test]
async fn vs18_direct_snapshot_only_returns_requested_vectors_on_a_dedup_miss() {
    let mut s = S::new().await;
    let write = s.write(
        1,
        None,
        Some(json!({"id": 1})),
        vec![s.set(PLAIN, s.dense(1))],
    );
    let commit = s.commit(10, vec![write]);
    assert_eq!(s.f.direct(&commit).await, applied(10));
    let handle = ParticipantHandle::new(s.f.machine().clone(), Arc::new(ReadOnly));
    let barrier = s.f.replica.index - 1;
    let miss = Uuid::from_u128(1);

    for (request_id, include_vectors) in [
        (miss, true),
        (miss, false),
        (commit.request_id, true),
        (commit.request_id, false),
    ] {
        let snapshot = handle
            .direct_snapshot(
                barrier,
                s.f.table,
                Key::Int64(1),
                request_id,
                include_vectors,
            )
            .await
            .unwrap()
            .unwrap();
        let hit = request_id == commit.request_id;
        assert_eq!(snapshot.dedup.unwrap().is_some(), hit);
        let LatestRead::Value { version, value } = snapshot.latest.unwrap() else {
            panic!("expected latest row");
        };
        assert_eq!(version, Some(ts(10)));
        assert_eq!(value.is_none(), hit);

        if include_vectors && !hit {
            assert_eq!(snapshot.vectors.len(), 1);
            assert_eq!(snapshot.vectors[0].column, PLAIN);
            assert_eq!(snapshot.vectors[0].value.to_bytes().unwrap(), [1; 8]);
        } else {
            assert!(
                snapshot.vectors.is_empty(),
                "unexpected vectors, requested: {include_vectors}, dedup hit: {hit}"
            );
        }
    }
}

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

pub(super) struct ReadOnly;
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

async fn catalog_fixture(
    s: &S,
    record: TableRecord,
    routes: Vec<ShardRoute>,
    index: Option<IndexRecord>,
    writable: bool,
) -> CatalogHandle {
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
    let mut next = None;
    let mut values = Vec::new();
    for (page_number, shards) in routes
        .chunks(64)
        .enumerate()
        .rev()
    {
        let page_id = Uuid::from_u128(page_number as u128 + 1);
        let page = RoutingPage {
            shards: Page::new(shards.to_vec()).unwrap(),
            next_page: next,
        };
        values.push((
            MvccKey::CatalogRoutingPage { table_id, page_id },
            serde_json::value::to_raw_value(&page).unwrap(),
        ));
        next = Some(page_id);
    }
    let root = RoutingRoot {
        first_page: next,
        schema_epoch: 1,
        routing_epoch: 1,
    };
    let name = Text::try_from(record.descriptor.name.as_str()).unwrap();
    values.extend([
        (
            MvccKey::CatalogName { name },
            serde_json::value::to_raw_value(&crate::oltp::mvcc::catalog::NameRecord { table_id })
                .unwrap(),
        ),
        (
            MvccKey::CatalogTable { table_id },
            serde_json::value::to_raw_value(&record).unwrap(),
        ),
        (
            MvccKey::CatalogRoutingRoot { table_id },
            serde_json::value::to_raw_value(&root).unwrap(),
        ),
    ]);
    if let Some(index) = index {
        let index_id = index.definition.index_id;
        let page_id = nabedra_rt::ids::uuid_v4();
        let root = IndexRoot {
            first_page: Some(page_id),
            last_page: Some(page_id),
            epoch: 1,
        };
        let page = IndexPage {
            indexes: Page::new(vec![index_id]).unwrap(),
            next_page: None,
        };
        values.extend([
            (
                MvccKey::CatalogIndexesRoot { table_id },
                serde_json::value::to_raw_value(&root).unwrap(),
            ),
            (
                MvccKey::CatalogIndexesPage { table_id, page_id },
                serde_json::value::to_raw_value(&page).unwrap(),
            ),
            (
                MvccKey::CatalogIndex { table_id, index_id },
                serde_json::value::to_raw_value(&index).unwrap(),
            ),
        ]);
    }
    let mut values = values.into_iter().peekable();
    let mut next = 1;
    while values.peek().is_some() {
        let batch = values.by_ref().take(8).collect();
        row::seed_catalog_records_for_test(machine.store(), position(next), ts(2), batch)
            .await
            .unwrap();
        next += 1;
    }
    let consensus: Arc<dyn Consensus<ParticipantCommand, ParticipantReply>> = if writable {
        Arc::new(ddl::TestApply::new(machine.clone(), next))
    } else {
        Arc::new(ReadOnly)
    };
    CatalogHandle::new(Arc::new(ParticipantHandle::new(machine, consensus))).unwrap()
}

fn table_record(s: &S) -> TableRecord {
    let table_id = s.f.table;
    let descriptor = serde_json::from_value(json!({
        "id": table_id, "name": "docs", "key": "id", "format": "parquet",
        "schema": {"id": "int64", "body": "utf8", "tag": "utf8", "v": {"type": "vector", "dim": 2},
            "e": {"type": "vector", "dim": 2}, "s": {"type": "vector", "sparse": true},
            "m": {"type": "list", "item": {"type": "vector", "dim": 1}}},
        "embed": {"e": {"source": "body", "model": "small"}}
    }))
    .unwrap();
    TableRecord {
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
    }
}

fn fixture_route(s: &S) -> ShardRoute {
    ShardRoute {
        group: s.f.group.clone(),
        span: full_span(),
        schema_epoch: 1,
        routing_epoch: 1,
    }
}

async fn planner(s: &S, index: Option<IndexRecord>) -> (CatalogHandle, NativePlanner) {
    let catalog = catalog_fixture(s, table_record(s), vec![fixture_route(s)], index, false).await;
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

    let (catalog, planner) = planner(&s, None).await;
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

    let (catalog, planner) = planner(&s, None).await;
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

#[tokio::test]
async fn vs18_secondary_index_base_lookup_reads_the_pinned_vectors() {
    let mut s = S::new().await;
    let table_id = s.f.table;
    let index_id = Uuid::from_u128(7);
    let index = IndexRecord {
        definition: IndexDefinition {
            index_id,
            table_id,
            name: Text::try_from("by_tag").unwrap(),
            columns: Page::new(vec![Text::try_from("tag").unwrap()]).unwrap(),
            covering: Page::new(Vec::new()).unwrap(),
        },
        phase: IndexPhase::Ready {
            build_id: Uuid::from_u128(8),
            attempt: 1,
            pin: nabedra_oltp_types::types::StoragePin {
                pin_id: Uuid::from_u128(9),
                read_ts: ts(2),
                allocator_epoch: 1,
            },
        },
        schema_epoch: 1,
        routing_epoch: 1,
    };
    let index_key = MvccKey::IndexEntry {
        table_id,
        index_id,
        values: Page::new(vec![IndexValue::Utf8("match".into())]).unwrap(),
        primary_key: Key::Int64(1),
    };
    let row = json!({"id": 1, "body": "same text", "tag": "match"});
    let versions = [(10, None, [1.0f32, 2.0]), (11, Some(10), [3.0, 4.0])];
    for (at, expected, vector) in versions {
        let bytes: Vec<_> = vector.into_iter().flat_map(f32::to_le_bytes).collect();
        let change = s.set(PLAIN, s.value(VectorKind::Dense, &bytes));
        let mut write = s.write(1, expected, Some(row.clone()), vec![change]);
        write.index.push(IndexChange {
            key: index_key.clone(),
            expected_version: expected.map(ts),
            value: Some(s.f.json(json!({
                "base_version": null,
                "cover": {"id": 1, "tag": "match"}
            }))),
        });
        assert_eq!(s.direct(at, write).await, applied(at));
    }

    let (catalog, planner) = planner(&s, Some(index)).await;
    for (at, _, vector) in versions {
        let pin = catalog.snapshot(ts(at), s.f.authority).unwrap();
        let operation = Operation::Collect(QueryPayload {
            table_id,
            query: Query {
                select: Some(vec!["v".to_owned()]),
                filter: Some(Predicate::Comparison(Comparison {
                    op: ComparisonOp::Eq,
                    column: "tag".to_owned(),
                    value: Scalar::Utf8("match".into()),
                })),
                order_by: None,
                limit: None,
            },
        });
        let request = RequestBinding {
            run_id: s.f.authority.run_id,
            request_id: nabedra_rt::ids::uuid_v4(),
            digest: digest(1),
            accepted_context: digest(2),
        };
        let txn = TxnId {
            request_id: request.request_id,
            attempt: 0,
        };
        let owner = Arc::new(
            s.f.shared()
                .reserve_scratch(ByteClass::Data, 1 << 20)
                .unwrap(),
        );
        let PlannedOperation::Read(result) = planner
            .plan(operation, &pin, txn, request, owner, None)
            .await
            .unwrap()
        else {
            panic!("expected a planned read");
        };
        assert_eq!(
            serde_json::from_slice::<Value>(result.as_slice()).unwrap(),
            json!([{"v": Vector::Dense(vector.to_vec())}]),
            "cut {at}"
        );
    }
    let stats = serde_json::to_value(planner.query_statistics()).unwrap();
    assert_eq!(stats["shapes"][0]["plans"]["secondary_index"], 2);
}
