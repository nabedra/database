use super::*;
use crate::{
    oltp::{
        mvcc::store::{
            ParticipantCommand, ParticipantMachine, ParticipantReply,
            consensus::{Applied, Consensus, ConsensusFuture, ReadBarrier},
            row::seed_catalog_records_for_test,
        },
        pool::{ApplyMeta, ByteClass, GroupStore},
    },
    oltp_replication::authority::control::tests::{Directory, Fixture, identities},
};
use nabedra_oltp_types::{
    owned::{OwnedCommand, serialized_digest},
    types::{Authority, Page},
};
use serde_json::{json, value::to_raw_value};
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};

fn position(index: u64) -> AppliedPosition {
    AppliedPosition {
        term: 1,
        node_id: 1,
        index,
    }
}

struct Barrier {
    store: GroupStore,
    reads: AtomicU64,
    rewrite: Mutex<Option<(u64, TableRecord)>>,
}

impl Consensus<ParticipantCommand, ParticipantReply> for Barrier {
    fn propose(
        &self,
        _: OwnedCommand<ParticipantCommand>,
    ) -> ConsensusFuture<'_, Applied<ParticipantReply>> {
        panic!("read-only fixture")
    }

    fn ensure_linearizable(&self) -> ConsensusFuture<'_, ReadBarrier> {
        Box::pin(async {
            let reads = self.reads.fetch_add(1, Ordering::Relaxed) + 1;
            let rewrite = {
                let mut pending = self.rewrite.lock().unwrap();
                if pending.as_ref().is_some_and(|(at, _)| *at == reads) {
                    pending.take()
                } else {
                    None
                }
            };
            let applied = if let Some((_, table)) = rewrite {
                write_table(&self.store, &table).await;
                position(3)
            } else {
                position(2)
            };
            Ok(ReadBarrier { applied })
        })
    }
}

async fn write_table(store: &GroupStore, table: &TableRecord) {
    seed_catalog_records_for_test(
        store,
        position(3),
        CommitTs::new(3).unwrap(),
        vec![(
            MvccKey::CatalogTable {
                table_id: table.descriptor.id,
            },
            to_raw_value(table).unwrap(),
        )],
    )
    .await
    .unwrap();
}

async fn catalog(directory: &Directory) -> (CatalogHandle, Arc<Barrier>, TableRecord) {
    let (control, pool) = identities();
    let fixture = Fixture::open(directory, control.clone(), pool).await;
    let group = GroupIdentity {
        group_id: Uuid::from_u128(1),
        kind: GroupKind::Catalog,
        ..control
    };
    let store = fixture
        .machine
        .store()
        .pool()
        .group(group.clone())
        .await
        .unwrap();
    let machine = ParticipantMachine::new(store.clone()).unwrap();
    let fence = OwnedCommand::new_owned(
        ParticipantCommand::Fence {
            transition_id: Uuid::from_u128(2),
            expected: None,
            next: Authority {
                run_id: Uuid::from_u128(3),
                owner_term: 1,
            },
            schema_epoch: 1,
            routing_epoch: 1,
            span: KeySpan {
                start: None,
                end: None,
            },
            catalog_group_id: group.group_id,
        },
        store.resources(),
        ByteClass::Progress,
    )
    .unwrap();
    machine
        .apply(
            ApplyMeta {
                position: position(1),
                command_digest: serialized_digest(&fence).unwrap(),
                membership: None,
            },
            fence,
        )
        .await
        .unwrap();

    let table_id = Uuid::from_u128(4);
    let table = TableRecord {
        descriptor: serde_json::from_value(json!({
            "id": table_id, "name": "docs", "key": "id", "format": "parquet",
            "schema": {"id": "int64"},
        }))
        .unwrap(),
        schema_epoch: 1,
        routing_epoch: 1,
        lifecycle_id: table_id,
        search: None,
    };
    let shard = |id, start, end| ShardRoute {
        group: GroupIdentity {
            group_id: Uuid::from_u128(id),
            kind: GroupKind::Data {
                table_id,
                shard_id: Uuid::from_u128(id),
            },
            ..group.clone()
        },
        span: KeySpan { start, end },
        schema_epoch: 1,
        routing_epoch: 1,
    };
    let first = Uuid::from_u128(5);
    let second = Uuid::from_u128(6);
    let root = RoutingRoot {
        first_page: Some(first),
        schema_epoch: 1,
        routing_epoch: 1,
    };
    let a = RoutingPage {
        shards: Page::new(vec![shard(7, None, Some(Key::Int64(10)))]).unwrap(),
        next_page: Some(second),
    };
    let b = RoutingPage {
        shards: Page::new(vec![
            shard(8, Some(Key::Int64(10)), Some(Key::Int64(20))),
            shard(9, Some(Key::Int64(20)), None),
        ])
        .unwrap(),
        next_page: None,
    };
    seed_catalog_records_for_test(
        &store,
        position(2),
        CommitTs::new(2).unwrap(),
        vec![
            (
                MvccKey::CatalogTable { table_id },
                to_raw_value(&table).unwrap(),
            ),
            (
                MvccKey::CatalogRoutingRoot { table_id },
                to_raw_value(&root).unwrap(),
            ),
            (
                MvccKey::CatalogRoutingPage {
                    table_id,
                    page_id: first,
                },
                to_raw_value(&a).unwrap(),
            ),
            (
                MvccKey::CatalogRoutingPage {
                    table_id,
                    page_id: second,
                },
                to_raw_value(&b).unwrap(),
            ),
        ],
    )
    .await
    .unwrap();
    let barrier = Arc::new(Barrier {
        store,
        reads: AtomicU64::new(0),
        rewrite: Mutex::new(None),
    });
    let catalog =
        CatalogHandle::new(Arc::new(ParticipantHandle::new(machine, barrier.clone()))).unwrap();
    (catalog, barrier, table)
}

#[tokio::test]
async fn vs06_routes_resume_at_the_catalog_page() {
    let directory = Directory::new();
    let (catalog, barrier, table) = catalog(&directory).await;
    let mut request = RoutesRequest {
        table_id: table.descriptor.id,
        after: None,
        max: 1,
    };
    let first = read(&catalog, request.clone()).await.unwrap();
    assert_eq!(first.shards[0].span.start, None);
    request.after = first.next;

    for key in [10, 20] {
        barrier.reads.store(0, Ordering::Relaxed);
        assert!(request.after.is_some());
        let page = read(&catalog, request.clone()).await.unwrap();
        assert_eq!(page.shards.len(), 1);
        assert_eq!(page.shards[0].span.start, Some(Key::Int64(key)));
        assert_eq!(
            barrier.reads.load(Ordering::Relaxed),
            3,
            "two table reads and only the named page"
        );
        request.after = page.next;
    }
    assert!(request.after.is_none());
}

#[tokio::test]
async fn vs06_routes_reject_a_table_rewrite_while_paging() {
    let directory = Directory::new();
    let (catalog, barrier, table) = catalog(&directory).await;
    let mut request = RoutesRequest {
        table_id: table.descriptor.id,
        after: None,
        max: 1,
    };
    let first = read(&catalog, request.clone()).await.unwrap();
    request.after = first.next;

    barrier.reads.store(0, Ordering::Relaxed);
    *barrier.rewrite.lock().unwrap() = Some((3, table));
    assert_eq!(
        read(&catalog, request.clone()).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
    assert_eq!(
        read(&catalog, request).await.unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
}
