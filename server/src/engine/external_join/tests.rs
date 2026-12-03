use super::*;
use crate::{
    engine::{Engine, equijoin::Side, join_execution::ProjectedJoin},
    node::spool::{Spool, SpoolLimits, SpoolOperation},
    protocol::{BatchPayload, ColumnType, CreatePayload, Operation, Scalar, TableFormat},
    storage::{
        CatalogFence, Namespace, Storage, StorageError, join_pins::JoinPinOwner,
        sim::SimObjectStore,
    },
    worker_pool::WorkerPool,
};
use serde_json::{Value, json};
use std::{fs, num::NonZeroUsize, os::unix::fs::DirBuilderExt, path::PathBuf, sync::Arc};
use uuid::Uuid;

struct Scratch {
    parent: PathBuf,
    spool: Option<Spool>,
}

impl Scratch {
    fn new() -> Self {
        let parent =
            std::env::temp_dir().join(format!("nabedra-spill-test-{}", nabedra_rt::ids::uuid_v4()));
        fs::DirBuilder::new().mode(0o700).create(&parent).unwrap();
        let spool = Spool::new(&parent, SpoolLimits::new(192 << 20, 128).unwrap()).unwrap();
        Self {
            parent,
            spool: Some(spool),
        }
    }

    fn operation(&self, bytes: u64) -> Arc<SpoolOperation> {
        Arc::new(
            self.spool
                .as_ref()
                .unwrap()
                .operation(SpoolLimits::new(bytes, 128).unwrap()),
        )
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        drop(self.spool.take());
        fs::remove_dir(&self.parent).unwrap();
    }
}

#[test]
fn local_spill_pages_replay_exact_bytes_and_group_all_nulls_before_publishing() {
    let scratch = Scratch::new();
    let spool = scratch.operation(1 << 20);
    let sort = SortLimits::new(128 << 10, 4 << 10).unwrap();
    let mut left = RunBuilder::new(spool.clone(), sort).unwrap();
    for (id, amount) in [
        (1, Scalar::Int64(i64::MAX)),
        (2, Scalar::Int64(1)),
        (3, Scalar::Int64(-i64::MAX)),
    ] {
        left.push_row(
            &[
                ("k".into(), Scalar::Utf8("é".into())),
                ("id".into(), Scalar::Int64(id)),
                ("amount".into(), amount),
            ]
            .into(),
            "k",
            &["id", "amount"],
        )
        .unwrap();
    }
    left.push_row(
        &[
            ("k".into(), Scalar::Utf8("other".into())),
            ("id".into(), Scalar::Int64(4)),
        ]
        .into(),
        "k",
        &["id", "amount"],
    )
    .unwrap();
    let left = left.finish().unwrap();
    let mut right = RunBuilder::new(spool.clone(), sort).unwrap();
    for (key, name) in [
        ("é", "x"),
        ("é", "x"),
        ("e\u{301}", "unmatched"),
        ("other", "empty_sum"),
    ] {
        right
            .push_row(
                &[
                    ("k".into(), Scalar::Utf8(key.into())),
                    ("name".into(), Scalar::Utf8(name.into())),
                ]
                .into(),
                "k",
                &["name"],
            )
            .unwrap();
    }
    let right = right.finish().unwrap();
    let join = SpilledJoin::new(left, right);
    let bounds = PageBounds {
        rows: 1,
        bytes: 128,
        workspace_bytes: 256 << 10,
    };
    let first = join.read_page(join.start(), bounds).unwrap();
    let replay = join.read_page(join.start(), bounds).unwrap();
    assert_eq!(first.json, replay.json);
    assert!(first.next == replay.next);
    let err = join.collect(12, 256 << 10).unwrap_err();
    assert!(matches!(err, JoinError::Operation(error) if error.code == ErrorCode::LimitExceeded));
    let keys = [SpillGroupColumn {
        side: Side::Right,
        position: 0,
    }];
    let aggregates = [
        SpillAggregate::Count { label: "matched" },
        SpillAggregate::Sum {
            label: "amount",
            column: SpillGroupColumn {
                side: Side::Left,
                position: 1,
            },
        },
    ];
    let grouped = GroupedSpill::build(&join, spool, sort, 512 << 10, &keys, &aggregates).unwrap();
    let result: Value = serde_json::from_slice(&grouped.collect(1024, 256 << 10).unwrap()).unwrap();
    assert_eq!(
        result,
        json!([
            {"key":["empty_sum"],"values":{"matched":"1","amount":null}},
            {"key":["x"],"values":{"matched":"6","amount":2}},
        ])
    );
}

#[test]
fn local_spill_rejects_a_modified_frame_before_returning_a_pair() {
    let scratch = Scratch::new();
    let spool = scratch.operation(1 << 20);
    let sort = SortLimits::new(128 << 10, 4 << 10).unwrap();
    let row = [("id".into(), Scalar::Int64(1))].into();
    let mut left = RunBuilder::new(spool.clone(), sort).unwrap();
    let mut right = RunBuilder::new(spool, sort).unwrap();
    left.push_row(&row, "id", &["id"]).unwrap();
    right.push_row(&row, "id", &["id"]).unwrap();
    let join = SpilledJoin::new(left.finish().unwrap(), right.finish().unwrap());
    // The test owns this unique private scratch. Corrupt only the numeric
    // payload while leaving the lengths, type tag and join key intact.
    let spool_dir = fs::read_dir(&scratch.parent)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let path = fs::read_dir(spool_dir)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let mut frame = fs::read(&path).unwrap();
    *frame.last_mut().unwrap() ^= 1;
    fs::write(path, frame).unwrap();
    assert!(matches!(join.collect(1024, 256 << 10),
        Err(JoinError::Operation(error)) if error.code == ErrorCode::StorageUnavailable));
}

async fn seed(
    engine: &Engine<SimObjectStore>,
    name: &str,
    size: i64,
    left_hot: Option<i64>,
) -> Uuid {
    let table = engine
        .create(CreatePayload {
            name: name.into(),
            schema: [
                ("id".into(), ColumnType::Int64),
                ("k".into(), ColumnType::Int64),
                ("amount".into(), ColumnType::Int64),
                ("region".into(), ColumnType::Utf8),
            ]
            .into(),
            key: "id".into(),
            format: TableFormat::Parquet,
            nullable_columns: ["k".into(), "amount".into(), "region".into()].into(),
        })
        .await
        .unwrap();
    for start in (0..size).step_by(5_000) {
        let rows = (start..(start + 5_000).min(size))
            .map(|id| {
                let key = match left_hot {
                    None if id == size - 1 => Scalar::Null,
                    Some(hot) if id >= hot => Scalar::Int64(9),
                    _ => Scalar::Int64(7),
                };
                [
                    ("id".into(), Scalar::Int64(id)),
                    ("k".into(), key),
                    (
                        "amount".into(),
                        if id % 17 == 0 {
                            Scalar::Null
                        } else {
                            Scalar::Int64(id % 101 - 47)
                        },
                    ),
                    ("region".into(), Scalar::Utf8("all".into())),
                ]
                .into()
            })
            .collect();
        engine
            .execute(Operation::InsertMany(BatchPayload {
                table_id: table.id,
                rows,
            }))
            .await
            .unwrap();
    }
    table.id
}

#[tokio::test]
#[ignore = "hosted pinned Parquet spill scale fixture"]
async fn external_join_merges_over_250k_pinned_rows_and_pages_all_skew_pairs() {
    pinned_spill(250_003, 1_001, 257, 257).await
}

#[tokio::test]
async fn external_join_scans_real_pins_and_preserves_every_physical_pair() {
    pinned_spill(2_003, 37, 31, 19).await
}

async fn pinned_spill(left_rows: i64, left_hot: usize, right_hot: usize, page_rows: usize) {
    let right_rows = right_hot as i64 + 1;
    let matches = left_hot * right_hot;
    let scratch = Scratch::new();
    let spool = scratch.operation(128 << 20);
    let storage = Storage::new(
        SimObjectStore::new(),
        Namespace::new("spill_join_scale/").unwrap(),
    );
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(storage, pool.clone(), "256 KiB".parse().unwrap());
    let fence = CatalogFence {
        run_id: Uuid::from_u128(1),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(fence, false)
        .await
        .unwrap();
    let left = seed(&engine, "facts", left_rows, Some(left_hot as i64)).await;
    let right = seed(&engine, "dimensions", right_rows, None).await;
    let store = engine.storage();
    let before = pool.scheduler().usage();
    let owner = JoinPinOwner {
        request: Uuid::from_u128(2),
        incarnation: Uuid::from_u128(3),
        fence,
    };
    let authorize = |current| async move {
        let namespace = store.load_table_namespace().await?;
        if current == owner && !namespace.is_frozen() && namespace.fence() == fence {
            Ok(())
        } else {
            Err(StorageError::Conflict)
        }
    };
    let pins = store
        .capture_join_pins(left, right, owner, authorize)
        .await
        .unwrap();
    let sort = SortLimits::new(512 << 10, 8 << 10).unwrap();
    let start = nabedra_rt::time::now_std();
    let join = spill_pins(
        store,
        &pool,
        &pins,
        ProjectedJoin {
            left_key: "k",
            right_key: "k",
            left_columns: &["id", "amount"],
            right_columns: &["id", "region"],
        },
        spool.clone(),
        SpillReadBudget {
            sort,
            row_bytes: 1 << 20,
            decoder_bytes: 16 << 20,
        },
        || authorize(owner),
    )
    .await
    .unwrap();
    let sort_ms = nabedra_rt::time::elapsed(start).as_millis();

    let request = pool.request_id();
    let verified = pool.submit_request(request, 1, 2 << 20, move |_, _| {
        let verify = || -> Result<(usize, u128), JoinError> {
            let bounds = PageBounds { rows: page_rows, bytes: 16 << 10, workspace_bytes: 1 << 20 };
            let mut cursor = Some(join.start());
            let mut seen = vec![false; matches];
            let mut pages = 0;
            while let Some(position) = cursor {
                let page = join.read_page(position, bounds)?;
                if pages == 1 {
                    let replay = join.read_page(position, bounds)?;
                    assert_eq!(page.json, replay.json);
                    assert!(page.next == replay.next);
                }
                assert!(page.json.len() <= bounds.bytes && page.rows <= bounds.rows);
                let pairs: Vec<Value> = serde_json::from_slice(&page.json).unwrap();
                assert_eq!(pairs.len(), page.rows);
                pages += usize::from(!pairs.is_empty());
                for pair in pairs {
                    let l = pair[0][0].as_u64().unwrap() as usize;
                    let r = pair[1][0].as_u64().unwrap() as usize;
                    assert!(l < left_hot && r < right_hot);
                    let position = l * right_hot + r;
                    assert!(!std::mem::replace(&mut seen[position], true));
                }
                cursor = page.next;
            }
            assert!(seen.into_iter().all(|value| value));
            let limit_hit = join.collect(128, 1 << 20).unwrap_err();
            assert!(matches!(limit_hit, JoinError::Operation(error) if error.code == ErrorCode::LimitExceeded));
            let columns = [SpillGroupColumn { side: Side::Right, position: 1 }];
            let aggregates = [SpillAggregate::Count { label: "matches" },
                SpillAggregate::Sum { label: "amount", column: SpillGroupColumn { side: Side::Left, position: 1 } }];
            let started = nabedra_rt::time::now_std();
            let groups = GroupedSpill::build(&join, spool, sort, 1 << 20, &columns, &aggregates)?;
            let values: Value = serde_json::from_slice(&groups.collect(4096, 1 << 20)?).unwrap();
            let expected_sum = (0..left_hot as i64).filter(|id| id % 17 != 0).map(|id| id % 101 - 47).sum::<i64>() * right_hot as i64;
            assert_eq!(values, json!([{"key":["all"],"values":{"matches":matches.to_string(),"amount":expected_sum}}]));
            Ok((pages, nabedra_rt::time::elapsed(started).as_millis()))
        };
        Ok(verify())
    }).await.unwrap().receive().await.unwrap();
    store
        .settle_join_pin_intent(pins.attempt(), authorize)
        .await
        .unwrap();
    let (pages, group_ms) = verified.unwrap();
    assert!(pages >= matches.div_ceil(page_rows));
    assert_eq!(pool.scheduler().usage(), before);
    println!(
        "external_join left={left_rows} right={right_rows} pairs={matches} pages={pages} sort_ms={sort_ms} group_ms={group_ms}"
    );
    workers.shutdown().await.unwrap();
}
