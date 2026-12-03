use super::*;
use crate::{
    engine::{Engine, ExecuteResult},
    protocol,
    storage::{CatalogFence, Namespace, Storage},
    test_storage::Fake,
    worker_pool::WorkerPool,
};
use serde_json::{Value, json};
use std::num::NonZeroUsize;

async fn execute(engine: &Engine<Fake>, operation: &str, payload: Value) -> ExecuteResult {
    let request = json!({
        "request_id": nabedra_rt::ids::uuid_v4(),
        "operation": operation,
        "payload": payload,
    });
    let parsed = protocol::parse_request(&serde_json::to_vec(&request).unwrap()).unwrap();
    engine.execute(parsed.operation).await.unwrap()
}

async fn read_fixture(
    engine: &Engine<Fake>,
    name: &str,
    rows: Value,
) -> (TableDescriptor, Vec<Row>) {
    let ExecuteResult::Descriptor(table) = execute(
        engine,
        "table.create",
        json!({
            "name": name, "key": "id", "format": "parquet",
            "schema": {"id": "int64", "join_key": "int64", "bucket": "utf8", "cents": "int64"},
            "nullable_columns": ["join_key", "bucket", "cents"],
        }),
    )
    .await
    else {
        panic!("table creation did not return a descriptor")
    };
    execute(
        engine,
        "table.insert_many",
        json!({"table_id": table.id, "rows": rows}),
    )
    .await;
    let ExecuteResult::Rows(rows) = execute(engine, "query.collect", json!({
        "table_id": table.id,
        "query": {"select":null,"filter":null,"group_by":null,"aggregates":null,"order_by":null,"limit":null},
    })).await else { panic!("collection did not return rows") };
    (table, rows)
}

#[tokio::test]
async fn equijoin_operator_reads_real_olap_rows_and_keeps_bag_across_probe_batches() {
    let (pool, workers) = WorkerPool::start(
        NonZeroUsize::new(2).unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let engine = Engine::new(
        Storage::new(Fake::default(), Namespace::new("equijoin/").unwrap()),
        pool.clone(),
        Default::default(),
    );
    engine
        .initialize_standalone_namespace(
            CatalogFence {
                run_id: nabedra_rt::ids::uuid_v4(),
                scheduler_term: 1,
            },
            false,
        )
        .await
        .unwrap();
    let (left, left_rows) = read_fixture(
        &engine,
        "left",
        json!([
            {"id":1,"join_key":7,"bucket":"a","cents":i64::MAX},
            {"id":2,"join_key":7,"bucket":"a","cents":1},
            {"id":3,"join_key":7,"bucket":"a","cents":-i64::MAX},
            {"id":4,"join_key":8,"bucket":null,"cents":null},
            {"id":5,"join_key":null,"cents":5000},
        ]),
    )
    .await;
    let (right, right_rows) = read_fixture(
        &engine,
        "right",
        json!([
            {"id":11,"join_key":7,"bucket":"copies"},
            {"id":12,"join_key":7,"bucket":"copies"},
            {"id":13,"join_key":8},
            {"id":14,"join_key":null},
        ]),
    )
    .await;

    let reservation = pool.scheduler().charge_memory(0, 64 << 10).unwrap();
    let workspace = usize::try_from(reservation.bytes()).unwrap() / 2;
    let plan = JoinPlan::new(&left, &right, "join_key", "join_key").unwrap();
    assert!(matches!(
        plan.prepare(Side::Right, &right_rows, 0),
        Err(JoinError::NeedsSpill)
    ));
    let prepared = plan.prepare(Side::Right, &right_rows, workspace).unwrap();
    assert!(matches!(prepared.heads, Heads::Dense { .. }));
    let projection = plan.project(&["id", "cents"], &["bucket", "id"]).unwrap();
    let key = [QualifiedColumn {
        side: Side::Right,
        name: "bucket",
    }];
    let group = [
        GroupAggregate::Count { label: "matches" },
        GroupAggregate::Sum {
            label: "total",
            column: QualifiedColumn {
                side: Side::Left,
                name: "cents",
            },
        },
    ];
    let mut groups = GroupState::new(plan.grouping(&key, &group).unwrap(), workspace);
    let mut pairs = Vec::new();
    for batch in left_rows.chunks(2) {
        let mut cursor = prepared.probe_batch(batch).unwrap();
        loop {
            let page: Vec<_> = cursor.by_ref().take(2).collect();
            if page.is_empty() {
                break;
            }
            for pair in page {
                let (left_values, right_values) = projection.values(pair);
                pairs.push((
                    left_values.cloned().collect::<Vec<_>>(),
                    right_values.cloned().collect::<Vec<_>>(),
                ));
            }
        }
        groups
            .push_batch(prepared.probe_batch(batch).unwrap())
            .unwrap();
    }
    let expected: Vec<_> = left_rows
        .iter()
        .flat_map(|left| {
            right_rows.iter().filter_map(move |right| {
                let key = left.get("join_key")?;
                if *key == Scalar::Null || right.get("join_key") != Some(key) {
                    return None;
                }
                Some((
                    vec![left["id"].clone(), left["cents"].clone()],
                    vec![
                        right.get("bucket").unwrap_or(&Scalar::Null).clone(),
                        right["id"].clone(),
                    ],
                ))
            })
        })
        .collect();
    assert_eq!(pairs, expected);
    assert_eq!(pairs.len(), 7);
    let output = groups.finish().unwrap();
    let mut count = 0;
    for row in output.rows() {
        let values = row.values().collect::<Vec<_>>();
        match row.key().next().unwrap() {
            GroupKeyValue::Text("copies") => assert!(matches!(
                values.as_slice(),
                [
                    ("matches", GroupValue::Count(6)),
                    ("total", GroupValue::Sum(Some(2)))
                ]
            )),
            GroupKeyValue::Null => assert!(matches!(
                values.as_slice(),
                [
                    ("matches", GroupValue::Count(1)),
                    ("total", GroupValue::Sum(None))
                ]
            )),
            _ => panic!("unexpected group key"),
        }
        count += 1;
    }
    assert_eq!(count, 2);

    let mut wide_rows = right_rows.clone();
    wide_rows[0].insert("join_key".into(), Scalar::Int64(i64::MIN));
    wide_rows[1].insert("join_key".into(), Scalar::Int64(i64::MAX));
    let sparse = plan.prepare(Side::Right, &wide_rows, workspace).unwrap();
    assert!(matches!(sparse.heads, Heads::Hash { .. }));
    assert_eq!(sparse.probe_batch(&left_rows).unwrap().count(), 1);
    let mut small_groups = GroupState::new(plan.grouping(&key, &group).unwrap(), 1);
    assert!(matches!(
        small_groups.push_batch(prepared.probe_batch(&left_rows).unwrap()),
        Err(JoinError::NeedsSpill)
    ));
    assert!(small_groups.finish().is_err());
    drop(reservation);
    workers.shutdown().await.unwrap();
}
