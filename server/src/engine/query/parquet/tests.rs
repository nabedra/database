use super::*;
use crate::{
    engine::{
        partition::{self, ReadInput},
        query,
    },
    protocol::{MAX_RESULT_ROWS, OrderBy, Row, TableFormat},
};
use serde_json::json;

fn fixture(key: &str) -> (TableDescriptor, PartitionFile, Vec<Row>, Vec<u8>) {
    let table = TableDescriptor {
        id: uuid::Uuid::from_u128(1),
        name: "items".into(),
        key: key.into(),
        format: TableFormat::Parquet,
        nullable_columns: Default::default(),
        column_ids: Default::default(),
        schema: [
            ("id".into(), ColumnType::Int64),
            ("name".into(), ColumnType::Utf8),
            ("score".into(), ColumnType::Float64),
            ("active".into(), ColumnType::Bool),
        ]
        .into(),
    };
    let rows: Vec<_> = (0..2050)
        .map(|i| {
            Row::from([
                ("id".into(), Scalar::Int64(i)),
                ("name".into(), Scalar::Utf8(format!("item {i:04} é"))),
                (
                    "score".into(),
                    Scalar::Float64([-0.0, 0.0, 1.0][i as usize % 3]),
                ),
                ("active".into(), Scalar::Bool(i % 2 == 0)),
            ])
        })
        .collect();
    let bytes = snapshot::encode(&table, &rows).unwrap();
    let file = PartitionFile {
        object: String::new(),
        row_count: rows.len() as u64,
        byte_size: bytes.len() as u64,
        payload_bytes: rows.iter().map(snapshot::row_payload).sum::<usize>() as u64,
        range: if key == "id" {
            KeyRange {
                lower: Some(Key::Int64(0)),
                upper: Some(Key::Int64(2050)),
            }
        } else {
            KeyRange {
                lower: Some(Key::Utf8("item 0000 é".into())),
                upper: Some(Key::Utf8("item 2050 é".into())),
            }
        },
    };
    (table, file, rows, bytes)
}

fn count_query(filter: serde_json::Value) -> Query {
    serde_json::from_value(json!({
        "select": null, "filter": filter, "group_by": null, "aggregates": null,
        "order_by": null, "limit": 1
    }))
    .unwrap()
}

#[test]
fn partition_count_matches_row_evaluator_across_batches() {
    for key in ["id", "name"] {
        let (table, file, rows, bytes) = fixture(key);
        let bytes = Bytes::from(bytes);
        let decoded = snapshot::decode(&table, bytes.clone(), Some(file.row_count)).unwrap();
        assert_eq!(decoded, rows);
        for filter in [
            json!(null),
            json!({"op":"eq","column":"score","value":-0.0}),
            json!({"op":"and","args":[
                {"op":"ge","column":"id","value":1000},
                {"op":"lt","column":"id","value":2000},
                {"op":"or","args":[
                    {"op":"gt","column":"name","value":"item 1750 é"},
                    {"op":"not","arg":{"op":"ne","column":"active","value":true}}
                ]},
                {"op":"le","column":"score","value":0.0}
            ]}),
        ] {
            let query = count_query(filter);
            assert_eq!(
                try_count(&table, &file, bytes.clone(), &query),
                Some((
                    rows.len(),
                    file.payload_bytes as usize,
                    query::local_count(&query, &decoded),
                ))
            );
        }
    }
}

#[test]
fn legacy_count_accepts_unsorted_keys() {
    let (table, _, mut rows, _) = fixture("name");
    rows.truncate(3);
    rows.reverse();
    let bytes = snapshot::encode(&table, &rows).unwrap();
    let file = partition::ReadFile::Legacy {
        object: String::new(),
        row_count: rows.len() as u64,
    };
    let query = count_query(json!({"op":"ne","column":"id","value":2}));
    assert_eq!(
        partition::count_downloaded(&table, &file, bytes, &query).unwrap(),
        (rows.len(), rows.iter().map(snapshot::row_payload).sum(), 2)
    );
}

#[test]
fn partition_get_and_collect_match_row_evaluation() {
    for key in ["id", "name"] {
        let (table, file, rows, bytes) = fixture(key);
        let bytes = Bytes::from(bytes);
        let payload = file.payload_bytes as usize;
        for i in [0, 1024, 2049, 2050] {
            let lookup = match key {
                "id" => Key::Int64(i as i64),
                _ => Key::Utf8(format!("item {i:04} é")),
            };
            assert_eq!(
                try_get(&table, &file, bytes.clone(), &lookup, &mut None),
                Some((rows.len(), payload, rows.get(i).cloned()))
            );
        }
        let mut query = count_query(json!({"op":"and","args":[
            {"op":"eq","column":"active","value":true},
            {"op":"ge","column":"score","value":-0.0}
        ]}));
        query.select = Some(vec!["name".into()]);
        for order_by in [
            None,
            Some((key, false)),
            Some((key, true)),
            Some(("score", true)),
            Some(("active", false)),
            Some(("name", true)),
            Some(("id", false)),
        ] {
            query.order_by = order_by.map(|(column, desc)| OrderBy {
                column: column.into(),
                desc,
            });
            for limit in [None, Some(0), Some(20), Some(1100)] {
                query.limit = limit.map(crate::protocol::QueryLimit::from);
                assert_eq!(
                    try_collect(&table, &file, bytes.clone(), &query, &mut None, u64::MAX),
                    Some((
                        rows.len(),
                        payload,
                        query::local_collect(&table, &query, rows.clone())
                    ))
                );
            }
        }
        query.select = None;
        assert_eq!(
            try_collect(&table, &file, bytes, &query, &mut None, u64::MAX)
                .unwrap()
                .2,
            query::local_collect(&table, &query, rows)
        );
    }
}

#[test]
fn partition_collect_keeps_overflow_candidate() {
    let (table, mut file, _, _) = fixture("id");
    let rows: Vec<_> = (0..MAX_RESULT_ROWS + 2)
        .map(|id| {
            Row::from([
                ("id".into(), Scalar::Int64(id as i64)),
                ("name".into(), Scalar::Utf8("item".into())),
                ("score".into(), Scalar::Float64(0.0)),
                ("active".into(), Scalar::Bool(true)),
            ])
        })
        .collect();
    let bytes = Bytes::from(snapshot::encode(&table, &rows).unwrap());
    file.row_count = rows.len() as u64;
    file.payload_bytes = rows.iter().map(snapshot::row_payload).sum::<usize>() as u64;
    file.byte_size = bytes.len() as u64;
    file.range.upper = None;
    let mut query = count_query(json!(null));
    query.limit = None;
    let (_, _, candidates) =
        try_collect(&table, &file, bytes, &query, &mut None, u64::MAX).unwrap();
    assert_eq!(candidates.len(), MAX_RESULT_ROWS + 1);
    assert_eq!(
        query::reduce_collect(&table, &query, &candidates)
            .unwrap_err()
            .code,
        crate::protocol::ErrorCode::LimitExceeded
    );
}

#[test]
fn legacy_get_and_collect_accept_unsorted_keys() {
    let (table, _, mut rows, _) = fixture("id");
    rows.truncate(3);
    rows.reverse();
    let bytes = snapshot::encode(&table, &rows).unwrap();
    let file = partition::ReadFile::Legacy {
        object: String::new(),
        row_count: rows.len() as u64,
    };
    let payload = rows.iter().map(snapshot::row_payload).sum();
    let (_, _, row) = partition::get_input(
        &table,
        &file,
        ReadInput::Downloaded(bytes.clone(), &mut None),
        &Key::Int64(0),
    )
    .unwrap();
    assert_eq!(row.as_ref(), rows.last());
    let mut query = count_query(json!({"op":"eq","column":"active","value":true}));
    query.select = Some(vec!["name".into()]);
    assert_eq!(
        partition::collect_input(
            &table,
            &file,
            ReadInput::Downloaded(bytes, &mut None),
            &query
        )
        .unwrap(),
        (
            rows.len(),
            payload,
            query::local_collect(&table, &query, rows)
        )
    );
}

fn replace(bytes: &[u8], from: &[u8], to: &[u8]) -> Bytes {
    assert_eq!(from.len(), to.len());
    let mut positions = bytes
        .windows(from.len())
        .enumerate()
        .filter(|(_, s)| *s == from);
    // The value in its page. The footer may have it again, as the minimum or the maximum.
    let (offset, _) = positions.next().unwrap();
    let mut bytes = bytes.to_vec();
    bytes[offset..offset + to.len()].copy_from_slice(to);
    Bytes::from(bytes)
}

fn check_rejection(table: &TableDescriptor, file: &PartitionFile, bytes: Bytes, query: &Query) {
    let key = file.range.lower.as_ref().unwrap();
    assert!(try_count(table, file, bytes.clone(), query).is_none());
    assert!(try_get(table, file, bytes.clone(), key, &mut None).is_none());
    assert!(try_collect(table, file, bytes.clone(), query, &mut None, u64::MAX).is_none());
    let no_rows = Query {
        limit: Some(0_u64.into()),
        ..query.clone()
    };
    assert!(try_collect(table, file, bytes.clone(), &no_rows, &mut None, u64::MAX).is_none());
    let file = partition::ReadFile::Partition(file.clone());
    let expected = partition::decode_downloaded(table, &file, bytes.to_vec())
        .err()
        .expect("row reader rejects the partition");
    assert_eq!(
        partition::count_downloaded(table, &file, bytes.to_vec(), query).unwrap_err(),
        expected
    );
    assert_eq!(
        partition::get_input(
            table,
            &file,
            ReadInput::Downloaded(bytes.to_vec(), &mut None),
            key
        )
        .unwrap_err(),
        expected
    );
    assert_eq!(
        partition::collect_input(
            table,
            &file,
            ReadInput::Downloaded(bytes.to_vec(), &mut None),
            &no_rows
        )
        .unwrap_err(),
        expected
    );
}

#[test]
fn partition_reads_reject_bad_keys_and_unfiltered_columns() {
    let (table, file, _, bytes) = fixture("name");
    let mut query = count_query(json!({"op":"lt","column":"id","value":1}));
    query.select = Some(vec!["id".into()]);
    let duplicate = replace(&bytes, "item 1024 é".as_bytes(), "item 1023 é".as_bytes());
    let unsorted = replace(&bytes, "item 1024 é".as_bytes(), "item 1023 a ".as_bytes());
    let truncated = Bytes::copy_from_slice(&bytes[..bytes.len() - 1]);
    for invalid in [duplicate, unsorted, truncated] {
        check_rejection(&table, &file, invalid, &query);
    }

    let bytes = Bytes::from(bytes);
    let mut wrong_count = file.clone();
    wrong_count.row_count -= 1;
    let mut wrong_payload = file.clone();
    wrong_payload.payload_bytes -= 1;
    let mut wrong_range = file;
    wrong_range.range.upper = Some(Key::Utf8("item 2049 é".into()));
    for invalid in [wrong_count, wrong_payload, wrong_range] {
        check_rejection(&table, &invalid, bytes.clone(), &query);
    }

    let (table, file, _, bytes) = fixture("id");
    let bad_utf8 = replace(&bytes, "item 2049 é".as_bytes(), b"item 2049 \xff ");
    check_rejection(&table, &file, bad_utf8, &query);

    crate::scheduling::with_task_limit(4096, || {
        check_rejection(&table, &file, Bytes::from(bytes), &query);
    });
}

#[test]
fn partition_reads_reject_null_in_unselected_column() {
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;

    let (mut table, mut file, _, _) = fixture("id");
    table.schema = table.schema.only(|name| name == "id" || name == "active");
    let schema = Arc::new(Schema::new(vec![
        Field::new("active", DataType::Boolean, true),
        Field::new("id", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(BooleanArray::from(vec![Some(true), None])),
            Arc::new(Int64Array::from(vec![0, 1])),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    let bytes = Bytes::from(writer.into_inner().unwrap());
    file.row_count = 2;
    file.byte_size = bytes.len() as u64;
    let mut query = count_query(json!({"op":"eq","column":"id","value":0}));
    query.select = Some(vec!["id".into()]);
    check_rejection(&table, &file, bytes, &query);
}

#[test]
fn old_wide_shard_supports_get_count_collect_and_aggregate() {
    use crate::{
        engine::aggregate,
        protocol::{Aggregate, AggregateFn},
    };
    let mut table = TableDescriptor {
        id: uuid::Uuid::from_u128(1),
        name: "items".into(),
        key: "id".into(),
        format: TableFormat::Parquet,
        schema: [("id".into(), ColumnType::Int64)].into(),
        nullable_columns: Default::default(),
        column_ids: [("id".into(), 1)].into(),
    };
    let rows = (0..40_000)
        .map(|id| Row::from([("id".into(), Scalar::Int64(id))]))
        .collect();
    let mut partitions = snapshot::encode_partition_range(
        &table,
        rows,
        KeyRange {
            lower: None,
            upper: None,
        },
        Default::default(),
    )
    .unwrap();
    assert_eq!(partitions.len(), 1);
    let part = partitions.pop().unwrap();
    let file = PartitionFile {
        object: String::new(),
        range: part.range,
        row_count: part.row_count,
        byte_size: part.bytes.len() as u64,
        payload_bytes: part.payload_bytes,
    };
    table.schema.insert("value".into(), ColumnType::Int64);
    table.nullable_columns.insert("value".into());
    table.column_ids.insert("value".into(), 2);
    let key = Key::Int64(39_999);
    let stored = Bytes::from(part.bytes.clone());
    assert!(try_get(&table, &file, stored, &key, &mut None).is_none());
    let file = partition::ReadFile::Partition(file);

    let (_, payload, row) = partition::get_input(
        &table,
        &file,
        ReadInput::Downloaded(part.bytes.clone(), &mut None),
        &key,
    )
    .unwrap();
    assert_eq!(payload, part.payload_bytes as usize);
    assert_eq!(row.unwrap()["value"], Scalar::Null);

    let mut query = count_query(json!({"op":"is_null", "column":"value"}));
    query.limit = Some(2_u64.into());
    query.select = Some(vec!["value".into()]);
    let (_, _, count) =
        partition::count_downloaded(&table, &file, part.bytes.clone(), &query).unwrap();
    assert_eq!(count, 40_000);
    let (_, _, candidates) = partition::collect_input(
        &table,
        &file,
        ReadInput::Downloaded(part.bytes.clone(), &mut None),
        &query,
    )
    .unwrap();
    let result = super::super::reduce_collect(&table, &query, &candidates).unwrap();
    assert_eq!(
        serde_json::to_value(result).unwrap(),
        json!([{"value":null},{"value":null}])
    );

    query.select = None;
    query.limit = None;
    query.aggregates = Some(vec![
        Aggregate {
            name: "all_rows".into(),
            function: AggregateFn::Count,
            column: None,
        },
        Aggregate {
            name: "present".into(),
            function: AggregateFn::Count,
            column: Some("value".into()),
        },
        Aggregate {
            name: "total".into(),
            function: AggregateFn::Sum,
            column: Some("value".into()),
        },
    ]);
    let (_, _, groups) = partition::fold_downloaded(
        &table,
        &file,
        part.bytes.clone(),
        &query,
        128 << 20,
        &mut None,
    )
    .unwrap();
    let result = aggregate::reduce_collect(&table, &query, [groups], 128 << 20).unwrap();
    assert_eq!(
        serde_json::to_value(result).unwrap(),
        json!([{"all_rows":"40000","present":"0","total":null}])
    );
    let crate::engine::partition::ReadFile::Partition(file) = file else {
        unreachable!()
    };
    let operation = crate::engine::mutation::Change::Rows(crate::protocol::Operation::Update(
        crate::protocol::UpdatePayload {
            table_id: table.id,
            key: key.clone(),
            values: Row::from([("value".into(), Scalar::Int64(17))]),
        },
    ));
    let mut rewritten = Vec::new();
    let (result, changed) = crate::scheduling::with_task_limit(128 << 20, || {
        crate::engine::mutation::rewrite(
            &table,
            &file,
            Bytes::from(part.bytes),
            &operation,
            Default::default(),
            |result, changed| Ok((result.clone(), changed)),
            |_, part| {
                rewritten.push(part);
                Ok(())
            },
        )
    })
    .unwrap();
    assert_eq!(result, crate::engine::MutationResult::Found(true));
    assert!(changed);
    assert!(rewritten.len() > 1);
    assert_eq!(
        rewritten.iter().map(|shard| shard.row_count).sum::<u64>(),
        40_000
    );
    assert!(
        rewritten
            .windows(2)
            .all(|pair| pair[0].range.upper == pair[1].range.lower)
    );
    let last = rewritten.pop().unwrap();
    let file = PartitionFile {
        object: String::new(),
        range: last.range,
        row_count: last.row_count,
        byte_size: last.bytes.len() as u64,
        payload_bytes: last.payload_bytes,
    };
    let (_, _, row) =
        snapshot::read_partition_key(&table, Bytes::from(last.bytes), &file, &key).unwrap();
    assert_eq!(row.unwrap()["value"], Scalar::Int64(17));
}

async fn identified(
    engine: &crate::engine::Engine<crate::engine::partition_cache::tests::CountingStore>,
    fence: crate::storage::CatalogFence,
    operation: &str,
    payload: serde_json::Value,
    snapshot: Option<crate::storage::ReaderPin>,
) -> serde_json::Value {
    let request = json!({
        "request_id": nabedra_rt::ids::uuid_v4(),
        "operation": operation,
        "payload": payload
    });
    let response = engine
        .execute_table_request(
            &serde_json::to_vec(&request).unwrap(),
            fence,
            snapshot.as_ref(),
        )
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(response.status, 200, "{body}");
    body["data"].clone()
}

#[tokio::test]
async fn identified_collect_and_aggregate_share_cache_while_direct_counts_bypass() {
    use crate::{
        config::{ExecutionConfig, WorkerResources},
        engine::{Engine, partition_cache::tests::CountingStore},
        storage::{CatalogFence, Namespace, Storage},
        worker_pool::WorkerPool,
    };

    let (pool, workers) = WorkerPool::start_with_resources(
        WorkerResources::default(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let mut engine = Engine::new(
        Storage::new(
            CountingStore::default(),
            Namespace::new("reader-cache").unwrap(),
        ),
        pool,
        Default::default(),
    );
    let fence = CatalogFence {
        run_id: nabedra_rt::ids::uuid_v4(),
        scheduler_term: 1,
    };
    engine
        .initialize_standalone_namespace(fence, false)
        .await
        .unwrap();
    assert!(
        engine
            .install_standalone_partition_cache(&ExecutionConfig::default())
            .unwrap()
            > 0
    );
    let descriptor = identified(
        &engine,
        fence,
        "table.create",
        json!({
            "name": "items", "key": "id", "format": "parquet",
            "schema": {"id": "int64", "name": "utf8", "rank": "int64"},
            "nullable_columns":["rank"]
        }),
        None,
    )
    .await;
    let id = &descriptor["id"];
    identified(
        &engine,
        fence,
        "table.insert_many",
        json!({
            "table_id": id, "rows": [
                {"id": 1, "name": "one", "rank": 4},
                {"id": 2, "name": "two", "rank": 2},
                {"id": 3, "name": "three", "rank": 4},
                {"id": 4, "name": "four"}
            ]
        }),
        None,
    )
    .await;
    let table_id = serde_json::from_value(id.clone()).unwrap();
    let pin = || {
        engine
            .storage()
            .pin_table_reader(table_id, fence, nabedra_rt::ids::uuid_v4())
    };
    let original = pin().await.unwrap();
    let mut collect = count_query(json!({"op":"ge","column":"rank","value":2}));
    collect.select = Some(vec!["name".into()]);
    collect.order_by = Some(OrderBy {
        column: "rank".into(),
        desc: true,
    });
    collect.limit = Some(2_u64.into());
    let mut count = count_query(json!({"op":"eq","column":"rank","value":4}));
    count.limit = None;
    let mut aggregate = count.clone();
    aggregate.group_by = Some(vec!["rank".into()]);
    aggregate.aggregates = Some(vec![crate::protocol::Aggregate {
        name: "matched".into(),
        function: crate::protocol::AggregateFn::Count,
        column: None,
    }]);

    let gets = || engine.storage().backend().shard_gets();
    let read = |operation: &'static str, query: &Query| {
        identified(
            &engine,
            fence,
            operation,
            json!({"table_id": id, "query": query}),
            Some(original.clone()),
        )
    };
    let before = gets();
    for _ in 0..2 {
        assert_eq!(read("query.count", &count).await, json!("2"));
    }
    assert_eq!(gets(), before + 2);

    let expected = json!([{"name":"one"}, {"name":"three"}]);
    assert_eq!(read("query.collect", &collect).await, expected);
    assert_eq!(gets(), before + 3);
    assert_eq!(read("query.collect", &collect).await, expected);
    assert_eq!(read("query.count", &aggregate).await, json!("1"));
    let mut nullable = count_query(json!({
        "op":"or",
        "args":[
            {"op":"is_null", "column":"rank"},
            {"op":"not", "arg":{"op":"eq", "column":"rank", "value":4}},
        ],
    }));
    nullable.select = Some(vec!["rank".into()]);
    nullable.order_by = Some(OrderBy {
        column: "rank".into(),
        desc: false,
    });
    nullable.limit = None;
    assert_eq!(
        read("query.collect", &nullable).await,
        json!([{"rank":2},{"rank":null}]),
    );
    assert_eq!(gets(), before + 3);
    assert_eq!(read("query.count", &count).await, json!("2"));
    assert_eq!(gets(), before + 4);

    identified(
        &engine,
        fence,
        "table.upsert",
        json!({
            "table_id": id, "row": {"id": 2, "name": "replacement", "rank": 4}
        }),
        None,
    )
    .await;
    let replacement = pin().await.unwrap();
    let before = gets();
    let payload = json!({"table_id": id, "query": aggregate});
    let cold = identified(
        &engine,
        fence,
        "query.collect",
        payload.clone(),
        Some(replacement.clone()),
    )
    .await;
    assert_eq!(cold[0]["matched"], json!("3"));
    assert_eq!(gets(), before + 1);
    assert_eq!(
        identified(
            &engine,
            fence,
            "query.collect",
            payload,
            Some(replacement.clone())
        )
        .await,
        cold,
    );
    assert_eq!(gets(), before + 1);
    assert_eq!(read("query.collect", &collect).await, expected);
    assert_eq!(gets(), before + 1);
    engine.release_operation_pin(Some(&original)).await.unwrap();
    engine
        .release_operation_pin(Some(&replacement))
        .await
        .unwrap();
    drop(engine);
    workers.shutdown().await.unwrap();
}

struct CacheReadFixture {
    pool: crate::worker_pool::WorkerPool,
    workers: crate::worker_pool::WorkerThreads,
    storage: crate::storage::Storage<crate::test_storage::Fake>,
    cache: Arc<crate::engine::partition_cache::PartitionCache>,
    file: PartitionFile,
    table: TableDescriptor,
    bytes: Vec<u8>,
    cold_budget: u64,
}

impl CacheReadFixture {
    fn new() -> Self {
        use crate::{
            config::WorkerResources,
            engine::partition_cache::PartitionCache,
            storage::{Namespace, ObjectKey, Storage},
            test_storage::Fake,
            worker_pool::WorkerPool,
        };

        let (table, mut file, _, bytes) = fixture("name");
        file.object = ObjectKey::partition(table.id, uuid::Uuid::from_u128(2), 0)
            .as_str()
            .into();
        let cold_budget = snapshot::memory_shape(
            &table,
            file.row_count as usize,
            file.payload_bytes as usize,
            bytes.len(),
        )
        .unwrap();
        let (pool, workers) = WorkerPool::start_with_resources(
            WorkerResources {
                max_threads: 1,
                ..WorkerResources::default()
            },
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let namespace = Namespace::new("reader-cache").unwrap();
        let cache = PartitionCache::new(
            &namespace,
            pool.scheduler().charge_memory(0, 1 << 20).unwrap(),
        )
        .unwrap();
        let storage = Storage::new(Fake::default(), namespace);
        Self {
            pool,
            workers,
            storage,
            cache,
            file,
            table,
            bytes,
            cold_budget,
        }
    }

    fn set_bytes(&self, bytes: Vec<u8>) {
        self.storage.backend().state.lock().unwrap().objects.insert(
            format!("reader-cache/{}", self.file.object),
            (bytes, "test-etag".into()),
        );
    }

    fn is_resident(&self) -> bool {
        let key = self
            .cache
            .key(&self.table, &self.file, self.cold_budget)
            .unwrap();
        self.cache.lookup(&key).is_some()
    }

    async fn get(
        &self,
        after_query: impl Fn() + Send + Sync + 'static,
    ) -> Result<Option<Row>, ProtocolError> {
        let mut row = None;
        partition::for_each_downloaded(
            &self.pool,
            &self.storage,
            self.table.clone(),
            vec![(0, partition::ReadFile::Partition(self.file.clone()))],
            |file| Some(file.clone()),
            partition::PartitionTask::Read(Some(&self.cache)),
            false,
            move |_, table, file, read| {
                let (_, _, row) = partition::get_input(
                    table,
                    file.unwrap(),
                    read,
                    &Key::Utf8("item 0000 é".into()),
                )?;
                after_query();
                Ok((row, 0))
            },
            |_, part| {
                row = part.value;
                Ok(())
            },
        )
        .await?;
        Ok(row)
    }
}

#[tokio::test]
async fn partition_fill_skips_corrupt_late_batch_and_unavailable_top_up() {
    let fixture = CacheReadFixture::new();
    let corrupt = replace(
        &fixture.bytes,
        "item 2049 é".as_bytes(),
        "item 2048 é".as_bytes(),
    );
    fixture.set_bytes(corrupt.to_vec());
    let error = fixture.get(|| {}).await.unwrap_err();
    assert_eq!(error.code, crate::protocol::ErrorCode::StorageUnavailable);
    assert!(!fixture.is_resident());

    fixture.set_bytes(fixture.bytes.clone());
    let budget = fixture.pool.resources().working_bytes()
        - fixture.cache.reserved_bytes()
        - fixture.cold_budget;
    let pressure = fixture.pool.scheduler().charge_memory(0, budget).unwrap();
    let row = fixture.get(|| {}).await.unwrap().unwrap();
    assert_eq!(row["id"], Scalar::Int64(0));
    assert!(!fixture.is_resident());
    assert_eq!(
        fixture.pool.scheduler().usage(),
        [(0, 0, budget + fixture.cache.reserved_bytes())]
    );
    drop(pressure);

    assert_eq!(fixture.get(|| {}).await.unwrap(), Some(row));
    assert!(fixture.is_resident());
    fixture.workers.shutdown().await.unwrap();
}

#[tokio::test]
#[allow(clippy::disallowed_methods)] // Native executor barrier.
async fn cancelled_partition_fill_fences_publication_and_keeps_executor_charge() {
    use std::{
        sync::{Mutex, mpsc},
        time::Duration,
    };

    let fixture = CacheReadFixture::new();
    fixture.set_bytes(fixture.bytes.clone());
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let worker_entered = entered.clone();
    let (release, worker_release) = mpsc::channel();
    let worker_release = Mutex::new(worker_release);
    let mut read = Box::pin(fixture.get(move || {
        worker_entered.add_permits(1);
        worker_release
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
    }));
    tokio::select! {
        result = &mut read => panic!("worker finished before cancellation: {result:?}"),
        result = entered.acquire() => result.unwrap().forget(),
    }
    drop(read);
    let cache_bytes = fixture.cache.reserved_bytes();
    let scheduler = fixture.pool.scheduler().clone();
    assert_eq!(
        scheduler.usage(),
        [(0, 1, 2 * cache_bytes + fixture.cold_budget)]
    );
    release.send(()).unwrap();
    // A one-slot request waits for the executor-owned job to release its grant.
    fixture
        .pool
        .submit_request(900, 1, 0, |_, _| Ok(()))
        .await
        .unwrap()
        .receive()
        .await
        .unwrap();
    assert!(!fixture.is_resident());
    fixture.workers.shutdown().await.unwrap();
    assert_eq!(scheduler.usage(), [(0, 0, cache_bytes)]);
    drop(fixture.cache);
    assert_eq!(scheduler.usage(), [(0, 0, 0)]);
}
