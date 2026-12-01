use super::*;
use crate::{
    engine::{partition, query},
    protocol::{MAX_RESULT_ROWS, OrderBy, Row, TableFormat},
};
use serde_json::json;

fn fixture(key: &str) -> (TableDescriptor, PartitionFile, Vec<Row>, Vec<u8>) {
    let table = TableDescriptor {
        id: uuid::Uuid::from_u128(1),
        name: "items".into(),
        key: key.into(),
        format: TableFormat::Parquet,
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
                try_get(&table, &file, bytes.clone(), &lookup),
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
                query.limit = limit;
                assert_eq!(
                    try_collect(&table, &file, bytes.clone(), &query),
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
            try_collect(&table, &file, bytes, &query).unwrap().2,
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
    let (_, _, candidates) = try_collect(&table, &file, bytes, &query).unwrap();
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
    let (_, _, row) =
        partition::get_downloaded(&table, &file, bytes.clone(), &Key::Int64(0)).unwrap();
    assert_eq!(row.as_ref(), rows.last());
    let mut query = count_query(json!({"op":"eq","column":"active","value":true}));
    query.select = Some(vec!["name".into()]);
    assert_eq!(
        partition::collect_downloaded(&table, &file, bytes, &query).unwrap(),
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
    let (offset, _) = positions.next().unwrap();
    assert!(positions.next().is_none());
    let mut bytes = bytes.to_vec();
    bytes[offset..offset + to.len()].copy_from_slice(to);
    Bytes::from(bytes)
}

fn check_rejection(table: &TableDescriptor, file: &PartitionFile, bytes: Bytes, query: &Query) {
    let key = file.range.lower.as_ref().unwrap();
    assert!(try_count(table, file, bytes.clone(), query).is_none());
    assert!(try_get(table, file, bytes.clone(), key).is_none());
    assert!(try_collect(table, file, bytes.clone(), query).is_none());
    let no_rows = Query {
        limit: Some(0),
        ..query.clone()
    };
    assert!(try_collect(table, file, bytes.clone(), &no_rows).is_none());
    let file = partition::ReadFile::Partition(file.clone());
    let expected = partition::decode_downloaded(table, &file, bytes.to_vec())
        .err()
        .expect("row reader rejects the partition");
    assert_eq!(
        partition::count_downloaded(table, &file, bytes.to_vec(), query).unwrap_err(),
        expected
    );
    assert_eq!(
        partition::get_downloaded(table, &file, bytes.to_vec(), key).unwrap_err(),
        expected
    );
    assert_eq!(
        partition::collect_downloaded(table, &file, bytes.to_vec(), &no_rows).unwrap_err(),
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

    let task_limit = snapshot::memory_shape(
        &table,
        file.row_count as usize,
        file.payload_bytes as usize,
        bytes.len(),
    )
    .unwrap();
    crate::scheduling::with_task_limit(task_limit - 1, || {
        check_rejection(&table, &file, Bytes::from(bytes), &query);
    });
}

#[test]
fn partition_reads_reject_null_in_unselected_column() {
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;

    let (mut table, mut file, _, _) = fixture("id");
    table
        .schema
        .retain(|name, _| name == "id" || name == "active");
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
