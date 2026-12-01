use super::*;
use crate::{
    engine::{partition, query},
    protocol::{Row, TableFormat},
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
    assert!(try_count(table, file, bytes.clone(), query).is_none());
    let file = partition::ReadFile::Partition(file.clone());
    let expected = partition::decode_downloaded(table, &file, bytes.to_vec())
        .err()
        .expect("row reader rejects the partition");
    assert_eq!(
        partition::count_downloaded(table, &file, bytes.to_vec(), query).unwrap_err(),
        expected
    );
}

#[test]
fn partition_count_rejects_bad_keys_and_unfiltered_columns() {
    let (table, file, _, bytes) = fixture("name");
    let query = count_query(json!({"op":"lt","column":"id","value":1}));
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
