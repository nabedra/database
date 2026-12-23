use super::*;
use serde_json::json;

#[test]
fn wide_partitions_split_below_the_encoded_byte_target() {
    let task_budget = 2 << 20;
    let table = TableDescriptor {
        id: uuid::Uuid::nil(),
        name: "items".into(),
        key: "id".into(),
        format: crate::protocol::TableFormat::Parquet,
        nullable_columns: Default::default(),
        column_ids: Default::default(),
        schema: std::iter::once(("id".into(), crate::protocol::ColumnType::Int64))
            .chain((0..10).map(|i| (format!("c{i}"), crate::protocol::ColumnType::Int64)))
            .collect(),
    };
    let rows = (0..100)
        .map(|id| {
            table
                .schema
                .keys()
                .map(|name| (name.clone(), Scalar::Int64(id)))
                .collect::<Row>()
        })
        .collect();
    let range = KeyRange {
        lower: None,
        upper: None,
    };
    crate::scheduling::with_task_limit(task_budget, || {
        let parts = encode_partition_range(&table, rows, range, PartitionSize::default()).unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].range.upper, Some(Key::Int64(50)));
        assert_eq!(parts[1].range.lower, Some(Key::Int64(50)));
        for part in parts {
            assert_eq!(part.row_count, 50);
            assert!(
                super::super::memory_shape(
                    &table,
                    part.row_count as usize,
                    part.payload_bytes as usize,
                    part.bytes.len(),
                )
                .unwrap()
                    <= task_budget * 3 / 8
            );
            super::super::decode(&table, part.bytes.into(), Some(part.row_count)).unwrap();
        }
    });
}

#[test]
fn incremental_emission_stops_on_error_and_validates_all_rows_before_output() {
    let table: TableDescriptor = serde_json::from_value(json!({"id":"00000000-0000-0000-0000-000000000006","name":"items","columns":[["id", "int"]],"key":"id","format":"parquet"})).unwrap();
    let rows: Vec<Row> = [3, 1, 2]
        .into_iter()
        .map(|id| serde_json::from_value(json!({"id":id})).unwrap())
        .collect();
    let range = KeyRange {
        lower: None,
        upper: None,
    };
    let target = "1B".parse().unwrap();
    let mut calls = 0;
    let err = encode_partition_range_each(&table, rows.clone(), range.clone(), target, |_| {
        calls += 1;
        Err(error(ErrorCode::Conflict, "stop"))
    })
    .unwrap_err();
    assert_eq!(calls, 1);
    assert_eq!(err.code, ErrorCode::Conflict);
    assert_eq!(err.message, "stop");

    // A later invalid row must fail before a caller can upload any earlier file.
    // The tiny target would emit each valid row separately without preflight.
    let mut malformed = rows.clone();
    malformed.push(serde_json::from_value(json!({"id":"wrong type"})).unwrap());
    let mut duplicate = rows.clone();
    duplicate.push(rows[0].clone());
    for (input, input_range, code) in [
        (malformed, range.clone(), ErrorCode::ValidationError),
        (duplicate, range.clone(), ErrorCode::Conflict),
        (
            rows,
            KeyRange {
                lower: None,
                upper: Some(crate::protocol::Key::Int64(3)),
            },
            ErrorCode::ValidationError,
        ),
    ] {
        let mut emissions = 0;
        let err = encode_partition_range_each(&table, input, input_range, target, |_| {
            emissions += 1;
            Ok(())
        })
        .unwrap_err();
        assert_eq!(err.code, code);
        assert_eq!(err.outcome, crate::protocol::Outcome::NotApplied);
        assert_eq!(emissions, 0);
    }
    encode_partition_range_each(&table, vec![], range, target, |_| panic!("empty emission"))
        .unwrap();
}
