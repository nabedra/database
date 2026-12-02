use super::*;
use crate::{protocol::Key, storage::KeyRange};
use serde_json::json;

fn table() -> TableDescriptor {
    serde_json::from_value(json!({
        "id": uuid::Uuid::nil(),
        "name": "memory",
        "key": "id",
        "format": "parquet",
        "schema": {"id": "int64", "text": "utf8"},
    }))
    .unwrap()
}

fn row(id: i64, text: String) -> Row {
    [
        ("id".into(), Scalar::Int64(id)),
        ("text".into(), Scalar::Utf8(text)),
    ]
    .into()
}

fn range() -> KeyRange {
    KeyRange {
        lower: None,
        upper: None,
    }
}

fn file(table: &TableDescriptor, rows: &[Row], bytes: &[u8]) -> PartitionFile {
    PartitionFile {
        object: "fixture".into(),
        range: range(),
        row_count: rows.len() as u64,
        byte_size: bytes.len() as u64,
        payload_bytes: validate_rows(table, rows).unwrap() as u64,
    }
}

#[test]
fn task_budget_is_independent_of_the_shard_cap() {
    let table = table();
    let rows = vec![row(1, "x".repeat(16 * 1024))];
    let bytes = encode(&table, &rows).unwrap();
    crate::scheduling::with_task_limit(1024, || {
        assert_eq!(
            encode(&table, &rows).unwrap_err().code,
            ErrorCode::LimitExceeded
        );
        assert_eq!(
            decode(&table, bytes.clone().into(), Some(1))
                .unwrap_err()
                .code,
            ErrorCode::LimitExceeded
        );
        assert!(check_memory_shape(&table, usize::MAX, usize::MAX, usize::MAX).is_err());
    });
    assert_eq!(decode(&table, bytes.into(), Some(1)).unwrap(), rows);
}

#[test]
fn splits_on_decoded_strings_below_the_encoded_target() {
    let table = table();
    let text = "x".repeat(1 << 20);
    let rows = (0..10).map(|id| row(id, text.clone())).collect::<Vec<_>>();
    assert_eq!(
        encode(&table, &rows).unwrap_err().code,
        ErrorCode::LimitExceeded
    );
    let parts = encode_partition_range(&table, rows.clone(), range(), Default::default()).unwrap();
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0].range.upper, Some(Key::Int64(5)));
    assert_eq!(parts[1].range.lower, Some(Key::Int64(5)));
    let mut decoded = Vec::new();
    for part in parts {
        assert!(part.bytes.len() < 6 << 20);
        decoded.extend(decode(&table, part.bytes.into(), Some(part.row_count)).unwrap());
    }
    assert_eq!(decoded, rows);
}

#[test]
fn oversized_singleton_aborts_before_emission() {
    let table = table();
    let rows = vec![row(0, String::new()), row(1, "x".repeat(8 << 20))];
    let failure = encode_partition_range_each(&table, rows, range(), Default::default(), |_| {
        panic!("no emission for an impossible range")
    })
    .unwrap_err();
    assert_eq!(failure.code, ErrorCode::LimitExceeded);
    assert_eq!(failure.outcome, Outcome::NotApplied);
}

#[test]
fn compact_null_runs_and_row_overhead_are_bounded_on_every_read_path() {
    let mut table = table();
    table.schema.remove("text");
    for i in 0..31 {
        let name = format!("field_{i}");
        table.schema.insert(name.clone(), ColumnType::Bool);
        table.nullable_columns.insert(name);
    }
    let rows = (0..3_000)
        .map(|id| Row::from([("id".into(), Scalar::Int64(id))]))
        .collect::<Vec<_>>();
    // Build an over-budget file by calling the raw writer. Each all-null
    // column is a short RLE definition-level run with no data values.
    let mut bytes = Vec::new();
    encode_into(&table, &rows, &mut bytes).unwrap();
    assert!(bytes.len() < 64 << 10);
    let file = file(&table, &rows, &bytes);
    assert!(file.payload_bytes < 2 << 20);
    let bytes = Bytes::from(bytes);
    assert_eq!(
        decode(&table, bytes.clone(), Some(file.row_count))
            .err()
            .expect("over-budget materialization must fail")
            .code,
        ErrorCode::LimitExceeded
    );
    assert_eq!(
        partition_batches(&table, bytes.clone(), file.row_count)
            .err()
            .unwrap()
            .code,
        ErrorCode::LimitExceeded
    );
    assert_eq!(
        stream::ProjectedReader::open(&table, bytes, &file, vec![31], 200, 1)
            .err()
            .unwrap()
            .code,
        ErrorCode::LimitExceeded
    );
    let parts = encode_partition_range(&table, rows, range(), Default::default()).unwrap();
    assert_eq!(parts.len(), 2);
    for part in parts {
        let decoded = decode(&table, part.bytes.into(), Some(part.row_count)).unwrap();
        assert_eq!(decoded[0]["field_0"], Scalar::Null);
    }
}

#[test]
fn stable_id_binding_handles_add_drop_and_readd_in_rows_batches_and_streams() {
    let mut old = table();
    old.column_ids = [("id".into(), u64::MAX), ("text".into(), 5)].into();
    let rows = [row(3, "old".into()), row(9, "retired".into())];
    let bytes: Bytes = encode(&old, &rows).unwrap().into();
    let file = file(&old, &rows, &bytes);

    let mut added = old.clone();
    added.schema.insert("a_first".into(), ColumnType::Bool);
    added.column_ids.insert("a_first".into(), 1);
    added.nullable_columns.insert("a_first".into());
    let decoded = decode_partition(&added, bytes.clone(), &file).unwrap();
    assert_eq!(decoded[0]["a_first"], Scalar::Null);
    assert_eq!(decoded[1]["text"], Scalar::Utf8("retired".into()));

    let mut dropped = added;
    dropped.schema.remove("text");
    dropped.column_ids.remove("text");
    let decoded = decode_partition(&dropped, bytes.clone(), &file).unwrap();
    assert!(!decoded[0].contains_key("text"));

    let mut readded = dropped;
    readded.schema.insert("text".into(), ColumnType::Utf8);
    readded.column_ids.insert("text".into(), 6);
    readded.nullable_columns.insert("text".into());
    let decoded = decode_partition(&readded, bytes.clone(), &file).unwrap();
    assert_eq!(decoded[0]["text"], Scalar::Null);
    assert_eq!(decoded[1]["id"], Scalar::Int64(9));
    assert_eq!(decode_partition(&old, bytes.clone(), &file).unwrap(), rows);

    let (mut batches, rows_seen, physical_payload) =
        partition_batches(&readded, bytes.clone(), file.row_count).unwrap();
    assert_eq!(
        (rows_seen, physical_payload as u64),
        (2, file.payload_bytes)
    );
    let batch = batches.next().unwrap().unwrap();
    assert_eq!(batch.schema().field(0).name(), "a_first");
    assert_eq!(batch.column(2).null_count(), 2);

    let mut projected =
        stream::ProjectedReader::open(&readded, bytes.clone(), &file, vec![2, 1], 1, 1).unwrap();
    assert_eq!(
        projected.next_row(&readded).unwrap(),
        Row::from([
            ("id".into(), Scalar::Int64(9)),
            ("text".into(), Scalar::Null)
        ])
    );
    assert!(projected.next_row(&readded).is_err());

    let mut missing_only =
        stream::ProjectedReader::open(&readded, bytes, &file, vec![2], 1, 1).unwrap();
    assert_eq!(
        missing_only.next_row(&readded).unwrap(),
        Row::from([("text".into(), Scalar::Null)])
    );
}

#[test]
fn nullable_omission_and_explicit_null_round_trip_and_missing_required_is_rejected() {
    let mut table = table();
    table.column_ids = [("id".into(), 1), ("text".into(), 2)].into();
    table.nullable_columns.insert("text".into());
    let rows = (0..133)
        .map(|id| {
            let mut row = row(id, format!("value-{id}"));
            match id % 3 {
                0 => {
                    row.remove("text");
                }
                1 => {
                    row.insert("text".into(), Scalar::Null);
                }
                _ => {}
            }
            row
        })
        .collect::<Vec<_>>();
    let bytes: Bytes = encode(&table, &rows).unwrap().into();
    let file = file(&table, &rows, &bytes);
    let decoded = decode_partition(&table, bytes.clone(), &file).unwrap();
    for (input, output) in rows.iter().zip(decoded) {
        assert_eq!(output["text"], *input.get("text").unwrap_or(&Scalar::Null));
    }
    let mut projected =
        stream::ProjectedReader::open(&table, bytes.clone(), &file, vec![1], 63, 66).unwrap();
    for input in &rows[63..129] {
        assert_eq!(
            projected.next_row(&table).unwrap()["text"],
            *input.get("text").unwrap_or(&Scalar::Null)
        );
    }
    let mut missing_key = table.clone();
    missing_key.column_ids.insert("id".into(), 99);
    assert_eq!(
        decode(&missing_key, bytes.clone(), Some(file.row_count))
            .unwrap_err()
            .code,
        ErrorCode::StorageUnavailable
    );
    table.nullable_columns.clear();
    assert_eq!(
        decode(&table, bytes, Some(file.row_count))
            .unwrap_err()
            .code,
        ErrorCode::StorageUnavailable
    );
    assert_eq!(
        encode(&table, &rows).unwrap_err().code,
        ErrorCode::ValidationError
    );
}

#[test]
fn stable_descriptors_never_fall_back_to_legacy_names() {
    let legacy = table();
    let bytes = encode(&legacy, &[row(1, "old".into())]).unwrap();
    let mut stable = legacy;
    stable.column_ids = [("id".into(), 1), ("text".into(), 2)].into();
    assert_eq!(
        decode(&stable, bytes.into(), Some(1)).unwrap_err().code,
        ErrorCode::StorageUnavailable
    );
}

#[test]
fn the_range_encoder_has_no_table_row_count_limit() {
    let mut table = table();
    table.schema.remove("text");
    let rows = (0..100_001)
        .map(|id| Row::from([("id".into(), Scalar::Int64(id))]))
        .collect();
    let mut seen = 0;
    encode_partition_range_each(&table, rows, range(), Default::default(), |part| {
        assert!(part.row_count < 100_001);
        assert!(part.bytes.len() < 1 << 20);
        seen += part.row_count;
        let part_file = PartitionFile {
            object: "fixture".into(),
            range: part.range,
            row_count: part.row_count,
            byte_size: part.bytes.len() as u64,
            payload_bytes: part.payload_bytes,
        };
        let rows = decode_partition(&table, part.bytes.into(), &part_file)?;
        assert_eq!(rows.last().unwrap()["id"], Scalar::Int64(seen as i64 - 1));
        Ok(())
    })
    .unwrap();
    assert_eq!(seen, 100_001);
}

#[test]
fn empty_and_small_shards_read_with_the_worker_estimate() {
    let table = table();
    let empty = encode(&table, &[]).unwrap();
    assert!(decode(&table, empty.into(), Some(0)).unwrap().is_empty());

    let rows = [row(1, "abc".into())];
    let bytes = encode(&table, &rows).unwrap();
    let file = file(&table, &rows, &bytes);
    let worker_bytes =
        memory_shape(&table, rows.len(), file.payload_bytes as usize, bytes.len()).unwrap();
    crate::scheduling::with_task_limit(worker_bytes, || {
        assert_eq!(decode_partition(&table, bytes.into(), &file).unwrap(), rows);
    });
}

#[test]
fn projected_reads_bound_null_expansion_to_the_current_batch() {
    let mut before = table();
    before.schema.remove("text");
    before.column_ids.insert("id".into(), 1);
    let rows = (0..3_000)
        .map(|id| Row::from([("id".into(), Scalar::Int64(id))]))
        .collect::<Vec<_>>();
    let bytes: Bytes = encode(&before, &rows).unwrap().into();
    let file = file(&before, &rows, &bytes);

    let mut after = before;
    for id in 2..33 {
        let name = format!("add_{id:02}");
        after.schema.insert(name.clone(), ColumnType::Utf8);
        after.column_ids.insert(name.clone(), id);
        after.nullable_columns.insert(name);
    }
    assert_eq!(
        decode_partition(&after, bytes.clone(), &file)
            .err()
            .unwrap()
            .code,
        ErrorCode::LimitExceeded
    );
    let mut reader =
        stream::ProjectedReader::open(&after, bytes, &file, vec![0, 31], 123, 80).unwrap();
    for id in 123..203 {
        assert_eq!(
            reader.next_row(&after).unwrap(),
            Row::from([
                ("add_02".into(), Scalar::Null),
                ("id".into(), Scalar::Int64(id))
            ])
        );
    }
    assert!(reader.next_row(&after).is_err());
}
