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

#[test]
fn ordinary_reads_of_a_populated_shard_survive_a_nullable_add() {
    let mut before = table();
    before.schema.remove("text");
    before.column_ids.insert("id".into(), 1);
    let rows = (0..40_000)
        .map(|id| Row::from([("id".into(), Scalar::Int64(id))]))
        .collect::<Vec<_>>();
    let bytes: Bytes = encode(&before, &rows).unwrap().into();
    let file = file(&before, &rows, &bytes);
    drop(rows);

    let mut after = before;
    after.schema.insert("added".into(), ColumnType::Utf8);
    after.column_ids.insert("added".into(), 2);
    after.nullable_columns.insert("added".into());
    assert_eq!(
        decode_partition(&after, bytes.clone(), &file)
            .unwrap_err()
            .code,
        ErrorCode::LimitExceeded
    );
    assert_eq!(
        partition_batches(&after, bytes.clone(), file.row_count)
            .err()
            .unwrap()
            .code,
        ErrorCode::LimitExceeded
    );

    let physical = (40_000, file.payload_bytes as usize);
    crate::scheduling::with_task_limit(35 << 20, || {
        let key = Key::Int64(39_999);
        assert_eq!(
            read_partition_key(&after, bytes.clone(), &file, &key).unwrap(),
            (
                physical.0,
                physical.1,
                Some(Row::from([
                    ("added".into(), Scalar::Null),
                    ("id".into(), Scalar::Int64(39_999)),
                ])),
            )
        );
        assert_eq!(
            read_partition_key(&after, bytes.clone(), &file, &Key::Int64(40_000)).unwrap(),
            (physical.0, physical.1, None)
        );

        for projection in [vec![], vec![0], vec![1], vec![1, 0, 0]] {
            let mut seen = 0;
            let stats =
                scan_partition_batches(&after, bytes.clone(), &file, projection.clone(), |batch| {
                    if projection.contains(&0) {
                        assert_eq!(batch.schema_ref().field(0).name(), "added");
                        assert_eq!(batch.column(0).null_count(), batch.num_rows());
                    }
                    if projection.contains(&1) {
                        let index = usize::from(projection.contains(&0));
                        assert_eq!(batch.schema_ref().field(index).name(), "id");
                        let keys = batch
                            .column(index)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap();
                        assert!(
                            keys.values()
                                .iter()
                                .copied()
                                .eq(seen..seen + batch.num_rows() as i64)
                        );
                    }
                    assert!(batch.num_rows() <= 64);
                    seen += batch.num_rows() as i64;
                    Ok(())
                })
                .unwrap();
            assert_eq!(stats, physical);
            assert_eq!(seen, 40_000);
        }
    });
}

#[test]
fn bounded_lookup_of_a_near_limit_shard_can_expand_a_wide_row() {
    let mut before = table();
    before.column_ids = [("id".into(), 1), ("text".into(), 2)].into();
    let metadata = budget::writer_metadata(2, true).unwrap();
    let text_len = (MAX_DECODED_PARTITION_BYTES - metadata - 2_048) / 8;
    let rows = [row(3, "x".repeat(text_len))];
    let bytes: Bytes = encode(&before, &rows).unwrap().into();
    let file = file(&before, &rows, &bytes);
    let mut after = before;
    for id in 3..=protocol::MAX_SCHEMA_COLUMNS as u64 {
        let name = format!("added_{id}");
        after.schema.insert(name.clone(), ColumnType::Int64);
        after.column_ids.insert(name.clone(), id);
        after.nullable_columns.insert(name);
    }

    assert_eq!(
        decode_partition(&after, bytes.clone(), &file)
            .unwrap_err()
            .code,
        ErrorCode::LimitExceeded
    );
    let (_, payload, found) = read_partition_key(&after, bytes, &file, &Key::Int64(3)).unwrap();
    let found = found.unwrap();
    assert_eq!(payload as u64, file.payload_bytes);
    assert_eq!(found.len(), after.schema.len());
    assert_eq!(found["text"], rows[0]["text"]);
    assert!(
        after
            .nullable_columns
            .iter()
            .all(|name| found[name] == Scalar::Null)
    );
}

#[test]
fn projected_partition_reads_verify_the_physical_file_and_every_key() {
    let mut table = table();
    table.schema.insert("id".into(), ColumnType::Utf8);
    table.column_ids = [("id".into(), 1), ("text".into(), 2)].into();
    let make_row = |key: &str| {
        Row::from([
            ("id".into(), Scalar::Utf8(key.into())),
            ("text".into(), Scalar::Utf8("entry".into())),
        ])
    };
    let sorted = [make_row("alpha"), make_row("omega")];
    let bytes: Bytes = encode(&table, &sorted).unwrap().into();
    let part = file(&table, &sorted, &bytes);
    let sought = Key::Utf8("alpha".into());
    assert_eq!(
        read_partition_key(&table, bytes.clone(), &part, &sought)
            .unwrap()
            .2,
        Some(sorted[0].clone())
    );

    let reversed = [sorted[1].clone(), sorted[0].clone()];
    let unordered: Bytes = encode(&table, &reversed).unwrap().into();
    let reversed_part = file(&table, &reversed, &unordered);
    let mut wrong_payload = part.clone();
    wrong_payload.payload_bytes += 1;
    let mut wrong_size = part.clone();
    wrong_size.byte_size -= 1;
    let mut wrong_range = part;
    wrong_range.range.upper = Some(Key::Utf8("omega".into()));

    for (bytes, part) in [
        (unordered, reversed_part),
        (bytes.clone(), wrong_payload),
        (bytes.clone(), wrong_size),
        (bytes, wrong_range),
    ] {
        assert_eq!(
            read_partition_key(&table, bytes.clone(), &part, &sought)
                .unwrap_err()
                .code,
            ErrorCode::StorageUnavailable
        );
        assert_eq!(
            scan_partition_batches(&table, bytes, &part, [1], |_| {
                panic!("verify the entire partition before visiting batches")
            })
            .unwrap_err()
            .code,
            ErrorCode::StorageUnavailable
        );
    }
}
