use super::*;
use serde_json::{Value, json};

const BUDGET: u64 = 16 << 20;

fn table() -> TableDescriptor {
    serde_json::from_value(json!({
        "id": "00000000-0000-0000-0000-000000000001",
        "name": "samples",
        "schema": {"i":"int64", "f":"float64", "s":"utf8", "b":"bool"},
        "key": "i",
        "format": "parquet",
    }))
    .unwrap()
}

fn query(table: &TableDescriptor, groups: Value, specs: Value, order: Value) -> Query {
    let query: Query = serde_json::from_value(json!({
        "select":null, "filter":null, "group_by":groups, "aggregates":specs,
        "order_by":order, "limit":null,
    }))
    .unwrap();
    query.validate(&table.schema).unwrap();
    query
}

fn row(i: i64, f: f64, s: &str, b: bool) -> Row {
    Row::from([
        ("i".into(), Scalar::Int64(i)),
        ("f".into(), Scalar::Float64(f)),
        ("s".into(), Scalar::Utf8(s.into())),
        ("b".into(), Scalar::Bool(b)),
    ])
}

fn across_worker(table: &TableDescriptor, query: &Query, rows: Vec<Row>) -> Groups {
    let count = rows.len() as u64;
    let groups = fold(table, query, rows, BUDGET).unwrap();
    let mut wire = Vec::new();
    groups.encode(&mut wire).unwrap();
    let decoded =
        Groups::decode(wire.as_slice(), table, query, count, groups.len(), BUDGET).unwrap();
    assert_eq!(decoded.memory_bytes(), groups.memory_bytes());
    decoded
}

#[test]
fn empty_global_and_grouped_queries() {
    let table = table();
    let mut query = query(
        &table,
        Value::Null,
        json!([
            {"name":"n", "fn":"count", "column":null},
            {"name":"i_total", "fn":"sum", "column":"i"},
            {"name":"f_total", "fn":"sum", "column":"f"},
            {"name":"avg", "fn":"avg", "column":"f"},
            {"name":"first", "fn":"min", "column":"s"},
            {"name":"last", "fn":"max", "column":"i"},
        ]),
        Value::Null,
    );
    let part = across_worker(&table, &query, Vec::new());
    assert_eq!(part.len(), 0);
    let result = reduce_collect(&table, &query, [part], BUDGET).unwrap();
    assert_eq!(
        serde_json::to_string(&result).unwrap(),
        r#"[{"n":"0","i_total":null,"f_total":null,"avg":null,"first":null,"last":null}]"#
    );
    assert_eq!(
        reduce_count(&table, &query, [], BUDGET).unwrap().as_u64(),
        Some(1)
    );
    query.limit = Some(0_u64.into());
    assert!(
        reduce_collect(&table, &query, [], BUDGET)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reduce_count(&table, &query, [], BUDGET).unwrap().as_u64(),
        Some(0)
    );
    query.limit = None;
    query.group_by = Some(vec!["b".into()]);
    assert!(
        reduce_collect(&table, &query, [], BUDGET)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reduce_count(&table, &query, [], BUDGET).unwrap().as_u64(),
        Some(0)
    );
}

#[test]
fn float_and_bool_keys_use_signed_zero_and_tie_breaks() {
    let table = table();
    let query = query(
        &table,
        json!(["f", "b"]),
        json!([
            {"name":"n", "fn":"count", "column":null},
            {"name":"first", "fn":"min", "column":"s"},
            {"name":"last", "fn":"max", "column":"s"},
        ]),
        json!({"column":"n", "desc":true}),
    );
    let parts = [
        across_worker(
            &table,
            &query,
            vec![row(1, -0.0, "é", true), row(2, 1.1, "c", true)],
        ),
        across_worker(
            &table,
            &query,
            vec![row(3, 0.0, "Ω\n", true), row(4, 0.0, "z", false)],
        ),
        across_worker(
            &table,
            &query,
            vec![row(5, -0.0, "a", false), row(6, 1.1, "d", true)],
        ),
    ];
    let result = reduce_collect(&table, &query, parts, BUDGET).unwrap();
    assert_eq!(
        serde_json::to_string(&result).unwrap(),
        concat!(
            r#"[{"f":0.0,"b":false,"n":"2","first":"a","last":"z"},"#,
            r#"{"f":0.0,"b":true,"n":"2","first":"é","last":"Ω\n"},"#,
            r#"{"f":1.1,"b":true,"n":"2","first":"c","last":"d"}]"#,
        )
    );
}

#[test]
fn partition_float_fold_and_merge_order() {
    let table = table();
    let query = query(
        &table,
        Value::Null,
        json!([
            {"name":"total", "fn":"sum", "column":"f"},
            {"name":"avg", "fn":"avg", "column":"f"},
        ]),
        Value::Null,
    );
    let parts = [
        across_worker(&table, &query, vec![row(1, 1.0, "", false)]),
        across_worker(
            &table,
            &query,
            vec![row(2, 1e16, "", false), row(3, 1.0, "", false)],
        ),
        across_worker(&table, &query, vec![row(4, -1e16, "", false)]),
    ];
    let result = reduce_collect(&table, &query, parts, BUDGET).unwrap();
    assert_eq!(
        serde_json::to_value(result).unwrap(),
        json!([{"total":0.0,"avg":0.0}])
    );
    let parts = [across_worker(
        &table,
        &query,
        vec![row(5, f64::MAX, "", false), row(6, f64::MAX, "", false)],
    )];
    let err = reduce_collect(&table, &query, parts, BUDGET).unwrap_err();
    assert_eq!(err.code, ErrorCode::LimitExceeded);
    assert_eq!(err.message, "aggregate exceeds finite float64");
}

#[test]
fn integer_partials_keep_i128_through_finalization() {
    let table = table();
    let query = query(
        &table,
        Value::Null,
        json!([
            {"name":"total", "fn":"sum", "column":"i"},
            {"name":"avg", "fn":"avg", "column":"i"},
        ]),
        Value::Null,
    );
    let part = || {
        across_worker(
            &table,
            &query,
            vec![
                row(i64::MAX, 0.0, "", false),
                row(i64::MAX - 1, 0.0, "", false),
            ],
        )
    };
    let err = reduce_collect(&table, &query, [part()], BUDGET).unwrap_err();
    assert_eq!(err.code, ErrorCode::LimitExceeded);
    assert_eq!(err.message, "sum exceeds int64");
    assert_eq!(
        reduce_count(&table, &query, [part()], BUDGET).unwrap_err(),
        err
    );
    let compensated = across_worker(&table, &query, vec![row(i64::MIN, 0.0, "", false)]);
    let result = reduce_collect(&table, &query, [part(), compensated], BUDGET).unwrap();
    assert_eq!(
        serde_json::to_value(result).unwrap(),
        json!([{
            "total": i64::MAX - 2, "avg": (i64::MAX - 2) as f64 / 3.0,
        }])
    );
    let sum = i128::from(i64::MAX) * 3 - 2045;
    assert_eq!(
        integer_average(sum, 3),
        f64::from_bits((2.0_f64.powi(63)).to_bits() - 1)
    );
    assert_eq!(integer_average(-sum, 3), -integer_average(sum, 3));
}

#[test]
fn aggregate_body_group_and_memory_limits() {
    let table = table();
    let mut query = query(
        &table,
        json!(["i"]),
        json!([
            {"name":"n", "fn":"count", "column":null},
        ]),
        Value::Null,
    );
    let data = || {
        (0..=MAX_RESULT_ROWS)
            .map(|i| row(i as i64, 0.0, "", false))
            .collect()
    };
    assert_eq!(
        fold(&table, &query, data(), 1024).unwrap_err().code,
        ErrorCode::LimitExceeded
    );
    let part = fold(&table, &query, data(), BUDGET).unwrap();
    assert_eq!(
        reduce_collect(&table, &query, [part], BUDGET)
            .unwrap_err()
            .code,
        ErrorCode::LimitExceeded
    );
    query.limit = Some(3_u64.into());
    let part = fold(&table, &query, data(), BUDGET).unwrap();
    assert_eq!(
        reduce_collect(&table, &query, [part], BUDGET)
            .unwrap()
            .len(),
        3
    );
    let part = fold(&table, &query, data(), BUDGET).unwrap();
    assert_eq!(
        reduce_count(&table, &query, [part], BUDGET)
            .unwrap()
            .as_u64(),
        Some(3)
    );
    query.group_by = Some(vec!["s".into()]);
    let escaped = "\0".repeat(crate::protocol::MAX_BODY_BYTES / 6);
    let part = fold(&table, &query, vec![row(1, 0.0, &escaped, false)], BUDGET).unwrap();
    assert_eq!(
        reduce_collect(&table, &query, [part], BUDGET)
            .unwrap_err()
            .message,
        "serialized result exceeds 8 MiB"
    );
}

#[test]
fn nullable_group_keys_and_partials_survive_worker_transport() {
    let mut table = table();
    table
        .nullable_columns
        .extend(["b".into(), "f".into(), "s".into()]);
    let query = query(
        &table,
        json!(["b"]),
        json!([
            {"name":"all_rows", "fn":"count", "column":null},
            {"name":"present", "fn":"count", "column":"s"},
            {"name":"total", "fn":"sum", "column":"f"},
            {"name":"mean", "fn":"avg", "column":"f"},
            {"name":"least", "fn":"min", "column":"s"},
            {"name":"greatest", "fn":"max", "column":"s"},
        ]),
        json!({"column":"total", "desc":false}),
    );
    let mut missing = row(1, 0.0, "missing", true);
    missing.remove("b");
    missing.remove("s");
    missing.insert("f".into(), Scalar::Null);
    let mut explicit = missing.clone();
    explicit.insert("i".into(), Scalar::Int64(2));
    explicit.insert("b".into(), Scalar::Null);
    explicit.insert("s".into(), Scalar::Null);
    let present = row(3, 5.0, "yes", true);
    let mut same_group_null = row(4, 0.0, "none", true);
    same_group_null.insert("f".into(), Scalar::Null);
    same_group_null.remove("s");
    let mut merged = Groups::default();
    for rows in [vec![missing, present], vec![explicit, same_group_null]] {
        let partition = across_worker(&table, &query, rows);
        merge_into(&mut merged, partition, &query, BUDGET).unwrap();
    }
    let result = reduce_collect(&table, &query, [merged], BUDGET).unwrap();
    assert_eq!(
        serde_json::to_value(result).unwrap(),
        json!([
            {"b":true, "all_rows":"2", "present":"1", "total":5.0, "mean":5.0, "least":"yes", "greatest":"yes"},
            {"b":null, "all_rows":"2", "present":"0", "total":null, "mean":null, "least":null, "greatest":null},
        ])
    );
}

#[test]
fn count_partials_widen_and_sort_numerically() {
    let table = table();
    let query = query(
        &table,
        json!(["i"]),
        json!([{"name":"n", "fn":"count", "column":null}]),
        json!({"column":"n", "desc":true}),
    );
    let part = |key: i64, rows: u64| {
        let wire = format!(
            r#"[ [{{"int64":{key}}}], {{"rows":{rows},"partials":[{{"count":"{rows}"}}]}} ]"#
        );
        Groups::decode(wire.as_bytes(), &table, &query, rows, 1, BUDGET).unwrap()
    };
    for count in [
        "0", "1.5", "null", r#""""#, r#""01""#, r#""-1""#, r#""+1""#, r#"" 1""#, r#""1e0""#,
        r#""１""#,
    ] {
        let wire = format!(r#"[ [{{"int64":1}}], {{"rows":1,"partials":[{{"count":{count}}}]}} ]"#);
        assert!(
            Groups::decode(wire.as_bytes(), &table, &query, 1, 1, BUDGET).is_err(),
            "{count}"
        );
    }
    let boundary = u64::MAX;
    let parts = [part(3, boundary), part(2, 10), part(1, 9), part(3, 1)];
    let result = reduce_collect(&table, &query, parts, BUDGET).unwrap();
    assert_eq!(
        serde_json::to_value(result).unwrap(),
        json!([
            {"i":3,"n":"18446744073709551616"},
            {"i":2,"n":"10"},
            {"i":1,"n":"9"},
        ]),
    );
}
