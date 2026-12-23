#![allow(clippy::disallowed_methods)] // integration tests drive real processes and real time; the phase 7 seam covers server/src
#![cfg(any(feature = "olap", feature = "oltp"))]

use nabedra_database_server::protocol::*;
use serde_json::{Value, json};

const ID: &str = "67e55044-10b1-426f-9247-bb680e5fe0c8";
fn request(op: &str, payload: Value) -> Result<Request, ProtocolError> {
    let body = json!({"request_id":ID,"operation":op,"payload":payload});
    parse_request(&serde_json::to_vec(&body).unwrap())
}
fn table() -> TableDescriptor {
    serde_json::from_value(json!({"id":ID,"name":"users","columns":[["id","text"],["age","int"],["score","float"],["active","bool"]],"key":"id","format":"parquet"})).unwrap()
}
/// The payload of a query with these steps.
fn plan(steps: Value) -> Value {
    json!({"plan":{"version":2,"from":{"table":ID,"columns":["id","age","score","active"]},"steps":steps}})
}
#[test]
fn operation_roundtrips_and_error_envelopes() {
    let row = json!({"id":"a","age":24,"score":1.5,"active":true});
    for (op, payload) in [
        (
            "table.create",
            json!({"name":"users","columns":[["id","text"]],"key":"id","format":"parquet"}),
        ),
        ("table.describe", json!({"name":"users"})),
        ("table.list", json!({})),
        ("table.drop", json!({"table_id":ID})),
        (
            "table.add_column",
            json!({"table_id":ID,"column":["notes","text?"]}),
        ),
        ("table.drop_column", json!({"table_id":ID,"column":"age"})),
        ("table.insert", json!({"table_id":ID,"row":row})),
        (
            "table.insert_many",
            json!({"table_id":ID,"columns":["id","age","score","active"],"values":[["a"],[24],[1.5],[true]]}),
        ),
        ("table.get", json!({"table_id":ID,"key":"a"})),
        (
            "table.update",
            json!({"table_id":ID,"key":"a","values":{"age":25}}),
        ),
        ("table.upsert", json!({"table_id":ID,"row":row})),
        ("table.delete", json!({"table_id":ID,"key":"a"})),
        ("query.collect", plan(json!([]))),
        ("query.count", plan(json!([{"do":"limit","rows":0}]))),
        (
            "query.explain",
            plan(
                json!([{"do":"where","all":[["gt",["col",1],["int","18"]]]},{"do":"limit","rows":10}]),
            ),
        ),
        ("query.collect", json!({"next":"where-it-was"})),
    ] {
        let req = request(op, payload.clone()).unwrap();
        req.operation.validate_for_table(&table()).unwrap();
        assert_eq!(
            serde_json::to_value(&req).unwrap(),
            json!({"request_id":ID,"operation":op,"payload":payload})
        );
        assert_eq!(
            parse_request(&serde_json::to_vec(&req).unwrap()).unwrap(),
            req
        );
    }
    let error = ProtocolError::new(
        ErrorCode::OutcomeUnknown,
        "Publication response lost",
        Outcome::Unknown,
    );
    assert_eq!(error.status_code(), 503);
    assert_eq!(
        serde_json::to_value(ErrorResponse {
            request_id: None,
            error
        })
        .unwrap(),
        json!({"request_id":null,"error":{"code":"outcome_unknown","message":"Publication response lost","outcome":"unknown"}})
    );
    assert_eq!(
        serde_json::to_value(SuccessResponse {
            request_id: uuid::Uuid::parse_str(ID).unwrap(),
            data: ()
        })
        .unwrap(),
        json!({"request_id":ID,"data":null})
    );
}
#[test]
fn strict_shapes_and_operation_classification() {
    assert_eq!(
        request("sql.execute", json!({"code":"anything"}))
            .unwrap_err()
            .code,
        ErrorCode::UnsupportedOperation
    );
    for (op, payload) in [
        ("table.list", json!({"extra":1})),
        ("table.list", json!([])),
        ("table.get", json!({"table_id":"bad","key":"a"})),
        (
            "table.create",
            json!({"name":"x","columns":[["id","text"]],"key":"id","format":"csv"}),
        ),
        ("query.collect", json!({"plan":[]})),
        ("query.collect", json!({"plan":"from t"})),
        (
            "query.collect",
            json!({"plan":{"version":2,"from":{"table":ID,"columns":["id","age","score","active"]}}}),
        ),
        (
            "query.collect",
            json!({"plan":plan(json!([]))["plan"],"extra":0}),
        ),
        ("query.collect", plan(json!([{"do":"eval","code":"True"}]))),
        ("query.collect", json!({"next":1})),
        ("table.insert", json!({"table_id":ID,"row":[{"id":"a"}]})),
        ("table.get", json!({"table_id":ID,"key":true})),
    ] {
        assert_eq!(
            request(op, payload).unwrap_err().code,
            ErrorCode::ValidationError,
            "{op}"
        );
    }
    for raw in [
        r#"{"request_id":"bad","operation":"table.list","payload":{}}"#.to_string(),
        format!(r#"{{"request_id":"{ID}","operation":"table.list","payload":{{}},"extra":1}}"#),
    ] {
        assert_eq!(
            parse_request(raw.as_bytes()).unwrap_err().code,
            ErrorCode::ValidationError
        );
    }
}
#[test]
fn schema_rows_and_exact_scalars() {
    let t = table();
    t.validate().unwrap();
    let mut edge = t.clone();
    edge.schema = (0..128)
        .map(|i| (format!("c{i}"), ColumnType::Int64))
        .collect();
    edge.key = "c0".into();
    edge.validate().unwrap();
    edge.schema.insert("c128".into(), ColumnType::Int64);
    assert!(edge.validate().is_err());
    for name in ["", "1bad", "é", &"x".repeat(65)] {
        assert!(validate_identifier(name).is_err());
    }
    validate_identifier(&"x".repeat(64)).unwrap();
    for columns in [
        vec![],
        vec![("id", ColumnType::Bool)],
        vec![("bad-name", ColumnType::Utf8)],
        vec![("x", ColumnType::Utf8)],
    ] {
        let mut bad = t.clone();
        bad.schema = columns
            .into_iter()
            .map(|(name, ty)| (name.to_owned(), ty))
            .collect();
        assert!(bad.validate().is_err());
    }
    for row in [
        json!({"id":"a","age":1.0,"score":1.0,"active":true}),
        json!({"id":"a","age":true,"score":1.0,"active":true}),
        json!({"id":"a","age":1,"score":1,"active":true}),
        json!({"id":null,"age":1,"score":1.0,"active":true}),
        json!({"id":"a","age":null,"score":1.0,"active":true}),
        json!({"id":"a"}),
        json!({"id":"a","extra":1}),
    ] {
        let req = request("table.insert", json!({"table_id":ID,"row":row})).unwrap();
        assert!(req.operation.validate_for_table(&t).is_err());
    }
    for values in [
        json!({"id":"b"}),
        json!({"unknown":1}),
        json!({"age":false}),
    ] {
        assert!(
            request(
                "table.update",
                json!({"table_id":ID,"key":"a","values":values})
            )
            .unwrap()
            .operation
            .validate_for_table(&t)
            .is_err()
        );
    }
    assert!(
        request("table.update", json!({"table_id":ID,"key":"a","values":{}}))
            .unwrap()
            .operation
            .validate_for_table(&t)
            .is_ok()
    );
    for raw in ["9223372036854775808", "-9223372036854775809", "1e400"] {
        assert!(serde_json::from_str::<Scalar>(raw).is_err(), "{raw}");
    }
    for raw in [
        "-9223372036854775808",
        "9223372036854775807",
        "1.0",
        "true",
        "null",
        "\"literal code is only a string\"",
    ] {
        assert!(serde_json::from_str::<Scalar>(raw).is_ok(), "{raw}");
    }
    assert_eq!(
        serde_json::to_string(&Scalar::Float64(f64::INFINITY)).unwrap(),
        "\"Infinity\""
    );
    assert!(validate_scalar(&Scalar::Float64(f64::NAN), &ColumnType::Float64).is_ok());
    assert!(validate_scalar(&Scalar::Int64(1), &ColumnType::Float64).is_err());
}
#[test]
fn query_depth_and_limits_are_enforced() {
    // As deep as an expression can be, with the request around it.
    let deep = |levels: usize| {
        let expression = (1..levels).fold(json!(["col", 3]), |inner, _| json!(["not", inner]));
        request(
            "query.collect",
            plan(json!([{"do":"where","all":[expression]}])),
        )
    };
    deep(nabedra_protocol::plan::MAX_EXPRESSION_DEPTH).unwrap();
    assert_eq!(
        deep(nabedra_protocol::plan::MAX_EXPRESSION_DEPTH + 1)
            .unwrap_err()
            .code,
        ErrorCode::ValidationError
    );
    let batch = |rows: usize| {
        let payload = json!({"table_id":ID,"columns":["id"],"values":[vec!["a"; rows]]});
        let body = json!({"request_id":ID,"operation":"table.insert_many","payload":payload});
        parse_oltp_request(&serde_json::to_vec(&body).unwrap())
    };
    batch(MAX_BATCH_ROWS).unwrap();
    assert_eq!(
        batch(MAX_BATCH_ROWS + 1).unwrap_err().code,
        ErrorCode::LimitExceeded
    );
    assert_eq!(
        parse_request(&vec![b' '; MAX_BODY_BYTES + 1])
            .unwrap_err()
            .code,
        ErrorCode::LimitExceeded
    );
}

#[test]
fn scalar_syntax_survives_rows() {
    // Lists and records are read by the type of their column.
    let nested = |raw: &'static str| (raw, Some(Scalar::Nested(raw.into())));
    let cases = [
        ("-9223372036854775808", Some(Scalar::Int64(i64::MIN))),
        ("9223372036854775807", Some(Scalar::Int64(i64::MAX))),
        ("1", Some(Scalar::Int64(1))),
        ("1.0", Some(Scalar::Float64(1.0))),
        ("1e0", Some(Scalar::Float64(1.0))),
        ("1E+2", Some(Scalar::Float64(100.0))),
        ("true", Some(Scalar::Bool(true))),
        (r#""literal""#, Some(Scalar::Utf8("literal".into()))),
        ("9223372036854775808", None),
        ("-9223372036854775809", None),
        ("1e400", None),
        nested(r#"{"$serde_json::private::Number":"1"}"#),
        nested(r#"{"$serde_json::private::RawValue":"1"}"#),
        nested("{}"),
        nested("[]"),
        ("null", Some(Scalar::Null)),
    ];
    for (literal, expected) in cases {
        let scalar = serde_json::from_str::<Scalar>(literal);
        assert_eq!(scalar.ok(), expected, "direct scalar {literal}");
        let payload = format!(r#"{{"table_id":"{ID}","row":{{"id":{literal}}}}}"#);
        let raw =
            format!(r#"{{"request_id":"{ID}","operation":"table.insert","payload":{payload}}}"#);
        // Adjacent enum tags may appear after their payload on the wire.
        let operation = format!(r#"{{"payload":{payload},"operation":"table.insert"}}"#);
        assert_eq!(
            serde_json::from_str::<Operation>(&operation).is_ok(),
            expected.is_some(),
            "operation {literal}"
        );
        assert_eq!(
            serde_json::from_str::<Request>(&raw).is_ok(),
            expected.is_some(),
            "request {literal}"
        );
        match (parse_request(raw.as_bytes()), expected) {
            (Ok(parsed), Some(expected)) => {
                let Operation::Insert(p) = parsed.operation else {
                    unreachable!()
                };
                assert_eq!(p.row["id"], expected);
            }
            (Err(error), None) => {
                assert_eq!(error.code, ErrorCode::ValidationError, "{literal}")
            }
            (read, expected) => panic!("{literal}: {read:?} isn't {expected:?}"),
        }
    }
    for marker in [
        "$serde_json::private::Number",
        "$serde_json::private::RawValue",
    ] {
        // It stays the object that it is. No name in it makes a number of it.
        let read = serde_json::from_value::<Scalar>(json!({marker:"1"}));
        assert!(!matches!(read, Ok(Scalar::Int64(_))), "{read:?}");
    }
}

/// O01/O21: limits of a query and counts of rows do not inherit OLAP table caps.
#[test]
fn count_requests_and_results_have_no_table_ceiling() {
    for n in [100_001_u64, 1 << 40, i64::MAX as u64] {
        let raw = json!({
            "request_id": ID, "operation": "query.count",
            "payload": plan(json!([{"do":"limit","rows":n}]))
        });
        for request in [
            parse_request(&serde_json::to_vec(&raw).unwrap()).unwrap(),
            parse_oltp_request(&serde_json::to_vec(&raw).unwrap()).unwrap(),
        ] {
            let Operation::Count(payload) = request.operation else {
                panic!("count operation")
            };
            assert!(matches!(
                payload.plan.plan().steps[..],
                [nabedra_protocol::plan::Step::Limit { rows, .. }] if rows == n
            ));
        }
    }
    for n in [100_001_u64, 1 << 40, u64::MAX] {
        let response = SuccessResponse {
            request_id: uuid::Uuid::parse_str(ID).unwrap(),
            data: n,
        };
        let bytes = serde_json::to_vec(&response).unwrap();
        let decoded: SuccessResponse<u64> = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded.data, n);
    }
}
