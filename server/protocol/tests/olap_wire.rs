use nabedra_protocol::{
    protocol::{
        ColumnType, ErrorCode, MAX_SCHEMA_COLUMNS, Operation, Predicate, Query, Row, Scalar,
        TableDescriptor, parse_oltp_request, parse_request,
    },
    query_semantics::{compare_rows, evaluate_predicate, matches_filter},
};
use serde_json::{Value, json};
use std::cmp::Ordering;

const TABLE_ID: &str = "b75e3fa6-bcc0-4d7c-a875-2d5fa39ad188";
const OTHER_ID: &str = "b75e3fa6-bcc0-4d7c-a875-2d5fa39ad189";

fn table_wire() -> Value {
    json!({
        "id": TABLE_ID,
        "name": "orders",
        "schema": {"id":"int64", "active":"bool", "quantity":"int64"},
        "key": "id",
        "format": "parquet"
    })
}

fn descriptor() -> TableDescriptor {
    let mut wire = table_wire();
    wire["nullable_columns"] = json!(["quantity"]);
    wire["column_ids"] = json!({"active": 1, "id": 2, "quantity": 3});
    serde_json::from_value(wire).unwrap()
}

fn request_wire(operation: &str, payload: Value) -> Value {
    json!({"request_id": OTHER_ID, "operation": operation, "payload": payload})
}

fn bytes(wire: &Value) -> Vec<u8> {
    serde_json::to_vec(wire).unwrap()
}

fn operation(operation: &str, payload: Value) -> Operation {
    parse_request(&bytes(&request_wire(operation, payload)))
        .unwrap()
        .operation
}

fn query_wire(filter: Value) -> Value {
    json!({
        "select": null, "filter": filter, "group_by": null, "aggregates": null,
        "order_by": null, "limit": null
    })
}

#[test]
fn descriptor_keeps_the_legacy_schema_wire_shape() {
    let wire = table_wire();
    let legacy: TableDescriptor = serde_json::from_value(wire.clone()).unwrap();
    legacy.validate().unwrap();
    assert!(legacy.nullable_columns.is_empty());
    assert!(legacy.column_ids.is_empty());
    assert_eq!(serde_json::to_value(legacy).unwrap(), wire);

    let table = descriptor();
    table.validate().unwrap();
    let wire = serde_json::to_value(&table).unwrap();
    assert_eq!(wire["schema"], table_wire()["schema"]);
    assert_eq!(wire["column_ids"]["quantity"], 3);
    assert_eq!(wire["nullable_columns"], json!(["quantity"]));
    assert_eq!(
        serde_json::from_value::<TableDescriptor>(wire).unwrap(),
        table
    );

    let mut invalid = table.clone();
    invalid.column_ids.remove("quantity");
    assert!(invalid.validate().is_err());
    invalid.column_ids.insert("unrelated".into(), 3);
    assert!(invalid.validate().is_err());
    invalid.column_ids.remove("unrelated");
    invalid.column_ids.insert("quantity".into(), 2);
    assert!(invalid.validate().is_err());

    for column in ["id", "missing"] {
        let mut invalid = table.clone();
        invalid.nullable_columns.insert(column.into());
        assert!(invalid.validate().is_err());
    }
}

#[test]
fn create_accepts_only_known_non_key_nullable_columns() {
    let mut payload = table_wire();
    payload.as_object_mut().unwrap().remove("id");
    let legacy = request_wire("table.create", payload.clone());
    let parsed = parse_oltp_request(&bytes(&legacy)).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), legacy);

    payload["nullable_columns"] = json!(["quantity"]);
    let wire = request_wire("table.create", payload.clone());
    let parsed = parse_request(&bytes(&wire)).unwrap();
    assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
    assert_eq!(
        parse_oltp_request(&bytes(&wire)).unwrap_err().code,
        ErrorCode::ValidationError
    );
    for invalid in [
        json!(["id"]),
        json!(["missing"]),
        json!("quantity"),
        Value::Null,
    ] {
        payload["nullable_columns"] = invalid;
        assert!(parse_request(&bytes(&request_wire("table.create", payload.clone()))).is_err());
    }
    payload["nullable_columns"] = json!(["quantity"]);
    payload["column_ids"] = json!({"id": 1, "active": 2, "quantity": 3});
    assert!(parse_request(&bytes(&request_wire("table.create", payload))).is_err());
}

#[test]
fn column_mutations_round_trip_and_check_the_resolved_schema() {
    let table = descriptor();
    for (name, payload) in [
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":"region","type":"utf8"}),
        ),
        (
            "table.drop_column",
            json!({"table_id":TABLE_ID,"column":"quantity"}),
        ),
    ] {
        let wire = request_wire(name, payload);
        let parsed = parse_request(&bytes(&wire)).unwrap();
        assert_eq!(parsed.operation.name(), name);
        assert!(parsed.operation.is_mutation());
        parsed.operation.validate_for_table(&table).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
        assert_eq!(
            parse_oltp_request(&bytes(&wire)).unwrap_err().code,
            ErrorCode::UnsupportedOperation
        );
    }

    for (name, payload) in [
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":"quantity","type":"bool"}),
        ),
        (
            "table.drop_column",
            json!({"table_id":TABLE_ID,"column":"id"}),
        ),
        (
            "table.drop_column",
            json!({"table_id":TABLE_ID,"column":"missing"}),
        ),
        (
            "table.drop_column",
            json!({"table_id":OTHER_ID,"column":"quantity"}),
        ),
    ] {
        assert!(operation(name, payload).validate_for_table(&table).is_err());
    }

    for (name, payload) in [
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":"bad-name","type":"utf8"}),
        ),
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":"region"}),
        ),
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":"region","type":"null"}),
        ),
        (
            "table.drop_column",
            json!({"table_id":TABLE_ID,"column":"quantity","type":"int64"}),
        ),
    ] {
        assert!(parse_request(&bytes(&request_wire(name, payload))).is_err());
    }

    let mut full = table.clone();
    full.column_ids.clear();
    let additional = MAX_SCHEMA_COLUMNS - full.schema.len();
    for index in 0..additional {
        full.schema
            .insert(format!("col_{index}"), ColumnType::Int64);
    }
    let add = operation(
        "table.add_column",
        json!({"table_id":TABLE_ID,"column":"region","type":"utf8"}),
    );
    assert!(add.validate_for_table(&full).is_err());
}

#[test]
fn sparse_rows_allow_only_nullable_values_to_be_absent_or_null() {
    let table = descriptor();
    for row in [
        json!({"id":1,"active":true}),
        json!({"id":1,"active":true,"quantity":null}),
        json!({"id":1,"active":true,"quantity":10}),
    ] {
        operation("table.insert", json!({"table_id":TABLE_ID,"row":row}))
            .validate_for_table(&table)
            .unwrap();
    }
    for row in [
        json!({"active":true,"quantity":10}),
        json!({"id":null,"active":true}),
        json!({"id":1,"active":null,"quantity":10}),
        json!({"id":1,"quantity":null}),
        json!({"id":1,"active":true,"quantity":"10"}),
        json!({"id":1,"active":true,"other":null}),
    ] {
        assert!(
            operation("table.insert", json!({"table_id":TABLE_ID,"row":row}))
                .validate_for_table(&table)
                .is_err()
        );
    }
    let update = |values| {
        operation(
            "table.update",
            json!({"table_id":TABLE_ID,"key":1,"values":values}),
        )
        .validate_for_table(&table)
    };
    update(json!({"quantity":null})).unwrap();
    update(json!({"active":true})).unwrap();
    assert!(update(json!({"active":null})).is_err());
    assert!(update(json!({"id":1})).is_err());
}

#[test]
fn oltp_admission_rejects_nulls_in_each_row_mutation() {
    let row = json!({"id":1, "quantity":null});
    for (name, payload) in [
        ("table.insert", json!({"table_id":TABLE_ID,"row":row})),
        ("table.upsert", json!({"table_id":TABLE_ID,"row":row})),
        (
            "table.insert_many",
            json!({"table_id":TABLE_ID,"rows":[{"id":2},row]}),
        ),
        (
            "table.update",
            json!({"table_id":TABLE_ID,"key":1,"values":{"quantity":null}}),
        ),
    ] {
        let wire = request_wire(name, payload);
        let parsed = parse_request(&bytes(&wire)).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), wire);
        assert_eq!(
            parse_oltp_request(&bytes(&wire)).unwrap_err().code,
            ErrorCode::ValidationError
        );
    }
}

#[test]
fn null_predicates_follow_sql_truth_tables() {
    let present: Row = serde_json::from_value(json!({"id":1, "quantity":10})).unwrap();
    let absent: Row = serde_json::from_value(json!({"id":1})).unwrap();
    let explicit: Row = serde_json::from_value(json!({"id":1, "quantity":null})).unwrap();
    assert_eq!(explicit["quantity"], Scalar::Null);

    let yes = json!({"op":"is_not_null","column":"id"});
    let no = json!({"op":"is_null","column":"id"});
    let unknown = json!({"op":"eq","column":"id","value":null});
    for (filter, expected) in [
        (json!({"op":"is_null","column":"quantity"}), Some(true)),
        (json!({"op":"is_not_null","column":"quantity"}), Some(false)),
        (json!({"op":"ne","column":"quantity","value":10}), None),
        (unknown.clone(), None),
        (json!({"op":"not","arg":unknown}), None),
        (json!({"op":"and","args":[unknown,no]}), Some(false)),
        (json!({"op":"and","args":[unknown,yes]}), None),
        (json!({"op":"or","args":[unknown,yes]}), Some(true)),
        (json!({"op":"or","args":[unknown,no]}), None),
        (
            json!({"op":"not","arg":{"op":"and","args":[unknown,no]}}),
            Some(true),
        ),
    ] {
        let wire = request_wire(
            "query.collect",
            json!({"table_id": TABLE_ID, "query": query_wire(filter)}),
        );
        let request = parse_request(&bytes(&wire)).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), wire);
        request.operation.validate_for_table(&descriptor()).unwrap();
        let Operation::Collect(payload) = request.operation else {
            panic!("expected collect");
        };
        let predicate = payload.query.filter.as_ref().unwrap();
        for row in [&absent, &explicit] {
            assert_eq!(
                evaluate_predicate(predicate, row),
                expected,
                "{predicate:?}"
            );
            assert_eq!(matches_filter(&payload.query, row), expected == Some(true));
        }
    }
    let is_null = serde_json::from_value(json!({"op":"is_null","column":"quantity"})).unwrap();
    assert_eq!(evaluate_predicate(&is_null, &present), Some(false));
    let mut query: Query = serde_json::from_value(query_wire(Value::Null)).unwrap();
    query.order_by =
        Some(serde_json::from_value(json!({"column":"quantity","desc":false})).unwrap());
    assert_eq!(
        compare_rows(&descriptor(), &query, &present, &absent),
        Ordering::Less
    );
    assert_eq!(
        compare_rows(&descriptor(), &query, &explicit, &absent),
        Ordering::Equal
    );

    let missing: Predicate =
        serde_json::from_value(json!({"op":"is_null","column":"missing"})).unwrap();
    assert!(missing.validate(&descriptor().schema).is_err());
    assert!(
        serde_json::from_value::<Predicate>(
            json!({"op":"is_null","column":"quantity","value":null})
        )
        .is_err()
    );
}

#[test]
fn oltp_admission_rejects_null_predicates_and_comparison_literals() {
    let collect = |filter| {
        bytes(&request_wire(
            "query.collect",
            json!({"table_id": TABLE_ID, "query": query_wire(filter)}),
        ))
    };
    for filter in [
        json!({"op":"is_null","column":"quantity"}),
        json!({"op":"is_not_null","column":"quantity"}),
        json!({"op":"eq","column":"id","value":null}),
        json!({"op":"not","arg":{
            "op":"and","args":[{"op":"is_null","column":"id"},{"op":"eq","column":"id","value":1}]
        }}),
    ] {
        assert_eq!(
            parse_oltp_request(&collect(filter)).unwrap_err().code,
            ErrorCode::ValidationError
        );
    }
    let old_filter = json!({"op":"not","arg":{"op":"ne","column":"quantity","value":10}});
    parse_oltp_request(&collect(old_filter)).unwrap();
}

#[test]
fn count_column_accepts_each_existing_column_type() {
    let mut table = descriptor();
    table.schema.insert("label".into(), ColumnType::Utf8);
    table.schema.insert("amount".into(), ColumnType::Float64);
    table.column_ids.insert("label".into(), 4);
    table.column_ids.insert("amount".into(), 5);
    for column in [
        Value::Null,
        json!("active"),
        json!("quantity"),
        json!("label"),
        json!("amount"),
    ] {
        let mut query = query_wire(Value::Null);
        query["aggregates"] = json!([{"name":"total","fn":"count","column":column}]);
        let wire = request_wire("query.collect", json!({"table_id":TABLE_ID,"query":query}));
        let request = parse_request(&bytes(&wire)).unwrap();
        request.operation.validate_for_table(&table).unwrap();
        assert_eq!(serde_json::to_value(request).unwrap(), wire);
        assert!(parse_oltp_request(&bytes(&wire)).is_err());
    }
    let mut wire = query_wire(Value::Null);
    wire["aggregates"] = json!([{"name":"total","fn":"count","column":"missing"}]);
    let query: Query = serde_json::from_value(wire).unwrap();
    assert!(query.validate(&table.schema).is_err());
}

#[test]
fn namespace_page_and_generation_lookup_are_olap_only() {
    for (name, payload) in [
        ("table.list_page", json!({})),
        ("table.list_page", json!({"limit":1000,"cursor":TABLE_ID})),
        ("table.describe_id", json!({"table_id":TABLE_ID})),
    ] {
        let wire = request_wire(name, payload);
        let raw = bytes(&wire);
        let request = parse_request(&raw).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), wire);
        assert!(!request.operation.is_mutation());
        assert_eq!(
            request.operation.validate_oltp().unwrap_err().code,
            ErrorCode::UnsupportedOperation
        );
        assert_eq!(
            parse_oltp_request(&raw).unwrap_err().code,
            ErrorCode::UnsupportedOperation
        );
    }

    for payload in [
        json!({"limit":0}),
        json!({"limit":1001}),
        json!({"cursor":"foreign"}),
        json!({"limit":1,"after":"alpha"}),
    ] {
        let raw = bytes(&request_wire("table.list_page", payload));
        assert_eq!(
            parse_request(&raw).unwrap_err().code,
            ErrorCode::ValidationError
        );
    }
}
