use nabedra_protocol::protocol::{
    ColumnType, ErrorCode, Query, Schema, parse_oltp_request, parse_request,
};
use serde_json::{Value, json};

fn wire_query() -> Value {
    json!({
        "select": null,
        "filter": null,
        "group_by": ["active", "country"],
        "aggregates": [
            {"name":"orders", "fn":"count", "column":null},
            {"name":"items", "fn":"sum", "column":"quantity"},
            {"name":"average", "fn":"avg", "column":"amount"},
            {"name":"first", "fn":"min", "column":"country"},
            {"name":"latest", "fn":"max", "column":"quantity"}
        ],
        "order_by": {"column":"items", "desc":true},
        "limit": 20
    })
}

fn schema() -> Schema {
    Schema::from([
        ("active".into(), ColumnType::Bool),
        ("country".into(), ColumnType::Utf8),
        ("amount".into(), ColumnType::Float64),
        ("quantity".into(), ColumnType::Int64),
    ])
}

#[test]
fn aggregate_query_round_trips_for_each_operation() {
    for operation in ["query.collect", "query.count", "query.explain"] {
        let wire = json!({
            "request_id": "08d6af56-676f-4ddf-8282-bdfecb5a24e4",
            "operation": operation,
            "payload": {
                "table_id": "b75e3fa6-bcc0-4d7c-a875-2d5fa39ad188",
                "query": wire_query(),
            }
        });
        let request = parse_request(&serde_json::to_vec(&wire).unwrap()).unwrap();
        assert_eq!(serde_json::to_value(request).unwrap(), wire);
    }
    let query: Query = serde_json::from_value(wire_query()).unwrap();
    query.validate(&schema()).unwrap();
}

#[test]
fn oltp_rejects_either_aggregate_field_before_structure_validation() {
    for operation in ["query.collect", "query.count", "query.explain"] {
        for field in ["group_by", "aggregates"] {
            let mut query = wire_query();
            query[field] = Value::Null;
            let wire = json!({
                "request_id": "08d6af56-676f-4ddf-8282-bdfecb5a24e4",
                "operation": operation,
                "payload": {
                    "table_id": "b75e3fa6-bcc0-4d7c-a875-2d5fa39ad188",
                    "query": query,
                }
            });
            let error = parse_oltp_request(&serde_json::to_vec(&wire).unwrap()).unwrap_err();
            assert_eq!(error.code, ErrorCode::ValidationError);
            assert_eq!(
                error.message,
                "aggregates are only supported by the OLAP engine"
            );
        }
    }
}

#[test]
fn aggregate_fields_and_column_are_required_and_strict() {
    for field in ["group_by", "aggregates"] {
        let mut wire = wire_query();
        wire.as_object_mut().unwrap().remove(field);
        assert!(serde_json::from_value::<Query>(wire).is_err(), "{field}");
    }
    for item in [
        json!({"name":"orders", "fn":"count"}),
        json!({"name":"orders", "fn":"median", "column":null}),
        json!({"name":"orders", "fn":{"count":null}, "column":null}),
        json!({"name":"orders", "fn":"count", "column":null, "extra":true}),
        json!(["orders", "count", null]),
    ] {
        let mut wire = wire_query();
        wire["aggregates"][0] = item;
        assert!(serde_json::from_value::<Query>(wire).is_err());
    }
}

#[test]
fn aggregate_structure_rejects_invalid_output_shapes() {
    let query: Query = serde_json::from_value(wire_query()).unwrap();
    let mut variants = Vec::new();
    let mut modified = query.clone();
    modified.aggregates = None;
    variants.push(modified);
    let mut modified = query.clone();
    modified.select = Some(vec!["country".into()]);
    variants.push(modified);
    for group_by in [
        Vec::new(),
        vec!["country".into(), "country".into()],
        (0..17).map(|i| format!("col_{i}")).collect(),
    ] {
        let mut modified = query.clone();
        modified.group_by = Some(group_by);
        variants.push(modified);
    }
    for aggregates in [
        vec![],
        (0..65)
            .map(|i| {
                let mut aggregate = query.aggregates.as_ref().unwrap()[0].clone();
                aggregate.name = format!("agg_{i}");
                aggregate
            })
            .collect(),
    ] {
        let mut modified = query.clone();
        modified.aggregates = Some(aggregates);
        variants.push(modified);
    }
    for name in ["country", "items", "bad-name"] {
        let mut modified = query.clone();
        modified.aggregates.as_mut().unwrap()[0].name = name.into();
        variants.push(modified);
    }
    let mut modified = query.clone();
    modified.aggregates.as_mut().unwrap()[0].column = Some("bad-name".into());
    variants.push(modified);
    let mut modified = query.clone();
    modified.aggregates.as_mut().unwrap()[1].column = None;
    variants.push(modified);
    let mut modified = query;
    modified.order_by.as_mut().unwrap().column = "quantity".into();
    variants.push(modified);

    for modified in variants {
        let error = modified.validate_structure().unwrap_err();
        assert_eq!(error.code, ErrorCode::ValidationError, "{modified:?}");
        assert_eq!(error.status_code(), 400);
        assert_eq!(serde_json::to_value(error).unwrap()["code"], "validation_error");
    }
}

#[test]
fn aggregate_columns_must_exist_and_match_the_function() {
    let query: Query = serde_json::from_value(wire_query()).unwrap();
    let schema = schema();
    for (index, column) in [
        (1, "country"),
        (2, "country"),
        (2, "active"),
        (3, "active"),
        (4, "missing"),
    ] {
        let mut modified = query.clone();
        modified.aggregates.as_mut().unwrap()[index].column = Some(column.into());
        modified.validate_structure().unwrap();
        assert_eq!(
            modified.validate(&schema).unwrap_err().code,
            ErrorCode::ValidationError
        );
    }
    let mut modified = query;
    modified.group_by.as_mut().unwrap()[0] = "missing".into();
    modified.validate_structure().unwrap();
    assert_eq!(
        modified.validate(&schema).unwrap_err().code,
        ErrorCode::ValidationError
    );
}
