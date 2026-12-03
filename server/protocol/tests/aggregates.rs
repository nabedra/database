use nabedra_protocol::protocol::{ColumnType, ErrorCode, Query, Schema, parse_oltp_request};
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
