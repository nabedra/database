use nabedra_protocol::protocol::{
    ColumnType, ErrorCode, MAX_SCHEMA_COLUMNS, Operation, TableDescriptor, parse_oltp_request,
    parse_request,
};
use serde_json::{Value, json};

const TABLE_ID: &str = "b75e3fa6-bcc0-4d7c-a875-2d5fa39ad188";
const OTHER_ID: &str = "b75e3fa6-bcc0-4d7c-a875-2d5fa39ad189";

fn table_wire() -> Value {
    json!({
        "id": TABLE_ID,
        "name": "orders",
        "columns": [["id","int"], ["active","bool"], ["quantity","int?"]],
        "key": "id",
        "format": "parquet"
    })
}

fn descriptor() -> TableDescriptor {
    let mut wire = table_wire();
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

#[test]
fn a_descriptor_keeps_its_columns_in_order_and_its_ids_inside() {
    let wire = table_wire();
    let public: TableDescriptor = serde_json::from_value(wire.clone()).unwrap();
    public.validate().unwrap();
    assert!(public.column_ids.is_empty());
    assert_eq!(serde_json::to_value(public).unwrap(), wire);

    let table = descriptor();
    table.validate().unwrap();
    assert!(table.is_nullable("quantity"));
    let stored = serde_json::to_value(&table).unwrap();
    assert_eq!(stored["columns"], wire["columns"]);
    assert_eq!(stored["column_ids"]["quantity"], 3);
    assert_eq!(
        serde_json::from_value::<TableDescriptor>(stored).unwrap(),
        table
    );
    assert_eq!(serde_json::to_value(table.clone().public()).unwrap(), wire);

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
fn column_mutations_round_trip_and_check_the_resolved_schema() {
    let table = descriptor();
    for (name, payload) in [
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":["region","text?"]}),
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
        // OLTP never drops a column, and one that it adds can be empty.
        assert_eq!(
            parse_oltp_request(&bytes(&wire)).unwrap_err().code,
            if name == "table.add_column" {
                ErrorCode::ValidationError
            } else {
                ErrorCode::UnsupportedOperation
            }
        );
    }

    for (name, payload) in [
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":["quantity","bool?"]}),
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
            json!({"table_id":TABLE_ID,"column":["bad-name","text?"]}),
        ),
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":["region"]}),
        ),
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":["region","null?"]}),
        ),
        (
            "table.drop_column",
            json!({"table_id":TABLE_ID,"column":["quantity","int"]}),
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
        json!({"table_id":TABLE_ID,"column":["region","text?"]}),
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
fn oltp_takes_empty_values_and_its_four_types() {
    for (name, payload) in [
        (
            "table.create",
            json!({"name":"items","columns":[["id","int"],["quantity","int?"]],"key":"id","format":"parquet"}),
        ),
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":["region","text?"]}),
        ),
        (
            "table.insert",
            json!({"table_id":TABLE_ID,"row":{"id":1,"quantity":null}}),
        ),
        (
            "table.upsert",
            json!({"table_id":TABLE_ID,"row":{"id":1,"quantity":null}}),
        ),
        (
            "table.insert_many",
            json!({"table_id":TABLE_ID,"columns":["id","quantity"],"values":[[1,2],[null,3]]}),
        ),
        (
            "table.update",
            json!({"table_id":TABLE_ID,"key":1,"values":{"quantity":null}}),
        ),
        (
            "query.collect",
            json!({"plan":{"version":2,"from":{"table":TABLE_ID},"steps":[
                {"do":"where","all":[["is_null",["col",1]]]}
            ]}}),
        ),
    ] {
        parse_oltp_request(&bytes(&request_wire(name, payload)))
            .unwrap_or_else(|error| panic!("{name}: {error}"));
    }
    for (name, payload, words) in [
        (
            "table.create",
            json!({"name":"items","columns":[["id","int"],["day","date"]],"key":"id","format":"parquet"}),
            "\"day\"",
        ),
        (
            "table.insert",
            json!({"table_id":TABLE_ID,"row":{"id":1,"tags":["a"]}}),
            "\"tags\"",
        ),
    ] {
        let error = parse_oltp_request(&bytes(&request_wire(name, payload))).unwrap_err();
        assert_eq!(error.code, ErrorCode::ValidationError, "{name}: {error}");
        assert!(error.message.contains(words), "{name}: {error}");
    }
}

#[test]
fn both_engines_name_the_form_a_removed_one_has_now() {
    for (name, payload, words) in [
        (
            "table.create",
            json!({"name":"items","schema":{"id":"int64"},"key":"id","format":"parquet"}),
            "\"columns\"",
        ),
        (
            "table.create",
            json!({"name":"items","columns":[["id","int64"]],"key":"id","format":"parquet"}),
            "int64",
        ),
        (
            "table.add_column",
            json!({"table_id":TABLE_ID,"column":"region","type":"utf8"}),
            "\"column\"",
        ),
        (
            "table.insert_many",
            json!({"table_id":TABLE_ID,"rows":[{"id":2}]}),
            "\"columns\"",
        ),
        (
            "query.count",
            json!({"table_id":TABLE_ID,"query":{"select":null,"filter":null}}),
            "\"plan\"",
        ),
    ] {
        let raw = bytes(&request_wire(name, payload));
        for error in [
            parse_request(&raw).unwrap_err(),
            parse_oltp_request(&raw).unwrap_err(),
        ] {
            assert_eq!(error.code, ErrorCode::ValidationError, "{name}: {error}");
            assert!(error.message.contains(words), "{name}: {error}");
        }
    }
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
