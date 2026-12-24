//! The server's reading of a query against `orm/contract/olap/`. Expected types come from PLAN.md, and
//! where it says "PySpark 4's" from `DataFrame.schema` of PySpark 4.3 for the same expression.
use nabedra_protocol::{
    functions::{Function, Section},
    plan::Plan,
    protocol::TableDescriptor,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

const FUNCTIONS: &str = include_str!("../../../orm/contract/olap/functions.json");
const TABLE: &str = "b75e3fa6-bcc0-4d7c-a875-2d5fa39ad188";
const OTHER: &str = "b75e3fa6-bcc0-4d7c-a875-2d5fa39ad189";
const COLUMNS: [(&str, &str); 15] = [
    ("id", "int"),
    ("name", "text"),
    ("price", "decimal(10,2)"),
    ("tax", "decimal(12,4)?"),
    ("ratio", "float"),
    ("small", "float32?"),
    ("day", "date"),
    ("at", "timestamp?"),
    ("ok", "bool"),
    ("raw", "bytes?"),
    ("tags", "list(text)?"),
    ("place", "record{city: text, zip: int32?}"),
    ("tiny", "int8"),
    ("big", "decimal(38,10)"),
    ("whole", "decimal(38,0)"),
];

/// Names, signatures and sections are the same in the list and in the server, in the same order.
#[test]
fn every_function_is_in_the_list_and_in_the_server() {
    let list: Value = serde_json::from_str(FUNCTIONS).unwrap();
    let mut listed = Vec::new();
    for (section, functions) in list.as_object().unwrap() {
        if matches!(section.as_str(), "about" | "columns" | "kinds") {
            continue;
        }
        for function in functions.as_array().unwrap() {
            let word = |index: usize| function[index].as_str().unwrap().to_owned();
            listed.push((word(0), section.clone(), word(1)));
        }
    }
    let mut known: Vec<_> = Function::ALL
        .iter()
        .map(|function| {
            assert_eq!(Function::parse(function.name()), Some(*function));
            (
                function.name().to_owned(),
                function.section().name().to_owned(),
                function.signature().to_owned(),
            )
        })
        .collect();
    listed.sort();
    known.sort();
    assert_eq!(listed, known);
    let names: BTreeSet<_> = listed.iter().map(|(name, ..)| name).collect();
    assert_eq!(names.len(), 119);
    assert!(Function::ALL.iter().any(|f| f.section() == Section::Totals));
}

fn table(id: &str, name: &str, columns: &[(&str, &str)]) -> (Uuid, TableDescriptor) {
    let table =
        json!({"id": id, "name": name, "columns": columns, "key": "id", "format": "parquet"});
    (id.parse().unwrap(), serde_json::from_value(table).unwrap())
}

fn tables() -> BTreeMap<Uuid, TableDescriptor> {
    BTreeMap::from([
        table(TABLE, "orders", &COLUMNS),
        table(OTHER, "people", &[("id", "int"), ("country", "text?")]),
    ])
}

/// The whole table, as a program that knows all of it asks for it.
fn whole() -> Value {
    json!({"table": TABLE, "columns": COLUMNS.map(|(name, _)| name)})
}
fn other() -> Value {
    json!({"table": OTHER, "columns": ["id", "country"]})
}

fn typed(steps: Value) -> Result<Vec<String>, String> {
    let plan = json!({"version": 2, "from": whole(), "steps": steps});
    let plan = Plan::parse(&serde_json::to_vec(&plan).unwrap()).map_err(|e| e.to_string())?;
    let typed = plan.check(&tables()).map_err(|e| e.to_string())?;
    Ok(typed
        .result()
        .iter()
        .map(|column| format!("{}: {}", column.name, column.typed()))
        .collect())
}

fn expression(expression: Value) -> Result<String, String> {
    typed(json!([{"do": "select", "columns": [["x", expression]]}]))
        .map(|columns| columns[0].strip_prefix("x: ").unwrap().to_owned())
}

#[test]
fn expressions_have_the_types_pyspark_gives_them() {
    let cases = [
        (json!(["mul", ["col", 2], ["int", "24"]]), "decimal(13,2)"),
        (json!(["mul", ["col", 2], ["col", 0]]), "decimal(31,2)"),
        (
            json!(["add", ["col", 13], ["decimal", "10000"]]),
            "decimal(38,9)",
        ),
        (json!(["div", ["col", 2], ["col", 3]]), "decimal(27,15)?"),
        (json!(["div", ["col", 0], ["int", "2"]]), "float"),
        (json!(["add", ["col", 5], ["col", 5]]), "float32?"),
        (json!(["add", ["col", 5], ["col", 0]]), "float?"),
        (json!(["add", ["col", 2], ["col", 4]]), "float"),
        (json!(["round", ["col", 2], {"digits": 1}]), "decimal(10,1)"),
        (json!(["floor", ["col", 2]]), "int"),
        (
            json!(["fill_null", ["col", 13], ["col", 14]]),
            "decimal(38,0)",
        ),
        (json!(["sum", ["col", 2]]), "decimal(38,2)?"),
        (json!(["avg", ["col", 2]]), "decimal(14,6)?"),
        (json!(["avg", ["col", 13]]), "decimal(38,14)?"),
        (json!(["avg", ["col", 0]]), "float?"),
        (json!(["count_rows"]), "int"),
        (json!(["eq", ["col", 1], ["text", "a"]]), "bool"),
        (json!(["eq", ["col", 3], ["int", "1"]]), "bool?"),
        (json!(["upper", ["col", 1]]), "text"),
        (json!(["list_get", ["col", 10], ["int", "0"]]), "text?"),
        (json!(["to_list", ["col", 7]]), "list(timestamp)"),
        (json!(["null", "decimal(5,1)"]), "decimal(5,1)?"),
        (
            json!(["over", ["sum", ["col", 2]], {"per": [["col", 1]], "order": [["asc", ["col", 6]]], "last": {"rows": 7}}]),
            "decimal(38,2)",
        ),
        (
            json!(["over", ["row_number"], {"order": [["asc", ["col", 0]]]}]),
            "int",
        ),
    ];
    let mut wrong = Vec::new();
    for (query, expected) in cases {
        let got = expression(query.clone());
        if got.as_deref() != Ok(expected) {
            wrong.push(format!("{query}: {got:?}, not {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn steps_leave_the_columns_the_contract_says() {
    let join = |how: &str| {
        typed(json!([
            {"do": "select", "columns": [["id", ["col", 0]], ["price", ["col", 2]]]},
            {"do": "join", "with": {"from": other(), "steps": []}, "on": ["eq", ["col", 0], ["col", 2]], "how": how},
        ]))
        .unwrap()
        .join(", ")
    };
    assert_eq!(
        join("inner"),
        "id: int, price: decimal(10,2), id: int, country: text?"
    );
    assert_eq!(
        join("left"),
        "id: int, price: decimal(10,2), id: int?, country: text?"
    );
    assert_eq!(
        join("right"),
        "id: int?, price: decimal(10,2)?, id: int, country: text?"
    );
    assert_eq!(
        join("full"),
        "id: int?, price: decimal(10,2)?, id: int?, country: text?"
    );
    assert_eq!(join("semi"), "id: int, price: decimal(10,2)");
    assert_eq!(join("anti"), "id: int, price: decimal(10,2)");
    assert_eq!(
        typed(json!([
            {"do": "where", "all": [["gt", ["col", 2], ["decimal", "10.00"]]]},
            {"do": "select", "columns": [["name", ["col", 1]], ["revenue", ["sum", ["mul", ["col", 2], ["col", 0]]]]]},
            {"do": "sort", "by": [["desc", ["col", 1]]]},
            {"do": "limit", "rows": 10, "per": [["col", 0]]},
            {"do": "distinct"},
        ]))
        .unwrap(),
        ["name: text", "revenue: decimal(38,2)"]
    );
    assert_eq!(
        typed(json!([
            {"do": "select", "columns": [["id", ["col", 0]], ["tag", ["col", 10]]]},
            {"do": "explode", "column": 1},
        ]))
        .unwrap(),
        ["id: int", "tag: text"]
    );
}

/// Each names the step, the column and what would be right.
#[test]
fn wrong_plans_say_what_would_be_right() {
    let cases: Vec<(Value, &[&str])> = vec![
        (
            json!([{"do": "where", "all": [["gt", ["col", 1], ["int", "3"]]]}]),
            &["step 1 (where)", "\"name\"", "text"],
        ),
        (
            json!([{"do": "limit", "rows": 1}, {"do": "where", "all": [["col", 1]]}]),
            &["step 2 (where)", "\"name\"", "bool"],
        ),
        (
            json!([{"do": "distinct"}, {"do": "sort", "by": [["asc", ["col", 15]]]}]),
            &["step 2 (sort)", "15"],
        ),
        (
            json!([{"do": "select", "columns": [["a", ["sum", ["col", 1]]]]}]),
            &["step 1 (select)", "\"a\"", "\"name\""],
        ),
        (
            json!([{"do": "select", "columns": [["a", ["uper", ["col", 1]]]]}]),
            &["step 1 (select)", "uper"],
        ),
        (
            json!([{"do": "select", "columns": [["a", ["upper", ["col", 1], ["col", 1]]]]}]),
            &["step 1 (select)", "upper"],
        ),
        (
            json!([{"do": "select", "columns": [["a", ["row_number"]]]}]),
            &["step 1 (select)", "row_number", "over"],
        ),
        (
            json!([{"do": "where", "all": [["gt", ["sum", ["col", 0]], ["int", "3"]]]}]),
            &["step 1 (where)", "sum"],
        ),
        (
            json!([{"do": "explode", "column": 1}]),
            &["step 1 (explode)", "\"name\"", "list"],
        ),
        (json!([{"do": "limit", "rows": -1}]), &["step 1 (limit)"]),
        (
            json!([{"do": "limit", "rows": 1, "ofset": 3}]),
            &["step 1 (limit)", "ofset"],
        ),
        (json!([{"do": "filter"}]), &["step 1", "filter"]),
        (
            json!([{"do": "union", "with": {"from": other(), "steps": [{"do": "where", "all": [["col", 0]]}]}}]),
            &["step 1 (union)", "step 1 (where)", "\"id\""],
        ),
        (
            json!([{"do": "union", "with": {"from": other(), "steps": []}}]),
            &["step 1 (union)", "15", "2"],
        ),
        (
            json!([{"do": "select", "columns": [["a", ["decimal", "1e3"]]]}]),
            &["step 1 (select)", "1e3"],
        ),
        (
            json!([{"do": "select", "columns": [["a", ["date", "2026-02-30"]]]}]),
            &["step 1 (select)", "2026-02-30"],
        ),
        (
            json!([{"do": "select", "columns": [["a", ["timestamp", "2026-02-03T10:00:00"]]]}]),
            &["step 1 (select)", "Z"],
        ),
        (
            json!([{"do": "select", "columns": [["a", ["round", ["col", 2], {"digit": 1}]]]}]),
            &["step 1 (select)", "\"a\"", "\"digit\"", "\"digits\""],
        ),
        (
            json!([{"do": "select", "columns": [["a", ["round", ["col", 2], {}]]]}]),
            &["step 1 (select)", "\"round\"", "Leave it out"],
        ),
        (
            json!([{"do": "select", "columns": [["a", ["upper", ["col", 1], {"errors": "null"}]]]}]),
            &["step 1 (select)", "\"upper\" takes: text"],
        ),
    ];
    let mut wrong = Vec::new();
    for (steps, words) in cases {
        match typed(steps.clone()) {
            Err(message) if words.iter().all(|word| message.contains(word)) => {}
            other => wrong.push(format!("{steps}\n    {other:?}, without all of {words:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn the_envelope_is_read_strictly() {
    let from = whole();
    let mut deep = json!(["col", 8]);
    for _ in 0..200 {
        deep = json!(["not", deep]);
    }
    let many: Vec<_> = (0..300).map(|_| json!({"do": "distinct"})).collect();
    let wrong = [
        json!({"version": 1, "from": from, "steps": []}),
        json!({"version": 2, "from": from}),
        json!({"version": 2, "from": from, "steps": [], "hint": 1}),
        json!({"version": 2, "from": {}, "steps": []}),
        json!({"version": 2, "from": {"table": "orders", "columns": ["id"]}, "steps": []}),
        json!({"version": 2, "from": {"table": TABLE}, "steps": []}),
        json!({"version": 2, "from": {"table": TABLE, "columns": []}, "steps": []}),
        json!({"version": 2, "from": {"table": TABLE, "columns": ["id", "id"]}, "steps": []}),
        json!({"version": 2, "from": {"table": TABLE, "columns": ["id", 1]}, "steps": []}),
        json!({"version": 2, "from": from, "steps": {}}),
        json!({"version": 2, "from": from, "steps": [{"do": "where", "all": [deep]}]}),
        json!({"version": 2, "from": from, "steps": many}),
        json!([]),
    ];
    for plan in wrong {
        let text = plan.to_string();
        assert!(
            Plan::parse(text.as_bytes()).is_err(),
            "{}",
            &text[..text.len().min(200)]
        );
    }
    let twice = format!(
        r#"{{"version":2,"from":{{"table":"{TABLE}","columns":["id"]}},"steps":[],"steps":[]}}"#
    );
    assert!(Plan::parse(twice.as_bytes()).is_err());
}

#[test]
fn files_that_keep_bad_rows_have_their_text_last() {
    let from = |columns: Value| {
        let plan = json!({
            "version": 2,
            "from": {"files": "s3://raw/a.csv", "format": "csv", "columns": columns, "bad_rows": "keep"},
            "steps": [],
        });
        Plan::parse(plan.to_string().as_bytes())
            .and_then(|plan| plan.check(&BTreeMap::<Uuid, TableDescriptor>::new()))
            .map(|typed| {
                typed
                    .result()
                    .iter()
                    .map(|column| format!("{}: {}", column.name, column.typed()))
                    .collect::<Vec<_>>()
            })
            .map_err(|error| error.to_string())
    };
    assert_eq!(
        from(json!({"id": "int?"})).unwrap(),
        ["id: int?", "bad_row: text?"]
    );
    let refused = from(json!({"id": "int"})).unwrap_err();
    assert!(
        refused.contains("\"id\"") && refused.contains("int?"),
        "{refused}"
    );
}

#[test]
fn an_oltp_table_takes_a_part_of_the_plan() {
    let check = |steps: Value| {
        let plan = json!({"version": 2, "from": whole(), "steps": steps});
        Plan::parse(plan.to_string().as_bytes())
            .unwrap()
            .check_oltp()
            .map_err(|error| error.to_string())
    };
    check(json!([
        {"do": "where", "all": [["or", ["between", ["col", 0], ["int", "1"], ["int", "9"]], ["not", ["is_null", ["col", 1]]]]]},
        {"do": "select", "columns": [["n", ["col", 1]]]},
        {"do": "sort", "by": [["desc", ["col", 0]]]},
        {"do": "limit", "rows": 3, "skip": 2},
    ]))
    .unwrap();
    for (steps, words) in [
        (json!([{"do": "distinct"}]), ["step 1 (distinct)", "OLAP"]),
        (
            json!([{"do": "limit", "rows": 1}, {"do": "limit", "rows": 1, "per": [["col", 0]]}]),
            ["step 2 (limit)", "OLAP"],
        ),
        (
            json!([{"do": "select", "columns": [["n", ["count_rows"]]]}]),
            ["step 1 (select): the calculation of \"n\"", "OLAP"],
        ),
        (
            json!([{"do": "where", "all": [["starts_with", ["col", 1], ["text", "a"]]]}]),
            ["\"starts_with\"", "OLAP"],
        ),
        (
            json!([{"do": "sort", "by": [["asc", ["lower", ["col", 1]]]]}]),
            ["step 1 (sort)", "OLAP"],
        ),
    ] {
        let message = check(steps.clone()).unwrap_err();
        assert!(
            words.iter().all(|word| message.contains(word)),
            "{steps}: {message}"
        );
    }
}
