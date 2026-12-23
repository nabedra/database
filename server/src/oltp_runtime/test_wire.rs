//! The forms of rows, plans and results on the wire, for tests that write rows one by one.
use serde::Serialize;
use serde_json::{Value, json};

/// `{"columns", "values"}` of these rows, which all have the columns of the first.
pub(crate) fn by_column(rows: &Value) -> Value {
    let rows = rows.as_array().unwrap();
    let columns: Vec<&String> = rows
        .first()
        .map(|row| row.as_object().unwrap().keys().collect())
        .unwrap_or_default();
    let values: Vec<Vec<&Value>> = columns
        .iter()
        .map(|column| rows.iter().map(|row| &row[column.as_str()]).collect())
        .collect();
    json!({"columns": columns, "values": values})
}

/// The payload of `table.insert_many`.
pub(crate) fn insert_many(table: impl Serialize, rows: Value) -> Value {
    let mut payload = by_column(&rows);
    payload["table_id"] = json!(table);
    payload
}

/// The payload of a query of one table, whose positions count in `columns`.
pub(crate) fn plan(table: impl Serialize, columns: &[&str], steps: Value) -> Value {
    json!({"plan": {"version": 2, "from": {"table": table, "columns": columns}, "steps": steps}})
}

/// The rows of a result that fits in one part.
pub(crate) fn rows(result: &Value) -> Value {
    assert_eq!(result["next"], Value::Null, "{result}");
    let columns = result["columns"].as_array().unwrap();
    let values = result["values"].as_array().unwrap();
    assert_eq!(columns.len(), values.len(), "{result}");
    let count = values
        .first()
        .map_or(0, |column| column.as_array().unwrap().len());
    (0..count)
        .map(|row| -> Value {
            columns
                .iter()
                .zip(values)
                .map(|(column, values)| {
                    (column[0].as_str().unwrap().to_owned(), values[row].clone())
                })
                .collect::<serde_json::Map<_, _>>()
                .into()
        })
        .collect()
}
