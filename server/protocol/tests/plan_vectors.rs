//! The queries both ORMs send, from `orm/contract/olap/plan-vectors.json`: the server gives each the
//! columns the file says. The mistakes in the file never reach the server; `plan_contract.rs` has wrong
//! plans.
use nabedra_protocol::{check::Column, plan::Plan, protocol::TableDescriptor, types::Typed};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Deserialize)]
struct Vectors {
    tables: BTreeMap<String, Table>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Table {
    id: Uuid,
    name: String,
    columns: Value,
    key: Value,
}
#[derive(Deserialize)]
struct Query {
    name: String,
    /// As it was sent: the columns of a file have an order.
    plan: Box<RawValue>,
    result: Vec<(String, String)>,
    #[serde(default)]
    engine: Option<String>,
}

fn columns(columns: &[(String, String)]) -> Vec<Column> {
    columns
        .iter()
        .map(|(name, ty)| {
            let typed = Typed::parse(ty).unwrap();
            Column {
                name: name.clone(),
                ty: typed.ty,
                nullable: typed.nullable,
            }
        })
        .collect()
}

#[test]
fn every_shared_query_gives_the_columns_it_says() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../orm/contract/olap/plan-vectors.json"
    );
    let vectors: Vectors = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let tables: BTreeMap<Uuid, TableDescriptor> = vectors
        .tables
        .into_values()
        .map(|table| {
            let described = json!({"id": table.id, "name": table.name, "columns": table.columns,
                "key": table.key, "format": "parquet"});
            (table.id, serde_json::from_value(described).unwrap())
        })
        .collect();
    assert!(!vectors.queries.is_empty());
    let mut wrong = Vec::new();
    for query in &vectors.queries {
        let name = &query.name;
        let plan = Plan::parse(query.plan.get().as_bytes());
        let typed = plan.and_then(|plan| {
            if query.engine.as_deref() == Some("oltp") {
                plan.check_oltp()?;
            }
            plan.check(&tables)
        });
        let expected = columns(&query.result);
        match typed {
            Err(error) => wrong.push(format!("{name}: refused: {error:?}")),
            Ok(typed) if typed.result().len() != expected.len() => {
                wrong.push(format!("{name}: {:?}", typed.result()));
            }
            Ok(typed) => {
                for (got, expected) in typed.result().iter().zip(&expected) {
                    if got != expected {
                        wrong.push(format!(
                            "{name}: {} is {}, not {}",
                            expected.name,
                            got.typed(),
                            expected.typed()
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
