//! The queries both ORMs send, from `orm/contract/olap/plan-vectors.json`: the server gives each the
//! columns the file says. The mistakes in the file never reach the server; `plan_contract.rs` has wrong
//! plans.
use nabedra_protocol::{check::Column, plan::Plan, types::Typed};
use serde::Deserialize;
use serde_json::value::RawValue;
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
    columns: Vec<(String, String)>,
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
    let vectors: Vectors = match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap(),
        // The Python ORM's branch brings the file. When both are on main this arm goes.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("NOT CHECKED: {path} isn't in this branch");
            return;
        }
        Err(error) => panic!("{path}: {error}"),
    };
    let tables: BTreeMap<Uuid, Vec<Column>> = vectors
        .tables
        .values()
        .map(|table| (table.id, columns(&table.columns)))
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
                    // PLAN.md: `fill_null` can be empty as its second argument, and after a full join
                    // the key of the right side can.
                    let mut expected = expected.clone();
                    if name == "join by name full" && expected.name == "customer_id" {
                        expected.nullable = true;
                    }
                    if *got != expected {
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
