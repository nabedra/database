//! VS18 hooks: every `query.rank` and `query.rank_many` request that the
//! Python and TypeScript SDKs send in `orm/contract/vector/vectors.json`
//! parses on the gateway, ranks against the fakes, and answers the result
//! shape the SDKs decode (rows of the selected columns and `_score`, one list
//! per ranking of a batch); the errors they document carry the same status and
//! code.
use super::*;
use crate::{
    protocol::{ColumnType, Outcome},
    response,
};

fn vectors() -> Value {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../orm/contract/vector/vectors.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// Four rows of every column of `table`, keyed `a`..`d` or 1..4.
fn rows(table: &TableDescriptor) -> Versions {
    let words = ["reset my password", "login error", "reset the disk", "network"];
    (0..4usize)
        .map(|i| {
            let key = match table.schema[&table.key] {
                ColumnType::Int64 => Key::Int64(i as i64 + 1),
                _ => Key::Utf8(["a", "b", "c", "d"][i].to_owned()),
            };
            let row: Row = table
                .schema
                .iter()
                .map(|(name, ty)| {
                    let value = match (*ty, &key) {
                        _ if *name == table.key => match &key {
                            Key::Int64(v) => Scalar::Int64(*v),
                            Key::Utf8(v) => Scalar::Utf8(v.clone()),
                        },
                        (ColumnType::Utf8, _) => Scalar::Utf8(words[i].to_owned()),
                        (ColumnType::Int64, _) => Scalar::Int64(i as i64),
                        (ColumnType::Float64, _) => Scalar::Float64(0.5),
                        (ColumnType::Bool, _) => Scalar::Bool(true),
                        (ColumnType::Utf8List, _) => Scalar::Utf8List(vec!["x".to_owned()].into()),
                        (ColumnType::Vector(dim), _) => Scalar::Vector(Box::new(Vector::Dense(
                            (0..dim).map(|d| (i + usize::from(d) + 1) as f32).collect(),
                        ))),
                        (ColumnType::SparseVector, _) => Scalar::Vector(Box::new(Vector::Sparse {
                            indices: vec![0, i as u32 + 1],
                            weights: vec![1.0, 0.5],
                        })),
                        (ColumnType::VectorList(dim), _) => Scalar::Vector(Box::new(Vector::Multi {
                            values: (0..2 * dim).map(|d| (i + usize::from(d) + 1) as f32).collect(),
                            count: 2,
                        })),
                    };
                    (name.clone(), value)
                })
                .collect();
            (key, 1, Some(row))
        })
        .collect()
}

/// The table of a case on two ranges, split between its second and third
/// row, one shard each, with fresh floors for `snapshot`.
fn world(descriptor: &str) -> World {
    let table: TableDescriptor = serde_json::from_str(descriptor).unwrap();
    let split = match table.schema[&table.key] {
        ColumnType::Int64 => Key::Int64(3),
        _ => key("c"),
    };
    let world = World::new(descriptor, rows(&table), ranges(&[split], 0), &[vec![0], vec![1]]);
    let now = nabedra_rt::time::unix_ms();
    world.each_replica(|r| r.floor = Some((10, now)));
    if let Some((column, _)) = table.search.embed.iter().next() {
        let ColumnType::Vector(dim) = table.schema[column] else {
            unreachable!()
        };
        for _ in 0..4 {
            let v: Vec<f32> = (0..dim).map(|d| 1.0 / (f32::from(d) + 1.0)).collect();
            world.embedder.embed.push(Ok(Arc::from(v)));
        }
    }
    world
}

/// Rows of exactly the selected columns and `_score`, a finite number, at
/// most `limit`.
fn check_rows(name: &str, rows: &Value, select: &[String], limit: u64) -> Vec<String> {
    let rows = rows.as_array().unwrap_or_else(|| panic!("{name}: not a list: {rows}"));
    assert!(rows.len() as u64 <= limit, "{name}: {} rows above limit {limit}", rows.len());
    let mut want: Vec<String> = select.iter().cloned().chain(["_score".to_owned()]).collect();
    want.sort_unstable();
    for row in rows {
        let mut keys: Vec<String> = row.as_object().unwrap().keys().cloned().collect();
        keys.sort_unstable();
        assert_eq!(keys, want, "{name}: {row}");
        assert!(row["_score"].as_f64().is_some_and(f64::is_finite), "{name}: {row}");
    }
    want
}

#[tokio::test]
#[ignore = "WIP-sdk-vectors: serde_json refuses the lone surrogate escapes in vectors.json (line 34); load it leniently first"]
async fn vs18_every_sdk_ranked_request_parses_and_answers_its_documented_shape() {
    let vectors = vectors();
    let tables = vectors["tables"].as_object().unwrap();
    let mut checked = 0;
    for case in vectors["calls"].as_array().unwrap() {
        let (Some(operation), Some(payload)) = (case["operation"].as_str(), case["payload"].as_str()) else {
            continue;
        };
        if !operation.starts_with("query.rank") || case["response"]["data"].is_null() {
            continue;
        }
        let name = case["name"].as_str().unwrap();
        let payload: Value = serde_json::from_str(payload).unwrap();
        let world = world(tables[case["table"].as_str().unwrap()].as_str().unwrap());
        let data = world
            .call(operation, payload.clone())
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let select: Vec<String> = serde_json::from_value(payload["query"]["select"].clone()).unwrap();
        let limit = payload["query"]["limit"].as_u64().unwrap();
        let lists: Vec<&Value> = if operation == "query.rank_many" {
            let lists = data.as_array().unwrap();
            assert_eq!(lists.len(), payload["batch"].as_array().unwrap().len(), "{name}");
            lists.iter().collect()
        } else {
            vec![&data]
        };
        for list in &lists {
            check_rows(name, list, &select, limit);
        }
        // The documented success, decoded by both SDKs, has the same columns.
        if !case["result"].is_null() {
            let documented: Value = serde_json::from_str(case["response"]["data"].as_str().unwrap()).unwrap();
            let rows = |v: &Value| -> Vec<Value> {
                v.as_array().unwrap().iter().flat_map(|x| match x {
                    Value::Array(inner) => inner.clone(),
                    other => vec![other.clone()],
                }).collect()
            };
            if let Some(doc) = rows(&documented).first() {
                let mut a: Vec<&String> = doc.as_object().unwrap().keys().collect();
                a.sort_unstable();
                let want = check_rows(name, &json!([]), &select, limit);
                assert_eq!(a, want.iter().collect::<Vec<_>>(), "{name}: the fixture and the gateway disagree");
            }
        }
        checked += 1;
    }
    assert!(checked >= 20, "only {checked} ranked SDK requests");
}

/// The documented errors: every replica down is `search_unavailable` (503),
/// every replica overloaded is `overloaded` (429), both `not_applied`.
#[tokio::test]
#[ignore = "WIP-sdk-vectors: serde_json refuses the lone surrogate escapes in vectors.json (line 34); load it leniently first"]
async fn vs18_sdk_documented_ranked_errors_match_the_gateway() {
    let vectors = vectors();
    let tables = vectors["tables"].as_object().unwrap();
    for (case_name, fault) in [("search is unavailable", "down"), ("an overloaded search worker", "overloaded")] {
        let case = vectors["calls"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == case_name)
            .unwrap();
        let world = world(tables[case["table"].as_str().unwrap()].as_str().unwrap());
        world.each_replica(|r| match fault {
            "down" => r.down = true,
            _ => r.refuse = Some(Refusal::Overloaded),
        });
        let payload: Value = serde_json::from_str(case["payload"].as_str().unwrap()).unwrap();
        let error = world.call(case["operation"].as_str().unwrap(), payload).await.unwrap_err();
        assert_eq!(error.outcome, Outcome::NotApplied);
        let encoded = response::encode_error(Some(Uuid::from_u128(0xaa)), error);
        let body: Value = serde_json::from_slice(&encoded.body).unwrap();
        let documented = &case["response"];
        assert_eq!(u64::from(encoded.status), documented["status"].as_u64().unwrap(), "{case_name}");
        assert_eq!(body["error"]["code"], documented["error"]["code"], "{case_name}");
        assert_eq!(body["error"]["outcome"], documented["error"]["outcome"], "{case_name}");
    }
}
