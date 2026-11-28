use super::*;

/// 1024 vectors are the per-column count limit. A dimension of 255 keeps
/// the bytes and scalar columns within the row limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs17_a_vector_list_at_the_column_limit_commits_directly() {
    const DIM: u16 = 255;
    let count = crate::protocol::MAX_VECTORS_PER_VALUE;
    let search = Search::new(vec![multi(4, "m", DIM)]).await;
    let values: Vec<f32> = (0..u32::from(count) * u32::from(DIM))
        .map(|i| i as f32)
        .collect();
    let row = json!({"id": 1, "value": 1, "tag": "t", "score": 0.5,
        "m": wire(Vector::Multi { values: values.clone(), count })});
    assert_eq!(
        search
            .run("table.insert", json!({"row": row.clone()}))
            .await,
        "null"
    );
    let stored = search.read(1).await;
    assert_eq!(
        stored.vectors,
        BTreeMap::from([(4, (stored.version, le(&values)))])
    );
    let got: Value =
        serde_json::from_str(&search.run("table.get", json!({"key": 1})).await).unwrap();
    assert_eq!(got, row);
    search.shutdown().await;
}
