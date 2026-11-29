use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs17_direct_get_reserves_memory_for_vector_reassembly() {
    const DIM: u16 = 128;
    const COUNT: u16 = 256;
    let mut search = Search::new(vec![multi(4, "m", DIM)]).await;
    let vector = Vector::Multi {
        values: vec![1.0; usize::from(DIM) * usize::from(COUNT)],
        count: COUNT,
    };
    let row = json!({"id": 1, "value": 1, "tag": "t", "score": 0.5, "m": wire(vector)});
    assert_eq!(search.run("table.insert", json!({"row": row})).await, "null");

    // Give the executor its own budget so admission and the storage snapshot
    // still succeed when vector reassembly exceeds the executor's limit.
    let resources = WorkerSharedResources::new(
        2,
        WorkerResources {
            task_memory_limit_bytes: 256 << 10,
            ..Default::default()
        },
        SharedResourceConfig {
            control_bytes: 128 << 10,
            progress_bytes: 16 << 10,
            ..Default::default()
        },
    )
    .unwrap();
    search.executor = DirectExecutor::new(
        resources.clone(),
        DirectConfig::default(),
        Arc::new(VectorGate),
        search.cluster.schema.clone(),
        DirectTimestampClient::new(None, Arc::new(Counter(AtomicU64::new(2_000)))),
    );
    let before = resources.working_decode_bytes();
    let result = search.execute("table.get", json!({"key": 1})).await;
    search.shutdown().await;
    assert!(
        matches!(result, DirectResponse::Failed(error)
            if error.code == ErrorCode::Overloaded && error.outcome == Outcome::NotApplied),
        "get should refuse a vector that exceeds the executor's working budget"
    );
    assert_eq!(resources.working_decode_bytes(), before);
}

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
