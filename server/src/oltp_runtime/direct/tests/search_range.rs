//! C1 duty (review-C2 (5)) and task X: once a range has search columns, every
//! row write of its table names its vectors (`DirectWrite::search`), deletes
//! included, and stores them as `'x'` records beside a row JSON without them.
//! The fixture proposes the first fence and gives the executor the
//! corresponding `CatalogSearch`.
use super::*;
use crate::oltp::{
    mvcc::{
        catalog::{CatalogSearch, CatalogSearchColumn, CatalogSearchKind, ColumnLife},
        store::{
            embed::{EMBED_ATTEMPTS, EmbedRecord},
            row::SearchRow,
            search::{SearchFence, SearchReply, VectorName},
        },
        vector::{ColumnId, SearchColumn, VectorKind},
    },
    pool::ByteClass,
};
use crate::oltp_replication::{owned::OwnedCommand, types::Timestamp};
use crate::protocol::{Embed, Vector};
use serde_json::{Value, json};

mod x2;

struct VectorGate;
impl DirectGate for VectorGate {
    fn direct_active(&self) -> bool {
        true
    }
    fn direct_batch(&self) -> bool {
        true
    }
    fn vector(&self) -> bool {
        true
    }
}

/// One search column: its name in the table, its type there, and the range's
/// definition.
struct Column {
    name: &'static str,
    ty: ColumnType,
    definition: SearchColumn,
}
fn dense(id: ColumnId, name: &'static str, dim: u16, source: Option<&str>) -> Column {
    Column {
        name,
        ty: ColumnType::Vector(dim),
        definition: SearchColumn {
            id,
            kind: VectorKind::Dense,
            dim: u32::from(dim),
            source: source.map(|source| Text::try_from(source).unwrap()),
        },
    }
}
fn sparse(id: ColumnId, name: &'static str) -> Column {
    Column {
        name,
        ty: ColumnType::SparseVector,
        definition: SearchColumn {
            id,
            kind: VectorKind::Sparse,
            dim: 0,
            source: None,
        },
    }
}
fn multi(id: ColumnId, name: &'static str, dim: u16) -> Column {
    Column {
        name,
        ty: ColumnType::VectorList(dim),
        definition: SearchColumn {
            id,
            kind: VectorKind::Multi,
            dim: u32::from(dim),
            source: None,
        },
    }
}

struct Search {
    cluster: Cluster,
    leader: usize,
    executor: Arc<DirectExecutor>,
}
impl Search {
    /// A fenced range with `columns` and a leader that knows their ids.
    async fn new(columns: Vec<Column>) -> Self {
        Self::with_electors(columns, vec![1]).await
    }

    async fn with_electors(columns: Vec<Column>, electors: Vec<u64>) -> Self {
        let counter: Arc<dyn DirectTimestampSource> = Arc::new(Counter(AtomicU64::new(1_000)));
        let cluster = Cluster::new(Options {
            electors,
            batch: true,
            timestamps: Some(counter.clone()),
            ..Options::default()
        })
        .await;
        let leader = cluster.leader().await;
        let voter = &cluster.voters[leader];
        let fence = OwnedCommand::new_owned(
            ParticipantCommand::SearchFence(SearchFence {
                authority: cluster.authority,
                table_id: cluster.table,
                epoch: 1,
                expected_epoch: Some(0),
                lifecycle: Some(cluster.table),
                columns: columns.iter().map(|column| column.definition.clone()).collect(),
                serving: Vec::new(),
                text: Vec::new(),
                names: columns
                    .iter()
                    .map(|column| VectorName {
                        id: column.definition.id,
                        name: Text::try_from(column.name).unwrap(),
                        model: column
                            .definition
                            .source
                            .as_ref()
                            .map(|_| Text::try_from("small").unwrap()),
                    })
                    .collect(),
            }),
            voter.handle.resources(),
            ByteClass::Progress,
        )
        .unwrap();
        let reply = voter.handle.propose(fence).await.unwrap().reply;
        assert!(
            matches!(reply, ParticipantReply::Search(SearchReply::Fenced { .. })),
            "{reply:?}"
        );
        let mut table = descriptor(cluster.table);
        for column in &columns {
            table.schema.insert(column.name.to_string(), column.ty);
            if let Some(source) = &column.definition.source {
                table.search.embed.insert(
                    column.name.to_string(),
                    Embed {
                        source: source.to_string(),
                        model: "small".to_string(),
                    },
                );
            }
        }
        cluster.schema.insert(DirectTable {
            descriptor: table,
            schema_epoch: 1,
            lifecycle_id: cluster.table,
            indexes: Vec::new(),
            search: Some(CatalogSearch {
                epoch: 1,
                high: columns.iter().map(|column| column.definition.id).max().unwrap_or(0),
                columns: columns
                    .iter()
                    .map(|column| CatalogSearchColumn {
                        id: column.definition.id,
                        name: Text::try_from(column.name).unwrap(),
                        kind: CatalogSearchKind::Vector(column.definition.clone()),
                        state: ColumnLife::Ready,
                    })
                    .collect(),
            }),
        });
        let executor = DirectExecutor::new(
            voter.shared.clone(),
            DirectConfig::default(),
            Arc::new(VectorGate),
            cluster.schema.clone(),
            DirectTimestampClient::new(None, counter),
        );
        Self {
            cluster,
            leader,
            executor,
        }
    }
    async fn execute(&self, operation: &str, payload: Value) -> DirectResponse {
        let id = nabedra_rt::ids::uuid_v4();
        let body = self.cluster.body(id, operation, payload);
        let voter = &self.cluster.voters[self.leader];
        self.executor
            .execute(&voter.handle, self.cluster.request(self.leader, &body, id))
            .await
    }
    /// The answer as text: the data, one per row for a `_many` call.
    async fn run(&self, operation: &str, payload: Value) -> String {
        match self.execute(operation, payload).await {
            DirectResponse::Done(data) if operation.ends_with("_many") => {
                let replies: Vec<DirectResponse> = serde_json::from_str(data.0.get()).unwrap();
                let flat: Vec<String> = replies
                    .iter()
                    .map(|reply| match reply {
                        DirectResponse::Done(data) => data.0.get().to_owned(),
                        other => format!("{other:?}"),
                    })
                    .collect();
                format!("[{}]", flat.join(","))
            }
            DirectResponse::Done(data) => data.0.get().to_owned(),
            other => format!("{other:?}"),
        }
    }
    /// The row on the leader, as a search worker gets it.
    async fn read(&self, id: i64) -> Seen {
        let read = self.cluster.voters[self.leader]
            .handle
            .search_row_local(Timestamp::new(u64::MAX).unwrap(), self.cluster.row_key(id), 8 << 20)
            .await
            .unwrap();
        let SearchRow::Row {
            version,
            value,
            search,
        } = read.payload().unwrap()
        else {
            panic!("row {id} is blocked");
        };
        let mut seen = Seen {
            version: version.map_or(0, |at| at.get()),
            value: value
                .as_ref()
                .map(|value| serde_json::from_str(value.as_str()).unwrap()),
            ..Seen::default()
        };
        if let Some(image) = search {
            for ((column, at), vector) in image.blobs.0.iter().zip(&image.vectors) {
                assert_eq!(*column, vector.column);
                seen.vectors
                    .insert(*column, (at.get(), vector.value.to_bytes().unwrap()));
            }
            seen.source = image.source.0.iter().map(|(c, at)| (*c, at.get())).collect();
            seen.records = image
                .records
                .iter()
                .map(|image| (image.column, image.record.clone()))
                .collect();
        }
        seen
    }
    async fn shutdown(self) {
        self.cluster.shutdown().await;
    }
}
/// One row on the store: its version, JSON, vectors (column to version and
/// bytes), source versions and embedding records.
#[derive(Debug, Default, PartialEq)]
struct Seen {
    version: u64,
    value: Option<Value>,
    vectors: BTreeMap<ColumnId, (u64, Vec<u8>)>,
    source: BTreeMap<ColumnId, u64>,
    records: BTreeMap<ColumnId, EmbedRecord>,
}
fn fresh(at: u64) -> EmbedRecord {
    EmbedRecord {
        source_version: CommitTs::new(at).unwrap(),
        id: CommitTs::new(at).unwrap(),
        generation: 0,
        attempts: 0,
        limit: EMBED_ATTEMPTS,
        failed: None,
    }
}
fn wire(vector: Vector) -> Value {
    serde_json::to_value(vector).unwrap()
}
fn le(values: &[f32]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_le_bytes()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs15_every_direct_row_write_of_a_fenced_search_range_is_applied() {
    let search = Search::new(vec![dense(1, "v", 2, None)]).await;
    let row = |id: i64| json!({"id": id, "value": id, "tag": "t", "score": 0.5, "v": {"f32": "AACAPwAAAEA="}});
    let batch = |n: usize| format!("[{}]", vec!["null"; n].join(","));
    for (operation, payload, expected) in [
        ("table.insert", json!({"row": row(1)}), "null".to_string()),
        ("table.upsert", json!({"row": row(2)}), "null".to_string()),
        ("table.update", json!({"key": 1, "values": {"v": null}}), "true".to_string()),
        ("table.delete", json!({"key": 2}), "true".to_string()),
        ("table.upsert_many", json!({"rows": [row(3), row(4)]}), batch(2)),
        ("table.delete_many", json!({"keys": [4]}), "[true]".to_string()),
    ] {
        assert_eq!(search.run(operation, payload).await, expected, "{operation}");
    }
    // Row 3 holds its vector beside the row, row 1 none after its update, and
    // rows 2 and 4 are gone.
    for (id, present, vectors) in [(1, true, 0), (2, false, 0), (3, true, 1), (4, false, 0)] {
        let seen = search.read(id).await;
        assert_eq!(seen.value.is_some(), present, "row {id}");
        assert_eq!(seen.vectors.len(), vectors, "row {id}");
        if let Some(value) = &seen.value {
            assert!(value.get("v").is_none(), "row {id}: the vector left the row JSON: {value}");
        }
    }
    search.shutdown().await;
}

/// Task X round trip on the direct path: insert, update metadata only,
/// update the vector, change the source text, delete. Each step stores what
/// the write names, with the bytes as written, and keeps the rest (EmbedApply
/// `Write`, RowBlobs).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs18_a_direct_row_round_trip_stores_its_vectors_beside_the_row() {
    let search = Search::new(vec![
        dense(1, "v", 2, None),
        dense(2, "e", 2, Some("tag")),
        sparse(3, "s"),
    ])
    .await;
    let dense = [-0.0f32, f32::from_bits(1)];
    let (indices, weights) = (vec![0u32, u32::MAX], vec![1.5f32, -2.5]);
    let row = json!({"id": 1, "value": 1, "tag": "a cat", "score": 0.5,
        "v": wire(Vector::Dense(dense.to_vec())),
        "s": wire(Vector::Sparse { indices: indices.clone(), weights: weights.clone() })});
    assert_eq!(search.run("table.insert", json!({"row": row})).await, "null");
    let inserted = search.read(1).await;
    let at = inserted.version;
    let sparse = [indices.iter().flat_map(|i| i.to_le_bytes()).collect(), le(&weights)].concat();
    let mut want = Seen {
        version: at,
        value: Some(json!({"id": 1, "value": 1, "tag": "a cat", "score": 0.5})),
        vectors: BTreeMap::from([(1, (at, le(&dense))), (3, (at, sparse))]),
        source: BTreeMap::from([(2, at)]),
        records: BTreeMap::from([(2, fresh(at))]),
    };
    assert_eq!(inserted, want, "insert");

    // Metadata only: a new row version that references the same vectors and
    // keeps the source version and its record.
    let update = json!({"key": 1, "values": {"value": 2}});
    assert_eq!(search.run("table.update", update).await, "true");
    let updated = search.read(1).await;
    assert!(updated.version > at);
    want.version = updated.version;
    want.value = Some(json!({"id": 1, "value": 2, "tag": "a cat", "score": 0.5}));
    assert_eq!(updated, want, "metadata");

    // One vector: only its column gets a new version.
    let update = json!({"key": 1, "values": {"v": wire(Vector::Dense(vec![3.0, 4.0]))}});
    assert_eq!(search.run("table.update", update).await, "true");
    let updated = search.read(1).await;
    want.version = updated.version;
    want.vectors.insert(1, (updated.version, le(&[3.0, 4.0])));
    assert_eq!(updated, want, "vector");

    // The source text: a new source version and a fresh record.
    let update = json!({"key": 1, "values": {"tag": "a dog"}});
    assert_eq!(search.run("table.update", update).await, "true");
    let updated = search.read(1).await;
    want.version = updated.version;
    want.value = Some(json!({"id": 1, "value": 2, "tag": "a dog", "score": 0.5}));
    want.source = BTreeMap::from([(2, updated.version)]);
    want.records = BTreeMap::from([(2, fresh(updated.version))]);
    assert_eq!(updated, want, "source text");

    // An explicit write to the embedded column is refused, and writes nothing.
    let refused = search
        .execute("table.update", json!({"key": 1, "values": {"e": null}}))
        .await;
    assert!(
        matches!(&refused, DirectResponse::Failed(error) if error.code == ErrorCode::ValidationError),
        "{refused:?}"
    );
    assert_eq!(search.read(1).await, want, "refused");

    assert_eq!(search.run("table.delete", json!({"key": 1})).await, "true");
    let deleted = search.read(1).await;
    assert!(deleted.version > want.version);
    assert_eq!(deleted, Seen { version: deleted.version, ..Seen::default() }, "delete");
    search.shutdown().await;
}

/// `upsert_many` and `delete_many` on a fenced range: one outcome per row in
/// order, every row with its own vectors, a missing key applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs18_upsert_many_and_delete_many_on_a_fenced_range_answer_every_row() {
    let search = Search::new(vec![dense(1, "v", 2, None), multi(4, "m", 2)]).await;
    let row = |id: i64, v: Option<[f32; 2]>, n: u16| {
        let values: Vec<f32> = (0..2 * n).map(|i| f32::from(i) + id as f32).collect();
        json!({"id": id, "value": id, "tag": "t", "score": 0.5,
            "v": v.map_or(Value::Null, |v| wire(Vector::Dense(v.to_vec()))),
            "m": wire(Vector::Multi { values, count: n })})
    };
    let rows = json!([row(10, Some([1.0, 2.0]), 0), row(11, None, 1), row(12, Some([5.0, 6.0]), 3)]);
    assert_eq!(search.run("table.upsert_many", json!({"rows": rows})).await, "[null,null,null]");
    for (id, v, n) in [(10, Some([1.0f32, 2.0]), 0u16), (11, None, 1), (12, Some([5.0, 6.0]), 3)] {
        let seen = search.read(id).await;
        let mut want = BTreeMap::new();
        if let Some(v) = v {
            want.insert(1, (seen.version, le(&v)));
        }
        let values: Vec<f32> = (0..2 * n).map(|i| f32::from(i) + id as f32).collect();
        want.insert(4, (seen.version, le(&values)));
        assert_eq!(seen.vectors, want, "row {id}");
        assert_eq!(seen.value, Some(json!({"id": id, "value": id, "tag": "t", "score": 0.5})), "row {id}");
    }
    // An upsert of an existing row replaces its vectors: null removes one.
    let rows = json!([row(12, None, 1)]);
    assert_eq!(search.run("table.upsert_many", json!({"rows": rows})).await, "[null]");
    let seen = search.read(12).await;
    assert_eq!(seen.vectors, BTreeMap::from([(4, (seen.version, le(&[12.0, 13.0])))]));
    let keys = json!({"keys": [10, 11, 99]});
    // One answer per row: the delete's own result, `false` for the missing key.
    assert_eq!(search.run("table.delete_many", keys).await, "[true,true,false]");
    for id in [10, 11, 99] {
        let seen = search.read(id).await;
        assert_eq!((seen.value, seen.vectors.len()), (None, 0), "row {id}");
    }
    assert_eq!(search.read(12).await.vectors.len(), 1);
    search.shutdown().await;
}

/// Large values that used to exceed the direct entry budget in base64 fit
/// when the entry carries the vector bytes directly.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs17_a_row_near_one_mebibyte_of_vectors_commits_directly() {
    const DIM: u16 = 4096;
    let search = Search::new(vec![multi(4, "m", DIM)]).await;
    let row = |id: i64, n: u16| {
        let values: Vec<f32> = (0..u32::from(n) * u32::from(DIM)).map(|i| i as f32).collect();
        json!({"id": id, "value": id, "tag": "t", "score": 0.5,
            "m": wire(Vector::Multi { values, count: n })})
    };
    // 40 vectors: 640 KiB of bytes, 853 KiB of base64: direct.
    assert_eq!(search.run("table.insert", json!({"row": row(1, 40)})).await, "null");
    let seen = search.read(1).await;
    let values: Vec<f32> = (0..40 * u32::from(DIM)).map(|i| i as f32).collect();
    assert_eq!(seen.vectors, BTreeMap::from([(4, (seen.version, le(&values)))]));
    // 63 vectors: 1,032,192 bytes, inside the row limit, 1.31 MiB of base64.
    assert_eq!(search.run("table.insert", json!({"row": row(2, 63)})).await, "null");
    let seen = search.read(2).await;
    let values: Vec<f32> = (0..63 * u32::from(DIM)).map(|i| i as f32).collect();
    assert_eq!(seen.vectors, BTreeMap::from([(4, (seen.version, le(&values)))]));
    search.shutdown().await;
}

/// A direct get includes vector values stored under `'x'`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs18_a_get_of_a_search_row_answers_its_vectors() {
    let search = Search::new(vec![dense(1, "v", 2, None)]).await;
    let row = json!({"id": 1, "value": 1, "tag": "t", "score": 0.5, "v": {"f32": "AACAPwAAAEA="}});
    assert_eq!(search.run("table.insert", json!({"row": row.clone()})).await, "null");
    let got: Value = serde_json::from_str(&search.run("table.get", json!({"key": 1})).await).unwrap();
    assert_eq!(got, row);
    search.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs12_embedding_executor_refuses_expired_source_after_the_new_vector_applies() {
    use crate::{
        oltp::mvcc::vector::VectorValue,
        oltp_replication::search_rpc::embed,
        oltp_runtime::search::ports::{SetVectorCall, SetVectorProposer},
    };

    let s = Search::new(vec![dense(1, "embedding", 2, Some("tag"))]).await;
    let handle = &s.cluster.voters[s.leader].handle;
    s.executor.install();
    let epochs = handle.direct_epochs().await.unwrap();
    let upsert = |text: &str| {
        json!({
            "table_id": s.cluster.table, "row": {"id": 1, "value": 5, "tag": text, "score": 0.0}
        })
    };
    assert_eq!(s.run("table.upsert", upsert("first")).await, "null");
    let first = s.read(1).await.records[&1].source_version;
    let key = s.cluster.row_key(1);
    let columns = ["embedding".to_owned()];
    let status = embed::key_status(handle, epochs.routing_epoch, key.clone(), &columns)
        .await
        .unwrap();
    assert_eq!(status.pending, columns);
    assert!(status.failed.is_empty());
    assert_eq!(embed::embed_counts(handle).await.unwrap()[&1].pending, 1);

    assert_eq!(s.run("table.upsert", upsert("second")).await, "null");
    let second = s.read(1).await.records[&1].source_version;
    let current = |at, values: &[f32]| SetVectorCall {
        routing_epoch: epochs.routing_epoch,
        table_id: s.cluster.table,
        primary_key: Key::Int64(1),
        column: 1,
        source_version: at,
        value: VectorValue::new(handle.resources(), VectorKind::Dense, &le(values)).unwrap(),
    };
    let latest = current(second, &[3.0, 4.0]);
    let mut stale_route = latest.clone();
    stale_route.routing_epoch += 1;
    let index = handle.direct_lease_index().await.unwrap();
    assert_eq!(
        s.executor.set_vector(handle, stale_route).await.unwrap(),
        SearchReply::Rejected(crate::oltp::mvcc::store::Fault::StaleEpoch)
    );
    assert_eq!(handle.direct_lease_index().await.unwrap(), index);
    let outcome = s.executor.set_vector(handle, latest.clone()).await.unwrap();
    assert!(matches!(outcome, SearchReply::Set { commit_ts } if commit_ts > second));
    assert_eq!(
        s.executor.set_vector(handle, latest).await.unwrap(),
        SearchReply::AlreadySet
    );
    assert_eq!(
        s.executor
            .set_vector(handle, current(first, &[1.0, 2.0]))
            .await
            .unwrap(),
        SearchReply::Obsolete
    );
    let seen = s.read(1).await;
    assert_eq!(seen.vectors[&1].1, le(&[3.0, 4.0]));
    assert!(seen.records.is_empty());
    let status = embed::key_status(handle, epochs.routing_epoch, key, &columns)
        .await
        .unwrap();
    assert!(status.pending.is_empty());
    assert!(status.failed.is_empty());
    assert!(embed::embed_counts(handle).await.unwrap().is_empty());
    s.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs12_embedding_executor_rereads_the_row_after_a_conflicting_write() {
    use crate::{
        oltp::mvcc::vector::VectorValue,
        oltp_runtime::search::ports::{SetVectorCall, SetVectorProposer},
    };
    use std::sync::Mutex;

    struct TimestampGate {
        counter: Counter,
        release: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    }

    impl DirectTimestampSource for TimestampGate {
        fn allocate_direct(&self, count: u64) -> ConsensusFuture<'_, DirectTimestampRange> {
            let gate = self.release.lock().unwrap().take();
            Box::pin(async move {
                if let Some((started, release)) = gate {
                    started.send(()).unwrap();
                    release.await.unwrap();
                }
                self.counter.allocate_direct(count).await
            })
        }
    }

    let s = Search::new(vec![dense(1, "embedding", 2, Some("tag"))]).await;
    let table = s.cluster.table;
    let voter = &s.cluster.voters[s.leader];
    let handle = &voter.handle;
    let epochs = handle.direct_epochs().await.unwrap();
    assert_eq!(
        s.run(
            "table.upsert",
            json!({
                "table_id": table, "row": {"id": 1, "value": 5, "tag": "same text", "score": 0.0}
            })
        )
        .await,
        "null"
    );
    let source_version = s.read(1).await.records[&1].source_version;

    let (started, first_read) = oneshot::channel();
    let (resume, release) = oneshot::channel();
    let timestamps = Arc::new(TimestampGate {
        counter: Counter(AtomicU64::new(2_000)),
        release: Mutex::new(Some((started, release))),
    });
    let embedding = DirectExecutor::new(
        voter.shared.clone(),
        DirectConfig::default(),
        Arc::new(VectorGate),
        s.cluster.schema.clone(),
        DirectTimestampClient::new(None, timestamps),
    );
    let set = SetVectorCall {
        routing_epoch: epochs.routing_epoch,
        table_id: table,
        primary_key: Key::Int64(1),
        column: 1,
        source_version,
        value: VectorValue::new(handle.resources(), VectorKind::Dense, &le(&[1.0, 2.0])).unwrap(),
    };
    let write = async {
        nabedra_rt::time::timeout(Duration::from_secs(5), first_read)
            .await
            .unwrap()
            .unwrap();
        // Queued writes don't take the direct executor's latch. A second
        // executor models that interleaving without changing the row's text.
        assert_eq!(
            s.run(
                "table.update",
                json!({
                    "table_id": table, "key": 1, "values": {"value": 6}
                })
            )
            .await,
            "true"
        );
        let seen = s.read(1).await;
        assert_eq!(seen.records[&1].source_version, source_version);
        resume.send(()).unwrap();
    };
    let (answer, ()) = tokio::join!(embedding.set_vector(handle, set), write);
    assert_eq!(
        answer.unwrap(),
        SearchReply::Set {
            commit_ts: CommitTs::new(2_001).unwrap()
        }
    );
    let seen = s.read(1).await;
    assert_eq!(seen.value.unwrap()["value"], 6);
    assert_eq!(seen.vectors[&1].1, le(&[1.0, 2.0]));
    assert!(seen.records.is_empty());
    s.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs12_embedding_set_after_election_fences_the_old_source_and_replays_the_current_one() {
    use crate::{
        oltp::mvcc::vector::VectorValue,
        oltp_runtime::search::ports::{SetVectorCall, SetVectorProposer},
    };

    struct RefuseFirstBarrier {
        inner: Arc<RaftConsensus<DataConfig, ParticipantMachine>>,
        refuse: AtomicBool,
    }

    impl Consensus<ParticipantCommand, ParticipantReply> for RefuseFirstBarrier {
        fn propose(
            &self,
            command: OwnedCommand<ParticipantCommand>,
        ) -> ConsensusFuture<'_, Applied<ParticipantReply>> {
            self.inner.propose(command)
        }

        fn ensure_linearizable(&self) -> ConsensusFuture<'_, ReadBarrier> {
            if self.refuse.swap(false, Ordering::Relaxed) {
                Box::pin(async { Err(barrier_failure()) })
            } else {
                self.inner.ensure_linearizable_lease()
            }
        }
    }

    fn barrier_failure() -> ProtocolError {
        ProtocolError::new(
            ErrorCode::StorageUnavailable,
            "test lost the Set read barrier",
            Outcome::NotApplied,
        )
    }

    let mut s =
        Search::with_electors(vec![dense(1, "embedding", 2, Some("tag"))], vec![1, 2, 3]).await;
    let old = s.leader;
    let table = s.cluster.table;
    let mut old_sources = Vec::new();
    for id in [1, 2] {
        assert_eq!(
            s.run(
                "table.upsert",
                json!({"row": {"id": id, "value": 5, "tag": "original", "score": 0.0}}),
            )
            .await,
            "null",
        );
        old_sources.push(s.read(id).await.records[&1].source_version);
    }
    let old_token = s.cluster.clock(old).leader_token().unwrap();
    s.cluster.converge(old).await;
    s.cluster.stop(old).await;

    let leader = s.cluster.leader().await;
    assert_ne!(leader, old);
    s.cluster.serving(leader).await;
    assert_ne!(s.cluster.clock(leader).leader_token().unwrap(), old_token);
    s.leader = leader;
    let voter = &s.cluster.voters[leader];
    s.executor = DirectExecutor::new(
        voter.shared.clone(),
        DirectConfig::default(),
        Arc::new(VectorGate),
        s.cluster.schema.clone(),
        DirectTimestampClient::new(None, Arc::new(Counter(AtomicU64::new(2_000)))),
    );

    // The first row changes under the new leader before the old provider
    // result arrives. The second row's source is still the one leased.
    assert_eq!(
        s.run(
            "table.update",
            json!({"key": 1, "values": {"tag": "changed"}})
        )
        .await,
        "true",
    );
    let handle = &s.cluster.voters[leader].handle;
    let epochs = handle.direct_epochs().await.unwrap();
    let make_set = |id: i64, source_version, values: &[f32]| SetVectorCall {
        routing_epoch: epochs.routing_epoch,
        table_id: table,
        primary_key: Key::Int64(id),
        column: 1,
        source_version,
        value: VectorValue::new(handle.resources(), VectorKind::Dense, &le(values)).unwrap(),
    };
    let before = s.read(1).await;
    assert_ne!(before.records[&1].source_version, old_sources[0]);
    assert_eq!(
        s.executor
            .set_vector(handle, make_set(1, old_sources[0], &[1.0, 2.0]))
            .await
            .unwrap(),
        SearchReply::Obsolete,
    );
    assert_eq!(s.read(1).await, before);

    let set = make_set(2, old_sources[1], &[3.0, 4.0]);
    let voter = &s.cluster.voters[leader];
    let guarded = ParticipantHandle::new(
        ParticipantMachine::new(voter.store.clone()).unwrap(),
        Arc::new(RefuseFirstBarrier {
            inner: voter.consensus.clone(),
            refuse: AtomicBool::new(true),
        }),
    );
    let before = s.read(2).await;
    assert_eq!(
        s.executor.set_vector(&guarded, set.clone()).await,
        Err(barrier_failure()),
    );
    assert_eq!(s.read(2).await, before);

    let SearchReply::Set { commit_ts } =
        s.executor.set_vector(&guarded, set.clone()).await.unwrap()
    else {
        panic!("the source that survived the election should accept its vector");
    };
    assert_eq!(
        s.executor.set_vector(&guarded, set).await.unwrap(),
        SearchReply::AlreadySet
    );
    let after = s.read(2).await;
    assert_eq!(after.version, commit_ts.get());
    assert_eq!(after.vectors[&1], (commit_ts.get(), le(&[3.0, 4.0])));
    assert!(after.records.is_empty());
    s.shutdown().await;
}
