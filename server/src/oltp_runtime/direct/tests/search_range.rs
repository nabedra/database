//! C1 duty (review-C2 (5)) and task X: once a range has search columns, every
//! row write of its table names its vectors (`DirectWrite::search`), deletes
//! included, and stores them as `'x'` records beside a row JSON without them.
//! Control does not send `SearchFence` yet (task J), and the Catalog does not
//! record the column ids yet, so the tests propose the fence as the DDL
//! coordinator will and hand the executor the Catalog's `CatalogSearch`.
use super::*;
use crate::oltp::{
    mvcc::{
        catalog::{CatalogSearch, CatalogSearchColumn, CatalogSearchKind, ColumnLife},
        store::{
            embed::{EMBED_ATTEMPTS, EmbedRecord},
            row::SearchRow,
            search::{SearchFence, SearchReply},
        },
        vector::{ColumnId, SearchColumn, VectorKind},
    },
    pool::ByteClass,
};
use crate::oltp_replication::{owned::OwnedCommand, types::Timestamp};
use crate::protocol::{Embed, Vector};
use serde_json::{Value, json};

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
        let counter: Arc<dyn DirectTimestampSource> = Arc::new(Counter(AtomicU64::new(1_000)));
        let cluster = Cluster::new(Options {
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
                lifecycle: Some(cluster.table),
                columns: columns.iter().map(|column| column.definition.clone()).collect(),
                serving: Vec::new(),
                text: Vec::new(),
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

/// The rv-oltp suspicion, decided: a row of a search table may hold 1 MiB of
/// vector bytes (contract "Limits"), but a `DirectCommit` carries them as
/// base64 JSON, a third larger, and the leader proposes at most
/// `MAX_DIRECT_ENTRY_BYTES`. A row with up to about 768 KiB of vectors commits
/// directly; a larger one falls back to the queued path (as a resource limit),
/// where it is a `PutRow` (`store/direct/tests/search/write_path.rs`, vs17).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs17_a_row_near_one_mebibyte_of_vectors_takes_the_queued_path() {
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
    let answer = search.execute("table.insert", json!({"row": row(2, 63)})).await;
    assert!(
        matches!(answer, DirectResponse::Fallback { reason: FallbackReason::ResourceLimit }),
        "{answer:?}"
    );
    assert_eq!(search.read(2).await.value, None);
    search.shutdown().await;
}

/// `table.get` answers a stored row (`RowMode::Stored`): every column but the
/// embedded ones. On a search range the vectors are `'x'` records, which the
/// direct read path does not put back into the row yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "VEC-BUG-get-omits-vectors"]
async fn vs18_a_get_of_a_search_row_answers_its_vectors() {
    let search = Search::new(vec![dense(1, "v", 2, None)]).await;
    let row = json!({"id": 1, "value": 1, "tag": "t", "score": 0.5, "v": {"f32": "AACAPwAAAEA="}});
    assert_eq!(search.run("table.insert", json!({"row": row.clone()})).await, "null");
    let got: Value = serde_json::from_str(&search.run("table.get", json!({"key": 1})).await).unwrap();
    assert_eq!(got, row);
    search.shutdown().await;
}
