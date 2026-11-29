//! Task X: rows as the leader and the queued planner write them, through the
//! planner's `search_put` (the direct executor's `search_write` calls the same
//! `split`). Each step is applied for real and read back with its `'x'`
//! versions, source versions and `'e'` records, on both paths.
use super::*;
use crate::oltp::mvcc::{
    catalog::{CatalogSearch, CatalogSearchColumn, CatalogSearchKind, ColumnLife},
    planner::{search_put, updated_row},
    store::{embed::EMBED_ATTEMPTS, row::VECTOR},
};
use crate::protocol::{Row, TableDescriptor, Vector, decode_row};
use serde_json::{Value, json};

fn table() -> TableDescriptor {
    serde_json::from_value(json!({
        "id": "00000000-0000-0000-0000-000000000001",
        "name": "docs",
        "schema": {"id": "int64", "body": "utf8", "tag": "utf8", "v": {"type": "vector", "dim": 2},
            "e": {"type": "vector", "dim": 2}, "s": {"type": "vector", "sparse": true},
            "m": {"type": "list", "item": {"type": "vector", "dim": 1}}},
        "key": "id",
        "format": "parquet",
        "embed": {"e": {"source": "body", "model": "small"}},
    }))
    .unwrap()
}
/// The Catalog's names for `columns()`.
fn catalog() -> CatalogSearch {
    let names = [(PLAIN, "v"), (EMBEDDED, "e"), (SPARSE, "s"), (MULTI, "m")];
    CatalogSearch {
        epoch: 1,
        high: MULTI,
        columns: columns()
            .into_iter()
            .map(|column| CatalogSearchColumn {
                id: column.id,
                name: Text::try_from(names.iter().find(|(id, _)| *id == column.id).unwrap().1).unwrap(),
                kind: CatalogSearchKind::Vector(column),
                state: ColumnLife::Ready,
            })
            .collect(),
    }
}
fn wire(vector: Vector) -> Value {
    serde_json::to_value(vector).unwrap()
}
fn le(values: &[f32]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_le_bytes()).collect()
}

#[derive(Clone, Copy, Debug)]
enum Path {
    Direct,
    Queued,
}
/// Writes `row` (or a delete) at `at` over the head `expected`, as `path`
/// builds it from a request row.
async fn put(s: &mut S, path: Path, key: i64, expected: Option<u64>, at: u64, row: Option<Row>) {
    put_in(s, (&catalog(), &table()), path, key, expected, at, row).await
}
async fn put_in(
    s: &mut S,
    (search, table): (&CatalogSearch, &TableDescriptor),
    path: Path,
    key: i64,
    expected: Option<u64>,
    at: u64,
    row: Option<Row>,
) {
    let (value, search) = match row {
        Some(mut row) => {
            let search = search_put::split(s.f.shared(), Some(search), table, &mut row).unwrap();
            (Some(serde_json::to_value(&row).unwrap()), search)
        }
        None => (None, Some(Box::default())),
    };
    match path {
        Path::Direct => {
            let write = DirectWrite {
                search,
                ..s.f.write(key, expected, value)
            };
            assert_eq!(s.direct(at, write).await, applied(at), "{path:?} at {at}");
        }
        Path::Queued => {
            let change = match value {
                Some(value) => search_put::change(s.f.json(value), search),
                None => Change::Delete,
            };
            let writes = vec![PreparedWrite {
                key: s.f.key(key),
                expected_version: expected.map(ts),
                change,
            }];
            let plan = s.f.queued_plan(at - 1, &writes);
            assert!(
                matches!(s.f.prepare(&plan, writes).await, ParticipantReply::PreparedPage { writes: 1, .. }),
                "{path:?} at {at}"
            );
            s.f.seal_and_resolve(&plan, at).await;
        }
    }
}
/// The row a reader gets, as the planner and the leader read it: the stored
/// JSON, without vectors.
async fn stored(s: &S, key: i64) -> Row {
    decode_row(&s.get(key).await.value.unwrap().to_string()).unwrap()
}
fn update(row: Row, values: Value) -> Row {
    updated_row(&row, decode_row(&values.to_string()).unwrap())
}

/// Insert, embed, update metadata only, rewrite unchanged (OD-2), update the
/// vector, change the source text, set null and delete: after each step the
/// row has exactly the vectors, source versions and records of EmbedApply's
/// `Write` and RowBlobs, with every byte as written.
#[tokio::test]
async fn vs18_a_row_round_trip_stores_exactly_what_each_write_names_on_both_paths() {
    for path in [Path::Direct, Path::Queued] {
        let mut s = S::new().await;
        let dense = [1.5f32, -0.0];
        let (indices, weights) = (vec![2u32, 9], vec![0.25f32, f32::from_bits(1)]);
        let multi = [3.0f32, -4.0, 5.0];
        let first = json!({"id": 1, "body": "a cat", "tag": "a",
            "v": wire(Vector::Dense(dense.to_vec())),
            "s": wire(Vector::Sparse { indices: indices.clone(), weights: weights.clone() }),
            "m": wire(Vector::Multi { values: multi.to_vec(), count: 3 })});
        put(&mut s, path, 1, None, 10, Some(decode_row(&first.to_string()).unwrap())).await;
        // `n × u32 ‖ n × f32`, little endian.
        let sparse = [indices.iter().flat_map(|i| i.to_le_bytes()).collect(), le(&weights)].concat();
        let mut want = Got {
            version: Some(10),
            value: Some(json!({"id": 1, "body": "a cat", "tag": "a"})),
            vectors: BTreeMap::from([(PLAIN, (10, le(&dense))), (SPARSE, (10, sparse)), (MULTI, (10, le(&multi)))]),
            source: BTreeMap::from([(EMBEDDED, 10)]),
            records: BTreeMap::from([(EMBEDDED, EmbedRecord::fresh(ts(10)))]),
        };
        assert_eq!(s.get(1).await, want, "{path:?}: insert");
        assert_eq!(s.count(VECTOR).await, 3);

        // The embedder fills the embedded column.
        assert_eq!(s.embed(s.set_vector(1, 10, 10, 11)).await, SearchReply::Set { commit_ts: ts(11) });
        want.version = Some(11);
        want.vectors.insert(EMBEDDED, (11, vec![11; 8]));
        want.records.clear();
        assert_eq!(s.get(1).await, want, "{path:?}: embedded");

        // A metadata update names no vector: every reference, the source
        // version and the embedded vector stay, and no `'x'` is written.
        let row = update(stored(&s, 1).await, json!({"tag": "b"}));
        put(&mut s, path, 1, Some(11), 12, Some(row)).await;
        want.version = Some(12);
        want.value = Some(json!({"id": 1, "body": "a cat", "tag": "b"}));
        assert_eq!(s.get(1).await, want, "{path:?}: metadata");
        // OD-2's unchanged rewrite of the row it read, the same.
        let row = stored(&s, 1).await;
        put(&mut s, path, 1, Some(12), 13, Some(row)).await;
        want.version = Some(13);
        assert_eq!(s.get(1).await, want, "{path:?}: unchanged rewrite");
        assert_eq!(s.count(VECTOR).await, 4);

        // A new vector for one column only.
        let row = update(stored(&s, 1).await, json!({"v": wire(Vector::Dense(vec![7.0, 8.0]))}));
        put(&mut s, path, 1, Some(13), 14, Some(row)).await;
        want.version = Some(14);
        want.vectors.insert(PLAIN, (14, le(&[7.0, 8.0])));
        assert_eq!(s.get(1).await, want, "{path:?}: vector");

        // A new source text clears the embedded vector and starts a record.
        let row = update(stored(&s, 1).await, json!({"body": "a dog"}));
        put(&mut s, path, 1, Some(14), 15, Some(row)).await;
        want.version = Some(15);
        want.value = Some(json!({"id": 1, "body": "a dog", "tag": "b"}));
        want.vectors.remove(&EMBEDDED);
        want.source = BTreeMap::from([(EMBEDDED, 15)]);
        want.records = BTreeMap::from([(EMBEDDED, EmbedRecord::fresh(ts(15)))]);
        assert_eq!(s.get(1).await, want, "{path:?}: source text");

        // Null removes one vector; the row keeps the rest.
        let row = update(stored(&s, 1).await, json!({"s": null}));
        put(&mut s, path, 1, Some(15), 16, Some(row)).await;
        want.version = Some(16);
        want.vectors.remove(&SPARSE);
        assert_eq!(s.get(1).await, want, "{path:?}: null");

        // A delete leaves no vector reference and no record.
        put(&mut s, path, 1, Some(16), 17, None).await;
        assert_eq!(s.get(1).await, Got { version: Some(17), ..Got::default() }, "{path:?}: delete");
        assert_eq!(s.f.machine().embed_records(None, 128).await.unwrap(), Vec::new(), "{path:?}: records");
    }
}

/// A failure record stays through a write that keeps the source text and goes
/// with one that changes it (EmbedApply `Write`).
#[tokio::test]
async fn vs18_a_failure_record_stays_until_the_source_text_changes_on_both_paths() {
    for path in [Path::Direct, Path::Queued] {
        let mut s = S::new().await;
        let row = |body: &str, tag: &str| {
            decode_row(&json!({"id": 2, "body": body, "tag": tag, "v": null, "s": null,
                "m": wire(Vector::Multi { values: Vec::new(), count: 0 })}).to_string())
            .unwrap()
        };
        put(&mut s, path, 2, None, 20, Some(row("x", "a"))).await;
        for attempt in 0..EMBED_ATTEMPTS {
            s.fail(2, 20, 20, attempt).await;
        }
        let failed = s.get(2).await.records[&EMBEDDED].clone();
        assert!(failed.failed.is_some(), "{path:?}: {failed:?}");
        let kept = s.get(2).await;
        put(&mut s, path, 2, Some(20), 21, Some(row("x", "b"))).await;
        let got = s.get(2).await;
        assert_eq!((&got.source, &got.records), (&kept.source, &kept.records), "{path:?}");
        // The complete row names its multi column again: an empty list is a
        // vector of no bytes, at the new version.
        assert_eq!(kept.vectors[&MULTI], (20, Vec::new()), "{path:?}");
        assert_eq!(got.vectors, BTreeMap::from([(MULTI, (21, Vec::new()))]), "{path:?}");
        put(&mut s, path, 2, Some(21), 22, Some(row("y", "b"))).await;
        let got = s.get(2).await;
        assert_eq!(got.source, BTreeMap::from([(EMBEDDED, 22)]), "{path:?}");
        assert_eq!(got.records, BTreeMap::from([(EMBEDDED, EmbedRecord::fresh(ts(22)))]), "{path:?}");
    }
}

/// The other half of the rv-oltp suspicion (the leader's half is
/// `direct/tests/search_range.rs`, vs17): a row with nearly 1 MiB of vector
/// bytes, too large for a direct entry once base64 encoded, is a `PutRow` on
/// the queued path, and its bytes land exactly.
#[tokio::test]
async fn vs17_a_row_with_nearly_one_mebibyte_of_vectors_lands_through_the_queued_path() {
    const DIM: u16 = 4096;
    let mut s = S::plain(Some(&FaultFs::new())).await;
    let big = column(MULTI, VectorKind::Multi, u32::from(DIM));
    assert!(matches!(s.fence(vec![big.clone()]).await, SearchReply::Fenced { .. }));
    let search = CatalogSearch {
        epoch: 1,
        high: MULTI,
        columns: vec![CatalogSearchColumn {
            id: MULTI,
            name: Text::try_from("m").unwrap(),
            kind: CatalogSearchKind::Vector(big),
            state: ColumnLife::Ready,
        }],
    };
    let table: TableDescriptor = serde_json::from_value(json!({
        "id": "00000000-0000-0000-0000-000000000001", "name": "docs", "key": "id", "format": "parquet",
        "schema": {"id": "int64", "m": {"type": "list", "item": {"type": "vector", "dim": DIM}}},
    }))
    .unwrap();
    // 63 vectors: 1,032,192 bytes, inside the 1 MiB row limit.
    let values: Vec<f32> = (0..63 * u32::from(DIM)).map(|i| i as f32 * 0.5).collect();
    let row = json!({"id": 1, "m": wire(Vector::Multi { values: values.clone(), count: 63 })});
    let encoded = row.to_string().len();
    assert!(encoded > 1 << 20, "its JSON is {encoded} bytes");
    put_in(&mut s, (&search, &table), Path::Queued, 1, None, 10, Some(decode_row(&row.to_string()).unwrap())).await;
    let got = s.get(1).await;
    assert_eq!(got.vectors, BTreeMap::from([(MULTI, (10, le(&values)))]));
    assert_eq!(got.value, Some(json!({"id": 1})));
}

#[tokio::test]
async fn vs14_hot_rows_seed_themselves_and_allow_backfill_publication() {
    for path in [Path::Direct, Path::Queued] {
        let mut s = S::plain(None).await;
        for key in 1..=18 {
            let write = s.write(key, None, Some(json!({"id": key, "body": "old"})), Vec::new());
            assert_eq!(s.direct(10, write).await, applied(10));
        }
        assert!(matches!(s.fence(columns()).await, SearchReply::Fenced { .. }));

        let mut search = catalog();
        search.columns.iter_mut().find(|column| column.id == EMBEDDED).unwrap().state =
            ColumnLife::Building;
        let table = table();
        let mut prior = 10;
        let mut pages = Vec::new();
        for at in [20, 22, 24] {
            let page = s.page(at - 1);
            let updated = update(stored(&s, 1).await, json!({"tag": at.to_string()}));
            put_in(&mut s, (&search, &table), path, 1, Some(prior), at, Some(updated)).await;
            pages.push(s.backfill(page).await);
            prior = at;
        }

        let ParticipantCommand::SearchFence(mut publish) = s.fence_command(2, columns()) else {
            unreachable!()
        };
        publish.serving = vec![EMBEDDED];
        let reply = search_reply(s.f.submit(ParticipantCommand::SearchFence(publish)).await);
        assert!(matches!(reply, SearchReply::Fenced { .. }), "{path:?} {pages:?}: {reply:?}");
        let hot = s.get(1).await;
        assert_eq!(hot.version, Some(24));
        assert_eq!(hot.source[&EMBEDDED], 20);
        assert_eq!(hot.records[&EMBEDDED], EmbedRecord::fresh(ts(20)));
        assert_eq!(pages, [
            SearchReply::Backfilled { complete: false },
            SearchReply::Backfilled { complete: true },
            SearchReply::Obsolete,
        ]);
    }
}
