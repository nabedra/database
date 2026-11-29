//! `build` for each write the leader computes. Apply's side (what a named or
//! unnamed column does to `'x'`, `blobs`, `source` and `'e'`) is tested with
//! the real store in `tests/search_range.rs` and in oltp-storage.
use super::*;
use crate::oltp::{
    mvcc::{
        catalog::{CatalogSearch, CatalogSearchColumn, CatalogSearchKind, ColumnLife},
        vector::{SearchColumn, VectorKind},
    },
    pool::SharedResourceConfig,
};
use crate::oltp_replication::types::Text;
use crate::config::WorkerResources;
use crate::protocol::{ErrorCode, TableDescriptor, decode_row};
use serde_json::json;
use std::sync::Arc;

fn shared() -> Arc<WorkerSharedResources> {
    WorkerSharedResources::new(0, WorkerResources::default(), SharedResourceConfig::default())
        .unwrap()
}
fn table(search: bool) -> DirectTable {
    let descriptor: TableDescriptor = serde_json::from_value(json!({
        "id": "00000000-0000-0000-0000-000000000001",
        "name": "docs",
        "schema": {"id": "int64", "body": "utf8", "v": {"type": "vector", "dim": 2},
            "e": {"type": "vector", "dim": 2}},
        "key": "id",
        "format": "parquet",
        "embed": {"e": {"source": "body", "model": "small"}},
    }))
    .unwrap();
    let column = |id, name: &str, source: Option<&str>| CatalogSearchColumn {
        id,
        name: Text::try_from(name).unwrap(),
        kind: CatalogSearchKind::Vector(SearchColumn {
            id,
            kind: VectorKind::Dense,
            dim: 2,
            source: source.map(|source| Text::try_from(source).unwrap()),
        }),
        state: ColumnLife::Ready,
    };
    DirectTable {
        descriptor,
        schema_epoch: 1,
        lifecycle_id: uuid::Uuid::nil(),
        indexes: Vec::new(),
        search: search.then(|| CatalogSearch {
            epoch: 1,
            high: 2,
            columns: vec![column(1, "v", None), column(2, "e", Some("body"))],
        }),
    }
}
fn row(value: serde_json::Value) -> Row {
    decode_row(&value.to_string()).unwrap()
}

#[test]
fn vs18_a_row_of_a_search_table_leaves_its_vectors_to_the_search_part() {
    let shared = shared();
    let (stored, search) = build(
        &shared,
        &table(true),
        Some(row(json!({"id": 1, "body": "a", "v": {"f32": "AACAPwAAAEA="}}))),
    )
    .unwrap();
    assert_eq!(stored, Some(row(json!({"id": 1, "body": "a"}))));
    let search = search.unwrap();
    assert_eq!(search.vectors.len(), 1);
    assert_eq!(search.vectors[0].column, 1);
    let bytes = search.vectors[0].value.as_ref().unwrap().to_bytes().unwrap();
    assert_eq!(bytes, [1.0f32, 2.0].iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<_>>());
}

/// OD-2: a refused insert commits the row it read unchanged. The stored row
/// holds no vector, so the rewrite names none: apply then keeps the row's
/// `'x'` references, its source versions and its `'e'` or failure records as
/// they are (`RowWrite::plan`: an unnamed column keeps, an unchanged text
/// keeps). A rewrite that named a column would replace or clear its vector.
#[test]
fn vs18_an_unchanged_rewrite_names_no_vector() {
    let shared = shared();
    let read = row(json!({"id": 1, "body": "a"}));
    let (stored, search) = build(&shared, &table(true), Some(read.clone())).unwrap();
    assert_eq!(stored, Some(read));
    let search = search.unwrap();
    assert!(search.vectors.is_empty() && search.backfill.is_empty(), "{search:?}");
}

#[test]
fn vs18_every_row_write_of_a_search_table_carries_a_search_part_and_no_other_does() {
    let shared = shared();
    // A tombstone (delete, OD-2 miss) names nothing, but apply requires the part.
    let (stored, search) = build(&shared, &table(true), None).unwrap();
    assert!(stored.is_none());
    assert_eq!(search.as_deref(), Some(&RowSearch::default()));
    // A table without search columns: rows and tombstones as before.
    let plain = row(json!({"id": 1, "body": "a", "v": {"f32": "AACAPwAAAEA="}}));
    assert_eq!(build(&shared, &table(false), Some(plain.clone())).unwrap(), (Some(plain), None));
    assert_eq!(build(&shared, &table(false), None).unwrap(), (None, None));
}

#[test]
fn vs18_an_explicit_write_to_an_embedded_column_is_a_validation_error() {
    let shared = shared();
    let error = build(&shared, &table(true), Some(row(json!({"id": 1, "e": null})))).unwrap_err();
    assert_eq!(error.code, ErrorCode::ValidationError);
}
