//! `split` and `change` (task X): what a row write of a search table stores
//! and names. Apply's side of the same rules is in `store/direct/tests/search`.
use super::*;
use crate::oltp::{
    mvcc::{
        catalog::CatalogSearchColumn,
        vector::{ColumnId, SearchColumn},
    },
    pool::SharedResourceConfig,
};
use crate::protocol::{ErrorCode, decode_row};
use nabedra_oltp_types::types::Text;
use nabedra_resources::config::WorkerResources;
use serde_json::{Value, json};
use std::sync::Arc;

const PLAIN: ColumnId = 1;
const EMBEDDED: ColumnId = 2;
const SPARSE: ColumnId = 3;
const MULTI: ColumnId = 4;
/// The vector columns, by name and id.
const VECTORS: [(&str, ColumnId); 3] = [("v", PLAIN), ("s", SPARSE), ("m", MULTI)];

fn shared() -> Arc<WorkerSharedResources> {
    WorkerSharedResources::new(0, WorkerResources::default(), SharedResourceConfig::default())
        .unwrap()
}
fn table() -> TableDescriptor {
    serde_json::from_value(json!({
        "id": "00000000-0000-0000-0000-000000000001",
        "name": "docs",
        "schema": {
            "id": "int64", "body": "utf8", "tag": "utf8", "tags": {"type": "list", "item": "utf8"},
            "v": {"type": "vector", "dim": 2}, "e": {"type": "vector", "dim": 2},
            "s": {"type": "vector", "sparse": true},
            "m": {"type": "list", "item": {"type": "vector", "dim": 2}},
        },
        "key": "id",
        "format": "parquet",
        "full_text": {"body": "english"},
        "embed": {"e": {"source": "body", "model": "small"}},
    }))
    .unwrap()
}
fn column(id: ColumnId, name: &str, kind: CatalogSearchKind) -> CatalogSearchColumn {
    CatalogSearchColumn {
        id,
        name: Text::try_from(name).unwrap(),
        kind,
        state: ColumnLife::Ready,
    }
}
fn vector(id: ColumnId, kind: VectorKind, dim: u32, source: Option<&str>) -> CatalogSearchKind {
    CatalogSearchKind::Vector(SearchColumn {
        id,
        kind,
        dim,
        source: source.map(|source| Text::try_from(source).unwrap()),
    })
}
/// The Catalog's columns, in an order that is not the id order.
fn catalog() -> CatalogSearch {
    CatalogSearch {
        epoch: 1,
        high: 5,
        columns: vec![
            column(MULTI, "m", vector(MULTI, VectorKind::Multi, 2, None)),
            column(PLAIN, "v", vector(PLAIN, VectorKind::Dense, 2, None)),
            column(EMBEDDED, "e", vector(EMBEDDED, VectorKind::Dense, 2, Some("body"))),
            column(
                5,
                "body",
                CatalogSearchKind::FullText {
                    column: Text::try_from("body").unwrap(),
                    language: Text::try_from("english").unwrap(),
                },
            ),
            column(SPARSE, "s", vector(SPARSE, VectorKind::Sparse, 0, None)),
        ],
    }
}
/// The range's columns the Catalog's stand for.
fn group_columns() -> Vec<SearchColumn> {
    let mut columns: Vec<SearchColumn> = catalog()
        .columns
        .into_iter()
        .filter_map(|column| match column.kind {
            CatalogSearchKind::Vector(column) => Some(column),
            CatalogSearchKind::FullText { .. } => None,
        })
        .collect();
    columns.sort_by_key(|column| column.id);
    columns
}
fn row(value: Value) -> Row {
    decode_row(&value.to_string()).unwrap()
}
/// The bytes a wire value spells, decoded by storage's own base64 reader.
fn wire_bytes(value: &Value) -> Vec<u8> {
    let decode = |text: &Value| {
        serde_json::from_value::<VectorValue>(json!({"kind": "dense", "data": text}))
            .unwrap()
            .to_bytes()
            .unwrap()
    };
    if let Some(dense) = value.get("f32") {
        decode(dense)
    } else if let Some(multi) = value.get("f32s") {
        decode(multi)
    } else {
        let sparse = &value["sparse"];
        [decode(&sparse["i"]), decode(&sparse["f32"])].concat()
    }
}
fn named(search: &RowSearch) -> Vec<(ColumnId, Option<Vec<u8>>)> {
    search
        .vectors
        .iter()
        .map(|change| (change.column, change.value.as_ref().map(|v| v.to_bytes().unwrap())))
        .collect()
}
fn wire(vector: &Vector) -> Value {
    serde_json::to_value(vector).unwrap()
}

#[test]
fn vs18_a_row_keeps_its_scalars_and_lists_and_names_each_vector_with_its_bytes_as_written() {
    let shared = shared();
    // -0.0, a subnormal and the largest finite value keep their bits.
    let dense = wire(&Vector::Dense(vec![-0.0, f32::from_bits(1)]));
    let sparse = wire(&Vector::Sparse {
        indices: vec![0, 7, u32::MAX],
        weights: vec![0.5, f32::MAX, -1e-40],
    });
    let multi = wire(&Vector::Multi {
        values: vec![1.0, 2.0, 3.0, -4.0],
        count: 2,
    });
    let mut written = row(json!({
        "id": 1, "body": "a cat", "tag": "t", "tags": ["x", "y"], "v": dense, "s": sparse, "m": multi,
    }));
    let search = split(&shared, Some(&catalog()), &table(), &mut written)
        .unwrap()
        .unwrap();
    assert_eq!(written, row(json!({"id": 1, "body": "a cat", "tag": "t", "tags": ["x", "y"]})));
    assert_eq!(
        named(&search),
        vec![
            (PLAIN, Some(wire_bytes(&dense))),
            (SPARSE, Some(wire_bytes(&sparse))),
            (MULTI, Some(wire_bytes(&multi))),
        ]
    );
    let kinds: Vec<_> = search
        .vectors
        .iter()
        .map(|change| change.value.as_ref().unwrap().kind)
        .collect();
    assert_eq!(kinds, [VectorKind::Dense, VectorKind::Sparse, VectorKind::Multi]);
    assert!(search.backfill.is_empty());
    assert!(search.valid(&group_columns()));
    // Little endian, as written: -0.0 is 00 00 00 80.
    assert_eq!(&named(&search)[0].1.as_ref().unwrap()[..4], &[0, 0, 0, 0x80]);
}

#[test]
fn vs18_null_names_the_column_and_an_absent_column_is_not_named() {
    let shared = shared();
    let mut complete = row(json!({"id": 1, "body": "b", "tag": "t", "tags": [], "v": null, "s": null,
        "m": wire(&Vector::Multi { values: Vec::new(), count: 0 })}));
    let search = split(&shared, Some(&catalog()), &table(), &mut complete)
        .unwrap()
        .unwrap();
    assert_eq!(named(&search), vec![(PLAIN, None), (SPARSE, None), (MULTI, Some(Vec::new()))]);
    // An update of metadata, and the unchanged rewrite of a stored row (OD-2),
    // hold no vector column: they name none, so apply keeps every vector.
    let mut stored = row(json!({"id": 1, "body": "b", "tag": "u", "tags": []}));
    let before = stored.clone();
    let search = split(&shared, Some(&catalog()), &table(), &mut stored)
        .unwrap()
        .unwrap();
    assert_eq!(*search, RowSearch::default());
    assert_eq!(stored, before);
    let mut update = row(json!({"tag": "w", "s": null}));
    let search = split(&shared, Some(&catalog()), &table(), &mut update)
        .unwrap()
        .unwrap();
    assert_eq!(named(&search), vec![(SPARSE, None)]);
    assert_eq!(update, row(json!({"tag": "w"})));
}

#[test]
fn vs18_a_table_without_search_columns_keeps_every_value_in_its_row() {
    let shared = shared();
    let mut written = row(json!({"id": 1, "v": wire(&Vector::Dense(vec![1.0, 2.0]))}));
    let before = written.clone();
    assert!(split(&shared, None, &table(), &mut written).unwrap().is_none());
    assert_eq!(written, before);
    let value = CanonicalJson::from_serializable(&shared, &written, 1 << 20).unwrap();
    assert!(matches!(change(value.clone(), None), Change::Put(put) if put == value));
    let search = Box::new(RowSearch::default());
    assert!(matches!(
        change(value.clone(), Some(search.clone())),
        Change::PutRow { value: put, search: named } if put == value && named == search
    ));
}

#[test]
fn vs18_an_explicit_write_to_an_embedded_column_is_a_validation_error() {
    let shared = shared();
    for value in [json!(null), wire(&Vector::Dense(vec![1.0, 2.0]))] {
        let mut written = row(json!({"id": 1, "e": value}));
        let error = split(&shared, Some(&catalog()), &table(), &mut written).unwrap_err();
        assert_eq!(error.code, ErrorCode::ValidationError, "{value}");
    }
}

#[test]
fn vs18_a_value_that_does_not_fit_its_column_is_refused() {
    let shared = shared();
    for (name, value) in [
        ("v", wire(&Vector::Dense(vec![1.0, 2.0, 3.0]))),
        ("v", wire(&Vector::Multi { values: vec![1.0, 2.0], count: 1 })),
        ("m", wire(&Vector::Multi { values: vec![1.0, 2.0, 3.0], count: 1 })),
        ("s", wire(&Vector::Dense(vec![1.0]))),
    ] {
        let mut json = json!({"id": 1});
        json[name] = value.clone();
        let mut written = row(json);
        let error = split(&shared, Some(&catalog()), &table(), &mut written).unwrap_err();
        assert_eq!(error.code, ErrorCode::ValidationError, "{name}: {value}");
    }
    let mut written = row(json!({"id": 1, "v": "text"}));
    let error = split(&shared, Some(&catalog()), &table(), &mut written).unwrap_err();
    assert_eq!(error.code, ErrorCode::ValidationError);
}

#[test]
fn vs18_a_vector_column_without_an_id_refuses_the_write() {
    let shared = shared();
    let mut search = catalog();
    search.columns.retain(|column| column.id != SPARSE);
    // Even a row that does not hold it: the Catalog and the descriptor disagree.
    let mut written = row(json!({"id": 1, "tag": "t"}));
    let error = split(&shared, Some(&search), &table(), &mut written).unwrap_err();
    assert_eq!(error.code, ErrorCode::StorageUnavailable);
}

#[test]
fn vs18_a_dropping_column_leaves_the_row_and_is_not_named() {
    let shared = shared();
    let mut search = catalog();
    for column in &mut search.columns {
        if column.id == SPARSE {
            column.state = ColumnLife::Dropping;
        }
    }
    let mut written = row(json!({"id": 1, "s": null, "v": null}));
    let named = split(&shared, Some(&search), &table(), &mut written)
        .unwrap()
        .unwrap();
    assert_eq!(written, row(json!({"id": 1})));
    assert_eq!(self::named(&named), vec![(PLAIN, None)]);
}

/// Seeded and stable, so a failure prints a seed that repeats it.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    /// Any finite float, its bits as drawn: signed zeros and subnormals too.
    fn float(&mut self) -> f32 {
        loop {
            let value = match self.below(4) {
                0 => f32::from_bits(self.below(4) as u32 | (self.below(2) as u32) << 31),
                _ => f32::from_bits(self.next() as u32),
            };
            if value.is_finite() {
                return value;
            }
        }
    }
    fn floats(&mut self, n: usize) -> Vec<f32> {
        (0..n).map(|_| self.float()).collect()
    }
    fn vector(&mut self, name: &str) -> Vector {
        match name {
            "v" => Vector::Dense(self.floats(2)),
            "s" => {
                let mut indices: Vec<u32> = (0..self.below(6)).map(|_| self.next() as u32).collect();
                indices.sort_unstable();
                indices.dedup();
                let weights = self.floats(indices.len());
                Vector::Sparse { indices, weights }
            }
            _ => {
                let count = self.below(4) as u16;
                Vector::Multi {
                    values: self.floats(2 * usize::from(count)),
                    count,
                }
            }
        }
    }
}

/// Generated rows of every shape: each vector column absent, null or set,
/// beside scalars. Whatever the row, the stored JSON holds no vector, every
/// other value is kept, and the write names exactly the vector columns the row
/// held, in id order, with the bytes their wire text spells.
#[test]
fn vs18_generated_rows_split_into_the_stored_json_and_the_named_vectors() {
    let shared = shared();
    for seed in 0..500u64 {
        let mut rng = Rng(seed);
        let mut value = json!({"id": rng.below(1000), "tag": format!("t{}", rng.below(9))});
        if rng.below(2) == 0 {
            value["tags"] = json!(["a", format!("b{}", rng.below(9))]);
        }
        let mut expected = Vec::new();
        for (name, id) in VECTORS {
            match rng.below(3) {
                0 => {}
                1 => {
                    value[name] = Value::Null;
                    expected.push((id, None));
                }
                _ => {
                    let wire = wire(&rng.vector(name));
                    expected.push((id, Some(wire_bytes(&wire))));
                    value[name] = wire;
                }
            }
        }
        let mut written = row(value.clone());
        let search = split(&shared, Some(&catalog()), &table(), &mut written)
            .unwrap()
            .unwrap();
        expected.sort_by_key(|(id, _)| *id);
        assert_eq!(named(&search), expected, "seed {seed}");
        let mut kept = value.as_object().unwrap().clone();
        kept.retain(|name, _| !VECTORS.iter().any(|(vector, _)| vector == name));
        assert_eq!(written, row(Value::Object(kept)), "seed {seed}");
        assert!(search.valid(&group_columns()), "seed {seed}");
    }
}

#[test]
fn vs18_sparse_storage_accepts_one_mib_and_rejects_larger_vectors() {
    let shared = shared();
    let column = SearchColumn {
        id: SPARSE,
        kind: VectorKind::Sparse,
        dim: 0,
        source: None,
    };
    let vector = |items| Vector::Sparse {
        indices: (0..items as u32).collect(),
        weights: vec![1.0; items],
    };
    let items = MAX_VECTOR_BYTES / 8;
    let at_limit = stored(&shared, &column, &vector(items)).unwrap();
    assert_eq!(at_limit.byte_len(), Some(MAX_VECTOR_BYTES));
    let error = stored(&shared, &column, &vector(items + 1)).unwrap_err();
    assert_eq!(error.code, ErrorCode::LimitExceeded);
}
