use super::*;
use crate::oltp::{
    mvcc::catalog::{CatalogSearchColumn, ColumnLife, decode_canonical},
    pool::SharedResourceConfig,
};
use nabedra_oltp_types::types::Text;
use nabedra_resources::config::WorkerResources;
use serde_json::json;

fn shared() -> Arc<WorkerSharedResources> {
    WorkerSharedResources::new(
        0,
        WorkerResources::default(),
        SharedResourceConfig::default(),
    )
    .unwrap()
}

fn column() -> SearchColumn {
    SearchColumn {
        id: 1,
        kind: VectorKind::Multi,
        dim: 3,
        source: None,
    }
}

fn table() -> TableRecord {
    TableRecord {
        descriptor: serde_json::from_value(json!({
            "id": "00000000-0000-0000-0000-000000000001",
            "name": "docs", "format": "parquet", "key": "id",
            "schema": {"id": "int64", "m": {"type": "list", "item": {"type": "vector", "dim": 3}}},
        }))
        .unwrap(),
        schema_epoch: 1,
        routing_epoch: 1,
        lifecycle_id: uuid::Uuid::from_u128(1),
        search: Some(CatalogSearch {
            epoch: 1,
            high: 1,
            columns: vec![CatalogSearchColumn {
                id: 1,
                name: Text::try_from("m").unwrap(),
                kind: CatalogSearchKind::Vector(column()),
                state: ColumnLife::Ready,
            }],
        }),
    }
}

fn multi(shared: &WorkerSharedResources, values: &[f32]) -> VectorValue {
    let bytes: Vec<_> = values
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect();
    VectorValue::new(shared, VectorKind::Multi, &bytes).unwrap()
}

#[test]
fn vs18_vector_decoder_preserves_nontrivial_multi_count_and_checks_the_descriptor() {
    let shared = shared();
    let table = table();
    let value = multi(&shared, &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0]);
    let ty = table.descriptor.schema["m"];
    let result = decode(&column(), ty, &value).unwrap();
    assert_eq!(
        result,
        Vector::Multi {
            values: vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            count: 2
        }
    );
    assert!(decode(&column(), ColumnType::Utf8, &value).is_err());
    let invalid = multi(&shared, &[1.0, f32::NAN, 3.0]);
    assert!(decode(&column(), ty, &invalid).is_err());
}

#[tokio::test]
async fn vs18_scanned_row_owns_decoded_and_reassembled_vector_memory() {
    let shared = shared();
    let table = decode_canonical::<TableRecord>(
        &shared,
        CanonicalJson::from_serializable(&shared, &table(), 4096).unwrap(),
    )
    .await
    .unwrap();
    let raw = CanonicalJson::from_canonical_bytes(&shared, br#"{"id":1}"#, 32).unwrap();
    let vector = multi(&shared, &[1.0, 2.0, 3.0]);
    let budget = crate::oltp::mvcc::json_decode_budget(raw.as_str().as_bytes()).unwrap()
        + 2 * vector.byte_len().unwrap()
        + 512;
    let before = shared.working_decode_bytes();
    let row = decode_scanned_row(
        &shared,
        raw,
        vec![VectorImage {
            column: 1,
            value: vector,
        }],
        table.clone(),
    )
    .await
    .unwrap();
    assert!(matches!(row.get("m"), Some(Scalar::Vector(_))));
    assert_eq!(shared.working_decode_bytes(), before + budget);
    drop(row);
    assert_eq!(shared.working_decode_bytes(), before);
}
