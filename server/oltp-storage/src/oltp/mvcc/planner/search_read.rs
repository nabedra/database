//! Reassemble stored row JSON and vector values using the caller's Catalog pin.
use super::super::{
    CanonicalJson, MvccKey,
    catalog::{
        CatalogSearch, CatalogSearchKind, OwnedRecord, PinnedCatalog, StoredRow, TableRecord,
        decode_canonical_with, decode_record_with,
    },
    store::{ParticipantHandle, row::VectorImage},
    vector::{SearchColumn, VectorKind, VectorValue},
};
use super::{NativePlanner, PlanError, value};
use crate::{
    oltp::{failure, pool::WorkerSharedResources},
    protocol::{
        self, ColumnType, ErrorCode, Key, ProtocolError, Row, Scalar, TableDescriptor, Vector,
    },
};
use nabedra_oltp_types::types::CommitTs;
use std::sync::Arc;

pub fn reattach(
    row: &mut Row,
    descriptor: &TableDescriptor,
    search: Option<&CatalogSearch>,
    vectors: &[VectorImage],
) -> Result<(), ProtocolError> {
    let Some(search) = search else {
        return Ok(());
    };
    for column in &search.columns {
        let CatalogSearchKind::Vector(definition) = &column.kind else {
            continue;
        };
        let name = column.name.as_str();
        let Some(ty) = descriptor.schema.get(name).filter(|ty| ty.is_vector()) else {
            continue;
        };
        if let Some(image) = vectors.iter().find(|image| image.column == definition.id) {
            let vector = decode(definition, *ty, &image.value)?;
            row.insert(name.to_owned(), Scalar::Vector(Box::new(vector)));
        } else if definition.source.is_none() && !row.contains_key(name) {
            // A named null removes the blob reference and is stripped from the
            // stored JSON. Inline values still present there are already decoded.
            row.insert(name.to_owned(), Scalar::Null);
        }
    }
    Ok(())
}

fn decode(
    column: &SearchColumn,
    ty: ColumnType,
    value: &VectorValue,
) -> Result<Vector, ProtocolError> {
    let damaged = || failure(ErrorCode::StorageUnavailable, "invalid stored vector value");
    let bytes = value.to_bytes().ok_or_else(damaged)?;
    if !column.fits(value.kind, bytes.len()) {
        return Err(damaged());
    }
    let floats = |bytes: &[u8]| {
        bytes
            .as_chunks::<4>()
            .0
            .iter()
            .copied()
            .map(f32::from_le_bytes)
            .collect()
    };
    let vector = match value.kind {
        VectorKind::Dense => Vector::Dense(floats(&bytes)),
        VectorKind::Sparse => {
            let (indices, weights) = bytes.split_at(bytes.len() / 2);
            Vector::Sparse {
                indices: indices
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .copied()
                    .map(u32::from_le_bytes)
                    .collect(),
                weights: floats(weights),
            }
        }
        VectorKind::Multi => Vector::Multi {
            values: floats(&bytes),
            count: u16::try_from(bytes.len() / (4 * column.dim as usize)).map_err(|_| damaged())?,
        },
    };
    if !vector.matches(ty) || vector.validate().is_err() {
        return Err(damaged());
    }
    Ok(vector)
}

impl NativePlanner {
    pub(super) async fn visible_row_on(
        &self,
        pin: &PinnedCatalog,
        table: OwnedRecord<TableRecord>,
        key: &Key,
        participant: &ParticipantHandle,
    ) -> Result<(Option<CommitTs>, Option<OwnedRecord<StoredRow>>), PlanError> {
        #[cfg(any(test, feature = "test-hooks"))]
        let _point = nabedra_resources::perf_stage!("test.data.point").timer();
        let raw = participant
            .read_at(
                pin.read_ts,
                MvccKey::Row {
                    table_id: table.descriptor.id,
                    primary_key: key.clone(),
                },
            )
            .await?;
        value(
            decode_record_with(self.catalog.resources(), raw, move |raw, vectors| {
                let vectors = vectors
                    .map(|raw| serde_json::from_str::<Vec<VectorImage>>(raw.get()))
                    .transpose()
                    .map_err(|_| {
                        failure(
                            ErrorCode::StorageUnavailable,
                            "invalid stored vector section",
                        )
                    })?
                    .unwrap_or_default();
                decode_row(raw, &vectors, &table)
            })
            .await?,
        )
    }
}

pub(super) async fn decode_scanned_row(
    shared: &Arc<WorkerSharedResources>,
    raw: CanonicalJson,
    vectors: Vec<VectorImage>,
    table: OwnedRecord<TableRecord>,
) -> Result<OwnedRecord<StoredRow>, ProtocolError> {
    let bytes = vectors.iter().try_fold(0usize, |total, image| {
        // Reassembly holds the decoded bytes and the output vector briefly
        // side by side. The scan page still owns the encoded values.
        image
            .value
            .byte_len()
            .and_then(|len| len.checked_mul(2))
            .and_then(|len| total.checked_add(len + 512))
            .ok_or_else(|| {
                failure(
                    ErrorCode::StorageUnavailable,
                    "invalid stored vector length",
                )
            })
    })?;
    decode_canonical_with(shared, raw, bytes, move |raw| {
        decode_row(raw, &vectors, &table)
    })
    .await
}

fn decode_row(
    raw: &str,
    vectors: &[VectorImage],
    table: &TableRecord,
) -> Result<StoredRow, ProtocolError> {
    let mut row = protocol::decode_row(raw)?;
    reattach(&mut row, &table.descriptor, table.search.as_ref(), vectors)?;
    Ok(StoredRow(row))
}

#[cfg(test)]
mod tests;
