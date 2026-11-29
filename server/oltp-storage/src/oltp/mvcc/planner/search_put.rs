//! A row write of a table with search columns (`plans/oltp-vector.md`,
//! section 2). Scalars and `list[str]` stay in the row JSON; each vector
//! leaves it and travels as written in the write's `RowSearch`, which apply
//! stores as an `'x'` record and references from the row version. Apply
//! derives `blobs`, `source` and the `'e'` records from what a write names
//! (`store/row.rs`, `RowWrite::plan`): a vector column the write does not name
//! keeps its vector, and an embedded column follows its source text. A user
//! write also seeds any building embedded column whose source is unchanged.
//!
//! Both the queued planner (`PutRow`) and the direct executor
//! (`DirectWrite::search`) build their writes here, so both paths store the
//! same bytes.
use super::super::{
    CanonicalJson, Change,
    catalog::{CatalogSearch, CatalogSearchKind, ColumnLife},
    vector::{MAX_VECTOR_BYTES, RowSearch, SearchColumn, VectorChange, VectorKind, VectorValue},
};
use crate::{
    oltp::{failure, pool::WorkerSharedResources},
    protocol::{ErrorCode, ProtocolError, Row, Scalar, TableDescriptor, Vector},
};

/// Takes the vector columns out of `row` and returns what the write names:
/// each vector column `row` holds, with its value or null, in column order. A
/// column `row` does not hold is not named, so its vector stays: a complete
/// row (insert, upsert) holds every vector column, an update only the ones it
/// sets, and an unchanged rewrite of a stored row none. `None` for a table
/// without search columns, whose rows keep every value in their JSON.
pub fn split(
    shared: &WorkerSharedResources,
    search: Option<&CatalogSearch>,
    descriptor: &TableDescriptor,
    row: &mut Row,
) -> Result<Option<Box<RowSearch>>, ProtocolError> {
    let Some(search) = search else {
        return Ok(None);
    };
    let vector = |name: &str| {
        search.columns.iter().find_map(|column| match &column.kind {
            CatalogSearchKind::Vector(definition) if column.name.as_str() == name => {
                Some(definition)
            }
            _ => None,
        })
    };
    // Every vector column of the table has an id, or its value would stay in
    // the row JSON, where no search worker reads it.
    if descriptor
        .schema
        .iter()
        .any(|(name, ty)| ty.is_vector() && vector(name).is_none())
    {
        return Err(failure(
            ErrorCode::StorageUnavailable,
            "the table's search columns are not known",
        ));
    }
    let mut vectors = Vec::new();
    let mut backfill = Vec::new();
    for column in &search.columns {
        let CatalogSearchKind::Vector(definition) = &column.kind else {
            continue;
        };
        if column.state == ColumnLife::Building && definition.source.is_some() {
            backfill.push(definition.id);
        }
        let Some(value) = row.remove(column.name.as_str()) else {
            continue;
        };
        // A column on its way out may already be gone from the range's
        // columns: its value is not stored, and its vector stays until the drop.
        if column.state == ColumnLife::Dropping {
            continue;
        }
        if definition.source.is_some() {
            return Err(failure(
                ErrorCode::ValidationError,
                "an embedded column cannot be written",
            ));
        }
        let value = match value {
            Scalar::Null => None,
            Scalar::Vector(value) => Some(stored(shared, definition, &value)?),
            _ => return Err(failure(ErrorCode::ValidationError, "value must match exact column type")),
        };
        vectors.push(VectorChange {
            column: definition.id,
            value,
        });
    }
    vectors.sort_by_key(|change| change.column);
    backfill.sort_unstable();
    Ok(Some(Box::new(RowSearch { vectors, backfill })))
}

/// The change of a row put: `PutRow` on a table with search columns, so that
/// apply never takes it for a write that names no vector.
pub fn change(value: CanonicalJson, search: Option<Box<RowSearch>>) -> Change {
    match search {
        Some(search) => Change::PutRow { value, search },
        None => Change::Put(value),
    }
}

/// The value bytes as written: dense `dim × f32`, sparse `n × u32 ‖ n × f32`,
/// multi `n × dim × f32`, all little endian, never normalized.
fn stored(
    shared: &WorkerSharedResources,
    definition: &SearchColumn,
    value: &Vector,
) -> Result<VectorValue, ProtocolError> {
    let mismatch = || failure(ErrorCode::ValidationError, "vector kind or dimension does not match its column");
    let length = value.raw_len();
    if length > MAX_VECTOR_BYTES {
        return Err(failure(ErrorCode::LimitExceeded, "vector value exceeds 1 MiB"));
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|_| failure(ErrorCode::LimitExceeded, "vector value exceeds memory"))?;
    let kind = match value {
        Vector::Dense(values) => {
            bytes.extend(values.iter().flat_map(|v| v.to_le_bytes()));
            VectorKind::Dense
        }
        Vector::Sparse { indices, weights } => {
            bytes.extend(indices.iter().flat_map(|i| i.to_le_bytes()));
            bytes.extend(weights.iter().flat_map(|w| w.to_le_bytes()));
            VectorKind::Sparse
        }
        Vector::Multi { values, .. } => {
            bytes.extend(values.iter().flat_map(|v| v.to_le_bytes()));
            VectorKind::Multi
        }
    };
    if !definition.fits(kind, bytes.len()) {
        return Err(mismatch());
    }
    VectorValue::new(shared, kind, &bytes)
}

#[cfg(test)]
mod tests;
