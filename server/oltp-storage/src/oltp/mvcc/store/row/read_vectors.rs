//! Vector values referenced by a read of one visible row version.
use super::*;
use crate::oltp::mvcc::vector::{Base64, MAX_VECTOR_BYTES, VectorKind};
use serde::ser::{SerializeSeq, Serializer};

#[derive(Default)]
pub(in crate::oltp::mvcc::store) struct ReadVectors(Vec<ReadVector>);

struct ReadVector {
    column: ColumnId,
    kind: VectorKind,
    frame: bytes::Bytes,
}

impl ReadVectors {
    pub(in crate::oltp::mvcc::store) fn load(
        view: &mut GroupRead<'_>,
        logical: &[u8],
        version: &Version<'_>,
    ) -> Result<Self, ProtocolError> {
        if version.blobs.0.len() > MAX_SEARCH_COLUMNS {
            return Err(damaged_value());
        }
        let mut vectors = Vec::with_capacity(version.blobs.0.len());
        for (&column, &at) in &version.blobs.0 {
            let key = column_key(VECTOR, logical, column, Some(at))?;
            let frame = view.pinned(&key)?.ok_or_else(damaged_value)?;
            if frame.len() > MAX_VECTOR_BYTES + FRAME_BYTES {
                return Err(damaged_value());
            }
            let (kind, _) = open_frame(&frame).ok_or_else(damaged_value)?;
            vectors.push(ReadVector {
                column,
                kind,
                frame,
            });
        }
        Ok(Self(vectors))
    }

    pub(in crate::oltp::mvcc::store) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(in crate::oltp::mvcc::store) fn retained_bytes(&self) -> usize {
        self.0
            .iter()
            .map(|v| VectorValue::retained_bytes(v.bytes().len()) + size_of::<VectorImage>())
            .sum()
    }

    pub(in crate::oltp::mvcc::store) fn into_images(
        self,
        owner: &Arc<ScratchLease>,
    ) -> Result<Vec<VectorImage>, ProtocolError> {
        self.0
            .into_iter()
            .map(|v| {
                Ok(VectorImage {
                    column: v.column,
                    value: VectorValue::from_stored(v.kind, v.bytes(), owner.clone())?,
                })
            })
            .collect()
    }
}

impl ReadVector {
    fn bytes(&self) -> &[u8] {
        &self.frame[FRAME_BYTES..]
    }
}

impl Serialize for ReadVectors {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Value<'a> {
            kind: VectorKind,
            data: Base64<'a>,
        }
        #[derive(Serialize)]
        struct Image<'a> {
            column: ColumnId,
            value: Value<'a>,
        }
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for vector in &self.0 {
            seq.serialize_element(&Image {
                column: vector.column,
                value: Value {
                    kind: vector.kind,
                    data: Base64(vector.bytes()),
                },
            })?;
        }
        seq.end()
    }
}
