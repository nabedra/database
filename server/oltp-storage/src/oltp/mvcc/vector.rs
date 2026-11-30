//! Vector values and the search instructions of one row write
//! (`plans/oltp-vector.md`, section 2). Storage treats the bytes as opaque: the
//! gateway validated them, and a search worker interprets them.
use super::{CanonicalJson, JsonStorage, invalid_json};
use crate::{
    oltp::pool::{ScratchLease, WorkerSharedResources},
    protocol::ProtocolError,
};
use nabedra_oltp_types::types::Text;
use serde::{Deserialize, Serialize, Serializer};
use std::{
    fmt,
    sync::{Arc, OnceLock},
};

mod binary;
use binary::Data;

/// Assigned per table and never reused, so it names one incarnation.
pub type ColumnId = u16;
/// Search columns per table (contract, "Limits").
pub const MAX_SEARCH_COLUMNS: usize = 8;
/// A row is at most 1 MiB, so no vector of it is larger.
pub const MAX_VECTOR_BYTES: usize = 1 << 20;
/// Vectors per `list[Vector]` value.
const MAX_MULTI: usize = 1024;
/// `kind u8 ‖ CRC32C u32 (little endian)` before the bytes. The checksum covers
/// the kind and the bytes.
pub(crate) const FRAME_BYTES: usize = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorKind {
    Dense,
    Sparse,
    Multi,
}
impl VectorKind {
    pub(crate) fn code(self) -> u8 {
        match self {
            Self::Dense => 1,
            Self::Sparse => 2,
            Self::Multi => 3,
        }
    }
    pub(crate) fn from_code(code: u8) -> Option<Self> {
        Some(match code {
            1 => Self::Dense,
            2 => Self::Sparse,
            3 => Self::Multi,
            _ => return None,
        })
    }
}

/// One vector in a command, an image or a reply. JSON uses a base64 string;
/// a binary Raft command retains its bytes directly.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorValue {
    pub kind: VectorKind,
    data: Data,
}
impl VectorValue {
    pub fn new(
        shared: &WorkerSharedResources,
        kind: VectorKind,
        bytes: &[u8],
    ) -> Result<Self, ProtocolError> {
        if bytes.len() > MAX_VECTOR_BYTES {
            return Err(invalid_json());
        }
        let data = shared.encode(&Base64(bytes), base64_len(bytes.len()) + 2)?;
        Ok(Self {
            kind,
            data: Data::Json(CanonicalJson(Arc::new(JsonStorage::Owned(data)))),
        })
    }
    /// A value read from the store. `owner` already covers its encoding.
    pub(crate) fn from_stored(
        kind: VectorKind,
        bytes: &[u8],
        owner: Arc<ScratchLease>,
    ) -> Result<Self, ProtocolError> {
        if Self::retained_bytes(bytes.len()) > owner.bytes() {
            return Err(invalid_json());
        }
        let raw = serde_json::value::to_raw_value(&Base64(bytes)).map_err(|_| invalid_json())?;
        let cell = OnceLock::new();
        let _ = cell.set(owner);
        Ok(Self {
            kind,
            data: Data::Json(CanonicalJson(Arc::new(JsonStorage::Unattached {
                raw: Arc::from(raw),
                owner: cell,
            }))),
        })
    }
    /// Memory that `from_stored` retains for `bytes` value bytes.
    pub(crate) fn retained_bytes(bytes: usize) -> usize {
        base64_len(bytes).saturating_add(384)
    }
    pub(crate) fn from_binary(
        kind: VectorKind,
        bytes: &[u8],
        owner: Arc<ScratchLease>,
    ) -> Result<Self, ProtocolError> {
        Ok(Self {
            kind,
            data: Data::from_bytes(bytes, owner)?,
        })
    }
    /// The value bytes' length, or `None` for an invalid base64 length.
    pub fn byte_len(&self) -> Option<usize> {
        match self.data.bytes() {
            Some(bytes) => Some(bytes.len()),
            None => decoded_len(self.data.text()?).filter(|len| *len <= MAX_VECTOR_BYTES),
        }
    }
    /// `byte_len` of a value whose every character was checked, so that storing
    /// it cannot fail.
    pub(crate) fn checked_len(&self) -> Option<usize> {
        if let Some(bytes) = self.data.bytes() {
            return Some(bytes.len());
        }
        let len = self.byte_len()?;
        let mut left = len;
        for group in self.data.text()?.chunks_exact(4) {
            let n = left.min(3);
            decode(group, &mut [0; 3][..n])?;
            left -= n;
        }
        Some(len)
    }
    /// Writes the stored record into `out`, which holds `FRAME_BYTES` plus the
    /// value bytes. `None` if the stored value cannot fill the frame.
    pub(crate) fn frame(&self, out: &mut [u8]) -> Option<()> {
        let (head, bytes) = out.split_at_mut_checked(FRAME_BYTES)?;
        self.decode_into(bytes)?;
        let kind = self.kind.code();
        head[0] = kind;
        head[1..].copy_from_slice(&checksum(kind, bytes).to_le_bytes());
        Some(())
    }
    pub(crate) fn decode_into(&self, out: &mut [u8]) -> Option<()> {
        if let Some(bytes) = self.data.bytes() {
            if bytes.len() != out.len() {
                return None;
            }
            out.copy_from_slice(bytes);
            return Some(());
        }
        decode(self.data.text()?, out)
    }
    /// The value bytes, for tests and readers that own their memory.
    pub fn to_bytes(&self) -> Option<Vec<u8>> {
        let mut out = vec![0; self.byte_len()?];
        self.decode_into(&mut out)?;
        Some(out)
    }
    pub(crate) fn heap_bytes(&self) -> Result<usize, ProtocolError> {
        self.data.heap_bytes()
    }
    pub(crate) fn attach_charge(&self, owner: Arc<ScratchLease>) -> Result<(), ProtocolError> {
        self.data.attach_charge(owner)
    }
    pub(crate) fn is_charged(&self) -> bool {
        self.data.is_charged()
    }
}

/// A stored record's kind and bytes, or `None` when it is damaged.
pub(crate) fn open_frame(raw: &[u8]) -> Option<(VectorKind, &[u8])> {
    let (head, bytes) = raw.split_at_checked(FRAME_BYTES)?;
    let kind = VectorKind::from_code(head[0])?;
    let stored = u32::from_le_bytes(head[1..].try_into().ok()?);
    (stored == checksum(head[0], bytes)).then_some((kind, bytes))
}
fn checksum(kind: u8, bytes: &[u8]) -> u32 {
    nabedra_kv::crc::extend(nabedra_kv::crc::crc32c(&[kind]), bytes)
}

/// One search column with a vector, as the group's replicated schema holds it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SearchColumn {
    pub id: ColumnId,
    pub kind: VectorKind,
    /// Dimensions of one vector, 0 for a sparse column.
    pub dim: u32,
    /// The text column an embedder makes this vector from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Text<128>>,
}
impl SearchColumn {
    pub(crate) fn valid(&self) -> bool {
        let dim = match self.kind {
            VectorKind::Sparse => self.dim == 0,
            VectorKind::Dense | VectorKind::Multi => (1..=4096).contains(&self.dim),
        };
        dim && (self.source.is_none() || self.kind == VectorKind::Dense)
    }
    /// Whether `value` has this column's kind and dimensions.
    pub(crate) fn accepts(&self, value: &VectorValue) -> bool {
        value
            .checked_len()
            .is_some_and(|len| self.fits(value.kind, len))
    }
    /// Whether a vector of `kind` and `len` bytes has this column's type.
    pub(crate) fn fits(&self, kind: VectorKind, len: usize) -> bool {
        if kind != self.kind {
            return false;
        }
        let vector = self.dim as usize * 4;
        match self.kind {
            VectorKind::Dense => len == vector,
            // `n` u32 indices then `n` f32 weights (contract, "Values").
            VectorKind::Sparse => len.is_multiple_of(8),
            VectorKind::Multi => vector != 0 && len.is_multiple_of(vector) && len / vector <= MAX_MULTI,
        }
    }
}

/// What a write of one row does to its vectors. A column that is not named
/// keeps its vector, and the row's source text decides about an embedded one.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowSearch {
    /// In ascending column order. `None` is null.
    pub vectors: Vec<VectorChange>,
    /// Embedded columns that backfill reached with this write.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub backfill: Vec<ColumnId>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorChange {
    pub column: ColumnId,
    pub value: Option<VectorValue>,
}
impl RowSearch {
    pub(crate) fn values(&self) -> impl Iterator<Item = &VectorValue> {
        self.vectors.iter().filter_map(|change| change.value.as_ref())
    }
    pub(crate) fn heap_bytes(&self) -> Result<usize, ProtocolError> {
        let base = self.vectors.capacity() * std::mem::size_of::<VectorChange>()
            + self.backfill.capacity() * std::mem::size_of::<ColumnId>();
        self.values().try_fold(base, |bytes, value| {
            bytes.checked_add(value.heap_bytes()?).ok_or_else(invalid_json)
        })
    }
    pub(crate) fn attach_charge(&self, owner: Arc<ScratchLease>) -> Result<(), ProtocolError> {
        self.values()
            .try_for_each(|value| value.attach_charge(owner.clone()))
    }
    pub(crate) fn is_charged(&self) -> bool {
        self.values().all(VectorValue::is_charged)
    }
    /// Structure and sizes, against the group's search columns.
    pub(crate) fn valid(&self, columns: &[SearchColumn]) -> bool {
        let find = |id| columns.iter().find(|column| column.id == id);
        self.vectors.is_sorted_by(|a, b| a.column < b.column)
            && self.backfill.is_sorted_by(|a, b| a < b)
            && self.vectors.iter().all(|change| {
                find(change.column).is_some_and(|column| {
                    column.source.is_none()
                        && change.value.as_ref().is_none_or(|value| column.accepts(value))
                })
            })
            && self
                .backfill
                .iter()
                .all(|id| find(*id).is_some_and(|column| column.source.is_some()))
    }
}

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard base64 with padding, written without an intermediate buffer.
pub(crate) struct Base64<'a>(pub(crate) &'a [u8]);
impl fmt::Display for Base64<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for part in self.0.chunks(768) {
            let mut text = [0u8; 1024];
            let mut used = 0;
            for group in part.chunks(3) {
                let word = [0, 1, 2]
                    .iter()
                    .fold(0u32, |word, i| word << 8 | u32::from(*group.get(*i).unwrap_or(&0)));
                for (i, out) in text[used..used + 4].iter_mut().enumerate() {
                    *out = if i <= group.len() {
                        ALPHABET[(word >> (18 - 6 * i)) as usize & 63]
                    } else {
                        b'='
                    };
                }
                used += 4;
            }
            f.write_str(std::str::from_utf8(&text[..used]).map_err(|_| fmt::Error)?)?;
        }
        Ok(())
    }
}
impl Serialize for Base64<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}
fn base64_len(bytes: usize) -> usize {
    bytes.div_ceil(3).saturating_mul(4)
}
fn decoded_len(text: &[u8]) -> Option<usize> {
    if !text.len().is_multiple_of(4) {
        return None;
    }
    let padding = text.iter().rev().take(3).take_while(|byte| **byte == b'=').count();
    (text.len() / 4 * 3).checked_sub(padding).filter(|_| padding < 3)
}
fn digit(byte: u8) -> Option<u32> {
    Some(u32::from(match byte {
        b'A'..=b'Z' => byte - b'A',
        b'a'..=b'z' => byte - b'a' + 26,
        b'0'..=b'9' => byte - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => return None,
    }))
}
/// Strict: one text per value, so equal bytes have equal commands and digests.
fn decode(text: &[u8], out: &mut [u8]) -> Option<()> {
    if decoded_len(text) != Some(out.len()) {
        return None;
    }
    for (group, bytes) in text.chunks_exact(4).zip(out.chunks_mut(3)) {
        let mut word = 0;
        for (i, byte) in group.iter().enumerate() {
            let value = if i <= bytes.len() {
                digit(*byte)?
            } else if *byte == b'=' {
                0
            } else {
                return None;
            };
            word = word << 6 | value;
        }
        let word: [u8; 4] = u32::to_be_bytes(word);
        if word[1 + bytes.len()..].iter().any(|byte| *byte != 0) {
            return None;
        }
        bytes.copy_from_slice(&word[1..1 + bytes.len()]);
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oltp::pool::{ByteClass, SharedResourceConfig};
    use nabedra_resources::config::WorkerResources;

    fn shared() -> Arc<WorkerSharedResources> {
        WorkerSharedResources::new(0, WorkerResources::default(), SharedResourceConfig::default())
            .unwrap()
    }
    fn parse(text: &str) -> VectorValue {
        serde_json::from_value(serde_json::json!({"kind": "dense", "data": text})).unwrap()
    }

    #[test]
    fn vs16_vector_values_round_trip_every_length_and_reject_other_text() {
        let shared = shared();
        for len in (0..300).chain([767, 768, 769, 4096, MAX_VECTOR_BYTES]) {
            let bytes: Vec<u8> = (0..len).map(|i| (i * 31 + len) as u8).collect();
            let value = VectorValue::new(&shared, VectorKind::Multi, &bytes).unwrap();
            assert_eq!(value.checked_len(), Some(len));
            assert_eq!(value.to_bytes().unwrap(), bytes);
            let owner = shared
                .reserve_scratch(ByteClass::Data, VectorValue::retained_bytes(len))
                .unwrap();
            let stored = VectorValue::from_stored(value.kind, &bytes, Arc::new(owner)).unwrap();
            assert_eq!(stored, value);
            let mut frame = vec![0; FRAME_BYTES + len];
            value.frame(&mut frame).unwrap();
            assert_eq!(open_frame(&frame), Some((VectorKind::Multi, bytes.as_slice())));
        }
        assert!(VectorValue::new(&shared, VectorKind::Dense, &vec![0; MAX_VECTOR_BYTES + 1]).is_err());
        assert_eq!(parse("QUJD").to_bytes().unwrap(), b"ABC");
        assert_eq!(parse("QUI=").to_bytes().unwrap(), b"AB");
        // Not base64, not padded, or a second text for the same bytes.
        for text in ["Q", "QUJ", "QUJD=", "QU=D", "QUJ=", "Q===", "====", "QU-D", "QUI\\u003d", "A\u{e9}A"] {
            assert_eq!(parse(text).to_bytes(), None, "{text}");
            assert_eq!(parse(text).checked_len(), None, "{text}");
        }
    }

    #[test]
    fn vs16_a_damaged_vector_record_never_opens() {
        let shared = shared();
        let value = VectorValue::new(&shared, VectorKind::Dense, &[1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
        let mut frame = vec![0; FRAME_BYTES + 8];
        value.frame(&mut frame).unwrap();
        for bit in 0..frame.len() * 8 {
            let mut damaged = frame.clone();
            damaged[bit / 8] ^= 1 << (bit % 8);
            assert_eq!(open_frame(&damaged), None, "bit {bit}");
        }
        for len in 0..frame.len() {
            assert_eq!(open_frame(&frame[..len]), None, "length {len}");
        }
    }

    #[test]
    fn vs16_a_column_accepts_only_its_kind_and_dimensions() {
        let shared = shared();
        let value = |kind, len| VectorValue::new(&shared, kind, &vec![7; len]).unwrap();
        let column = |kind, dim| SearchColumn { id: 1, kind, dim, source: None };
        let dense = column(VectorKind::Dense, 3);
        assert!(dense.accepts(&value(VectorKind::Dense, 12)));
        assert!(!dense.accepts(&value(VectorKind::Dense, 16)));
        assert!(!dense.accepts(&value(VectorKind::Multi, 12)));
        let multi = column(VectorKind::Multi, 1);
        assert!(multi.accepts(&value(VectorKind::Multi, 0)));
        assert!(multi.accepts(&value(VectorKind::Multi, 4 * MAX_MULTI)));
        assert!(!multi.accepts(&value(VectorKind::Multi, 4 * MAX_MULTI + 4)));
        assert!(!multi.accepts(&value(VectorKind::Multi, 6)));
        assert!(!column(VectorKind::Dense, 0).valid());
        assert!(!column(VectorKind::Dense, 4097).valid());
        assert!(!column(VectorKind::Sparse, 1).valid());
    }

    #[test]
    fn vs16_c2b_vector_binary_budget_and_copy_bounds() {
        let shared = shared();
        let raw = [1, 2, 3, 4];
        let lease = |n| Arc::new(shared.reserve_scratch(ByteClass::Data, n).unwrap());
        assert!(VectorValue::from_binary(VectorKind::Dense, &raw, lease(131)).is_err());
        let binary = VectorValue::from_binary(VectorKind::Dense, &raw, lease(132)).unwrap();
        assert!(binary.is_charged());
        assert_eq!(binary.heap_bytes().unwrap(), 0);
        assert!(format!("{binary:?}").contains("Binary { length: 4 }"));
        assert_eq!(binary.decode_into(&mut [0; 3]), None);
        assert_eq!(binary.decode_into(&mut [0; 5]), None);
        let mut out = [0; 4];
        binary.decode_into(&mut out).unwrap();
        assert_eq!(out, raw);
        let at_limit = vec![1; MAX_VECTOR_BYTES];
        assert!(
            VectorValue::from_binary(VectorKind::Dense, &at_limit, lease(MAX_VECTOR_BYTES + 128))
                .is_ok()
        );
        let too_large = vec![1; MAX_VECTOR_BYTES + 1];
        assert!(VectorValue::from_binary(VectorKind::Dense, &too_large, lease(2 << 20)).is_err());
    }

    #[test]
    fn vs16_c2b_vector_equality_agrees_across_binary_and_json() {
        let shared = shared();
        let binary = |raw| {
            VectorValue::from_binary(
                VectorKind::Dense,
                raw,
                Arc::new(shared.reserve_scratch(ByteClass::Data, 4096).unwrap()),
            )
            .unwrap()
        };
        let abc = binary(b"ABCD");
        let same = binary(b"ABCD");
        let other = binary(b"ABCE");
        let json = parse("QUJDRA==");
        assert_eq!(abc, same);
        assert_ne!(abc, other);
        assert_eq!(abc, json);
        assert_eq!(json, abc);
        assert_ne!(other, json);
        assert_ne!(json, other);
        assert_ne!(abc, parse("QUJD"));
        assert_ne!(abc, parse("QUJDRB==")); // Nonzero padding bits.
        assert_eq!(
            serde_json::to_string(&abc).unwrap(),
            r#"{"kind":"dense","data":"QUJDRA=="}"#
        );
    }

    #[test]
    fn vs16_c2b_vector_row_search_counts_capacity_and_uncharged_values() {
        let value = parse("QUJDRA==");
        assert_eq!(value.heap_bytes().unwrap(), r#""QUJDRA==""#.len() + 128);
        let mut vectors = Vec::with_capacity(3);
        let mut backfill = Vec::with_capacity(5);
        vectors.push(VectorChange {
            column: 1,
            value: Some(value.clone()),
        });
        backfill.push(2);
        let metadata = vectors.capacity() * std::mem::size_of::<VectorChange>()
            + backfill.capacity() * std::mem::size_of::<ColumnId>();
        let search = RowSearch { vectors, backfill };
        assert!(!search.is_charged());
        assert_eq!(
            search.heap_bytes().unwrap(),
            metadata + value.heap_bytes().unwrap()
        );
        let lease = Arc::new(shared().reserve_scratch(ByteClass::Data, 64 << 10).unwrap());
        search.attach_charge(lease).unwrap();
        assert!(search.is_charged());
        assert!(value.is_charged());
        assert_eq!(search.heap_bytes().unwrap(), metadata);
    }

    #[test]
    fn vs16_c2b_vector_backfill_ids_are_strictly_increasing() {
        let columns = [1, 2].map(|id| SearchColumn {
            id,
            kind: VectorKind::Dense,
            dim: 1,
            source: Some(Text::try_from("body").unwrap()),
        });
        for (backfill, valid) in [(vec![1, 2], true), (vec![2, 1], false), (vec![1, 1], false)] {
            assert_eq!(
                RowSearch {
                    backfill,
                    ..RowSearch::default()
                }
                .valid(&columns),
                valid
            );
        }
    }
}
