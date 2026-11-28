//! The representation of a vector decoded from a binary Raft entry.
//! Its bytes remain raw through append and apply. JSON uses the same base64
//! spelling as commands that started as JSON.
use super::*;

#[derive(Clone, Debug)]
pub(super) enum Data {
    Json(CanonicalJson),
    Binary(Arc<Binary>),
}

pub(super) struct Binary {
    bytes: Box<[u8]>,
    _owner: Arc<ScratchLease>,
}

impl fmt::Debug for Binary {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Binary")
            .field("length", &self.bytes.len())
            .finish()
    }
}

impl Data {
    pub(super) fn from_bytes(
        bytes: &[u8],
        owner: Arc<ScratchLease>,
    ) -> Result<Self, ProtocolError> {
        if bytes.len() > MAX_VECTOR_BYTES || bytes.len() + 128 > owner.bytes() {
            return Err(invalid_json());
        }
        Ok(Self::Binary(Arc::new(Binary {
            bytes: bytes.into(),
            _owner: owner,
        })))
    }

    pub(super) fn bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Json(_) => None,
            Self::Binary(binary) => Some(&binary.bytes),
        }
    }
    pub(super) fn text(&self) -> Option<&[u8]> {
        let Self::Json(json) = self else {
            return None;
        };
        json.as_str()
            .strip_prefix('"')?
            .strip_suffix('"')
            .map(str::as_bytes)
    }
    pub(super) fn heap_bytes(&self) -> Result<usize, ProtocolError> {
        match self {
            Self::Json(data) => data.heap_bytes(),
            Self::Binary(_) => Ok(0),
        }
    }
    pub(super) fn attach_charge(&self, owner: Arc<ScratchLease>) -> Result<(), ProtocolError> {
        match self {
            Self::Json(data) => data.attach_charge(owner),
            Self::Binary(_) => Ok(()),
        }
    }
    pub(super) fn is_charged(&self) -> bool {
        match self {
            Self::Json(data) => data.is_charged(),
            Self::Binary(_) => true,
        }
    }
}

impl PartialEq for Data {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Json(a), Self::Json(b)) => a == b,
            (Self::Binary(a), Self::Binary(b)) => a.bytes == b.bytes,
            (Self::Json(_), Self::Binary(binary)) => same_bytes(self.text(), &binary.bytes),
            (Self::Binary(binary), Self::Json(_)) => same_bytes(other.text(), &binary.bytes),
        }
    }
}
impl Eq for Data {}

fn same_bytes(text: Option<&[u8]>, bytes: &[u8]) -> bool {
    let Some(text) = text.filter(|text| decoded_len(text) == Some(bytes.len())) else {
        return false;
    };
    text.chunks_exact(4)
        .zip(bytes.chunks(3))
        .all(|(group, bytes)| {
            let mut decoded = [0; 3];
            let decoded = &mut decoded[..bytes.len()];
            decode(group, decoded).is_some() && decoded == bytes
        })
}

impl Serialize for Data {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Json(data) => data.serialize(serializer),
            Self::Binary(binary) => Base64(&binary.bytes).serialize(serializer),
        }
    }
}
impl<'de> Deserialize<'de> for Data {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        CanonicalJson::deserialize(deserializer).map(Self::Json)
    }
}
