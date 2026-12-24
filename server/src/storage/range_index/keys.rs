use super::{
    INVALID, IndexStore, Key, KeyRange, MARK_BYTES, ObjectHash, ObjectKey, ObjectStore, StorageError,
    never_again,
};
use crate::protocol::MAX_DECODED_PAYLOAD_BYTES;
use serde::{Deserialize, Serialize};
use std::{borrow::Cow, cmp::Ordering, collections::HashSet};

pub(super) const INLINE_KEY_BYTES: usize = 128;
// A key from an admissible shard cannot exceed the decoded shard byte budget.
pub(super) const MAX_KEY_BYTES: usize = MAX_DECODED_PAYLOAD_BYTES;
const CHUNK_BYTES: usize = 16 * 1024;
const CHUNK_MAGIC: &[u8] = b"NBRK\x02";
pub(super) const MAX_KEY_OBJECT_BYTES: usize = CHUNK_MAGIC.len() + 32 + CHUNK_BYTES + MARK_BYTES;

pub(super) type Bound = Option<Endpoint>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(super) enum Endpoint {
    Int(i64),
    Text(String),
    External(ExternalKey),
}

/// The first hash commits to all bytes via a chain of fixed-width byte ranges.
/// Each range is authenticated independently before entering a comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ExternalKey {
    pub(super) len: u32,
    pub(super) first: ObjectHash,
}

#[derive(Clone, Copy)]
pub(super) enum KeyView<'a> {
    Int(i64),
    Text(&'a [u8]),
    External(ExternalKey),
}

impl<'a> From<&'a Key> for KeyView<'a> {
    fn from(key: &'a Key) -> Self {
        match key {
            Key::Int64(value) => Self::Int(*value),
            Key::Utf8(value) => Self::Text(value.as_bytes()),
        }
    }
}

impl<'a> From<&'a Endpoint> for KeyView<'a> {
    fn from(key: &'a Endpoint) -> Self {
        match key {
            Endpoint::Int(value) => Self::Int(*value),
            Endpoint::Text(value) => Self::Text(value.as_bytes()),
            Endpoint::External(reference) => Self::External(*reference),
        }
    }
}

/// A fixed-width sequential reader for either a borrowed query key or a stored
/// key. A stored range is at most one bounded Storage GET.
enum KeyBytes<'a> {
    Text(&'a [u8]),
    External { next: ObjectHash, remaining: usize },
}

impl<'a> KeyBytes<'a> {
    fn new(key: KeyView<'a>) -> Result<Self, StorageError> {
        match key {
            KeyView::Text(bytes) => Ok(Self::Text(bytes)),
            KeyView::External(reference) => Ok(Self::external(reference)),
            KeyView::Int(_) => Err(INVALID),
        }
    }

    fn external(reference: ExternalKey) -> Self {
        Self::External {
            next: reference.first,
            remaining: reference.len as usize,
        }
    }

    async fn next<B: ObjectStore>(
        &mut self,
        io: &IndexStore<'_, B>,
    ) -> Result<Cow<'a, [u8]>, StorageError> {
        match self {
            Self::Text(remaining) => {
                let (chunk, tail) = remaining.split_at(remaining.len().min(CHUNK_BYTES));
                *remaining = tail;
                Ok(Cow::Borrowed(chunk))
            }
            Self::External { remaining: 0, .. } => Ok(Cow::Borrowed(&[])),
            Self::External { next, remaining } => {
                let data_len = (*remaining).min(CHUNK_BYTES);
                let has_next = *remaining > CHUNK_BYTES;
                let data_start = CHUNK_MAGIC.len() + if has_next { 32 } else { 0 };
                let expected_len = data_start + data_len + MARK_BYTES;
                let key = ObjectKey::range_index_key(io.table_id, next.as_bytes());
                let mut bytes = io.read_hashed(&key, *next, expected_len).await?;
                if bytes.len() != expected_len || !bytes.starts_with(CHUNK_MAGIC) {
                    return Err(INVALID);
                }
                if has_next {
                    *next = ObjectHash::from_bytes(
                        bytes[CHUNK_MAGIC.len()..data_start]
                            .try_into()
                            .map_err(|_| INVALID)?,
                    );
                }
                *remaining -= data_len;
                bytes.copy_within(data_start.., 0);
                bytes.truncate(data_len);
                Ok(Cow::Owned(bytes))
            }
        }
    }
}

impl<B: ObjectStore> IndexStore<'_, B> {
    pub(super) async fn encode_bound(&self, key: Option<&Key>) -> Result<Bound, StorageError> {
        let endpoint = match key {
            None => return Ok(None),
            Some(Key::Int64(value)) => Endpoint::Int(*value),
            Some(Key::Utf8(value)) if value.len() <= INLINE_KEY_BYTES => {
                Endpoint::Text(value.clone())
            }
            Some(Key::Utf8(value)) => Endpoint::External(self.stage_key(value).await?),
        };
        Ok(Some(endpoint))
    }

    async fn stage_key(&self, key: &str) -> Result<ExternalKey, StorageError> {
        if key.len() > MAX_KEY_BYTES {
            return Err(StorageError::LimitExceeded);
        }
        let mut next: Option<ObjectHash> = None;
        for chunk in key.as_bytes().chunks(CHUNK_BYTES).rev() {
            let mut bytes = Vec::with_capacity(MAX_KEY_OBJECT_BYTES);
            bytes.extend_from_slice(CHUNK_MAGIC);
            if let Some(hash) = next {
                bytes.extend_from_slice(hash.as_bytes());
            }
            bytes.extend_from_slice(chunk);
            never_again(&mut bytes);
            let hash = ObjectHash::digest(&bytes);
            let key = ObjectKey::range_index_key(self.table_id, hash.as_bytes());
            self.put_hashed(&key, hash, bytes, MAX_KEY_OBJECT_BYTES)
                .await?;
            next = Some(hash);
        }
        Ok(ExternalKey {
            len: u32::try_from(key.len()).map_err(|_| StorageError::LimitExceeded)?,
            first: next.ok_or(INVALID)?,
        })
    }

    /// Adds the names of the objects of an external key.
    pub(super) async fn name_key(
        &self,
        bound: &Bound,
        names: &mut HashSet<String>,
    ) -> Result<(), StorageError> {
        let Some(Endpoint::External(reference)) = bound else {
            return Ok(());
        };
        let mut input = KeyBytes::external(*reference);
        while let KeyBytes::External { next, remaining } = &input
            && *remaining > 0
        {
            let key = ObjectKey::range_index_key(self.table_id, next.as_bytes());
            // An object is part of one key only, so the rest of it is there too.
            if !names.insert(key.as_str().into()) || *remaining <= CHUNK_BYTES {
                break;
            }
            input.next(self).await?;
        }
        Ok(())
    }

    pub(super) async fn resolve(&self, bound: &Bound) -> Result<Option<Key>, StorageError> {
        let key = match bound {
            None => return Ok(None),
            Some(Endpoint::Int(value)) => Key::Int64(*value),
            Some(Endpoint::Text(value)) => Key::Utf8(value.clone()),
            Some(Endpoint::External(reference)) => {
                let mut input = KeyBytes::external(*reference);
                let mut bytes = Vec::new();
                bytes
                    .try_reserve_exact(reference.len as usize)
                    .map_err(|_| StorageError::LimitExceeded)?;
                loop {
                    let chunk = input.next(self).await?;
                    if chunk.is_empty() {
                        break;
                    }
                    bytes.extend_from_slice(&chunk);
                }
                Key::Utf8(String::from_utf8(bytes).map_err(|_| INVALID)?)
            }
        };
        Ok(Some(key))
    }

    /// Check all ranges, preserving at most one partial UTF-8 code point.
    pub(super) async fn verify_bound(&self, bound: &Bound) -> Result<(), StorageError> {
        let Some(Endpoint::External(reference)) = bound else {
            return Ok(());
        };
        let mut input = KeyBytes::external(*reference);
        let mut bytes = Vec::with_capacity(CHUNK_BYTES + 3);
        loop {
            let chunk = input.next(self).await?;
            if chunk.is_empty() {
                return if bytes.is_empty() {
                    Ok(())
                } else {
                    Err(INVALID)
                };
            }
            bytes.extend_from_slice(&chunk);
            match std::str::from_utf8(&bytes) {
                Ok(_) => bytes.clear(),
                Err(error) if error.error_len().is_none() => {
                    let tail = bytes.len() - error.valid_up_to();
                    bytes.copy_within(error.valid_up_to().., 0);
                    bytes.truncate(tail);
                }
                Err(_) => return Err(INVALID),
            }
        }
    }

    pub(super) async fn compare(
        &self,
        left: KeyView<'_>,
        right: KeyView<'_>,
    ) -> Result<Ordering, StorageError> {
        match (left, right) {
            (KeyView::Int(left), KeyView::Int(right)) => return Ok(left.cmp(&right)),
            (KeyView::Text(left), KeyView::Text(right)) => return Ok(left.cmp(right)),
            (KeyView::External(left), KeyView::External(right)) if left == right => {
                return Ok(Ordering::Equal);
            }
            _ => {}
        }
        let mut left = KeyBytes::new(left)?;
        let mut right = KeyBytes::new(right)?;
        loop {
            let a = left.next(self).await?;
            let b = right.next(self).await?;
            let order = a.cmp(&b);
            if order != Ordering::Equal || a.is_empty() {
                return Ok(order);
            }
        }
    }

    pub(super) async fn overlaps(
        &self,
        query: &KeyRange,
        lower: &Bound,
        upper: &Bound,
    ) -> Result<bool, StorageError> {
        if let (Some(lower), Some(end)) = (lower, &query.upper)
            && self.compare(lower.into(), end.into()).await? != Ordering::Less
        {
            return Ok(false);
        }
        if let (Some(start), Some(upper)) = (&query.lower, upper)
            && self.compare(start.into(), upper.into()).await? != Ordering::Less
        {
            return Ok(false);
        }
        Ok(true)
    }
}
