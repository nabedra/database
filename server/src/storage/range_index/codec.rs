use super::{
    Bound, EndpointBudget, INVALID, IndexStore, IndexedShard, KeyRange, LocatedShard,
    MAX_RANGE_INDEX_PAGE_BYTES, ObjectHash, ObjectKey, ObjectStore, RangeIndexPosition,
    RangeIndexTotals, StorageError, StoredCount, StoredRangeIndexTotals,
    count::PageCount,
    keys::{Endpoint, ExternalKey, INLINE_KEY_BYTES, MAX_KEY_BYTES},
    never_again, without_mark,
};
use crate::{partition_size::MAX_PARTITION_BYTES, protocol::KeyType};
use std::cmp::Ordering;
use uuid::Uuid;

const PAGE_MAGIC: &[u8; 4] = b"NBRI";
const VERSION: u8 = 3;
const INTERNAL: u8 = 0;
const LEAF: u8 = 1;
const LOWER_UNBOUNDED: u8 = 0;
const UPPER_UNBOUNDED: u8 = 1;
const INT64: u8 = 2;
const UTF8: u8 = 3;
const EXTERNAL_UTF8: u8 = 4;

// At 128 entries even the largest canonical shard paths and two maximum
// inline endpoints per entry fit in 64 KiB.
pub(super) const MAX_ENTRIES: usize = 128;
const MAX_OBJECT_KEY_BYTES: usize = "tables/".len() + 36 + 1 + 36 + 1 + 10 + ".parquet".len();

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Child {
    pub(super) lower: Bound,
    pub(super) hash: ObjectHash,
    pub(super) totals: StoredRangeIndexTotals,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Leaf {
    pub(super) lower: Bound,
    pub(super) upper: Bound,
    pub(super) object: String,
    pub(super) object_sha256: ObjectHash,
    pub(super) row_count: u64,
    pub(super) byte_size: u64,
    pub(super) payload_bytes: u64,
}

impl Leaf {
    pub(super) fn check_object(
        table_id: Uuid,
        object: &str,
        row_count: u64,
        byte_size: u64,
    ) -> Result<(), StorageError> {
        if object.len() > MAX_OBJECT_KEY_BYTES
            || row_count == 0
            || !(1..=MAX_PARTITION_BYTES as u64).contains(&byte_size)
        {
            return Err(INVALID);
        }
        ObjectKey::parse_partition(object, table_id).map_err(|_| INVALID)?;
        Ok(())
    }

    pub(super) fn totals(&self) -> RangeIndexTotals {
        RangeIndexTotals {
            shard_count: 1u64.into(),
            row_count: self.row_count.into(),
            payload_bytes: self.payload_bytes.into(),
        }
    }

    pub(super) async fn resolve<B: ObjectStore>(
        &self,
        io: &IndexStore<'_, B>,
        budget: Option<&EndpointBudget>,
    ) -> Result<LocatedShard, StorageError> {
        use super::super::PartitionFile;

        let bytes = [&self.lower, &self.upper]
            .into_iter()
            .map(|bound| match bound {
                Some(Endpoint::External(reference)) => u64::from(reference.len),
                _ => 0,
            })
            .sum();
        let endpoint_memory = match budget {
            Some(budget) => budget.reserve(bytes)?,
            None => {
                // Offline callers can already own a full worker task grant.
                crate::scheduling::check_task_memory(bytes)
                    .map_err(|_| StorageError::LimitExceeded)?;
                None
            }
        };
        let range = KeyRange {
            lower: io.resolve(&self.lower).await?,
            upper: io.resolve(&self.upper).await?,
        };
        Ok(LocatedShard {
            endpoint_memory,
            lower_position: RangeIndexPosition {
                endpoint: self.lower.clone(),
            },
            upper_position: self.upper.clone().map(|key| RangeIndexPosition {
                endpoint: Some(key),
            }),
            shard: IndexedShard {
                file: PartitionFile {
                    object: self.object.clone(),
                    range,
                    row_count: self.row_count,
                    byte_size: self.byte_size,
                    payload_bytes: self.payload_bytes,
                },
                object_sha256: self.object_sha256,
            },
        })
    }
}

#[derive(Debug, Clone)]
pub(super) enum Page {
    Internal(Vec<Child>),
    Leaf(Vec<Leaf>),
}

impl Page {
    pub(super) fn lower(&self) -> &Bound {
        match self {
            Self::Internal(entries) => entries.first().map_or(&None, |entry| &entry.lower),
            Self::Leaf(entries) => entries.first().map_or(&None, |entry| &entry.lower),
        }
    }

    pub(super) async fn summarize<B: ObjectStore>(
        &self,
        io: &IndexStore<'_, B>,
        stage: bool,
    ) -> Result<StoredRangeIndexTotals, StorageError> {
        match self {
            Self::Internal(entries) => {
                let mut shard_count = PageCount::default();
                let mut row_count = PageCount::default();
                let mut payload_bytes = PageCount::default();
                let mut paged = false;
                for entry in entries {
                    use StoredCount::Inline;

                    let totals = &entry.totals;
                    if let (Inline(shards), Inline(rows), Inline(bytes)) =
                        (totals.shard_count, totals.row_count, totals.payload_bytes)
                    {
                        if shards == 0 || rows < shards {
                            return Err(INVALID);
                        }
                        shard_count.add(shards);
                        row_count.add(rows);
                        payload_bytes.add(bytes);
                    } else if totals.shard_count == Inline(0) || !io.counts_valid(totals).await? {
                        return Err(INVALID);
                    } else {
                        paged = true;
                    }
                }
                if !paged {
                    return Ok(StoredRangeIndexTotals {
                        shard_count: io.summarize_words(&shard_count, stage).await?,
                        row_count: io.summarize_words(&row_count, stage).await?,
                        payload_bytes: io.summarize_words(&payload_bytes, stage).await?,
                    });
                }
                let counts = entries.iter().map(|entry| &entry.totals);
                Ok(StoredRangeIndexTotals {
                    shard_count: io
                        .sum_counts(counts.clone().map(|totals| totals.shard_count), stage)
                        .await?,
                    row_count: io
                        .sum_counts(counts.clone().map(|totals| totals.row_count), stage)
                        .await?,
                    payload_bytes: io
                        .sum_counts(counts.map(|totals| totals.payload_bytes), stage)
                        .await?,
                })
            }
            Self::Leaf(entries) => {
                let mut row_count = PageCount::default();
                let mut payload_bytes = PageCount::default();
                for entry in entries {
                    row_count.add(entry.row_count);
                    payload_bytes.add(entry.payload_bytes);
                }
                Ok(StoredRangeIndexTotals {
                    shard_count: StoredCount::Inline(entries.len() as u64),
                    row_count: io.summarize_words(&row_count, stage).await?,
                    payload_bytes: io.summarize_words(&payload_bytes, stage).await?,
                })
            }
        }
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>, StorageError> {
        let (kind, len) = match self {
            Self::Internal(children) => (INTERNAL, children.len()),
            Self::Leaf(entries) => (LEAF, entries.len()),
        };
        if len > MAX_ENTRIES {
            return Err(StorageError::LimitExceeded);
        }
        let mut bytes = Vec::new();
        bytes.extend_from_slice(PAGE_MAGIC);
        bytes.push(VERSION);
        bytes.push(kind);
        bytes.extend_from_slice(&(len as u16).to_be_bytes());

        match self {
            Self::Internal(children) => {
                for child in children {
                    entry(&mut bytes, |out| {
                        encode_bound(out, &child.lower, LOWER_UNBOUNDED);
                        out.extend_from_slice(child.hash.as_bytes());
                        encode_totals(out, &child.totals);
                    });
                }
            }
            Self::Leaf(leaves) => {
                for leaf in leaves {
                    entry(&mut bytes, |out| {
                        encode_bound(out, &leaf.lower, LOWER_UNBOUNDED);
                        encode_bound(out, &leaf.upper, UPPER_UNBOUNDED);
                        out.extend_from_slice(&(leaf.object.len() as u16).to_be_bytes());
                        out.extend_from_slice(leaf.object.as_bytes());
                        out.extend_from_slice(leaf.object_sha256.as_bytes());
                        put_u64(out, leaf.row_count);
                        put_u64(out, leaf.byte_size);
                        put_u64(out, leaf.payload_bytes);
                    });
                }
            }
        }
        never_again(&mut bytes);
        if bytes.len() > MAX_RANGE_INDEX_PAGE_BYTES {
            return Err(StorageError::LimitExceeded);
        }
        Ok(bytes)
    }

    pub(super) fn decode(
        bytes: &[u8],
        table_id: Uuid,
        key_type: KeyType,
    ) -> Result<Self, StorageError> {
        if bytes.len() > MAX_RANGE_INDEX_PAGE_BYTES {
            return Err(INVALID);
        }
        let mut input = Input(without_mark(bytes)?);
        if input.take(4)? != PAGE_MAGIC || input.byte()? != VERSION {
            return Err(INVALID);
        }
        let kind = input.byte()?;
        let count = usize::from(input.u16()?);
        if count > MAX_ENTRIES {
            return Err(INVALID);
        }
        let page = match kind {
            INTERNAL if count > 0 => {
                let mut children = Vec::with_capacity(count);
                for _ in 0..count {
                    let mut entry = input.entry()?;
                    let lower = entry.bound(key_type, LOWER_UNBOUNDED)?;
                    let hash = entry.hash()?;
                    let totals = entry.totals()?;
                    entry.finish()?;
                    children.push(Child {
                        lower,
                        hash,
                        totals,
                    });
                }
                Self::Internal(children)
            }
            LEAF => {
                let mut leaves = Vec::with_capacity(count);
                for _ in 0..count {
                    let mut entry = input.entry()?;
                    let lower = entry.bound(key_type, LOWER_UNBOUNDED)?;
                    let upper = entry.bound(key_type, UPPER_UNBOUNDED)?;
                    let object_len = usize::from(entry.u16()?);
                    if object_len > MAX_OBJECT_KEY_BYTES {
                        return Err(INVALID);
                    }
                    let object = entry.string(object_len)?;
                    let object_sha256 = entry.hash()?;
                    let row_count = entry.u64()?;
                    let byte_size = entry.u64()?;
                    let payload_bytes = entry.u64()?;
                    entry.finish()?;
                    Leaf::check_object(table_id, &object, row_count, byte_size)?;
                    leaves.push(Leaf {
                        lower,
                        upper,
                        object,
                        object_sha256,
                        row_count,
                        byte_size,
                        payload_bytes,
                    });
                }
                Self::Leaf(leaves)
            }
            _ => return Err(INVALID),
        };
        input.finish()?;
        Ok(page)
    }

    pub(super) async fn validate<B: ObjectStore>(
        &self,
        io: &IndexStore<'_, B>,
        child: &Child,
        upper: &Bound,
    ) -> Result<(), StorageError> {
        if self.lower() != &child.lower || self.summarize(io, false).await? != child.totals {
            return Err(INVALID);
        }
        io.verify_totals(&child.totals).await?;
        match self {
            Self::Leaf(entries) => {
                if entries.last().map_or(&None, |last| &last.upper) != upper {
                    return Err(INVALID);
                }
                for (index, leaf) in entries.iter().enumerate() {
                    if index > 0 && (leaf.lower.is_none() || leaf.lower != entries[index - 1].upper)
                    {
                        return Err(INVALID);
                    }
                    check_interval(io, &leaf.lower, &leaf.upper).await?;
                }
            }
            Self::Internal(children) => {
                for (index, entry) in children.iter().enumerate() {
                    if index > 0 && entry.lower.is_none() {
                        return Err(INVALID);
                    }
                    check_interval(io, &entry.lower, super::child_upper(children, index, upper))
                        .await?;
                }
            }
        }
        Ok(())
    }
}

async fn check_interval<B: ObjectStore>(
    io: &IndexStore<'_, B>,
    lower: &Bound,
    upper: &Bound,
) -> Result<(), StorageError> {
    let nonempty = match (lower, upper) {
        (Some(lower), Some(upper)) => {
            io.compare(lower.into(), upper.into()).await? == Ordering::Less
        }
        (None, Some(Endpoint::Int(upper))) => *upper != i64::MIN,
        (None, Some(Endpoint::Text(upper))) => !upper.is_empty(),
        _ => true,
    };
    if nonempty { Ok(()) } else { Err(INVALID) }
}

fn entry(bytes: &mut Vec<u8>, encode: impl FnOnce(&mut Vec<u8>)) {
    let len_at = bytes.len();
    bytes.extend_from_slice(&[0; 4]);
    encode(bytes);
    let len = (bytes.len() - len_at - 4) as u32;
    bytes[len_at..len_at + 4].copy_from_slice(&len.to_be_bytes());
}

fn put_u64(bytes: &mut Vec<u8>, value: u64) {
    bytes.extend_from_slice(&value.to_be_bytes());
}

fn encode_totals(bytes: &mut Vec<u8>, totals: &StoredRangeIndexTotals) {
    let counts = [totals.shard_count, totals.row_count, totals.payload_bytes];
    let mut flags = 0;
    for (index, count) in counts.iter().enumerate() {
        if matches!(count, StoredCount::Paged(_)) {
            flags |= 1 << index;
        }
    }
    bytes.push(flags);
    for count in counts {
        match count {
            StoredCount::Inline(word) => put_u64(bytes, word),
            StoredCount::Paged(hash) => bytes.extend_from_slice(hash.as_bytes()),
        }
    }
}

fn encode_bound(bytes: &mut Vec<u8>, bound: &Bound, unbounded: u8) {
    match bound {
        None => bytes.push(unbounded),
        Some(Endpoint::Int(value)) => {
            bytes.push(INT64);
            bytes.extend_from_slice(&value.to_be_bytes());
        }
        Some(Endpoint::Text(value)) => {
            bytes.push(UTF8);
            bytes.extend_from_slice(&(value.len() as u32).to_be_bytes());
            bytes.extend_from_slice(value.as_bytes());
        }
        Some(Endpoint::External(reference)) => {
            bytes.push(EXTERNAL_UTF8);
            bytes.extend_from_slice(&reference.len.to_be_bytes());
            bytes.extend_from_slice(reference.first.as_bytes());
        }
    }
}

struct Input<'a>(&'a [u8]);

impl<'a> Input<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], StorageError> {
        let (data, tail) = self.0.split_at_checked(len).ok_or(INVALID)?;
        self.0 = tail;
        Ok(data)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], StorageError> {
        self.take(N)?.try_into().map_err(|_| INVALID)
    }

    fn byte(&mut self) -> Result<u8, StorageError> {
        Ok(self.array::<1>()?[0])
    }

    fn u16(&mut self) -> Result<u16, StorageError> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    fn u32(&mut self) -> Result<u32, StorageError> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64, StorageError> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    fn string(&mut self, len: usize) -> Result<String, StorageError> {
        Ok(std::str::from_utf8(self.take(len)?)
            .map_err(|_| INVALID)?
            .to_owned())
    }

    fn hash(&mut self) -> Result<ObjectHash, StorageError> {
        Ok(ObjectHash::from_bytes(self.array()?))
    }

    fn totals(&mut self) -> Result<StoredRangeIndexTotals, StorageError> {
        let flags = self.byte()?;
        if flags >= 8 {
            return Err(INVALID);
        }
        let mut count = |bit| {
            if flags & bit == 0 {
                Ok(StoredCount::Inline(self.u64()?))
            } else {
                Ok(StoredCount::Paged(self.hash()?))
            }
        };
        Ok(StoredRangeIndexTotals {
            shard_count: count(1)?,
            row_count: count(2)?,
            payload_bytes: count(4)?,
        })
    }

    fn entry(&mut self) -> Result<Self, StorageError> {
        let len = self.u32()? as usize;
        Ok(Self(self.take(len)?))
    }

    fn finish(self) -> Result<(), StorageError> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(INVALID)
        }
    }

    fn bound(&mut self, key_type: KeyType, unbounded: u8) -> Result<Bound, StorageError> {
        let tag = self.byte()?;
        let key = match (tag, key_type) {
            (tag, _) if tag == unbounded => return Ok(None),
            (INT64, KeyType::Int64) => Endpoint::Int(i64::from_be_bytes(self.array()?)),
            (UTF8, KeyType::Utf8) => {
                let len = self.u32()? as usize;
                if len > INLINE_KEY_BYTES {
                    return Err(INVALID);
                }
                Endpoint::Text(self.string(len)?)
            }
            (EXTERNAL_UTF8, KeyType::Utf8) => {
                let len = self.u32()?;
                if !(INLINE_KEY_BYTES + 1..=MAX_KEY_BYTES).contains(&(len as usize)) {
                    return Err(INVALID);
                }
                Endpoint::External(ExternalKey {
                    len,
                    first: self.hash()?,
                })
            }
            _ => return Err(INVALID),
        };
        Ok(Some(key))
    }
}
