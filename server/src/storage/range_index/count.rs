use super::{
    INVALID, IndexStore, ObjectHash, ObjectKey, ObjectStore, RangeIndexHead, RangeIndexTotals,
    Storage, StorageError, StoredCount, StoredRangeIndexTotals,
};
use crate::protocol::MAX_BODY_BYTES;
use nabedra_protocol::ExactCount;
use std::cmp::Ordering;
use uuid::Uuid;

const MAGIC: &[u8] = b"NBRC\x01";
const DIGIT_BYTES: usize = 16 * 1024;
const MAX_BYTES: usize = MAGIC.len() + 1 + DIGIT_BYTES;
// This only applies when materializing a numeric output. A magnitude wider
// than the JSON body budget in binary will also exceed it in decimal.
pub(super) const COUNT_OUTPUT_BYTES: usize = MAX_BODY_BYTES;

/// One page can add at most 128 words, so two limbs suffice before we need
/// to enter the paged magnitude arithmetic.
#[derive(Default)]
pub(super) struct PageCount {
    low: u64,
    high: u64,
}

impl PageCount {
    pub(super) fn add(&mut self, word: u64) {
        let (low, carry) = self.low.overflowing_add(word);
        self.low = low;
        if carry {
            self.high += 1;
        }
    }

    fn wide(&self) -> u128 {
        (u128::from(self.high) << 64) | u128::from(self.low)
    }
}

impl<B: ObjectStore> Storage<B> {
    /// Read the authenticated count summaries for an already captured head.
    pub async fn range_index_totals(
        &self,
        table_id: Uuid,
        head: &RangeIndexHead,
    ) -> Result<RangeIndexTotals, StorageError> {
        head.validate(head.key_type)?;
        IndexStore {
            storage: self,
            table_id,
            key_type: head.key_type,
        }
        .load_totals(&head.totals)
        .await
    }
}

impl<B: ObjectStore> IndexStore<'_, B> {
    pub(super) async fn load_totals(
        &self,
        totals: &StoredRangeIndexTotals,
    ) -> Result<RangeIndexTotals, StorageError> {
        let totals = RangeIndexTotals {
            shard_count: self.load_count(totals.shard_count).await?,
            row_count: self.load_count(totals.row_count).await?,
            payload_bytes: self.load_count(totals.payload_bytes).await?,
        };
        if totals.row_count < totals.shard_count {
            return Err(INVALID);
        }
        Ok(totals)
    }

    pub(super) async fn load_count(&self, count: StoredCount) -> Result<ExactCount, StorageError> {
        let hash = match count {
            StoredCount::Inline(word) => return Ok(word.into()),
            StoredCount::Paged(hash) => hash,
        };
        let mut reader = DigitReader::new(hash);
        let mut bytes = Vec::new();
        while let Some(digit) = reader.next(self).await? {
            if digit.len() > COUNT_OUTPUT_BYTES - bytes.len() {
                return Err(StorageError::LimitExceeded);
            }
            bytes.extend_from_slice(&digit);
        }
        bytes.reverse();
        Ok(ExactCount::from_be_bytes(&bytes))
    }

    pub(super) async fn verify_totals(
        &self,
        totals: &StoredRangeIndexTotals,
    ) -> Result<(), StorageError> {
        for count in [totals.shard_count, totals.row_count, totals.payload_bytes] {
            if let StoredCount::Paged(hash) = count {
                let mut reader = DigitReader::new(hash);
                while reader.next(self).await?.is_some() {}
            }
        }
        Ok(())
    }

    pub(super) async fn summarize_words(
        &self,
        count: &PageCount,
        stage: bool,
    ) -> Result<StoredCount, StorageError> {
        if count.high == 0 {
            return Ok(StoredCount::Inline(count.low));
        }
        let count = count.wide();
        let bytes = count.to_le_bytes();
        let len = bytes.len() - count.leading_zeros() as usize / 8;
        Ok(StoredCount::Paged(
            self.count_object(0, &bytes[..len], stage).await?,
        ))
    }

    /// Sum a bounded page's child counts, consuming only one decoded digit
    /// from each child at a time. Writes and verification use identical
    /// encodings, so verification only hashes the output.
    pub(super) async fn sum_counts(
        &self,
        counts: impl Iterator<Item = StoredCount> + Clone,
        stage: bool,
    ) -> Result<StoredCount, StorageError> {
        let mut inline_sum = PageCount::default();
        let mut has_paged = false;
        for count in counts.clone() {
            match count {
                StoredCount::Inline(word) => inline_sum.add(word),
                StoredCount::Paged(_) => has_paged = true,
            }
        }
        if !has_paged {
            return self.summarize_words(&inline_sum, stage).await;
        }

        let mut inputs: Vec<_> = counts
            .filter_map(|count| match count {
                StoredCount::Inline(_) => None,
                StoredCount::Paged(hash) => Some(DigitReader::new(hash)),
            })
            .collect();
        let mut output = DigitWriter::new(stage);
        let mut carry = 0;
        let mut inline_sum = inline_sum.wide();
        let mut digit = vec![0; DIGIT_BYTES + 1];
        loop {
            digit.fill(0);
            digit[0] = carry;
            add_digit(&mut digit, &inline_sum.to_le_bytes());
            inline_sum = 0;
            for input in &mut inputs {
                if let Some(value) = input.next(self).await? {
                    add_digit(&mut digit, &value);
                }
            }
            carry = digit[DIGIT_BYTES];
            let last = carry == 0 && inputs.iter().all(|i| i.next.is_none());
            let data = &digit[..DIGIT_BYTES];
            let len = if last {
                trimmed_len(data).ok_or(INVALID)?
            } else {
                DIGIT_BYTES
            };
            output.push(self, &data[..len]).await?;
            if last {
                break;
            }
        }
        Ok(StoredCount::Paged(output.finish(self).await?))
    }

    pub(super) async fn counts_valid(
        &self,
        totals: &StoredRangeIndexTotals,
    ) -> Result<bool, StorageError> {
        if !totals.is_valid() {
            return Ok(false);
        }
        let (StoredCount::Paged(shards), StoredCount::Paged(rows)) =
            (totals.shard_count, totals.row_count)
        else {
            return Ok(true);
        };
        if shards == rows {
            return Ok(true);
        }
        let mut shards = DigitReader::new(shards);
        let mut rows = DigitReader::new(rows);
        let mut order = Ordering::Equal;
        loop {
            match (shards.next(self).await?, rows.next(self).await?) {
                (Some(left), Some(right)) => {
                    let current = left
                        .len()
                        .cmp(&right.len())
                        .then_with(|| left.iter().rev().cmp(right.iter().rev()));
                    if !current.is_eq() {
                        order = current;
                    }
                }
                (Some(_), None) => return Ok(false),
                (None, Some(_)) => return Ok(true),
                (None, None) => return Ok(!order.is_gt()),
            }
        }
    }

    async fn count_object(
        &self,
        kind: u8,
        data: &[u8],
        stage: bool,
    ) -> Result<ObjectHash, StorageError> {
        let mut bytes = Vec::with_capacity(MAGIC.len() + 1 + data.len());
        bytes.extend_from_slice(MAGIC);
        bytes.push(kind);
        bytes.extend_from_slice(data);
        let hash = ObjectHash::digest(&bytes);
        if stage {
            let key = ObjectKey::range_index_page(self.table_id, hash.as_bytes());
            self.put_hashed(&key, hash, bytes, MAX_BYTES).await?;
        }
        Ok(hash)
    }

    async fn count_branch(
        &self,
        left: ObjectHash,
        right: ObjectHash,
        stage: bool,
    ) -> Result<ObjectHash, StorageError> {
        let mut links = [0; 64];
        links[..32].copy_from_slice(left.as_bytes());
        links[32..].copy_from_slice(right.as_bytes());
        self.count_object(1, &links, stage).await
    }
}

fn trimmed_len(digit: &[u8]) -> Option<usize> {
    digit.iter().rposition(|&byte| byte != 0).map(|pos| pos + 1)
}

fn add_digit(sum: &mut [u8], digit: &[u8]) {
    let mut carry: u16 = 0;
    for (out, input) in sum.iter_mut().zip(digit) {
        carry += u16::from(*out) + u16::from(*input);
        *out = carry as u8;
        carry >>= 8;
    }
    for out in &mut sum[digit.len()..] {
        if carry == 0 {
            break;
        }
        carry += u16::from(*out);
        *out = carry as u8;
        carry >>= 8;
    }
    debug_assert_eq!(carry, 0);
}

struct DigitFrame {
    hash: ObjectHash,
    right: Option<ObjectHash>,
}

/// Read least-significant digits first. Only the current digit and the
/// pending branch links are needed, regardless of the total magnitude.
struct DigitReader {
    next: Option<ObjectHash>,
    path: Vec<DigitFrame>,
    started: bool,
}

impl DigitReader {
    fn new(root: ObjectHash) -> Self {
        Self {
            next: Some(root),
            path: Vec::new(),
            started: false,
        }
    }

    async fn next<B: ObjectStore>(
        &mut self,
        io: &IndexStore<'_, B>,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let Some(mut hash) = self.next else {
            return Ok(None);
        };
        loop {
            if self.path.iter().any(|frame| frame.hash == hash) {
                return Err(INVALID);
            }
            let key = ObjectKey::range_index_page(io.table_id, hash.as_bytes());
            let mut bytes = io.read_hashed(&key, hash, MAX_BYTES).await?;
            let (kind, body) = bytes
                .strip_prefix(MAGIC)
                .and_then(|bytes| bytes.split_first())
                .ok_or(INVALID)?;
            match *kind {
                0 if (1..=DIGIT_BYTES).contains(&body.len()) => {
                    self.next = None;
                    while let Some(frame) = self.path.last_mut() {
                        if let Some(right) = frame.right.take() {
                            self.next = Some(right);
                            break;
                        }
                        self.path.pop();
                    }
                    let valid = if self.next.is_some() {
                        body.len() == DIGIT_BYTES
                    } else {
                        (self.started || body.len() > 8) && body.last() != Some(&0)
                    };
                    if !valid {
                        return Err(INVALID);
                    }
                    self.started = true;
                    bytes.copy_within(MAGIC.len() + 1.., 0);
                    bytes.truncate(bytes.len() - MAGIC.len() - 1);
                    return Ok(Some(bytes));
                }
                1 if body.len() == 64 => {
                    let (left, right) = body.split_at(32);
                    let right = ObjectHash::from_bytes(right.try_into().map_err(|_| INVALID)?);
                    self.path.push(DigitFrame {
                        hash,
                        right: Some(right),
                    });
                    hash = ObjectHash::from_bytes(left.try_into().map_err(|_| INVALID)?);
                }
                _ => return Err(INVALID),
            }
        }
    }
}

/// Append immutable digits in order and combine pairs into a deterministic
/// tree. Each pending level contains at most one hash.
struct DigitWriter {
    levels: Vec<Option<ObjectHash>>,
    stage: bool,
}

impl DigitWriter {
    fn new(stage: bool) -> Self {
        Self {
            levels: Vec::new(),
            stage,
        }
    }

    async fn push<B: ObjectStore>(
        &mut self,
        io: &IndexStore<'_, B>,
        data: &[u8],
    ) -> Result<(), StorageError> {
        let mut child = io.count_object(0, data, self.stage).await?;
        for level in &mut self.levels {
            if let Some(left) = level.take() {
                child = io.count_branch(left, child, self.stage).await?;
            } else {
                *level = Some(child);
                return Ok(());
            }
        }
        self.levels.push(Some(child));
        Ok(())
    }

    async fn finish<B: ObjectStore>(
        self,
        io: &IndexStore<'_, B>,
    ) -> Result<ObjectHash, StorageError> {
        let mut root = None;
        for left in self.levels.into_iter().flatten() {
            root = Some(match root {
                Some(right) => io.count_branch(left, right, self.stage).await?,
                None => left,
            });
        }
        root.ok_or(INVALID)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        protocol::ColumnType,
        storage::range_index::tests::{TABLE, storage},
    };

    #[tokio::test]
    async fn count_pages_propagate_carry_across_multiple_bounded_digits() {
        let storage = storage();
        let io = IndexStore {
            storage: &storage,
            table_id: TABLE,
            key_type: ColumnType::Utf8,
        };
        let mut writer = DigitWriter::new(true);
        let digit = vec![255; DIGIT_BYTES];
        for _ in 0..5 {
            writer.push(&io, &digit).await.unwrap();
        }
        let input = StoredCount::Paged(writer.finish(&io).await.unwrap());
        assert_eq!(
            io.load_count(input).await.unwrap().to_be_bytes(),
            vec![255; 5 * DIGIT_BYTES]
        );

        let sum = [input, StoredCount::Inline(1)];
        let added = io.sum_counts(sum.into_iter(), true).await.unwrap();
        assert_eq!(io.sum_counts(sum.into_iter(), false).await.unwrap(), added);
        let mut expected = vec![0; 5 * DIGIT_BYTES + 1];
        expected[0] = 1;
        assert_eq!(io.load_count(added).await.unwrap().to_be_bytes(), expected);
    }
}
