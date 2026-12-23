//! Checksums inside a large file, so that a part of it can be checked without the rest.
//!
//! The footer has the checksum of every block of the columns, and one of everything after them, with
//! itself as zeros. The digest that the index of a table keeps is of the whole file, which a reader of
//! some columns never has.
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use parquet::file::metadata::{KeyValue, ParquetMetaData};

/// Reads of a file with checksums start and end at multiples of this.
pub(crate) const BLOCK_BYTES: u64 = 64 << 10;
const BLOCKS: &str = "nabedra.blocks";
const TAIL: &str = "nabedra.tail";
const NOT_YET: &str = "00000000";

/// The checksums of a file's columns.
#[derive(Clone)]
pub(crate) struct Sums {
    /// Where the columns end.
    end: u64,
    blocks: std::sync::Arc<[u32]>,
}

/// What to put in the footer of a file whose columns are `columns`.
pub(super) fn entries(columns: &[u8]) -> [KeyValue; 2] {
    let blocks: Vec<u8> = columns
        .chunks(BLOCK_BYTES as usize)
        .flat_map(|block| crc32fast::hash(block).to_le_bytes())
        .collect();
    let blocks = format!("{}:{}", columns.len(), STANDARD.encode(blocks));
    [
        KeyValue::new(BLOCKS.into(), blocks),
        KeyValue::new(TAIL.into(), NOT_YET.to_owned()),
    ]
}

/// Puts the checksum of everything after the columns in its place. Nothing when it has no place.
pub(super) fn seal(tail: &mut [u8]) -> Option<()> {
    let at = place(tail)?;
    let sum = crc32fast::hash(tail);
    tail[at..at + NOT_YET.len()].copy_from_slice(format!("{sum:08x}").as_bytes());
    Some(())
}

/// Where the checksum of the tail is: after its name, which is there once, and the length of the text.
fn place(tail: &[u8]) -> Option<usize> {
    let name = tail
        .windows(TAIL.len())
        .rposition(|window| window == TAIL.as_bytes())?;
    let at = name + TAIL.len() + 2;
    (at + NOT_YET.len() <= tail.len()).then_some(at)
}

impl Sums {
    /// Nothing for a file without them. Its columns end where it says, and what comes after hasn't been
    /// checked.
    pub(super) fn of(metadata: &ParquetMetaData) -> Option<Self> {
        let entries = metadata.file_metadata().key_value_metadata()?;
        let blocks = entries.iter().find(|entry| entry.key == BLOCKS)?;
        let (end, blocks) = blocks.value.as_ref()?.split_once(':')?;
        let end: u64 = end.parse().ok()?;
        let blocks = STANDARD.decode(blocks).ok()?;
        if blocks.len() as u64 != end.div_ceil(BLOCK_BYTES) * 4 {
            return None;
        }
        Some(Self {
            end,
            blocks: blocks
                .chunks_exact(4)
                .map(|sum| u32::from_le_bytes([sum[0], sum[1], sum[2], sum[3]]))
                .collect(),
        })
    }

    pub(crate) fn end(&self) -> u64 {
        self.end
    }

    /// Whether everything after the columns is as it was written.
    pub(super) fn is_tail(tail: &[u8]) -> bool {
        let Some(at) = place(tail) else {
            return false;
        };
        let (before, rest) = tail.split_at(at);
        let (sum, after) = rest.split_at(NOT_YET.len());
        let mut hash = crc32fast::Hasher::new();
        for part in [before, NOT_YET.as_bytes(), after] {
            hash.update(part);
        }
        std::str::from_utf8(sum)
            .ok()
            .and_then(|sum| u32::from_str_radix(sum, 16).ok())
            == Some(hash.finalize())
    }

    /// Whether whole blocks of the columns, or the last bytes of them, are as they were written. Bytes
    /// after the columns are for [`Self::is_tail`].
    pub(crate) fn matches(&self, start: u64, bytes: &Bytes) -> bool {
        if !start.is_multiple_of(BLOCK_BYTES) {
            return start >= self.end;
        }
        let columns = self.end.saturating_sub(start).min(bytes.len() as u64) as usize;
        let first = (start / BLOCK_BYTES) as usize;
        bytes[..columns]
            .chunks(BLOCK_BYTES as usize)
            .zip(first..)
            .all(|(block, at)| {
                let whole = (at as u64 * BLOCK_BYTES + block.len() as u64) == self.end
                    || block.len() as u64 == BLOCK_BYTES;
                whole && self.blocks.get(at) == Some(&crc32fast::hash(block))
            })
    }
}
