//! Some bytes of a file, by where they are in it, for a Parquet reader that needs only those.
use bytes::{Buf, Bytes, BytesMut, buf::Reader};
use parquet::{
    errors::{ParquetError, Result},
    file::reader::{ChunkReader, Length},
};
use std::ops::Range;

/// Ranges that are closer than this are read together: a request takes as long as these bytes.
const NEAR_BYTES: u64 = 1 << 20;
/// A longer range is read in pieces of this size at the same time.
const PIECE_BYTES: u64 = 12 << 20;
/// The header of a page takes less.
const HEADER_BYTES: u64 = 64 << 10;

#[derive(Clone, Default)]
pub(crate) struct Pieces {
    length: u64,
    /// In order, and none has bytes of another.
    parts: Vec<(u64, Bytes)>,
}

impl Pieces {
    /// Nothing yet, of a file of this length.
    pub fn of(length: u64) -> Self {
        Self {
            length,
            parts: Vec::new(),
        }
    }

    pub fn whole(bytes: Bytes) -> Self {
        Self {
            length: bytes.len() as u64,
            parts: vec![(0, bytes)],
        }
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn parts(&self) -> &[(u64, Bytes)] {
        &self.parts
    }

    /// Adds bytes that aren't there yet.
    pub fn add(&mut self, start: u64, bytes: Bytes) {
        if bytes.is_empty() {
            return;
        }
        let at = self.parts.partition_point(|(own, _)| *own < start);
        self.parts.insert(at, (start, bytes));
    }

    pub fn get(&self, range: Range<u64>) -> Option<Bytes> {
        if range.is_empty() {
            return Some(Bytes::new());
        }
        let first = self
            .parts
            .partition_point(|(start, _)| *start <= range.start)
            .checked_sub(1)?;
        let (start, bytes) = &self.parts[first];
        let from = usize::try_from(range.start - start).ok()?;
        let count = usize::try_from(range.end - range.start).ok()?;
        if from >= bytes.len() {
            return None;
        }
        if count <= bytes.len() - from {
            return Some(bytes.slice(from..from + count));
        }
        // It goes on in the next piece.
        let mut all = BytesMut::with_capacity(count);
        all.extend_from_slice(&bytes[from..]);
        let mut at = start + bytes.len() as u64;
        for (start, bytes) in &self.parts[first + 1..] {
            if *start != at {
                return None;
            }
            let left = count - all.len();
            all.extend_from_slice(&bytes[..left.min(bytes.len())]);
            if all.len() == count {
                return Some(all.freeze());
            }
            at += bytes.len() as u64;
        }
        None
    }

    /// The parts of these ranges that aren't there.
    pub fn missing(&self, ranges: &[Range<u64>]) -> Vec<Range<u64>> {
        let mut missing = Vec::new();
        for range in ranges {
            let mut at = range.start;
            for (start, bytes) in &self.parts {
                let end = start + bytes.len() as u64;
                if end <= at {
                    continue;
                }
                if *start >= range.end {
                    break;
                }
                if *start > at {
                    missing.push(at..*start);
                }
                at = at.max(end);
            }
            if at < range.end {
                missing.push(at..range.end);
            }
        }
        missing
    }
}

/// What to ask the bucket for to have these ranges: those that lie close together at once, and a long
/// one in several pieces. Each starts and ends at a multiple of `block`, or at `end`.
pub(crate) fn requests(mut ranges: Vec<Range<u64>>, block: u64, end: u64) -> Vec<Range<u64>> {
    ranges.retain(|range| !range.is_empty());
    ranges.sort_unstable_by_key(|range| range.start);
    let mut joined: Vec<Range<u64>> = Vec::new();
    for range in ranges {
        let from = range.start / block * block;
        let to = range.end.next_multiple_of(block).min(end).max(range.end);
        match joined.last_mut() {
            Some(last) if from <= last.end.saturating_add(NEAR_BYTES) => {
                last.end = last.end.max(to)
            }
            _ => joined.push(from..to),
        }
    }
    let piece = PIECE_BYTES.next_multiple_of(block);
    joined
        .into_iter()
        .flat_map(|range| {
            let count = ((range.end - range.start) / piece).max(1);
            (0..count).map(move |index| {
                let from = range.start + index * piece;
                let to = if index + 1 == count {
                    range.end
                } else {
                    from + piece
                };
                from..to
            })
        })
        .collect()
}

fn absent() -> ParquetError {
    ParquetError::EOF("bytes of the file that weren't read".into())
}

impl Length for Pieces {
    fn len(&self) -> u64 {
        self.length
    }
}

impl ChunkReader for Pieces {
    type T = Reader<Bytes>;

    fn get_read(&self, start: u64) -> Result<Self::T> {
        let at = self
            .parts
            .partition_point(|(own, _)| *own <= start)
            .checked_sub(1)
            .ok_or_else(absent)?;
        let (own, bytes) = &self.parts[at];
        let from = usize::try_from(start - own)
            .ok()
            .filter(|from| *from <= bytes.len())
            .ok_or_else(absent)?;
        let rest = bytes.slice(from..);
        // The header of a page can go on in the next piece.
        let end = start.saturating_add(HEADER_BYTES).min(self.length);
        if (rest.len() as u64) < end - start
            && let Some(more) = self.get(start..end)
        {
            return Ok(more.reader());
        }
        Ok(rest.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> Result<Bytes> {
        let end = start.checked_add(length as u64).ok_or_else(absent)?;
        self.get(start..end).ok_or_else(absent)
    }
}
