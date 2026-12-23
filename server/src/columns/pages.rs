//! Undoes the compression of a column chunk before the Parquet crate sees it, because this build has
//! none of the crate's codecs. A chunk comes out with the same pages, each with a header that says it
//! isn't compressed.
use super::{snappy, unpack};
use parquet::basic::Compression;

/// Why a chunk can't be read.
pub(super) enum Refusal {
    Codec,
    Damaged,
    TooLarge,
}

/// `limit` is the most bytes the chunk can take without its compression.
pub(super) fn uncompress(
    mut chunk: &[u8],
    codec: Compression,
    limit: usize,
) -> Result<Vec<u8>, Refusal> {
    let unpack: Option<fn(&[u8], usize) -> Option<Vec<u8>>> = match codec {
        Compression::UNCOMPRESSED => None,
        Compression::SNAPPY => Some(snappy::decompress),
        Compression::GZIP(_) => Some(unpack::gzip),
        Compression::ZSTD(_) => Some(unpack::zstd),
        _ => return Err(Refusal::Codec),
    };
    let mut out = Vec::new();
    while !chunk.is_empty() {
        let header = Header::read(chunk).ok_or(Refusal::Damaged)?;
        let page = chunk
            .get(header.length..)
            .and_then(|rest| rest.get(..header.compressed))
            .ok_or(Refusal::Damaged)?;
        if header.uncompressed > limit.saturating_sub(out.len()) {
            return Err(Refusal::TooLarge);
        }
        // Version 2 pages keep their levels outside what is compressed.
        let (plain, packed) = page
            .split_at_checked(header.levels)
            .ok_or(Refusal::Damaged)?;
        out.extend_from_slice(&chunk[..header.size_at]);
        let unpack = unpack.filter(|_| header.is_compressed);
        let size = if unpack.is_some() {
            header.uncompressed
        } else {
            header.compressed
        };
        write_zigzag(size, &mut out);
        out.extend_from_slice(&chunk[header.size_end..header.length]);
        out.extend_from_slice(plain);
        if let Some(unpack) = unpack
            && !(packed.is_empty() && header.uncompressed == header.levels)
        {
            let expected = header
                .uncompressed
                .checked_sub(header.levels)
                .ok_or(Refusal::Damaged)?;
            out.extend(unpack(packed, expected).ok_or(Refusal::Damaged)?);
        } else {
            out.extend_from_slice(packed);
        }
        chunk = &chunk[header.length + header.compressed..];
    }
    Ok(out)
}

/// The parts of a compact-Thrift `PageHeader` that compression changes.
struct Header {
    length: usize,
    compressed: usize,
    uncompressed: usize,
    /// Where `compressed_page_size` is, to put another number there.
    size_at: usize,
    size_end: usize,
    /// Bytes of repetition and definition levels before the values of a version 2 page.
    levels: usize,
    is_compressed: bool,
}

impl Header {
    fn read(bytes: &[u8]) -> Option<Self> {
        let mut thrift = Thrift { bytes, at: 0 };
        let (mut compressed, mut uncompressed) = (None, None);
        let (mut size_at, mut size_end) = (0, 0);
        let (mut levels, mut is_compressed) = (0usize, true);
        let mut last = 0;
        while let Some((id, ty)) = thrift.field(&mut last)? {
            match (id, ty) {
                (2, 5) => uncompressed = Some(usize::try_from(thrift.zigzag()?).ok()?),
                (3, 5) => {
                    size_at = thrift.at;
                    compressed = Some(usize::try_from(thrift.zigzag()?).ok()?);
                    size_end = thrift.at;
                }
                (8, 12) => {
                    let mut last = 0;
                    while let Some((id, ty)) = thrift.field(&mut last)? {
                        match (id, ty) {
                            (5 | 6, 5) => {
                                levels =
                                    levels.checked_add(usize::try_from(thrift.zigzag()?).ok()?)?;
                            }
                            (7, 1) => is_compressed = true,
                            (7, 2) => is_compressed = false,
                            _ => thrift.skip(ty, 0)?,
                        }
                    }
                }
                _ => thrift.skip(ty, 0)?,
            }
        }
        Some(Self {
            length: thrift.at,
            compressed: compressed?,
            uncompressed: uncompressed?,
            size_at,
            size_end,
            levels,
            is_compressed,
        })
    }
}

fn write_zigzag(size: usize, out: &mut Vec<u8>) {
    let mut value = (size as u64) << 1;
    while value >= 128 {
        out.push(value as u8 | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

struct Thrift<'a> {
    bytes: &'a [u8],
    at: usize,
}
impl Thrift<'_> {
    fn byte(&mut self) -> Option<u8> {
        self.at += 1;
        self.bytes.get(self.at - 1).copied()
    }
    fn varint(&mut self) -> Option<u64> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            value |= u64::from(byte & 127) << shift;
            if byte & 128 == 0 {
                return Some(value);
            }
        }
        None
    }
    fn zigzag(&mut self) -> Option<i64> {
        let value = self.varint()?;
        Some((value >> 1) as i64 ^ -((value & 1) as i64))
    }
    fn advance(&mut self, bytes: u64) -> Option<()> {
        self.at = self.at.checked_add(usize::try_from(bytes).ok()?)?;
        (self.at <= self.bytes.len()).then_some(())
    }
    /// `Some(None)` at the end of a struct.
    fn field(&mut self, last: &mut i64) -> Option<Option<(i64, u8)>> {
        let byte = self.byte()?;
        if byte == 0 {
            return Some(None);
        }
        *last = match byte >> 4 {
            0 => self.zigzag()?,
            delta => last.checked_add(delta.into())?,
        };
        Some(Some((*last, byte & 15)))
    }
    fn skip(&mut self, ty: u8, depth: usize) -> Option<()> {
        if depth > 16 {
            return None;
        }
        match ty {
            1 | 2 => Some(()),
            3 => self.advance(1),
            4..=6 => self.varint().map(drop),
            7 => self.advance(8),
            8 => {
                let length = self.varint()?;
                self.advance(length)
            }
            9 | 10 => {
                let byte = self.byte()?;
                let count = match byte >> 4 {
                    15 => self.varint()?,
                    count => count.into(),
                };
                for _ in 0..count {
                    // Inside a list a bool is a byte of its own.
                    match byte & 15 {
                        1 | 2 => self.advance(1)?,
                        ty => self.skip(ty, depth + 1)?,
                    }
                }
                Some(())
            }
            12 => {
                let mut last = 0;
                while let Some((_, ty)) = self.field(&mut last)? {
                    self.skip(ty, depth + 1)?;
                }
                Some(())
            }
            _ => None,
        }
    }
}

/// How many bytes the first page takes, with its header.
pub(super) fn first_page(chunk: &[u8]) -> Option<usize> {
    let header = Header::read(chunk)?;
    header.length.checked_add(header.compressed)
}
