//! The pages of a column of a Parquet file that other systems wrote. They are read here and not by the
//! Parquet crate, because this build has none of the crate's codecs, and so that only the page that is
//! being read is there without its compression.
use super::{pieces::Pieces, snappy, unpack};
use bytes::Bytes;
use parquet::{
    basic::{Compression, Encoding, Type as Physical},
    column::page::{Page, PageMetadata, PageReader},
    errors::{ParquetError, Result},
    file::metadata::ColumnChunkMetaData,
};
use std::{ops::Range, sync::Arc};

/// A page has about 1 MiB. DuckDB writes all the values of 122,880 rows in one.
const MAX_PAGE_BYTES: usize = 256 << 20;
/// Most headers take less than this, and none takes more than the other.
const HEADER_BYTES: u64 = 4 << 10;
const MAX_HEADER_BYTES: u64 = 16 << 20;

/// Gets bytes of a file that weren't fetched before.
pub(crate) type Fetch = Arc<dyn Fn(Range<u64>) -> std::io::Result<Bytes> + Send + Sync>;

/// The bytes of a file that a reader has, and how it gets others.
#[derive(Clone)]
pub(crate) struct Source {
    pub pieces: Pieces,
    /// Without it only `pieces` can be read.
    pub fetch: Option<(Fetch, u64)>,
}

type Unpack = fn(&[u8], usize) -> Option<Vec<u8>>;

/// Whether files with it can be read.
pub(super) fn is_known(codec: Compression) -> bool {
    unpacker(codec).is_some()
}

fn unpacker(codec: Compression) -> Option<Option<Unpack>> {
    Some(match codec {
        Compression::UNCOMPRESSED => None,
        Compression::SNAPPY => Some(snappy::decompress),
        Compression::GZIP(_) => Some(unpack::gzip),
        Compression::ZSTD(_) => Some(unpack::zstd),
        _ => return None,
    })
}

/// The pages of one column of a row group.
pub(super) struct Pages {
    source: Source,
    /// What is left of the chunk.
    left: Range<u64>,
    unpack: Option<Unpack>,
    /// Whether the column has 32-bit integers, and then whether its pages have repetition and
    /// definition levels.
    ints: Option<(bool, bool)>,
    /// The next page, once somebody looked at it.
    header: Option<Header>,
}

fn damaged() -> ParquetError {
    ParquetError::General("it is damaged".into())
}

impl Pages {
    pub fn new(source: Source, range: Range<u64>, chunk: &ColumnChunkMetaData) -> Option<Self> {
        let column = chunk.column_descr();
        Some(Self {
            source,
            left: range,
            unpack: unpacker(chunk.compression())?,
            ints: (chunk.column_type() == Physical::INT32)
                .then(|| (column.max_rep_level() > 0, column.max_def_level() > 0)),
            header: None,
        })
    }

    fn bytes(&mut self, range: Range<u64>) -> Result<Bytes> {
        if let Some(bytes) = self.source.pieces.get(range.clone()) {
            return Ok(bytes);
        }
        let (fetch, piece) = self.source.fetch.as_ref().ok_or_else(damaged)?;
        // From here on, because what came before was read.
        let end = range.start.saturating_add(*piece).min(self.left.end);
        let more = range.start..end.max(range.end);
        let bytes = fetch(more.clone()).map_err(|error| ParquetError::External(Box::new(error)))?;
        let mut pieces = Pieces::of(self.source.pieces.length());
        pieces.add(more.start, bytes);
        self.source.pieces = pieces;
        self.source.pieces.get(range).ok_or_else(damaged)
    }

    /// The header of the next page with values or a dictionary.
    fn look(&mut self) -> Result<Option<&Header>> {
        while self.header.is_none() {
            if self.left.is_empty() {
                return Ok(None);
            }
            let mut size = HEADER_BYTES;
            let header = loop {
                let end = self.left.end.min(self.left.start + size);
                let bytes = self.bytes(self.left.start..end)?;
                if let Some(header) = Header::read(&bytes) {
                    break header;
                }
                if end == self.left.end || size >= MAX_HEADER_BYTES {
                    return Err(damaged());
                }
                size *= 8;
            };
            let length = (header.length + header.compressed) as u64;
            if length > self.left.end - self.left.start {
                return Err(damaged());
            }
            match header.kind {
                Kind::Other => self.left.start += length,
                _ => self.header = Some(header),
            }
        }
        Ok(self.header.as_ref())
    }

    /// Goes on after the next page.
    fn pass(&mut self) -> Option<(Header, Range<u64>)> {
        let header = self.header.take()?;
        let start = self.left.start + header.length as u64;
        self.left.start = start + header.compressed as u64;
        Some((header, start..self.left.start))
    }
}

impl PageReader for Pages {
    fn get_next_page(&mut self) -> Result<Option<Page>> {
        self.look()?;
        let Some((mut header, body)) = self.pass() else {
            return Ok(None);
        };
        if header.uncompressed > MAX_PAGE_BYTES {
            return Err(ParquetError::General(format!(
                "a page of it takes more than {MAX_PAGE_BYTES} bytes"
            )));
        }
        let body = self.bytes(body)?;
        let mut buf = plain(&header, body, self.unpack).ok_or_else(damaged)?;
        if let Some(levels) = self.ints
            && let Some(narrow) = without_wide_steps(&header, &buf, levels)
        {
            buf = narrow;
            header.encoding = PLAIN;
        }
        let encoding = |number: i64| Encoding::try_from_number(number).ok_or_else(damaged);
        Ok(Some(match header.kind {
            Kind::Values { levels } => Page::DataPage {
                buf,
                num_values: header.values,
                encoding: encoding(header.encoding)?,
                def_level_encoding: encoding(levels.0)?,
                rep_level_encoding: encoding(levels.1)?,
                statistics: None,
            },
            Kind::ValuesV2 {
                nulls,
                rows,
                definition,
                repetition,
                ..
            } => Page::DataPageV2 {
                buf,
                num_values: header.values,
                encoding: encoding(header.encoding)?,
                num_nulls: nulls,
                num_rows: rows,
                def_levels_byte_len: definition,
                rep_levels_byte_len: repetition,
                is_compressed: false,
                statistics: None,
            },
            Kind::Dictionary { is_sorted } => Page::DictionaryPage {
                buf,
                num_values: header.values,
                encoding: encoding(header.encoding)?,
                is_sorted,
            },
            Kind::Other => return Err(damaged()),
        }))
    }

    fn peek_next_page(&mut self) -> Result<Option<PageMetadata>> {
        Ok(self.look()?.map(|header| PageMetadata {
            num_rows: match header.kind {
                Kind::ValuesV2 { rows, .. } => Some(rows as usize),
                _ => None,
            },
            num_levels: match header.kind {
                Kind::Dictionary { .. } => None,
                _ => Some(header.values as usize),
            },
            is_dict: matches!(header.kind, Kind::Dictionary { .. }),
        }))
    }

    fn skip_next_page(&mut self) -> Result<()> {
        self.look()?;
        self.pass();
        Ok(())
    }
}

impl Iterator for Pages {
    type Item = Result<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        self.get_next_page().transpose()
    }
}

/// The page without its compression.
fn plain(header: &Header, body: Bytes, unpack: Option<Unpack>) -> Option<Bytes> {
    let (levels, is_compressed) = match header.kind {
        // Version 2 pages keep their levels outside what is compressed.
        Kind::ValuesV2 {
            definition,
            repetition,
            is_compressed,
            ..
        } => (definition as usize + repetition as usize, is_compressed),
        _ => (0, true),
    };
    let expected = header.uncompressed.checked_sub(levels)?;
    let Some(unpack) = unpack.filter(|_| is_compressed) else {
        return (body.len() == header.uncompressed).then_some(body);
    };
    let (plain, packed) = body.split_at_checked(levels)?;
    if packed.is_empty() && expected == 0 {
        return Some(body);
    }
    let values = unpack(packed, expected)?;
    if plain.is_empty() {
        return Some(values.into());
    }
    let mut all = Vec::new();
    all.try_reserve_exact(header.uncompressed).ok()?;
    all.extend_from_slice(plain);
    all.extend_from_slice(&values);
    Some(all.into())
}

/// The encodings that matter here.
const PLAIN: i64 = 0;
const RLE: i64 = 3;
const DELTA_BINARY_PACKED: i64 = 5;

/// The same page with its 32-bit integers written plainly, when a step from one to the next is wider than
/// they are. DuckDB takes the steps in 64 bits, and the Parquet crate refuses those that need them. The last
/// 32 bits of the sum are the value whichever way the writer counted.
fn without_wide_steps(header: &Header, page: &Bytes, levels: (bool, bool)) -> Option<Bytes> {
    if header.encoding != DELTA_BINARY_PACKED {
        return None;
    }
    let mut start = 0;
    match header.kind {
        Kind::Values { levels: how } => {
            for (is_there, how) in [(levels.0, how.1), (levels.1, how.0)] {
                if is_there {
                    if how != RLE {
                        return None;
                    }
                    let length = page.get(start..start + 4)?;
                    start += 4 + u32::from_le_bytes(length.try_into().ok()?) as usize;
                }
            }
        }
        Kind::ValuesV2 {
            definition,
            repetition,
            ..
        } => start = definition as usize + repetition as usize,
        _ => return None,
    }
    let (levels, steps) = page.split_at_checked(start)?;
    let most = header.values as usize;
    let mut is_wide = false;
    let first = read_steps(steps, most, |smallest, width, _, _| {
        is_wide |= i32::try_from(smallest).is_err() || width > 32;
        Some(())
    })?;
    if !is_wide && i32::try_from(first?).is_ok() {
        return None;
    }
    let mut plain = Vec::new();
    plain.try_reserve_exact(levels.len() + 4 * most).ok()?;
    plain.extend_from_slice(levels);
    let mut last = first?;
    plain.extend_from_slice(&(last as i32).to_le_bytes());
    read_steps(steps, most, |smallest, width, packed, count| {
        for index in 0..count {
            let bit = index * width;
            let mut bytes = [0; 16];
            let rest = packed.get(bit / 8..)?;
            let some = rest.len().min(16);
            bytes[..some].copy_from_slice(&rest[..some]);
            let step = u128::from_le_bytes(bytes) >> (bit % 8) & ((1 << width) - 1);
            last = last.wrapping_add(smallest).wrapping_add(step as i64);
            plain.extend_from_slice(&(last as i32).to_le_bytes());
        }
        Some(())
    })?;
    Some(plain.into())
}

/// Goes over what DELTA_BINARY_PACKED packs together: the smallest step, the bits of each, their bytes and
/// how many they are. Gives the first value, `Some(None)` without any, and None when it is damaged.
fn read_steps(
    bytes: &[u8],
    most: usize,
    mut each: impl FnMut(i64, usize, &[u8], usize) -> Option<()>,
) -> Option<Option<i64>> {
    let mut head = Thrift { bytes, at: 0 };
    let mut size = || usize::try_from(head.varint()?).ok();
    let (block, packs, values) = (size()?, size()?, size()?);
    let first = head.zigzag()?;
    let together = block.checked_div(packs)?;
    if values > most || together == 0 || !together.is_multiple_of(32) {
        return None;
    }
    let Some(mut left) = values.checked_sub(1) else {
        return Some(None);
    };
    while left > 0 {
        let smallest = head.zigzag()?;
        let widths = bytes.get(head.at..head.at.checked_add(packs)?)?;
        head.at += packs;
        for width in widths {
            if left == 0 {
                break;
            }
            let width = usize::from(*width);
            if width > 64 {
                return None;
            }
            let end = head.at.checked_add((together / 8).checked_mul(width)?)?;
            let count = left.min(together);
            each(smallest, width, bytes.get(head.at..end)?, count)?;
            (head.at, left) = (end, left - count);
        }
    }
    Some(Some(first))
}

/// The numbers that the format gives the encodings.
trait FromNumber: Sized {
    fn try_from_number(number: i64) -> Option<Self>;
}

impl FromNumber for Encoding {
    #[allow(deprecated)]
    fn try_from_number(number: i64) -> Option<Self> {
        Some(match number {
            0 => Self::PLAIN,
            2 => Self::PLAIN_DICTIONARY,
            3 => Self::RLE,
            4 => Self::BIT_PACKED,
            5 => Self::DELTA_BINARY_PACKED,
            6 => Self::DELTA_LENGTH_BYTE_ARRAY,
            7 => Self::DELTA_BYTE_ARRAY,
            8 => Self::RLE_DICTIONARY,
            9 => Self::BYTE_STREAM_SPLIT,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Values {
        /// How its definition and repetition levels are written.
        levels: (i64, i64),
    },
    ValuesV2 {
        nulls: u32,
        rows: u32,
        /// Bytes of the levels.
        definition: u32,
        repetition: u32,
        is_compressed: bool,
    },
    Dictionary {
        is_sorted: bool,
    },
    /// An index, which nobody writes, or something newer.
    Other,
}

/// The parts of a compact Thrift `PageHeader` that are needed here.
struct Header {
    length: usize,
    compressed: usize,
    uncompressed: usize,
    values: u32,
    encoding: i64,
    kind: Kind,
}

impl Header {
    /// None when it is damaged or goes on after these bytes.
    fn read(bytes: &[u8]) -> Option<Self> {
        let mut thrift = Thrift { bytes, at: 0 };
        let (mut compressed, mut uncompressed, mut page) = (None, None, None);
        // The numbers of the fields of the page's own header, and its flag.
        let mut own = [None; 8];
        let mut flag = None;
        let mut last = 0;
        while let Some((id, ty)) = thrift.field(&mut last)? {
            match (id, ty) {
                (1, 5) => page = Some(thrift.zigzag()?),
                (2, 5) => uncompressed = Some(usize::try_from(thrift.zigzag()?).ok()?),
                (3, 5) => compressed = Some(usize::try_from(thrift.zigzag()?).ok()?),
                (5 | 7 | 8, 12) => {
                    let mut last = 0;
                    while let Some((id, ty)) = thrift.field(&mut last)? {
                        match (id, ty) {
                            (1..=7, 5) => own[id as usize] = Some(thrift.zigzag()?),
                            (_, 1) => flag = Some(true),
                            (_, 2) => flag = Some(false),
                            _ => thrift.skip(ty, 0)?,
                        }
                    }
                }
                _ => thrift.skip(ty, 0)?,
            }
        }
        let size = |field: usize| u32::try_from(own[field].unwrap_or_default()).ok();
        let (kind, encoding) = match page? {
            0 => {
                let levels = (own[3]?, own[4]?);
                (Kind::Values { levels }, own[2]?)
            }
            2 => {
                let is_sorted = flag.unwrap_or_default();
                (Kind::Dictionary { is_sorted }, own[2]?)
            }
            3 => {
                let kind = Kind::ValuesV2 {
                    nulls: size(2)?,
                    rows: size(3)?,
                    definition: size(5)?,
                    repetition: size(6)?,
                    is_compressed: flag.unwrap_or(true),
                };
                (kind, own[4]?)
            }
            _ => (Kind::Other, 0),
        };
        Some(Self {
            length: thrift.at,
            compressed: compressed?,
            uncompressed: uncompressed?,
            values: size(1)?,
            encoding,
            kind,
        })
    }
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
