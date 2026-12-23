//! A text file as chunks of whole rows. A large one that isn't compressed is read in several parts that
//! don't depend on each other: a row belongs to the part where the line before it ends.
use super::csv::Dialect;
use crate::{
    columns::{invalid, unpack},
    protocol::ProtocolError,
};
use bytes::Bytes;
use std::{
    io::{self, BufReader, Read},
    ops::Range,
    sync::Arc,
};

/// What is asked of the bucket at once.
pub(crate) const PIECE_BYTES: u64 = 8 << 20;
/// What a part reads after its end, for the rest of its last row.
const REST_BYTES: u64 = 64 << 10;
/// Rows that are read together.
const CHUNK_BYTES: usize = 1 << 20;
/// A longer row is refused.
const ROW_BYTES: usize = 16 << 20;
/// The most memory that reading a part takes, with what its rows become.
pub(crate) const READING_BYTES: u64 = 2 * PIECE_BYTES + 4 * CHUNK_BYTES as u64;

/// Waits for bytes that were asked for.
pub(crate) type Wait = Box<dyn FnOnce() -> Result<Bytes, ProtocolError> + Send>;
/// Asks for bytes of a file.
pub(crate) type Ask = Arc<dyn Fn(Range<u64>) -> Wait + Send + Sync>;

/// The first place of a byte.
pub(super) fn first(bytes: &[u8], byte: u8) -> Option<usize> {
    memchr::memchr(byte, bytes)
}

pub(super) fn last(bytes: &[u8], byte: u8) -> Option<usize> {
    memchr::memrchr(byte, bytes)
}

/// How many lines end in these bytes.
pub(super) fn count(bytes: &[u8]) -> u64 {
    memchr::memchr_iter(b'\n', bytes).count() as u64
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Packed {
    No,
    Gzip,
    Zstd,
}

impl Packed {
    /// By the first bytes of a file, whatever its name says.
    pub fn of(bytes: &[u8]) -> Result<Self, ProtocolError> {
        Ok(match bytes {
            [0x1f, 0x8b, ..] => Self::Gzip,
            [0x28, 0xb5, 0x2f, 0xfd, ..] | [0x50..=0x5f, 0x2a, 0x4d, 0x18, ..] => Self::Zstd,
            [b'B', b'Z', b'h', b'1'..=b'9', b'1', ..] => {
                return Err(invalid(
                    "it is compressed with bzip2, and files are read with gzip or zstd, or without \
                     compression",
                ));
            }
            [0xff, 0xfe, ..] | [0xfe, 0xff, ..] => {
                return Err(invalid(
                    "it is written in UTF-16, and files are read in UTF-8",
                ));
            }
            [b'P', b'A', b'R', b'1', ..] => {
                return Err(invalid(
                    "it is a Parquet file, and its format has to say so",
                ));
            }
            [b'P', b'K', 3, 4, ..] => {
                return Err(invalid(
                    "it is a zip archive or the file of a spreadsheet. Save it as CSV",
                ));
            }
            _ => Self::No,
        })
    }
}

/// The bytes of a range of a file, a piece at a time and with the next one on its way.
struct Pieces {
    ask: Ask,
    at: u64,
    end: u64,
    coming: Option<Wait>,
    now: Bytes,
}

impl Pieces {
    fn new(ask: Ask, start: Bytes, range: Range<u64>) -> Self {
        let mut pieces = Self {
            ask,
            at: range.start + start.len() as u64,
            end: range.end,
            coming: None,
            now: start,
        };
        pieces.ask_next();
        pieces
    }

    fn ask_next(&mut self) {
        if self.at < self.end {
            // A last piece that is short comes with the one before it.
            let left = self.end - self.at;
            let size = if left <= PIECE_BYTES + 2 * REST_BYTES {
                left
            } else {
                PIECE_BYTES
            };
            self.coming = Some((self.ask)(self.at..self.at + size));
            self.at += size;
        }
    }
}

impl Read for Pieces {
    fn read(&mut self, into: &mut [u8]) -> io::Result<usize> {
        if self.now.is_empty()
            && let Some(coming) = self.coming.take()
        {
            self.now = coming().map_err(io::Error::other)?;
            self.ask_next();
        }
        self.now.as_ref().read(into).inspect(|count| {
            let _ = self.now.split_to(*count);
        })
    }
}

/// Whole rows.
pub(crate) struct Chunk {
    pub bytes: Vec<u8>,
    /// Lines of this part before it.
    pub lines: u64,
}

/// Where a part of a file starts and what is known of it.
pub(crate) struct Part {
    /// The first bytes of the range, when they came already.
    pub start: Bytes,
    pub range: Range<u64>,
    /// The size of the whole file.
    pub size: u64,
    pub packed: Packed,
    /// The rows of the file start after so many bytes and lines.
    pub skip: usize,
    pub skipped_lines: u64,
}

pub(crate) struct Chunks {
    from: Box<dyn Read + Send>,
    /// Nothing for JSON, whose lines are its rows.
    dialect: Option<Dialect>,
    /// Bytes that came and that no chunk has yet, and where in the file the first is.
    held: Vec<u8>,
    at: u64,
    /// The rest of the line where the part before ends is still to be left out.
    inside: bool,
    skip: usize,
    /// Another part goes on from here.
    until: Option<u64>,
    lines: u64,
    ended: bool,
    ask: Ask,
    /// What was asked for of the file ends here.
    end: u64,
    size: u64,
}

impl Chunks {
    pub fn new(ask: Ask, part: Part, dialect: Option<Dialect>) -> Self {
        let Part {
            start,
            range,
            size,
            packed,
            skip,
            skipped_lines,
        } = part;
        let until = (range.end < size).then_some(range.end);
        let names = skip as u64 > range.start;
        let skip = skip.saturating_sub(range.start as usize);
        let end = match until {
            Some(end) => size.min(end + REST_BYTES),
            None => size,
        };
        let from = Pieces::new(Arc::clone(&ask), start, range.start..end);
        let from: Box<dyn Read + Send> = match packed {
            Packed::No => Box::new(from),
            Packed::Gzip => unpack::gzip_stream(BufReader::with_capacity(64 << 10, from)),
            Packed::Zstd => unpack::zstd_stream(BufReader::with_capacity(64 << 10, from)),
        };
        Self {
            from,
            dialect,
            held: Vec::new(),
            at: range.start,
            inside: range.start != 0 && !names,
            skip,
            until,
            lines: if names { skipped_lines } else { 0 },
            // The first row starts in a later part.
            ended: names && until.is_some_and(|until| skip as u64 + range.start > until),
            ask,
            end,
            size,
        }
    }

    /// Reads until there are this many bytes. False at the end.
    fn fill(&mut self, count: usize) -> Result<bool, ProtocolError> {
        let missing = count.saturating_sub(self.held.len());
        self.held.reserve(missing);
        let more = (&mut self.from).take(missing as u64);
        let read = { more }.read_to_end(&mut self.held).map_err(told)?;
        Ok(read == missing)
    }

    /// Lines of this part that came so far.
    pub fn lines(&self) -> u64 {
        self.lines
    }

    /// The next rows. `Err(None)` says that the parts of this file don't start where rows do.
    pub fn next(&mut self) -> Result<Option<Chunk>, Option<ProtocolError>> {
        let mut wanted = CHUNK_BYTES;
        while !self.ended {
            let all = !self.fill(wanted + self.skip).map_err(Some)?;
            if self.skip > 0 {
                let skip = self.skip.min(self.held.len());
                self.held.drain(..skip);
                self.at += skip as u64;
                self.skip = 0;
            }
            if self.inside {
                let Some(end) = first(&self.held, b'\n') else {
                    if all {
                        // No row starts in this part, which only the one before can say.
                        self.ended = true;
                        return Ok(None);
                    }
                    self.at += self.held.len() as u64;
                    self.held.clear();
                    continue;
                };
                self.held.drain(..=end);
                self.at += end as u64 + 1;
                self.inside = false;
                if self.until.is_some_and(|until| self.at > until) {
                    self.ended = true;
                    return Ok(None);
                }
                continue;
            }
            // Up to the end of the line where the next part starts.
            let border = self.until.and_then(|until| {
                let from = usize::try_from(until.saturating_sub(self.at)).ok()?;
                let from = from.min(self.held.len());
                first(&self.held[from..], b'\n').map(|end| from + end + 1)
            });
            let own = border.unwrap_or(self.held.len());
            let last = all && border.is_none();
            if last && self.until.is_some() && self.end < self.size {
                // The last row of a part can go on for long after it.
                if self.held.len() >= ROW_BYTES + CHUNK_BYTES {
                    return self.too_long();
                }
                let end = self.size.min(self.end + (1 << 20));
                let more = (self.ask)(self.end..end)().map_err(Some)?;
                self.held.extend_from_slice(&more);
                self.end = end;
                wanted = self.held.len();
                continue;
            }
            let whole = match &self.dialect {
                Some(dialect) => dialect.whole_rows(&self.held[..own], last).map_err(Some)?,
                None if last => own,
                None => last_line(&self.held[..own]),
            };
            if border.is_some() {
                if whole != own {
                    return Err(None);
                }
                self.ended = true;
            } else if last {
                self.ended = true;
            } else if whole == 0 {
                if self.held.len() >= ROW_BYTES {
                    return self.too_long();
                }
                wanted = (2 * self.held.len()).clamp(CHUNK_BYTES, ROW_BYTES);
                continue;
            }
            return Ok(self.take(whole));
        }
        Ok(None)
    }

    /// Quotes that open and don't close are no quotes.
    fn too_long(&mut self) -> Result<Option<Chunk>, Option<ProtocolError>> {
        let long = || {
            Some(invalid(format!(
                "a row of it has more than {ROW_BYTES} bytes"
            )))
        };
        let Some(dialect) = &self.dialect else {
            return Err(long());
        };
        let end = last_line(&self.held);
        if end == 0 {
            return Err(long());
        }
        let whole = dialect.whole_rows(&self.held[..end], true).map_err(Some)?;
        Ok(self.take(whole))
    }

    fn take(&mut self, count: usize) -> Option<Chunk> {
        if count == 0 {
            return None;
        }
        let rest = self.held[count..].to_vec();
        let mut bytes = std::mem::replace(&mut self.held, rest);
        bytes.truncate(count);
        self.at += count as u64;
        let lines = self.lines;
        self.lines += self::count(&bytes);
        Some(Chunk { bytes, lines })
    }
}

fn last_line(bytes: &[u8]) -> usize {
    last(bytes, b'\n').map_or(0, |at| at + 1)
}

/// The first bytes of a file as they were before its compression, and whether they are all.
pub(crate) fn beginning(
    bytes: &Bytes,
    whole: bool,
    packed: Packed,
    most: usize,
) -> Result<(Vec<u8>, bool), ProtocolError> {
    let input = bytes.clone();
    let mut from: Box<dyn Read + Send> = match packed {
        Packed::No => Box::new(io::Cursor::new(input)),
        Packed::Gzip => unpack::gzip_stream(io::Cursor::new(input)),
        Packed::Zstd => unpack::zstd_stream(io::Cursor::new(input)),
    };
    let mut found = Vec::new();
    let mut piece = vec![0; 64 << 10];
    while found.len() < most {
        match from.read(&mut piece) {
            Ok(0) => return Ok((found, whole)),
            Ok(count) => found.extend_from_slice(&piece[..count]),
            // The rest of it wasn't read.
            Err(error) if !whole && error.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(told(error)),
        }
    }
    Ok((found, false))
}

/// How many lines end before a place of a file that isn't compressed. With a dialect, nothing when no row
/// starts there.
pub(crate) fn lines_before(
    ask: Ask,
    size: u64,
    until: u64,
    dialect: Option<Dialect>,
) -> Result<Option<u64>, ProtocolError> {
    let part = Part {
        start: Bytes::new(),
        range: 0..until,
        size,
        packed: Packed::No,
        skip: 0,
        skipped_lines: 0,
    };
    let mut chunks = Chunks::new(ask, part, dialect);
    loop {
        match chunks.next() {
            Ok(Some(_)) => {}
            Ok(None) => return Ok(Some(chunks.lines())),
            Err(None) => return Ok(None),
            Err(Some(error)) => return Err(error),
        }
    }
}

/// An error of reading as the user should see it.
pub(super) fn told(error: io::Error) -> ProtocolError {
    match error.kind() {
        io::ErrorKind::InvalidData => return invalid("its compression is damaged"),
        io::ErrorKind::UnexpectedEof => return invalid("its compression ends too early"),
        _ => {}
    }
    match error.downcast::<ProtocolError>() {
        Ok(error) => error,
        Err(error) => invalid(format!("it can't be read ({error})")),
    }
}
