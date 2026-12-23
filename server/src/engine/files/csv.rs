//! CSV as spreadsheets and other systems write it: values between `,`, `;`, tabs or `|`, in quotes when
//! they have one of those, a quote or a line break. A quote inside is doubled, or comes after `\` as Spark
//! writes it. Quotes that don't fit are part of the text, as DuckDB reads them.
use super::{
    lines::{self, Chunk},
    texts::Texts,
};
use crate::protocol::ProtocolError;
use std::ops::Range;

const DELIMITERS: [u8; 4] = [b',', b'\t', b';', b'|'];
const QUOTE: u8 = b'"';
/// Rows of the beginning of a file that decide how it is written.
const SAMPLE_ROWS: usize = 2048;
/// Looking for the end of quotes that never end can't take longer than reading this many bytes.
const MOST_LOST: usize = 1 << 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Dialect {
    pub delimiter: u8,
    /// What makes a quote inside quotes part of the text.
    pub escape: u8,
}

pub(super) struct Field {
    pub range: Range<usize>,
    /// Whether it has quotes in it that were escaped.
    escaped: bool,
}

pub(super) enum Record {
    /// Up to here, with the end of the line.
    Until(usize),
    /// It goes on after these bytes.
    More,
}

pub(super) struct Scanner<'a> {
    pub bytes: &'a [u8],
    pub dialect: Dialect,
    /// Whether nothing comes after these bytes.
    pub last: bool,
    lost: usize,
    /// Fields with quotes that don't fit.
    pub odd: usize,
    /// Whether a line break was inside quotes.
    pub multiline: bool,
}

impl<'a> Scanner<'a> {
    pub fn new(bytes: &'a [u8], dialect: Dialect, last: bool) -> Self {
        Self {
            bytes,
            dialect,
            last,
            lost: 0,
            odd: 0,
            multiline: false,
        }
    }

    /// The row that starts at `at`, which is before the end.
    pub fn record(
        &mut self,
        mut at: usize,
        fields: &mut Vec<Field>,
    ) -> Result<Record, ProtocolError> {
        fields.clear();
        let bytes = self.bytes;
        loop {
            // A quote can come after spaces.
            let mut open = at;
            while bytes.get(open) == Some(&b' ') && self.dialect.delimiter != b' ' {
                open += 1;
            }
            if bytes.get(open) == Some(&QUOTE) {
                match self.quoted(open)? {
                    Quoted::Field { field, next } => {
                        self.multiline = self.multiline
                            || lines::first(&bytes[field.range.clone()], b'\n').is_some();
                        fields.push(field);
                        match bytes.get(next) {
                            Some(b'\n') => return Ok(Record::Until(next + 1)),
                            Some(b'\r') if bytes.get(next + 1) == Some(&b'\n') => {
                                return Ok(Record::Until(next + 2));
                            }
                            Some(b'\r') => return Ok(Record::Until(next + 1)),
                            Some(_) => {
                                at = next + 1;
                                continue;
                            }
                            None => return Ok(Record::Until(next)),
                        }
                    }
                    Quoted::More => return Ok(Record::More),
                    Quoted::Odd => self.odd += 1,
                }
            }
            let start = at;
            while let Some(byte) = bytes.get(at)
                && *byte != self.dialect.delimiter
                && *byte != b'\n'
            {
                at += 1;
            }
            let ends = bytes.get(at);
            if ends.is_none() && !self.last {
                return Ok(Record::More);
            }
            let mut end = at;
            if ends != Some(&self.dialect.delimiter) && end > start && bytes[end - 1] == b'\r' {
                end -= 1;
            }
            fields.push(Field {
                range: start..end,
                escaped: false,
            });
            match ends {
                Some(b'\n') => return Ok(Record::Until(at + 1)),
                Some(_) => at += 1,
                None => return Ok(Record::Until(at)),
            }
        }
    }

    fn quoted(&mut self, open: usize) -> Result<Quoted, ProtocolError> {
        let (bytes, start) = (self.bytes, open + 1);
        let mut at = start;
        let mut escaped = false;
        let found = loop {
            let Some(byte) = bytes.get(at) else {
                break match self.last {
                    true => Quoted::Odd,
                    false => Quoted::More,
                };
            };
            match *byte {
                b'\\' if self.dialect.escape == b'\\' => {
                    escaped |= matches!(bytes.get(at + 1), Some(&QUOTE | b'\\'));
                    at += 2;
                }
                QUOTE => {
                    match bytes.get(at + 1) {
                        Some(&QUOTE) if self.dialect.escape == QUOTE => {
                            escaped = true;
                            at += 2;
                            continue;
                        }
                        None if !self.last => break Quoted::More,
                        _ => {}
                    }
                    let mut next = at + 1;
                    while bytes.get(next) == Some(&b' ') {
                        next += 1;
                    }
                    let field = Field {
                        range: start..at,
                        escaped,
                    };
                    break match bytes.get(next) {
                        Some(byte) if *byte == self.dialect.delimiter || *byte == b'\n' => {
                            Quoted::Field { field, next }
                        }
                        Some(b'\r') if matches!(bytes.get(next + 1), None | Some(b'\n')) => {
                            match (bytes.get(next + 1), self.last) {
                                (None, false) => Quoted::More,
                                _ => Quoted::Field { field, next },
                            }
                        }
                        None if self.last => Quoted::Field { field, next },
                        None => Quoted::More,
                        Some(_) => Quoted::Odd,
                    };
                }
                _ => at += 1,
            }
        };
        if matches!(found, Quoted::Odd) {
            self.lost += at - open;
            if self.lost > MOST_LOST {
                return Err(crate::columns::invalid("its quotes never end"));
            }
        }
        Ok(found)
    }

    /// Whether the line at `at` has nothing, and where it ends.
    pub fn blank(&self, at: usize) -> Option<usize> {
        match &self.bytes[at..] {
            [b'\n', ..] => Some(at + 1),
            [b'\r', b'\n', ..] => Some(at + 2),
            [b'\r'] if self.last => Some(at + 1),
            _ => None,
        }
    }
}

enum Quoted {
    Field {
        field: Field,
        /// Where what comes after it is.
        next: usize,
    },
    Odd,
    More,
}

impl Dialect {
    /// Adds the text of a field.
    pub(super) fn text(&self, bytes: &[u8], field: &Field, out: &mut Vec<u8>) {
        let own = &bytes[field.range.clone()];
        if !field.escaped {
            out.extend_from_slice(own);
            return;
        }
        let mut at = 0;
        while at < own.len() {
            let is_escape = own[at] == self.escape
                && matches!(own.get(at + 1), Some(next) if *next == QUOTE || *next == self.escape);
            at += usize::from(is_escape);
            out.push(own[at]);
            at += 1;
        }
    }

    /// Up to where these bytes have whole rows.
    pub fn whole_rows(&self, bytes: &[u8], last: bool) -> Result<usize, ProtocolError> {
        if lines::first(bytes, QUOTE).is_none() {
            return Ok(match last {
                true => bytes.len(),
                false => lines::last(bytes, b'\n').map_or(0, |at| at + 1),
            });
        }
        let mut scanner = Scanner::new(bytes, *self, last);
        let (mut at, mut fields) = (0, Vec::new());
        while at < bytes.len() {
            match scanner.record(at, &mut fields)? {
                Record::Until(end) => at = end,
                Record::More => break,
            }
        }
        Ok(at)
    }
}

/// How a file is written, by its beginning.
pub(super) struct Sniffed {
    pub dialect: Dialect,
    /// The fields of its first rows.
    pub rows: Vec<Vec<String>>,
    /// Where the second row starts, and how many lines come before it.
    pub second: usize,
    pub lines: u64,
    pub multiline: bool,
}

/// `wanted` are the names that its first row can have.
pub(super) fn sniff(bytes: &[u8], last: bool, wanted: &[&str]) -> Result<Sniffed, ProtocolError> {
    let mut best: Option<(u64, Sniffed)> = None;
    let escapes: &[u8] = match bytes.windows(2).any(|pair| pair == b"\\\"") {
        true => &[QUOTE, b'\\'],
        false => &[QUOTE],
    };
    for delimiter in DELIMITERS {
        for escape in escapes {
            let dialect = Dialect {
                delimiter,
                escape: *escape,
            };
            let (score, found) = read_sample(bytes, last, wanted, dialect)?;
            if best.as_ref().is_none_or(|(most, _)| score > *most) {
                best = Some((score, found));
            }
        }
    }
    Ok(best.expect("there are delimiters").1)
}

fn read_sample(
    bytes: &[u8],
    last: bool,
    wanted: &[&str],
    dialect: Dialect,
) -> Result<(u64, Sniffed), ProtocolError> {
    let mut scanner = Scanner::new(bytes, dialect, last);
    let (mut at, mut fields) = (0, Vec::new());
    let mut found = Sniffed {
        dialect,
        rows: Vec::new(),
        second: bytes.len(),
        lines: 0,
        multiline: false,
    };
    while at < bytes.len() && found.rows.len() < SAMPLE_ROWS {
        if let Some(next) = scanner.blank(at) {
            at = next;
            continue;
        }
        let Record::Until(end) = scanner.record(at, &mut fields)? else {
            // One row that is longer than the sample is still a row.
            if !found.rows.is_empty() {
                break;
            }
            scanner.last = true;
            continue;
        };
        let row = fields.iter().map(|field| {
            let mut text = Vec::new();
            dialect.text(bytes, field, &mut text);
            String::from_utf8_lossy(&text).into_owned()
        });
        if found.rows.is_empty() {
            found.second = end;
            found.lines = lines::count(&bytes[..end]);
        }
        found.rows.push(row.collect());
        at = end;
    }
    found.multiline = scanner.multiline;
    let Some(first) = found.rows.first() else {
        return Ok((0, found));
    };
    let names = first
        .iter()
        .filter(|name| wanted.contains(&name.trim()))
        .count() as u64;
    let same = found
        .rows
        .iter()
        .filter(|row| row.len() == first.len())
        .count() as u64;
    let share = match first.len() {
        1 => 0,
        width => same * 1000 / found.rows.len() as u64 * 100 + width.min(99) as u64,
    };
    let odd = scanner.odd as u64 * 1000 / found.rows.len() as u64;
    // An odd quote says more about the escape than about the delimiter.
    let score = (names.min(1 << 20) << 40) + (share << 16) + (1000 - odd.min(1000));
    Ok((score, found))
}

/// The names of the columns by the first row of a file. One without a name gets its number, and one that
/// comes again gets another number.
pub(super) fn names(first: &[String]) -> Vec<String> {
    let digits = first.len().saturating_sub(1).to_string().len();
    let mut names: Vec<String> = Vec::with_capacity(first.len());
    for (at, name) in first.iter().enumerate() {
        let name = match name.trim() {
            "" => format!("column{at:0digits$}"),
            name => name.to_owned(),
        };
        let mut own = name.clone();
        let mut again = 0;
        while names.contains(&own) {
            again += 1;
            own = format!("{name}_{again}");
        }
        names.push(own);
    }
    names
}

/// What a row should be.
pub(super) struct Shape<'a> {
    pub dialect: Dialect,
    /// How many fields every row has.
    pub width: usize,
    /// For each field, the column it belongs to.
    pub places: &'a [Option<usize>],
    /// Whether an empty field of a column is a text without letters and no empty value.
    pub filled: &'a [bool],
}

/// Rows of a chunk and what is wrong with some.
pub(super) fn parse(
    chunk: &Chunk,
    shape: &Shape<'_>,
    columns: &mut [Option<Texts>],
    starts: &mut Vec<usize>,
    wrong: &mut Vec<(usize, String)>,
) -> Result<(), ProtocolError> {
    let bytes: &[u8] = &chunk.bytes;
    let clean = std::str::from_utf8(bytes).is_ok();
    let mut scanner = Scanner::new(bytes, shape.dialect, true);
    let (mut at, mut fields) = (0, Vec::with_capacity(shape.width));
    while at < bytes.len() {
        if shape.width > 1
            && let Some(next) = scanner.blank(at)
        {
            at = next;
            continue;
        }
        let Record::Until(end) = scanner.record(at, &mut fields)? else {
            unreachable!("the last bytes have the end of every row")
        };
        let row = starts.len();
        starts.push(at);
        let problem = if fields.len() != shape.width {
            Some(format!(
                "it has {} {}, and the others have {}",
                fields.len(),
                if fields.len() == 1 { "value" } else { "values" },
                shape.width
            ))
        } else if !clean && std::str::from_utf8(&bytes[at..end]).is_err() {
            Some("it isn't written in UTF-8".to_owned())
        } else {
            None
        };
        if let Some(problem) = problem {
            wrong.push((row, problem));
            columns.iter_mut().flatten().for_each(|one| one.empty(row));
        } else {
            for (field, place) in fields.iter().zip(shape.places) {
                let Some(place) = place else {
                    continue;
                };
                let Some(texts) = &mut columns[*place] else {
                    continue;
                };
                if field.range.is_empty() && !shape.filled[*place] {
                    texts.empty(row);
                } else {
                    texts.value(row, |out| shape.dialect.text(bytes, field, out));
                }
            }
        }
        at = end;
    }
    Ok(())
}
