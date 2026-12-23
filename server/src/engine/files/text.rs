//! The rows of CSV and JSON files as columns.
use super::{
    csv::{self, Dialect},
    json,
    lines::{self, Chunk, Packed},
    texts::{Texts, Wrong, relaxed},
};
use crate::{
    columns::{data_type, invalid},
    protocol::{ColumnType, ProtocolError},
};
use arrow_array::{Array, ArrayRef, new_null_array};
use nabedra_protocol::{check::Column, plan::FileFormat};

/// What is wanted of every file of a source.
pub(crate) struct TextSource {
    pub format: FileFormat,
    pub columns: Vec<Column>,
    /// Which of them are read. A value of another one is not looked at.
    pub wanted: Vec<bool>,
}

/// How one file is written.
pub(crate) struct TextFile {
    pub dialect: Option<Dialect>,
    width: usize,
    places: Vec<Option<usize>>,
    filled: Vec<bool>,
    /// The line with the names, which is no row.
    pub skip: usize,
    pub skipped_lines: u64,
    pub packed: Packed,
    /// It can't be read in parts.
    pub whole: bool,
}

/// A chunk as columns, with what is wrong with some rows.
pub(crate) struct TextRows {
    /// As the columns of the source with every part nullable, without those that nobody wants.
    pub columns: Vec<Option<ArrayRef>>,
    pub rows: usize,
    /// Where in the chunk each row starts.
    starts: Vec<usize>,
    /// By row, each once.
    pub bad: Vec<(usize, String)>,
}

impl TextSource {
    /// Looks at the first bytes of a file.
    pub fn open(
        &self,
        beginning: &[u8],
        all: bool,
        packed: Packed,
    ) -> Result<TextFile, ProtocolError> {
        let bom = if beginning.starts_with(b"\xef\xbb\xbf") {
            3
        } else {
            0
        };
        let mut file = TextFile {
            dialect: None,
            width: 0,
            places: Vec::new(),
            filled: Vec::new(),
            skip: bom,
            skipped_lines: 0,
            packed,
            whole: packed != Packed::No,
        };
        let beginning = &beginning[bom..];
        if self.format == FileFormat::Json {
            if beginning.trim_ascii_start().starts_with(b"[") {
                return Err(invalid(
                    "it is one JSON list, and files are read with one object in each line",
                ));
            }
            return Ok(file);
        }
        let names: Vec<_> = self.columns.iter().map(|one| one.name.as_str()).collect();
        let found = csv::sniff(beginning, all, &names)?;
        file.dialect = Some(found.dialect);
        file.whole |= found.multiline;
        file.filled = self
            .columns
            .iter()
            .map(|one| one.ty == ColumnType::Utf8 && !one.nullable)
            .collect();
        let Some(first) = found.rows.first() else {
            return Ok(file);
        };
        let place = |name: &str| names.iter().position(|one| *one == name);
        let has_names = first
            .iter()
            .any(|name| !name.is_empty() && place(name.trim()).is_some());
        if has_names {
            file.skip += found.second;
            file.skipped_lines = found.lines;
            file.places = csv::names(first).iter().map(|name| place(name)).collect();
        } else {
            // Most rows say how many values they have, and one that lacks some is a bad one.
            let mut widths: Vec<_> = found.rows.iter().map(Vec::len).collect();
            widths.sort_unstable();
            let width = widths[widths.len() / 2];
            file.places = (0..width)
                .map(|at| (at < names.len()).then_some(at))
                .collect();
        }
        file.width = file.places.len();
        for (at, column) in self.columns.iter().enumerate() {
            if !column.nullable && self.wanted[at] && !file.places.contains(&Some(at)) {
                return Err(invalid(format!(
                    "it has no column \"{}\", whose type {} can't be empty. It has: {}",
                    column.name,
                    column.ty,
                    match has_names {
                        true => first.join(", "),
                        false => format!("{} columns without names", file.width),
                    }
                )));
            }
        }
        Ok(file)
    }

    /// The rows of a chunk.
    pub fn rows(&self, file: &TextFile, chunk: &Chunk) -> Result<TextRows, ProtocolError> {
        let mut texts: Vec<Option<Texts>> = self
            .columns
            .iter()
            .enumerate()
            .map(|(at, column)| {
                let is_there = file.dialect.is_none() || file.places.contains(&Some(at));
                (self.wanted[at] && is_there).then(|| Texts::new(&column.ty))
            })
            .collect();
        let mut starts = Vec::new();
        let mut bad = Vec::new();
        match file.dialect {
            Some(dialect) => {
                let shape = csv::Shape {
                    dialect,
                    width: file.width,
                    places: &file.places,
                    filled: &file.filled,
                };
                csv::parse(chunk, &shape, &mut texts, &mut starts, &mut bad)?;
            }
            None => {
                let names: Vec<_> = self.columns.iter().map(|one| one.name.as_str()).collect();
                let shape = json::Shape { names: &names };
                json::parse(chunk, &shape, &mut texts, &mut starts, &mut bad);
            }
        }
        let rows = starts.len();
        let mut is_bad = vec![false; rows];
        bad.iter().for_each(|(row, _)| is_bad[*row] = true);
        let mut more = Vec::new();
        let mut columns = Vec::with_capacity(texts.len());
        for (at, one) in texts.into_iter().enumerate() {
            let column = &self.columns[at];
            let Some(one) = one else {
                let missing = self.wanted[at];
                columns
                    .push(missing.then(|| new_null_array(&data_type(&relaxed(&column.ty)), rows)));
                continue;
            };
            let mut wrong = Vec::new();
            let values = one.finish(&mut wrong)?;
            more.extend(wrong.into_iter().map(|Wrong { row, problem }| {
                (row, format!("column \"{}\": {problem}", column.name))
            }));
            if !column.nullable && values.null_count() != 0 {
                let empty = (0..rows).filter(|row| values.is_null(*row));
                let problem = || format!("column \"{}\" is empty", column.name);
                more.extend(empty.map(|row| (row, problem())));
            }
            columns.push(Some(values));
        }
        // The first problem of each row. That of a column that is empty because its value is wrong
        // comes after the one that says so.
        more.sort_by_key(|(row, _)| *row);
        for (row, problem) in more {
            if !std::mem::replace(&mut is_bad[row], true) {
                bad.push((row, problem));
            }
        }
        bad.sort_by_key(|(row, _)| *row);
        Ok(TextRows {
            columns,
            rows,
            starts,
            bad,
        })
    }
}

impl TextRows {
    /// The line of a row in the chunk, from 1 on.
    pub fn line(&self, chunk: &Chunk, row: usize) -> u64 {
        lines::count(&chunk.bytes[..self.starts[row]]) + 1
    }

    pub fn text<'a>(&self, chunk: &'a Chunk, row: usize) -> std::borrow::Cow<'a, str> {
        let start = self.starts[row];
        let end = self.starts.get(row + 1).copied();
        let bytes = &chunk.bytes[start..end.unwrap_or(chunk.bytes.len())];
        String::from_utf8_lossy(bytes.trim_ascii_end())
    }
}
