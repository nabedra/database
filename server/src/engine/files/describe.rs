//! The columns of files, when nobody says them. A Parquet file has them at its end. The ones of a text
//! file are recognised by its first rows, and by the same rules as DuckDB.
use super::{
    Outside,
    csv::{self, Record, Scanner},
    json::Each,
    lines::Packed,
    texts,
};
use crate::{
    columns::{
        files::{Footer, Foreign},
        invalid,
    },
    protocol::{ColumnType, ProtocolError},
};
use arrow_array::{Array, StringArray};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use nabedra_protocol::{
    check::Column,
    plan::{BadRows, FileFormat, Files},
    types::{MAX_TYPE_DEPTH as MOST_DEPTH, Typed},
};
use serde::de::{Deserializer, MapAccess, Visitor};
use serde_json::value::RawValue;
use std::{collections::BTreeSet, fmt, sync::Arc};

/// Files that are looked at together.
const AT_ONCE: usize = 32;
/// The beginning of each text file. Of many files less is read of each.
const MOST_BYTES: u64 = 4 << 20;
const LEAST_BYTES: u64 = 64 << 10;
const ALL_BYTES: u64 = 256 << 20;
/// Text files after these ones have the columns of the others.
const TEXT_FILES: usize = 10_000;
const ROWS: usize = 20_480;
/// The end of a Parquet file, which mostly has all that says its columns.
const FOOTER_BYTES: u64 = 64 << 10;

/// The columns of all the files of a path together, by name.
pub(crate) async fn describe(
    path: &str,
    format: FileFormat,
) -> Result<Vec<(String, Typed)>, ProtocolError> {
    let spec = Files {
        path: path.to_owned(),
        format,
        columns: Vec::new(),
        bad_rows: BadRows::Stop,
    };
    let outside = Arc::new(Outside::open(&spec).await?);
    if format == FileFormat::Parquet {
        return parquet(&outside).await;
    }
    let count = outside.files.len().min(TEXT_FILES);
    let each = (ALL_BYTES / count as u64).clamp(LEAST_BYTES, MOST_BYTES);
    let mut all = Shape::Record(Vec::new());
    let mut coming = stream::iter(0..count)
        .map(|file| {
            let outside = Arc::clone(&outside);
            async move {
                let size = outside.files[file].size;
                let bytes = wait(&outside, file, 0..size.min(each)).await?;
                let known = nabedra_rt::task::spawn_blocking(move || {
                    let known = text(&bytes, size <= each, format);
                    known.map_err(|error| outside.told(file, error))
                });
                known.await.map_err(|_| invalid("a file can't be read"))?
            }
        })
        .buffered(AT_ONCE);
    while let Some(known) = coming.next().await {
        all = all.join(known?);
    }
    let Shape::Record(columns) = all else {
        unreachable!("every file has columns")
    };
    if columns.is_empty() {
        return Err(invalid(format!("the files of \"{path}\" have no columns")));
    }
    Ok(columns
        .into_iter()
        .map(|(name, shape)| (name, shape.column(1).with(true)))
        .collect())
}

/// Bytes of a file, without a thread that waits for them.
async fn wait(
    outside: &Arc<Outside>,
    file: usize,
    range: std::ops::Range<u64>,
) -> Result<Bytes, ProtocolError> {
    let coming = outside.ask(file, range);
    nabedra_rt::task::spawn_blocking(coming)
        .await
        .map_err(|_| invalid("a file can't be read"))?
}

/// The columns of a file and of others together.
struct Known {
    name: String,
    ty: ColumnType,
    nullable: bool,
    files: usize,
    first: usize,
}

async fn parquet(outside: &Arc<Outside>) -> Result<Vec<(String, Typed)>, ProtocolError> {
    let mut all: Vec<Known> = Vec::new();
    let mut coming = stream::iter(0..outside.files.len())
        .map(|file| {
            let outside = Arc::clone(outside);
            async move {
                let size = outside.files[file].size;
                let mut from = size.saturating_sub(FOOTER_BYTES);
                loop {
                    let end = wait(&outside, file, from..size).await?;
                    let footer = Foreign::from_end(&end, size);
                    match footer.map_err(|error| outside.told(file, error))? {
                        Footer::From(earlier) if earlier < from => from = earlier,
                        Footer::From(_) => {
                            return Err(outside.told(file, invalid("it is damaged")));
                        }
                        Footer::File(found) => return Ok(found.columns().to_vec()),
                    }
                }
            }
        })
        .buffered(AT_ONCE);
    let mut file = 0;
    while let Some(columns) = coming.next().await {
        for column in columns? {
            let column = column.map_err(|error| outside.told(file, error))?;
            match all.iter_mut().find(|one| one.name == column.name) {
                Some(known) => {
                    known.ty = wider(&known.ty, &column.ty).ok_or_else(|| {
                        invalid(format!(
                            "column \"{}\" is {} in {} and {} in {}",
                            column.name,
                            known.ty,
                            outside.name(known.first),
                            column.ty,
                            outside.name(file)
                        ))
                    })?;
                    known.nullable |= column.nullable;
                    known.files += 1;
                }
                None => all.push(Known {
                    name: column.name,
                    ty: column.ty,
                    nullable: column.nullable,
                    files: 1,
                    first: file,
                }),
            }
        }
        file += 1;
    }
    let every = |one: Known| {
        let nullable = one.nullable || one.files < file;
        (one.name, one.ty.with(nullable))
    };
    Ok(all.into_iter().map(every).collect())
}

/// The type that has every value of two.
pub(crate) fn wider(a: &ColumnType, b: &ColumnType) -> Option<ColumnType> {
    use ColumnType as T;
    let whole = |ty: &T| match ty {
        T::Int8 => Some(3),
        T::Int16 => Some(5),
        T::Int32 => Some(10),
        T::Int64 => Some(19),
        _ => None,
    };
    let decimal = |ty: &T| match ty {
        T::Decimal { digits, scale } => Some((digits - scale, *scale)),
        ty => whole(ty).map(|digits| (digits, 0)),
    };
    if a == b {
        return Some(a.clone());
    }
    Some(match (a, b) {
        (a, b) if whole(a).is_some() && whole(b).is_some() => {
            let larger = whole(a) > whole(b);
            if larger { a.clone() } else { b.clone() }
        }
        (a, b) if a.is_float() && b.is_number() || a.is_number() && b.is_float() => T::Float64,
        (T::Date, T::Timestamp) | (T::Timestamp, T::Date) => T::Timestamp,
        (T::List(a), T::List(b)) => {
            let nullable = a.nullable || b.nullable;
            T::List(Box::new(wider(&a.ty, &b.ty)?.with(nullable)))
        }
        (T::Record(a), T::Record(b)) => {
            let mut all: Vec<(String, Typed)> = Vec::new();
            for (name, one) in a {
                let other = b.iter().find(|(other, _)| other == name);
                all.push((
                    name.clone(),
                    match other {
                        Some((_, other)) => {
                            wider(&one.ty, &other.ty)?.with(one.nullable || other.nullable)
                        }
                        None => one.ty.clone().with(true),
                    },
                ));
            }
            for (name, one) in b {
                if !a.iter().any(|(other, _)| other == name) {
                    all.push((name.clone(), one.ty.clone().with(true)));
                }
            }
            T::Record(all)
        }
        (a, b) => {
            let ((before, after), (other, places)) = (decimal(a)?, decimal(b)?);
            let (before, scale) = (before.max(other), after.max(places));
            let digits = before + scale;
            (digits <= 38).then_some(T::Decimal { digits, scale })?
        }
    })
}

/// What the text of a value looks like.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Guess {
    Empty,
    Bool,
    Int,
    /// A whole number that an `int` can't have.
    Large,
    Float,
    Date,
    Timestamp,
    Text,
}

impl Guess {
    fn join(self, other: Self) -> Self {
        use Guess as G;
        match (self, other) {
            (a, b) if a == b => a,
            (G::Empty, other) | (other, G::Empty) => other,
            (G::Int, G::Large) | (G::Large, G::Int) => G::Large,
            (G::Int | G::Large, G::Float) | (G::Float, G::Int | G::Large) => G::Float,
            (G::Date, G::Timestamp) | (G::Timestamp, G::Date) => G::Timestamp,
            _ => G::Text,
        }
    }

    fn ty(self) -> ColumnType {
        match self {
            Self::Bool => ColumnType::Bool,
            Self::Int => ColumnType::Int64,
            Self::Large => ColumnType::Decimal {
                digits: 38,
                scale: 0,
            },
            Self::Float => ColumnType::Float64,
            Self::Date => ColumnType::Date,
            Self::Timestamp => ColumnType::Timestamp,
            Self::Empty | Self::Text => ColumnType::Utf8,
        }
    }

    fn of(text: &str) -> Self {
        if text.is_empty() {
            return Self::Empty;
        }
        let text = text.trim_matches(' ');
        let words = ["true", "false", "t", "f", "yes", "no"];
        if words.iter().any(|word| text.eq_ignore_ascii_case(word)) {
            return Self::Bool;
        }
        match Self::number(text) {
            Self::Text => Self::moment(text),
            number => number,
        }
    }

    fn number(text: &str) -> Self {
        let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
        // 00012 is a code, and as a number it would lose its zeros.
        let mut start = digits.bytes();
        if start.next() == Some(b'0') && start.next().is_some_and(|next| next.is_ascii_digit()) {
            return Self::Text;
        }
        if !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return match text.parse::<i64>() {
                Ok(_) => Self::Int,
                Err(_) if digits.len() <= 38 => Self::Large,
                Err(_) => Self::Float,
            };
        }
        match text.parse::<f64>() {
            Ok(_) => Self::Float,
            Err(_) => Self::Text,
        }
    }

    /// A date, with a time or without.
    fn moment(text: &str) -> Self {
        let bytes = text.as_bytes();
        let digits = |from: usize| {
            let rest = bytes.get(from..).unwrap_or_default();
            rest.iter().take_while(|byte| byte.is_ascii_digit()).count()
        };
        let month = digits(5);
        let day = digits(6 + month);
        if digits(0) != 4
            || bytes.get(4) != Some(&b'-')
            || !(1..=2).contains(&month)
            || bytes.get(5 + month) != Some(&b'-')
            || !(1..=2).contains(&day)
        {
            return Self::Text;
        }
        match bytes.get(6 + month + day) {
            None => Self::Date,
            Some(b' ' | b'T') if digits(7 + month + day) > 0 => Self::Timestamp,
            Some(_) => Self::Text,
        }
    }
}

/// Values of one kind, with those that say whether they really are it.
#[derive(Debug, Clone)]
struct Values {
    guess: Guess,
    seen: Vec<String>,
}

impl Values {
    fn new(guess: Guess, text: &str) -> Self {
        let checked = !matches!(guess, Guess::Empty | Guess::Text);
        Self {
            guess,
            seen: checked.then(|| text.to_owned()).into_iter().collect(),
        }
    }

    fn join(&mut self, other: Self) {
        self.guess = self.guess.join(other.guess);
        if self.guess == Guess::Text {
            self.seen = Vec::new();
        } else {
            self.seen.extend(other.seen);
        }
    }

    /// 2026-02-31 looks like a date.
    fn settle(&mut self) {
        let seen = std::mem::take(&mut self.seen);
        if matches!(self.guess, Guess::Date | Guess::Timestamp | Guess::Large) {
            let texts = StringArray::from_iter_values(&seen);
            let is_it = texts::convert(&texts, &self.guess.ty());
            if is_it.is_ok_and(|values| values.null_count() != 0) {
                self.guess = Guess::Text;
            }
        }
    }
}

/// What the values of a column look like.
#[derive(Debug, Clone)]
enum Shape {
    Value(Values),
    List(Box<Shape>),
    Record(Vec<(String, Shape)>),
}

impl Shape {
    fn empty() -> Self {
        Self::Value(Values::new(Guess::Empty, ""))
    }

    fn is_empty(&self) -> bool {
        matches!(self, Self::Value(values) if values.guess == Guess::Empty)
    }

    fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::Value(mut a), Self::Value(b)) => {
                a.join(b);
                Self::Value(a)
            }
            (Self::List(a), Self::List(b)) => Self::List(Box::new(a.join(*b))),
            (Self::Record(mut a), Self::Record(b)) => {
                for (at, (name, one)) in b.into_iter().enumerate() {
                    // The same name is mostly at the same place.
                    let place = match a.get(at) {
                        Some((other, _)) if *other == name => Some(at),
                        _ => a.iter().position(|(other, _)| *other == name),
                    };
                    match place {
                        Some(place) => {
                            let own = std::mem::replace(&mut a[place].1, Self::empty());
                            a[place].1 = own.join(one);
                        }
                        None => a.push((name, one)),
                    }
                }
                Self::Record(a)
            }
            (a, b) if a.is_empty() => b,
            (a, b) if b.is_empty() => a,
            _ => Self::Value(Values::new(Guess::Text, "")),
        }
    }

    fn settle(&mut self) {
        match self {
            Self::Value(values) => values.settle(),
            Self::List(items) => items.settle(),
            Self::Record(fields) => fields.iter_mut().for_each(|(_, one)| one.settle()),
        }
    }

    fn column(self, depth: usize) -> ColumnType {
        match self {
            Self::Value(values) => values.guess.ty(),
            // A type can't be deeper, and what is there is read as its JSON.
            _ if depth >= MOST_DEPTH => ColumnType::Utf8,
            Self::List(items) => ColumnType::List(Box::new(items.column(depth + 1).with(true))),
            Self::Record(fields) => {
                let is_name =
                    |(name, _): &(String, Self)| crate::protocol::validate_identifier(name).is_ok();
                let most = nabedra_protocol::types::MAX_RECORD_FIELDS;
                if fields.is_empty() || fields.len() > most || !fields.iter().all(is_name) {
                    return ColumnType::Utf8;
                }
                let fields = fields.into_iter();
                ColumnType::Record(
                    fields
                        .map(|(name, one)| (name, one.column(depth + 1).with(true)))
                        .collect(),
                )
            }
        }
    }
}

/// The columns of a text file, by its first bytes.
/// The columns of a whole file.
pub(super) fn columns_of(bytes: &Bytes, format: FileFormat) -> Result<Vec<Column>, ProtocolError> {
    let Shape::Record(columns) = text(bytes, true, format)? else {
        unreachable!("every file has columns")
    };
    let column = |(name, shape): (String, Shape)| Column {
        name,
        ty: shape.column(1),
        nullable: true,
    };
    Ok(columns.into_iter().map(column).collect())
}

fn text(bytes: &Bytes, whole: bool, format: FileFormat) -> Result<Shape, ProtocolError> {
    let packed = Packed::of(bytes)?;
    let (bytes, whole) = super::beginning(bytes, whole, packed, MOST_BYTES as usize)?;
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
    let mut shape = match format {
        FileFormat::Json => json(bytes, whole)?,
        _ => csv(bytes, whole)?,
    };
    shape.settle();
    Ok(shape)
}

fn csv(bytes: &[u8], whole: bool) -> Result<Shape, ProtocolError> {
    let found = csv::sniff(bytes, whole, &[])?;
    let Some(first) = found.rows.first() else {
        return Ok(Shape::Record(Vec::new()));
    };
    let width = first.len();
    let mut columns = vec![Values::new(Guess::Empty, ""); width];
    let mut scanner = Scanner::new(bytes, found.dialect, whole);
    let (mut at, mut fields, mut rows) = (found.second, Vec::new(), 0);
    let mut text = Vec::new();
    while at < bytes.len() && rows < ROWS {
        if let Some(next) = scanner.blank(at) {
            at = next;
            continue;
        }
        let Record::Until(end) = scanner.record(at, &mut fields)? else {
            break;
        };
        at = end;
        // One with fewer or more values is a bad row.
        if fields.len() == width {
            rows += 1;
            for (field, column) in fields.iter().zip(&mut columns) {
                text.clear();
                found.dialect.text(bytes, field, &mut text);
                let text = String::from_utf8_lossy(&text);
                column.join(Values::new(Guess::of(&text), &text));
            }
        }
    }
    let own: Vec<Guess> = first.iter().map(|text| Guess::of(text)).collect();
    let is_plain = |guess: &Guess| matches!(guess, Guess::Text | Guess::Empty);
    let has_names = if columns.iter().all(|one| is_plain(&one.guess)) {
        // Nothing tells names from texts, and most files have names.
        let names: BTreeSet<_> = first.iter().collect();
        own.iter().all(|guess| *guess == Guess::Text) && names.len() == width
    } else {
        // A name isn't of the type that the values under it have.
        let mut pairs = own.iter().zip(&columns);
        pairs.any(|(own, column)| !is_plain(&column.guess) && *own == Guess::Text)
    };
    let names = if has_names {
        csv::names(first)
    } else {
        for ((text, guess), column) in first.iter().zip(own).zip(&mut columns) {
            column.join(Values::new(guess, text));
        }
        csv::names(&vec![String::new(); width])
    };
    let columns = columns.into_iter().map(Shape::Value);
    Ok(Shape::Record(names.into_iter().zip(columns).collect()))
}

fn json(bytes: &[u8], whole: bool) -> Result<Shape, ProtocolError> {
    if bytes.trim_ascii_start().starts_with(b"[") {
        return Err(invalid(
            "it is one JSON list, and files are read with one object in each line",
        ));
    }
    let end = match super::lines::last(bytes, b'\n') {
        Some(end) if !whole => end,
        _ => bytes.len(),
    };
    let mut all = Shape::Record(Vec::new());
    let mut wrong = None;
    let mut found = 0;
    for line in bytes[..end].split(|byte| *byte == b'\n').take(ROWS) {
        if line.trim_ascii().is_empty() {
            continue;
        }
        let line = std::str::from_utf8(line).unwrap_or_default();
        match shape(line.trim(), 0) {
            Some(record @ Shape::Record(_)) => {
                found += 1;
                all = all.join(record);
            }
            _ => wrong = wrong.or_else(|| Some(nabedra_protocol::types::shorten(line))),
        }
    }
    match wrong {
        Some(line) if found == 0 => Err(invalid(format!("no line of it is a JSON object: {line}"))),
        _ => Ok(all),
    }
}

/// Nothing when it isn't JSON.
fn shape(raw: &str, depth: usize) -> Option<Shape> {
    let value = |guess, text: &str| Some(Shape::Value(Values::new(guess, text)));
    match raw.as_bytes().first()? {
        b'n' => value(Guess::Empty, ""),
        b't' | b'f' => value(Guess::Bool, raw),
        b'"' => {
            let inside = raw.get(1..raw.len() - 1)?;
            value(Guess::moment(inside), inside)
        }
        b'[' | b'{' if depth > MOST_DEPTH => value(Guess::Text, ""),
        b'[' => {
            let mut all = Shape::empty();
            let mut right = true;
            let each = Each {
                put: |raw: &str| match shape(raw, depth + 1) {
                    Some(one) => all = std::mem::replace(&mut all, Shape::empty()).join(one),
                    None => right = false,
                },
            };
            let mut reader = serde_json::Deserializer::from_str(raw);
            reader.deserialize_seq(each).ok()?;
            right.then(|| Shape::List(Box::new(all)))
        }
        b'{' => {
            let mut reader = serde_json::Deserializer::from_str(raw);
            let pairs = reader.deserialize_map(Pairs).ok()?;
            reader.end().ok()?;
            let mut fields: Vec<(String, Shape)> = Vec::with_capacity(pairs.len());
            for (name, raw) in pairs {
                let one = shape(raw.get(), depth + 1)?;
                if !fields.iter().any(|(other, _)| *other == name) {
                    fields.push((name, one));
                }
            }
            Some(Shape::Record(fields))
        }
        _ => value(Guess::number(raw), raw),
    }
}

/// The names and values of an object in their order.
struct Pairs;

impl<'de> Visitor<'de> for Pairs {
    type Value = Vec<(String, &'de RawValue)>;

    fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut found = Vec::new();
        while let Some(pair) = map.next_entry()? {
            found.push(pair);
        }
        Ok(found)
    }
}
