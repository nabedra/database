//! JSON with one object in each line.
use super::{lines::Chunk, texts::Texts};
use serde::de::{DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;
use std::fmt;

/// The columns that a line can have, by name.
pub(super) struct Shape<'a> {
    pub names: &'a [&'a str],
}

/// Rows of a chunk and what is wrong with some.
pub(super) fn parse(
    chunk: &Chunk,
    shape: &Shape<'_>,
    columns: &mut [Option<Texts>],
    starts: &mut Vec<usize>,
    wrong: &mut Vec<(usize, String)>,
) {
    let bytes: &[u8] = &chunk.bytes;
    let mut at = 0;
    while at < bytes.len() {
        let end = super::lines::first(&bytes[at..], b'\n').map_or(bytes.len(), |end| at + end + 1);
        let line = &bytes[at..end];
        if line.trim_ascii().is_empty() {
            at = end;
            continue;
        }
        let row = starts.len();
        starts.push(at);
        if let Err(problem) = read(line, shape, columns, row) {
            wrong.push((row, problem));
        }
        // What the line lacks is empty, and so is the rest of one that is wrong.
        for one in columns.iter_mut().flatten() {
            if one.len() == row {
                one.empty(row);
            }
        }
        at = end;
    }
}

fn read(
    line: &[u8],
    shape: &Shape<'_>,
    columns: &mut [Option<Texts>],
    row: usize,
) -> Result<(), String> {
    let line = std::str::from_utf8(line).map_err(|_| "it isn't written in UTF-8".to_owned())?;
    if !line.trim_start().starts_with('{') {
        return Err("it isn't a JSON object".into());
    }
    let mut problem = None;
    let mut reader = serde_json::Deserializer::from_str(line);
    let object = Object {
        names: shape.names,
        problem: &mut problem,
        row,
        next: 0,
        put: |at: usize, raw: &str, row| match &mut columns[at] {
            // A name that comes twice counts once.
            Some(texts) if texts.len() == row => put(texts, raw, row),
            _ => Ok(()),
        },
    };
    reader
        .deserialize_map(object)
        .and_then(|()| reader.end())
        .map_err(|error| format!("it isn't a JSON object ({error})"))?;
    problem.map_or(Ok(()), Err)
}

/// Gives the values of an object whose names are known to `put`.
struct Object<'a, F> {
    names: &'a [&'a str],
    problem: &'a mut Option<String>,
    row: usize,
    /// The place after the one of the last name, where the next one mostly is.
    next: usize,
    put: F,
}

impl<'de, F> Visitor<'de> for Object<'_, F>
where
    F: FnMut(usize, &str, usize) -> Result<(), String>,
{
    type Value = ();

    fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        while let Some(place) = map.next_key_seed(Name(self.names, self.next))? {
            let raw: &RawValue = map.next_value()?;
            let Some(place) = place else {
                continue;
            };
            self.next = place + 1;
            if let Err(problem) = (self.put)(place, raw.get(), self.row)
                && self.problem.is_none()
            {
                let name = self.names[place];
                *self.problem = Some(format!("column \"{name}\": {problem}"));
            }
        }
        Ok(())
    }
}

/// The place of a name among others.
struct Name<'a>(&'a [&'a str], usize);

impl<'de> DeserializeSeed<'de> for Name<'_> {
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, reader: D) -> Result<Self::Value, D::Error> {
        reader.deserialize_str(self)
    }
}

impl Visitor<'_> for Name<'_> {
    type Value = Option<usize>;

    fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("a name")
    }

    fn visit_str<E>(self, name: &str) -> Result<Self::Value, E> {
        let Self(names, next) = self;
        if names.get(next) == Some(&name) {
            return Ok(Some(next));
        }
        Ok(names.iter().position(|one| *one == name))
    }
}

/// Adds one value to a column, always, and says when it isn't of its type.
fn put(texts: &mut Texts, raw: &str, row: usize) -> Result<(), String> {
    if raw == "null" {
        texts.empty(row);
        return Ok(());
    }
    let is_not = |texts: &Texts| {
        let short = nabedra_protocol::types::shorten(raw);
        Err(format!("{short} is no {}", texts.ty))
    };
    if texts.items().is_some() {
        if !raw.starts_with('[') {
            texts.empty(row);
            return is_not(texts);
        }
        let mut problem = None;
        if let Some(items) = texts.items() {
            let each = Each {
                put: |raw: &str| {
                    if let Err(error) = put(items, raw, row) {
                        problem.get_or_insert(error);
                    }
                },
            };
            let read = serde_json::Deserializer::from_str(raw).deserialize_seq(each);
            if let Err(error) = read {
                problem.get_or_insert(error.to_string());
            }
        }
        texts.close(row, problem.is_none());
        return problem.map_or(Ok(()), Err);
    }
    if texts.fields().is_some() {
        if !raw.starts_with('{') {
            texts.empty(row);
            return is_not(texts);
        }
        let mut problem = None;
        if let Some(fields) = texts.fields() {
            let before = fields.first().map_or(0, |(_, one)| one.len());
            let names: Vec<String> = fields.iter().map(|(name, _)| name.clone()).collect();
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            let object = Object {
                names: &names,
                problem: &mut problem,
                row,
                next: 0,
                put: |at: usize, raw: &str, row| match &mut fields[at].1 {
                    one if one.len() == before => put(one, raw, row),
                    _ => Ok(()),
                },
            };
            let read = serde_json::Deserializer::from_str(raw).deserialize_map(object);
            if let Err(error) = read {
                problem.get_or_insert(error.to_string());
            }
            for (_, one) in fields {
                if one.len() == before {
                    one.empty(row);
                }
            }
        }
        texts.close(row, problem.is_none());
        return problem.map_or(Ok(()), Err);
    }
    let is_text = texts.ty == crate::protocol::ColumnType::Utf8;
    match raw.as_bytes()[0] {
        b'"' => {
            let inside = &raw[1..raw.len() - 1];
            if inside.contains('\\') {
                match serde_json::from_str::<String>(raw) {
                    Ok(text) => texts.value(row, |out| out.extend_from_slice(text.as_bytes())),
                    Err(error) => {
                        texts.empty(row);
                        return Err(error.to_string());
                    }
                }
            } else {
                texts.value(row, |out| out.extend_from_slice(inside.as_bytes()));
            }
        }
        // An object as the text of a column, without the spaces between its parts.
        b'{' | b'[' if is_text => texts.value(row, |out| compact(raw, out)),
        b'{' | b'[' => {
            texts.empty(row);
            return is_not(texts);
        }
        b't' | b'f' if !is_text && texts.ty != crate::protocol::ColumnType::Bool => {
            texts.empty(row);
            return is_not(texts);
        }
        _ => texts.value(row, |out| out.extend_from_slice(raw.as_bytes())),
    }
    Ok(())
}

fn compact(raw: &str, out: &mut Vec<u8>) {
    let (mut inside, mut escaped) = (false, false);
    for byte in raw.bytes() {
        if inside {
            inside = byte != b'"' || escaped;
            escaped = byte == b'\\' && !escaped;
        } else if byte == b'"' {
            inside = true;
        } else if byte.is_ascii_whitespace() {
            continue;
        }
        out.push(byte);
    }
}

pub(super) struct Each<F> {
    pub put: F,
}

impl<'de, F: FnMut(&str)> Visitor<'de> for Each<F> {
    type Value = ();

    fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("a list")
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut items: A) -> Result<(), A::Error> {
        while let Some(raw) = items.next_element::<&RawValue>()? {
            (self.put)(raw.get());
        }
        Ok(())
    }
}
