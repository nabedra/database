//! Column types as `orm/contract/olap/PLAN.md` names them.
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

pub const MAX_DECIMAL_DIGITS: u8 = 38;
/// A list of records of lists is three deep.
pub const MAX_TYPE_DEPTH: usize = 8;
pub const MAX_RECORD_FIELDS: usize = 128;
const MAX_TYPE_BYTES: usize = 16 * 1024;

pub const SUPPORTED_TYPES: &str = "text, int, int32, int16, int8, float, float32, decimal(digits,scale), \
     bool, date, timestamp, bytes, list(type) and record{name: type}";

/// Clients write a [`Typed`] as text. The form of this one is only for workers.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ColumnType {
    Utf8,
    Int64,
    Int32,
    Int16,
    Int8,
    Float64,
    Float32,
    Decimal {
        digits: u8,
        scale: u8,
    },
    Bool,
    /// Days since 1970-01-01, from year 1 to 9999.
    Date,
    /// Microseconds since 1970-01-01T00:00:00Z, from year 1 to 9999.
    Timestamp,
    Bytes,
    List(Box<Typed>),
    Record(Vec<(String, Typed)>),
}

/// A type and whether its values can be empty. On the wire that is a `?` after the type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Typed {
    pub ty: ColumnType,
    pub nullable: bool,
}

/// The types a primary key can have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub enum KeyType {
    #[serde(rename = "utf8")]
    Utf8,
    #[serde(rename = "int64")]
    Int64,
}

impl From<KeyType> for ColumnType {
    fn from(ty: KeyType) -> Self {
        match ty {
            KeyType::Utf8 => Self::Utf8,
            KeyType::Int64 => Self::Int64,
        }
    }
}

impl ColumnType {
    pub fn key_type(&self) -> Option<KeyType> {
        match self {
            Self::Utf8 => Some(KeyType::Utf8),
            Self::Int64 => Some(KeyType::Int64),
            _ => None,
        }
    }

    /// The name in the `schema` form, which has four types.
    pub fn legacy_name(&self) -> Option<&'static str> {
        match self {
            Self::Utf8 => Some("utf8"),
            Self::Int64 => Some("int64"),
            Self::Float64 => Some("float64"),
            Self::Bool => Some("bool"),
            _ => None,
        }
    }

    pub fn from_legacy_name(name: &str) -> Option<Self> {
        Some(match name {
            "utf8" => Self::Utf8,
            "int64" => Self::Int64,
            "float64" => Self::Float64,
            "bool" => Self::Bool,
            _ => return None,
        })
    }

    pub fn is_integer(&self) -> bool {
        matches!(self, Self::Int64 | Self::Int32 | Self::Int16 | Self::Int8)
    }

    pub fn is_float(&self) -> bool {
        matches!(self, Self::Float64 | Self::Float32)
    }

    pub fn is_number(&self) -> bool {
        self.is_integer() || self.is_float() || matches!(self, Self::Decimal { .. })
    }

    pub fn with(self, nullable: bool) -> Typed {
        Typed { ty: self, nullable }
    }
}

impl Typed {
    /// Read `decimal(10,2)?`. The error says what is wrong with the text.
    pub fn parse(text: &str) -> Result<Self, String> {
        if text.len() > MAX_TYPE_BYTES {
            return Err("the type is too long".into());
        }
        let mut parser = Parser { rest: text };
        let parsed = parser.typed(1)?;
        if !parser.rest.trim_start().is_empty() {
            return Err(format!(
                "\"{}\" isn't a type. Types are {SUPPORTED_TYPES}, with a ? after one that can be empty",
                shorten(text)
            ));
        }
        Ok(parsed)
    }
}

pub(crate) fn shorten(text: &str) -> String {
    const LONGEST: usize = 60;
    match text.char_indices().nth(LONGEST) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text.into(),
    }
}

impl ColumnType {
    /// How many values of plain types one value holds, lists counted as one item.
    pub fn leaves(&self) -> usize {
        match self {
            Self::List(item) => item.ty.leaves(),
            Self::Record(fields) => fields.iter().map(|(_, typed)| typed.ty.leaves()).sum(),
            _ => 1,
        }
    }
}

impl fmt::Display for ColumnType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Utf8 => "text",
            Self::Int64 => "int",
            Self::Int32 => "int32",
            Self::Int16 => "int16",
            Self::Int8 => "int8",
            Self::Float64 => "float",
            Self::Float32 => "float32",
            Self::Bool => "bool",
            Self::Date => "date",
            Self::Timestamp => "timestamp",
            Self::Bytes => "bytes",
            Self::Decimal { digits, scale } => return write!(f, "decimal({digits},{scale})"),
            Self::List(item) => return write!(f, "list({item})"),
            Self::Record(fields) => {
                f.write_str("record{")?;
                for (index, (name, ty)) in fields.iter().enumerate() {
                    let comma = if index == 0 { "" } else { ", " };
                    write!(f, "{comma}{name}: {ty}")?;
                }
                "}"
            }
        };
        f.write_str(name)
    }
}

impl fmt::Display for Typed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}", self.ty, if self.nullable { "?" } else { "" })
    }
}

impl Serialize for Typed {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}
impl<'de> Deserialize<'de> for Typed {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}
impl<'de> Deserialize<'de> for KeyType {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match String::deserialize(d)?.as_str() {
            "utf8" => Ok(Self::Utf8),
            "int64" => Ok(Self::Int64),
            other => Err(serde::de::Error::unknown_variant(other, &["utf8", "int64"])),
        }
    }
}

struct Parser<'a> {
    rest: &'a str,
}

impl Parser<'_> {
    fn typed(&mut self, depth: usize) -> Result<Typed, String> {
        if depth > MAX_TYPE_DEPTH {
            return Err(format!(
                "lists and records can be {MAX_TYPE_DEPTH} deep at most"
            ));
        }
        let name = self.word().to_owned();
        let ty = match name.as_str() {
            "text" => ColumnType::Utf8,
            "int" => ColumnType::Int64,
            "int32" => ColumnType::Int32,
            "int16" => ColumnType::Int16,
            "int8" => ColumnType::Int8,
            "float" => ColumnType::Float64,
            "float32" => ColumnType::Float32,
            "bool" => ColumnType::Bool,
            "date" => ColumnType::Date,
            "timestamp" => ColumnType::Timestamp,
            "bytes" => ColumnType::Bytes,
            "decimal" => {
                self.expect('(')?;
                let digits = self.number()?;
                self.expect(',')?;
                let scale = self.number()?;
                self.expect(')')?;
                if !(1..=MAX_DECIMAL_DIGITS).contains(&digits) || scale > digits {
                    return Err(format!(
                        "decimal({digits},{scale}) isn't possible: a decimal has 1 to \
                         {MAX_DECIMAL_DIGITS} digits, and no more of them after the point than in all"
                    ));
                }
                ColumnType::Decimal { digits, scale }
            }
            "list" => {
                self.expect('(')?;
                let item = self.typed(depth + 1)?;
                self.expect(')')?;
                ColumnType::List(Box::new(item))
            }
            "record" => {
                self.expect('{')?;
                let mut fields: Vec<(String, Typed)> = Vec::new();
                loop {
                    let field = self.word().to_owned();
                    crate::protocol::validate_identifier(&field).map_err(
                        |_| "a field of a record needs a name and a type, as in record{name: text}",
                    )?;
                    if fields.iter().any(|(name, _)| *name == field) {
                        return Err(format!("the record has two fields \"{field}\""));
                    }
                    if fields.len() == MAX_RECORD_FIELDS {
                        return Err(format!("a record has {MAX_RECORD_FIELDS} fields at most"));
                    }
                    self.expect(':')?;
                    let ty = self.typed(depth + 1)?;
                    fields.push((field, ty));
                    if !self.take(',') {
                        break;
                    }
                }
                self.expect('}')?;
                ColumnType::Record(fields)
            }
            _ => {
                let shown = if name.is_empty() { self.rest } else { &name };
                return Err(format!(
                    "\"{}\" isn't a type. Types are {SUPPORTED_TYPES}",
                    shorten(shown)
                ));
            }
        };
        let nullable = self.take('?');
        Ok(Typed { ty, nullable })
    }

    fn word(&mut self) -> &str {
        self.rest = self.rest.trim_start();
        let end = self
            .rest
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .unwrap_or(self.rest.len());
        let (word, rest) = self.rest.split_at(end);
        self.rest = rest;
        word
    }

    fn number(&mut self) -> Result<u8, String> {
        let word = self.word();
        word.parse()
            .map_err(|_| "a decimal is written decimal(digits,scale), as in decimal(10,2)".into())
    }

    fn take(&mut self, wanted: char) -> bool {
        match self.rest.trim_start().strip_prefix(wanted) {
            Some(rest) => {
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    fn expect(&mut self, wanted: char) -> Result<(), String> {
        if self.take(wanted) {
            Ok(())
        } else {
            Err(format!("the type lacks a \"{wanted}\""))
        }
    }
}
