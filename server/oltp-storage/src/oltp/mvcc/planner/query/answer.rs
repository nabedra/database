//! A result by column, as `orm/contract/olap/PLAN.md` has it, and how large it gets.
use super::{Item, lower::OutputColumn};
use crate::protocol::{Row, Scalar};
use serde::{
    Serialize, Serializer,
    ser::{SerializeSeq, SerializeStruct},
};

pub(super) struct Answer<'a> {
    pub(super) output: &'a [OutputColumn],
    pub(super) rows: &'a [Item],
    pub(super) next: Option<&'a str>,
}

impl Serialize for Answer<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut answer = s.serialize_struct("Answer", 3)?;
        answer.serialize_field("columns", &Columns(self.output))?;
        answer.serialize_field("values", &Values(self))?;
        answer.serialize_field("next", &self.next)?;
        answer.end()
    }
}

struct Columns<'a>(&'a [OutputColumn]);
impl Serialize for Columns<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(self.0.iter().map(|column| (&column.name, &column.ty)))
    }
}

struct Values<'a>(&'a Answer<'a>);
impl Serialize for Values<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut columns = s.serialize_seq(Some(self.0.output.len()))?;
        for column in self.0.output {
            columns.serialize_element(&ColumnValues(self.0.rows, &column.column))?;
        }
        columns.end()
    }
}

struct ColumnValues<'a>(&'a [Item], &'a str);
impl Serialize for ColumnValues<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(
            self.0
                .iter()
                .map(|item| item.row.get(self.1).unwrap_or(&Scalar::Null)),
        )
    }
}

/// The most bytes of an answer without rows.
pub(super) fn header_bytes(output: &[OutputColumn]) -> usize {
    output
        .iter()
        .map(|column| text_bytes(&column.name) + 32)
        .sum::<usize>()
        + 64
}

/// The most bytes a row adds to an answer.
pub(super) fn row_bytes(output: &[OutputColumn], row: &Row) -> usize {
    output
        .iter()
        .map(|column| {
            1 + match row.get(&column.column) {
                None | Some(Scalar::Null) => 4,
                Some(Scalar::Bool(_)) => 5,
                Some(Scalar::Int64(value)) => {
                    2 + value.unsigned_abs().checked_ilog10().unwrap_or(0) as usize
                }
                Some(Scalar::Float64(_)) => 24,
                Some(Scalar::Utf8(value)) => text_bytes(value),
                Some(Scalar::Nested(value)) => value.len(),
            }
        })
        .sum()
}

fn text_bytes(text: &str) -> usize {
    text.bytes()
        .map(|byte| match byte {
            b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
            0..=31 => 6,
            _ => 1,
        })
        .sum::<usize>()
        + 2
}
