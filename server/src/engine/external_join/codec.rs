//! Bounded private typed records. Row lengths and scalar lengths are explicit;
//! the spill reader validates the full frame before comparisons or projection.
use super::{corrupt, limit};
use crate::{engine::equijoin::JoinError, protocol::Scalar};
use serde::{Serialize, Serializer, ser::SerializeSeq};
use std::cmp::Ordering;

pub(super) const HEADER: usize = 11;

#[derive(Clone, Copy)]
pub(super) enum Cell<'a> {
    Null,
    Boolean(bool),
    Integer(i64),
    Float(f64),
    Text(&'a str),
    Count(u128),
}

impl<'a> Cell<'a> {
    pub(super) fn from_scalar(value: Option<&'a Scalar>) -> Result<Self, JoinError> {
        Ok(match value {
            None | Some(Scalar::Null) => Self::Null,
            Some(Scalar::Bool(value)) => Self::Boolean(*value),
            Some(Scalar::Int64(value)) => Self::Integer(*value),
            Some(Scalar::Float64(value)) if value.is_finite() => Self::Float(*value),
            Some(Scalar::Utf8(value)) => Self::Text(value),
            _ => return Err(corrupt()),
        })
    }

    fn tag(self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Boolean(false) => 1,
            Self::Boolean(true) => 2,
            Self::Integer(_) => 3,
            Self::Float(_) => 4,
            Self::Text(_) => 5,
            Self::Count(_) => 6,
        }
    }

    pub(super) fn compare(self, other: Self) -> Ordering {
        match (self, other) {
            (Self::Integer(a), Self::Integer(b)) => a.cmp(&b),
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(&b).expect("finite float cells"),
            (Self::Text(a), Self::Text(b)) => a.as_bytes().cmp(b.as_bytes()),
            (Self::Count(a), Self::Count(b)) => a.cmp(&b),
            (a, b) => a.tag().cmp(&b.tag()),
        }
    }

    pub(super) fn byte_len(self) -> Result<usize, JoinError> {
        Ok(match self {
            Self::Null | Self::Boolean(_) => 1,
            Self::Integer(_) | Self::Float(_) => 9,
            Self::Count(_) => 17,
            Self::Text(value) => {
                u32::try_from(value.len()).map_err(|_| limit("join projected cell is too wide"))?;
                value
                    .len()
                    .checked_add(5)
                    .ok_or_else(|| limit("join projected cell is too wide"))?
            }
        })
    }

    pub(super) fn put(self, buffer: &mut Vec<u8>) {
        buffer.push(self.tag());
        match self {
            Self::Integer(value) => buffer.extend_from_slice(&value.to_le_bytes()),
            Self::Float(value) => buffer.extend_from_slice(&value.to_le_bytes()),
            Self::Count(value) => buffer.extend_from_slice(&value.to_le_bytes()),
            Self::Text(value) => {
                buffer.extend_from_slice(&(value.len() as u32).to_le_bytes());
                buffer.extend_from_slice(value.as_bytes());
            }
            Self::Null | Self::Boolean(_) => {}
        }
    }
}

impl Serialize for Cell<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Null => serializer.serialize_unit(),
            Self::Boolean(value) => serializer.serialize_bool(*value),
            Self::Integer(value) => serializer.serialize_i64(*value),
            Self::Float(value) => serializer.serialize_f64(*value),
            Self::Text(value) => serializer.serialize_str(value),
            Self::Count(value) => serializer.collect_str(value),
        }
    }
}

fn take<'a>(input: &mut &'a [u8], count: usize) -> Result<&'a [u8], JoinError> {
    let (value, left) = input.split_at_checked(count).ok_or_else(corrupt)?;
    *input = left;
    Ok(value)
}

fn get<'a>(input: &mut &'a [u8]) -> Result<Cell<'a>, JoinError> {
    Ok(match take(input, 1)?[0] {
        0 => Cell::Null,
        1 => Cell::Boolean(false),
        2 => Cell::Boolean(true),
        3 => Cell::Integer(i64::from_le_bytes(take(input, 8)?.try_into().unwrap())),
        4 => {
            let value = f64::from_le_bytes(take(input, 8)?.try_into().unwrap());
            if !value.is_finite() {
                return Err(corrupt());
            }
            Cell::Float(value)
        }
        5 => {
            let count = u32::from_le_bytes(take(input, 4)?.try_into().unwrap()) as usize;
            Cell::Text(std::str::from_utf8(take(input, count)?).map_err(|_| corrupt())?)
        }
        6 => Cell::Count(u128::from_le_bytes(take(input, 16)?.try_into().unwrap())),
        _ => return Err(corrupt()),
    })
}

#[derive(Clone, Copy)]
pub(super) struct Cells<'a> {
    remaining: u16,
    data: &'a [u8],
}

impl<'a> Iterator for Cells<'a> {
    type Item = Cell<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        Some(get(&mut self.data).expect("record cells validated"))
    }
}

impl Serialize for Cells<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.remaining as usize))?;
        for value in *self {
            sequence.serialize_element(&value)?;
        }
        sequence.end()
    }
}

#[derive(Clone, Copy)]
pub(super) struct Record<'a> {
    pub(super) ordinal: u64,
    pub(super) keys: Cells<'a>,
    pub(super) values: Cells<'a>,
}

impl<'a> Record<'a> {
    pub(super) fn parse(data: &'a [u8]) -> Result<Self, JoinError> {
        let header = data.get(..HEADER).ok_or_else(corrupt)?;
        let ordinal = u64::from_le_bytes(header[..8].try_into().unwrap());
        let key_count = u16::from(header[8]);
        let value_count = u16::from_le_bytes(header[9..].try_into().unwrap());
        let keys = Cells {
            remaining: key_count,
            data: &data[HEADER..],
        };
        let mut input = keys.data;
        for _ in 0..key_count {
            get(&mut input)?;
        }
        let values = Cells {
            remaining: value_count,
            data: input,
        };
        for _ in 0..value_count {
            get(&mut input)?;
        }
        if !input.is_empty() || key_count == 0 || key_count > 4 {
            return Err(corrupt());
        }
        Ok(Self {
            ordinal,
            keys,
            values,
        })
    }

    pub(super) fn compare_key(self, other: Self) -> Ordering {
        for (left, right) in self.keys.zip(other.keys) {
            let order = left.compare(right);
            if order != Ordering::Equal {
                return order;
            }
        }
        self.keys.remaining.cmp(&other.keys.remaining)
    }

    pub(super) fn compare(self, other: Self) -> Ordering {
        self.compare_key(other)
            .then_with(|| self.ordinal.cmp(&other.ordinal))
    }
}
