//! Order-preserving primary-key encoding used by MVCC keys, plus prefix bounds.
//! UTF-8 escaping preserves byte order; signed integers flip their sign bit.
use crate::protocol::{Key, Scalar};
use uuid::Uuid;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Namespace(pub u64);
impl Namespace {
    pub(crate) fn prefix(self) -> Vec<u8> {
        let mut out = vec![1];
        out.extend_from_slice(&self.0.to_be_bytes());
        out
    }
    pub(crate) fn category(self, category: u8) -> Vec<u8> {
        let mut out = self.prefix();
        out.push(category);
        out
    }

    pub(crate) fn rows(self, id: Uuid) -> Vec<u8> {
        let mut out = self.category(b'r');
        out.extend_from_slice(id.as_bytes());
        // Generation zero is part of the encoding MVCC keys were written with.
        out.extend_from_slice(&0_u64.to_be_bytes());
        out
    }

    pub(crate) fn row(self, id: Uuid, key: &Key) -> Vec<u8> {
        let mut out = self.rows(id);
        match key {
            Key::Int64(value) => {
                out.push(1);
                out.extend_from_slice(&((*value as u64) ^ (1_u64 << 63)).to_be_bytes());
            }
            Key::Utf8(value) => {
                out.push(2);
                for byte in value.as_bytes() {
                    out.push(*byte);
                    if *byte == 0 {
                        out.push(255);
                    }
                }
                out.extend_from_slice(&[0, 0]);
            }
        }
        out
    }
}

pub(crate) fn end(prefix: &[u8]) -> Vec<u8> {
    let mut out = prefix.to_vec();
    for i in (0..out.len()).rev() {
        if out[i] != u8::MAX {
            out[i] += 1;
            out.truncate(i + 1);
            return out;
        }
    }
    unreachable!("all namespaces have a finite successor")
}

pub(crate) fn scalar_key(value: &Scalar) -> Key {
    match value {
        Scalar::Utf8(value) => Key::Utf8(value.clone()),
        Scalar::Int64(value) => Key::Int64(*value),
        Scalar::Null | Scalar::Bool(_) | Scalar::Float64(_) | Scalar::Nested(_) => {
            unreachable!("schema validation restricts primary keys")
        }
    }
}
