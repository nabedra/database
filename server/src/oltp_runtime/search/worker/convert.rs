//! Wire types to index types (contract-w2 2.8 "Mapping"): `RangeId` is the group id, a position is
//! the log index (the term travels beside it), a commit timestamp is `Timestamp::get`, and a key is
//! the primary key in bytes whose order is the key order of `KeySpan` (`compare_primary`: every
//! integer before every string, integers by value, strings by bytes). Filter columns come from the
//! row JSON by the table descriptor; the image is the row JSON itself.
//!
//! Wire vectors (2.7): a dense column is `dim` f32, a multi-vector column `n * dim` f32, and a
//! sparse column one buffer of `n` u32 indices followed by `n` f32 weights, as the value was
//! written and as E's feed sends it (one `VecRef` per column).
use crate::{
    oltp::mvcc::{MvccKey, store::KeySpan, vector::VectorKind},
    oltp_replication::{
        search_rpc::{Probe as WireProbe, RowJson, WireChange, WireEntry, WireRow},
        types::{ColumnId, GroupIdentity, Text},
    },
    protocol::{
        ColumnType as WireType, Comparison, ComparisonOp, Key, LogicalPredicate, Predicate,
        RankOp as WireOp, Scalar, TableDescriptor, TextPredicate, Vector,
    },
};
use nabedra_vector::{
    index::Filter,
    types::{ColumnType, Key as IndexKey, RangeId, Value},
    worker::{FeedChange, FeedEntry, FeedRow, KeySpanBytes, Probe, RankOp},
};
use serde_json::{Map, Value as Json, value::RawValue};
use std::{borrow::Cow, collections::BTreeMap, ops::Bound, sync::Arc};
use uuid::Uuid;

/// A feed or query that does not fit the table: the range resyncs, or the query is refused.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Invalid(pub &'static str);

pub(crate) fn range_id(group: &GroupIdentity) -> RangeId {
    RangeId(group.group_id.as_u128())
}

/// A primary key as bytes in key order.
pub(crate) fn encode_key(key: &Key) -> IndexKey {
    match key {
        Key::Int64(i) => {
            let mut b = vec![0u8];
            b.extend(((*i as u64) ^ (1 << 63)).to_be_bytes());
            b.into()
        }
        Key::Utf8(s) => {
            let mut b = Vec::with_capacity(s.len() + 1);
            b.push(1);
            b.extend(s.as_bytes());
            b.into()
        }
    }
}

pub(crate) fn decode_key(bytes: &[u8]) -> Option<Key> {
    match bytes.split_first()? {
        (0, rest) => Some(Key::Int64(
            (u64::from_be_bytes(rest.try_into().ok()?) ^ (1 << 63)) as i64,
        )),
        (1, rest) => Some(Key::Utf8(std::str::from_utf8(rest).ok()?.to_owned())),
        _ => None,
    }
}

pub(crate) fn span_bytes(span: &KeySpan) -> KeySpanBytes {
    (
        span.start.as_ref().map(encode_key),
        span.end.as_ref().map(encode_key),
    )
}

/// A seed both replicas derive alike: codecs and FDE planes depend only on the column incarnation.
pub(crate) fn column_seed(table_id: Uuid, column: ColumnId) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for b in table_id.as_bytes().iter().chain(&column.to_le_bytes()) {
        h = (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3);
    }
    h
}

/// The search columns of a table as the worker indexes them.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Column {
    Vector {
        kind: VectorKind,
        dim: u32,
    },
    /// A full-text column over the table column of this name.
    Text {
        column: String,
        language: String,
    },
}

/// How a table's rows become index rows.
#[derive(Clone, Debug)]
pub(crate) struct Layout {
    pub table_id: Uuid,
    /// Every scalar and string-list column, by name: the filter columns.
    pub filters: Vec<(String, ColumnType)>,
    pub columns: BTreeMap<ColumnId, Column>,
}

impl Layout {
    pub(crate) fn new(descriptor: &TableDescriptor) -> Layout {
        let filters = (descriptor.schema.iter())
            .filter_map(|(name, t)| {
                let t = match t {
                    WireType::Utf8 => ColumnType::Text,
                    WireType::Int64 => ColumnType::Int,
                    WireType::Float64 => ColumnType::Float,
                    WireType::Bool => ColumnType::Bool,
                    WireType::Utf8List => ColumnType::Tags,
                    _ => return None,
                };
                Some((name.clone(), t))
            })
            .collect();
        Layout {
            table_id: descriptor.id,
            filters,
            columns: BTreeMap::new(),
        }
    }

    fn filter_index(&self, name: &str) -> Option<(usize, ColumnType)> {
        self.filters
            .iter()
            .position(|(n, _)| n == name)
            .map(|i| (i, self.filters[i].1))
    }

    /// One row of the feed or of a snapshot.
    pub(crate) fn row(
        &self,
        key: &MvccKey,
        row: &WireRow,
        section: &[u8],
    ) -> Result<(IndexKey, FeedRow), Invalid> {
        let key = self.key(key)?;
        let raw = row.value.0.get();
        let object: Map<String, Json> =
            serde_json::from_str(raw).map_err(|_| Invalid("a row is not a JSON object"))?;
        let mut cols = Vec::with_capacity(self.filters.len());
        for (name, t) in &self.filters {
            let v = object
                .get(name)
                .ok_or(Invalid("a row lacks a filter column"))?;
            cols.push(value(*t, v).ok_or(Invalid("a filter column has another type"))?);
        }
        let mut out = FeedRow {
            cols,
            image: raw.as_bytes().into(),
            ..FeedRow::default()
        };
        for (id, col) in &self.columns {
            if let Column::Text { column, .. } = col
                && let Some(Json::String(text)) = object.get(column)
            {
                out.texts.push((*id, text.as_str().into()));
            }
        }
        for (id, kind, at) in &row.vectors {
            let bad = Invalid("a vector does not fit its column");
            let Some(Column::Vector { kind: want, dim }) = self.columns.get(id) else {
                // A column this worker does not index yet (a later fence): the next install has it.
                continue;
            };
            if want != kind {
                return Err(bad);
            }
            let dim = *dim as usize;
            match kind {
                VectorKind::Dense => {
                    let v = at.f32s(section).map_err(|_| bad)?;
                    if v.len() != dim {
                        return Err(Invalid("a vector does not fit its column"));
                    }
                    out.dense.push((*id, v.into()));
                }
                VectorKind::Multi => {
                    let v = at.f32s(section).map_err(|_| bad)?;
                    if dim == 0 || v.len() % dim != 0 {
                        return Err(Invalid("a vector does not fit its column"));
                    }
                    out.multi.push((*id, v.len() / dim, v.into()));
                }
                VectorKind::Sparse => {
                    let (indices, weights) = sparse(at.bytes(section).map_err(|_| bad)?)?;
                    out.sparse.push((*id, indices.into(), weights.into()));
                }
            }
        }
        Ok((key, out))
    }

    pub(crate) fn key(&self, key: &MvccKey) -> Result<IndexKey, Invalid> {
        match key {
            MvccKey::Row {
                table_id,
                primary_key,
            } if *table_id == self.table_id => Ok(encode_key(primary_key)),
            _ => Err(Invalid("a change of another table")),
        }
    }

    /// The entries of a tail page.
    pub(crate) fn entries(
        &self,
        entries: &[WireEntry],
        section: &[u8],
    ) -> Result<Vec<FeedEntry>, Invalid> {
        let mut out = Vec::with_capacity(entries.len());
        for e in entries {
            let mut changes = Vec::with_capacity(e.changes.len());
            for c in &e.changes {
                changes.push(match c {
                    WireChange::Row {
                        key,
                        commit_ts,
                        row,
                    } => {
                        let (key, row) = match row {
                            Some(row) => {
                                let (k, r) = self.row(key, row, section)?;
                                (k, Some(r))
                            }
                            None => (self.key(key)?, None),
                        };
                        FeedChange::Row {
                            key,
                            commit_ts: commit_ts.get(),
                            row,
                        }
                    }
                    WireChange::Closed { ts, unix_ms } => FeedChange::Closed {
                        ts: ts.get(),
                        unix_ms: *unix_ms,
                    },
                    WireChange::Schema {
                        epoch,
                        serving,
                        text,
                        fenced,
                    } => FeedChange::Schema {
                        epoch: *epoch,
                        serving: serving.clone(),
                        text: text.clone(),
                        fenced: fenced.clone(),
                    },
                });
            }
            out.push(FeedEntry {
                at: e.at.index,
                term: e.at.term,
                changes,
            });
        }
        Ok(out)
    }

    /// A predicate whose column names the gateway resolved, as an index filter.
    pub(crate) fn filter(&self, p: &Predicate) -> Result<Filter, Invalid> {
        self.filter_at(p, 64)
    }

    fn filter_at(&self, p: &Predicate, depth: usize) -> Result<Filter, Invalid> {
        let depth = depth
            .checked_sub(1)
            .ok_or(Invalid("the filter is too deep"))?;
        let column = |name: &str| {
            self.filter_index(name)
                .ok_or(Invalid("the filter names no filter column"))
        };
        Ok(match p {
            Predicate::Comparison(Comparison {
                op,
                column: name,
                value: v,
            }) => {
                let (c, t) = column(name)?;
                let v = scalar(t, v).ok_or(Invalid("a filter value has another type"))?;
                match op {
                    ComparisonOp::Eq => Filter::Eq(c, v),
                    ComparisonOp::Ne => Filter::Not(Box::new(Filter::Eq(c, v))),
                    ComparisonOp::Gt => Filter::Range(c, Bound::Excluded(v), Bound::Unbounded),
                    ComparisonOp::Ge => Filter::Range(c, Bound::Included(v), Bound::Unbounded),
                    ComparisonOp::Lt => Filter::Range(c, Bound::Unbounded, Bound::Excluded(v)),
                    ComparisonOp::Le => Filter::Range(c, Bound::Unbounded, Bound::Included(v)),
                }
            }
            Predicate::Logical(LogicalPredicate::And { args }) => Filter::And(
                args.iter()
                    .map(|a| self.filter_at(a, depth))
                    .collect::<Result<_, _>>()?,
            ),
            Predicate::Logical(LogicalPredicate::Or { args }) => Filter::Or(
                args.iter()
                    .map(|a| self.filter_at(a, depth))
                    .collect::<Result<_, _>>()?,
            ),
            Predicate::Logical(LogicalPredicate::Not { arg }) => {
                Filter::Not(Box::new(self.filter_at(arg, depth)?))
            }
            Predicate::Text(TextPredicate::Contains {
                column: name,
                value,
            }) => Filter::Contains(column(name)?.0, value.as_str().into()),
            Predicate::Text(TextPredicate::ContainsAny {
                column: name,
                values,
            }) => {
                let values = values
                    .as_slice()
                    .iter()
                    .map(|v| v.as_str().into())
                    .collect();
                Filter::ContainsAny(column(name)?.0, values)
            }
            Predicate::Text(TextPredicate::StartsWith {
                column: name,
                value,
            }) => Filter::StartsWith(column(name)?.0, value.as_str().into()),
        })
    }

    /// The probe of a ranking, from the request's vector section.
    pub(crate) fn probe(
        &self,
        column: ColumnId,
        probe: &WireProbe,
        section: &[u8],
    ) -> Result<Probe, Invalid> {
        let bad = Invalid("a probe does not fit its column");
        Ok(match (probe, self.columns.get(&column)) {
            (
                WireProbe::Dense(v),
                Some(Column::Vector {
                    kind: VectorKind::Dense,
                    dim,
                }),
            ) => {
                let v = v.f32s(section).map_err(|_| bad)?;
                if v.len() != *dim as usize {
                    return Err(Invalid("a probe does not fit its column"));
                }
                Probe::Dense(v)
            }
            (
                WireProbe::Sparse { indices, weights },
                Some(Column::Vector {
                    kind: VectorKind::Sparse,
                    ..
                }),
            ) => {
                let indices = indices.u32s(section).map_err(|_| bad)?;
                let weights = weights
                    .f32s(section)
                    .map_err(|_| Invalid("a probe does not fit its column"))?;
                Probe::Sparse { indices, weights }
            }
            (
                WireProbe::Tokens { n, values },
                Some(Column::Vector {
                    kind: VectorKind::Multi,
                    dim,
                }),
            ) => {
                let v = values.f32s(section).map_err(|_| bad)?;
                if Some(v.len()) != (*n as usize).checked_mul(*dim as usize) {
                    return Err(Invalid("a probe does not fit its column"));
                }
                Probe::Tokens(v)
            }
            (WireProbe::Text(t), Some(Column::Text { .. })) => Probe::Text(t.clone()),
            _ => return Err(bad),
        })
    }
}

/// A sparse value as written (contract-w2 2.7): `n` u32 indices, then `n` f32 weights, in one
/// buffer of `8 * n` bytes.
pub(crate) fn sparse(bytes: &[u8]) -> Result<(Vec<u32>, Vec<f32>), Invalid> {
    if !bytes.len().is_multiple_of(8) {
        return Err(Invalid("a sparse vector is not n indices and n weights"));
    }
    let (indices, weights) = bytes.split_at(bytes.len() / 2);
    let word = |b: &[u8]| [b[0], b[1], b[2], b[3]];
    Ok((
        indices
            .chunks_exact(4)
            .map(|b| u32::from_le_bytes(word(b)))
            .collect(),
        weights
            .chunks_exact(4)
            .map(|b| f32::from_le_bytes(word(b)))
            .collect(),
    ))
}

pub(crate) fn rank_op(op: WireOp) -> RankOp {
    match op {
        WireOp::Cosine => RankOp::Cosine,
        WireOp::Dot => RankOp::Dot,
        WireOp::L2 => RankOp::L2,
        WireOp::Match => RankOp::Match,
    }
}

fn value(t: ColumnType, v: &Json) -> Option<Value> {
    Some(match (t, v) {
        (ColumnType::Bool, Json::Bool(b)) => Value::Bool(*b),
        (ColumnType::Int, Json::Number(n)) => Value::Int(n.as_i64()?),
        (ColumnType::Float, Json::Number(n)) => Value::Float(n.as_f64().filter(|f| f.is_finite())?),
        (ColumnType::Text, Json::String(s)) => Value::Text(s.as_str().into()),
        (ColumnType::Tags, Json::Array(a)) => {
            let tags: Option<Vec<Arc<str>>> = a.iter().map(|t| t.as_str().map(Arc::from)).collect();
            Value::Tags(tags?.into())
        }
        _ => return None,
    })
}

fn scalar(t: ColumnType, v: &Scalar) -> Option<Value> {
    Some(match (t, v) {
        (ColumnType::Bool, Scalar::Bool(b)) => Value::Bool(*b),
        (ColumnType::Int, Scalar::Int64(i)) => Value::Int(*i),
        (ColumnType::Float, Scalar::Float64(f)) if f.is_finite() => Value::Float(*f),
        (ColumnType::Float, Scalar::Int64(i)) => Value::Float(*i as f64),
        (ColumnType::Text | ColumnType::Tags, Scalar::Utf8(s)) => Value::Text(s.as_str().into()),
        _ => return None,
    })
}

/// The selected columns of a row image, as one JSON object. Empty: the key only.
pub(crate) fn select(
    row: &FeedRow,
    columns: &[Text<128>],
    incarnations: &BTreeMap<String, ColumnId>,
    limit: usize,
) -> Result<RowJson, serde_json::Error> {
    let empty = || Ok(RowJson(empty_object()));
    if columns.is_empty() {
        return empty();
    }
    let Ok(object) = serde_json::from_slice::<BTreeMap<String, &RawValue>>(&row.image) else {
        return empty();
    };
    let mut picked = BTreeMap::new();
    for column in columns {
        let name = column.as_str();
        // A SetVector installs the value in the pinned row's vector section.
        // The original row JSON can still omit the embedding or store null.
        if let Some(values) = incarnations.get(name).and_then(|id| row.dense(*id)) {
            let raw = serde_json::value::to_raw_value(&Vector::Dense(values.to_vec()))?;
            picked.insert(name, Cow::Owned(raw));
        } else if let Some(value) = object.get(name) {
            picked.insert(name, Cow::Borrowed(*value));
        }
    }
    let mut count = nabedra_resources::memory::CountingWriter { bytes: 0, limit };
    serde_json::to_writer(&mut count, &picked)?;
    serde_json::value::to_raw_value(&picked).map(RowJson)
}

fn empty_object() -> Box<RawValue> {
    serde_json::value::to_raw_value(&Map::new()).unwrap_or_else(|_| RawValue::NULL.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vs12_selected_applied_embedding_comes_from_the_pinned_vector() {
        let row = FeedRow {
            image: br#"{"id":1,"e":null}"#.as_slice().into(),
            dense: vec![(4, Arc::from([1.0, 0.0])), (2, Arc::from([0.0, 2.0]))],
            ..FeedRow::default()
        };
        let names = ["id", "e", "pending"].map(|name| Text::try_from(name).unwrap());
        let incarnations = BTreeMap::from([("e".to_owned(), 4), ("pending".to_owned(), 5)]);
        let projection = select(&row, &names, &incarnations, 1024).unwrap();
        let json: Json = serde_json::from_str(projection.0.get()).unwrap();
        assert_eq!(json, serde_json::json!({"id": 1, "e": {"f32": "AACAPwAAAAA="}}));
        assert!(select(&row, &names, &incarnations, projection.0.get().len() - 1).is_err());
    }
}
