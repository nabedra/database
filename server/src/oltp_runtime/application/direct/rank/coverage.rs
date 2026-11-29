//! Key intervals: the key bounds of a filter (pruning) and the coverage rule
//! of SearchRoute `FinishQuery`: the spans that came back must tile the
//! requested (pruned) key span exactly, with no gap and no overlap (`Tiles`).
use super::mutant;
use crate::{
    oltp::mvcc::store::{KeySpan, compare_primary},
    protocol::{ColumnType, ComparisonOp, Key, LogicalPredicate, Predicate, Scalar, TextPredicate},
};
use std::cmp::Ordering;

/// More intervals than this from one filter are not worth pruning by.
const MAX_INTERVALS: usize = 256;

/// One edge of a half-open key interval: a span's missing start is
/// `NegInf`, its missing end `PosInf`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Edge {
    NegInf,
    At(Key),
    PosInf,
}
impl Ord for Edge {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::At(a), Self::At(b)) => compare_primary(a, b),
            (a, b) => a.rank().cmp(&b.rank()),
        }
    }
}
impl PartialOrd for Edge {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Edge {
    fn rank(&self) -> u8 {
        match self {
            Self::NegInf => 0,
            Self::At(_) => 1,
            Self::PosInf => 2,
        }
    }
}

/// `[start, end)`, never empty.
pub(super) type Interval = (Edge, Edge);

pub(super) fn interval(span: &KeySpan) -> Interval {
    (
        span.start.clone().map_or(Edge::NegInf, Edge::At),
        span.end.clone().map_or(Edge::PosInf, Edge::At),
    )
}
pub(super) fn span((start, end): Interval) -> KeySpan {
    let key = |edge| match edge {
        Edge::At(key) => Some(key),
        _ => None,
    };
    KeySpan {
        start: key(start),
        end: key(end),
    }
}
fn everything() -> Vec<Interval> {
    vec![(Edge::NegInf, Edge::PosInf)]
}
fn meet(a: &Interval, b: &Interval) -> Option<Interval> {
    let start = a.0.clone().max(b.0.clone());
    let end = a.1.clone().min(b.1.clone());
    (start < end).then_some((start, end))
}
/// Sorted, disjoint, non-adjacent intervals.
pub(super) fn normalize(mut set: Vec<Interval>) -> Vec<Interval> {
    set.retain(|(start, end)| start < end);
    set.sort();
    let mut out: Vec<Interval> = Vec::with_capacity(set.len());
    for (start, end) in set {
        match out.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.clone().max(end),
            _ => out.push((start, end)),
        }
    }
    out
}
pub(super) fn intersect(a: &[Interval], b: &[Interval]) -> Vec<Interval> {
    normalize(
        a.iter()
            .flat_map(|x| b.iter().filter_map(move |y| meet(x, y)))
            .collect(),
    )
}

/// The keys `filter` can match, as intervals over the key column: `eq`,
/// `lt`, `le`, `gt`, `ge` and `starts_with` on the key, combined by `and` and
/// `or`. Everything else, including `not`, keeps every key.
pub(super) fn key_bounds(filter: Option<&Predicate>, key: &str, ty: ColumnType) -> Vec<Interval> {
    let set = filter.map_or_else(everything, |p| bounds(p, key, ty));
    if set.len() > MAX_INTERVALS {
        everything()
    } else {
        set
    }
}
fn bounds(p: &Predicate, key: &str, ty: ColumnType) -> Vec<Interval> {
    match p {
        Predicate::Comparison(c) if c.column == key => match key_value(&c.value, ty) {
            Some(k) => {
                let at = Edge::At(k.clone());
                let one = |start, end| normalize(vec![(start, end)]);
                match c.op {
                    ComparisonOp::Eq => one(at, after(k)),
                    ComparisonOp::Ne => everything(),
                    ComparisonOp::Gt => one(after(k), Edge::PosInf),
                    ComparisonOp::Ge => one(at, Edge::PosInf),
                    ComparisonOp::Lt => one(Edge::NegInf, at),
                    ComparisonOp::Le => one(Edge::NegInf, after(k)),
                }
            }
            None => everything(),
        },
        Predicate::Text(TextPredicate::StartsWith { column, value })
            if column == key && ty == ColumnType::Utf8 =>
        {
            normalize(vec![(
                Edge::At(Key::Utf8(value.clone())),
                next_prefix(value).map_or(Edge::PosInf, |s| Edge::At(Key::Utf8(s))),
            )])
        }
        Predicate::Logical(LogicalPredicate::And { args }) => {
            args.iter().fold(everything(), |set, arg| {
                if set.is_empty() {
                    return set;
                }
                let next = intersect(&set, &bounds(arg, key, ty));
                if next.len() > MAX_INTERVALS { set } else { next }
            })
        }
        Predicate::Logical(LogicalPredicate::Or { args }) => {
            let mut all = Vec::new();
            for arg in args {
                all.extend(bounds(arg, key, ty));
                if all.len() > MAX_INTERVALS {
                    return everything();
                }
            }
            normalize(all)
        }
        _ => everything(),
    }
}
fn key_value(value: &Scalar, ty: ColumnType) -> Option<Key> {
    match (value, ty) {
        (Scalar::Int64(v), ColumnType::Int64) => Some(Key::Int64(*v)),
        (Scalar::Utf8(v), ColumnType::Utf8) => Some(Key::Utf8(v.clone())),
        _ => None,
    }
}
/// The smallest key above `k`.
fn after(k: Key) -> Edge {
    match k {
        Key::Int64(v) => v
            .checked_add(1)
            .map_or(Edge::PosInf, |v| Edge::At(Key::Int64(v))),
        Key::Utf8(mut s) => {
            s.push('\0');
            Edge::At(Key::Utf8(s))
        }
    }
}
/// The smallest string above every string that starts with `prefix`, `None`
/// when there is none (the prefix is empty or all `char::MAX`).
fn next_prefix(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let next = (u32::from(last) + 1..=u32::from(char::MAX)).find_map(char::from_u32);
        if let Some(next) = next {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

/// SearchRoute `Tiles`: every requested key is covered exactly once by the
/// spans that came back. Mutants `accept_span_gap` and `accept_overlap` drop
/// one half of the rule.
pub(super) fn tiles(requested: &[KeySpan], covered: &[KeySpan]) -> bool {
    let requested = normalize(requested.iter().map(interval).collect());
    let covered: Vec<Interval> = covered.iter().map(interval).collect();
    requested.iter().all(|r| {
        let mut pieces: Vec<Interval> = covered.iter().filter_map(|c| meet(c, r)).collect();
        pieces.sort();
        let mut cursor = r.0.clone();
        for (start, end) in pieces {
            match start.cmp(&cursor) {
                Ordering::Greater if !mutant("accept_span_gap") => return false,
                Ordering::Less if !mutant("accept_overlap") => return false,
                _ => {}
            }
            cursor = cursor.max(end);
        }
        cursor >= r.1 || mutant("accept_span_gap")
    })
}

/// Whether `key` lies in one of `spans`.
pub(super) fn contains<'a>(spans: impl IntoIterator<Item = &'a KeySpan>, key: &Key) -> bool {
    let at = Edge::At(key.clone());
    spans.into_iter().map(interval).any(|(s, e)| s <= at && at < e)
}
