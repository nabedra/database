//! Gateway rule 3 (contract-w2 2.4; plan section 4, step 5): merge each
//! ranking's lists over the shards (best first, then key; `l2` ascending),
//! dedup by key, fuse the lists truncated at `candidates`, rerank the global
//! top `rerank_candidates` by the fused score, then `limit`. Fusion is
//! `nabedra_vector::impact::fusion`.
use super::{Fail, coverage};
use crate::{
    oltp_replication::search_rpc::{Candidate, Covered, RowOut},
    protocol::{Key, RankOp},
};
use nabedra_vector::impact::fusion::{self, Order};
use std::{collections::HashMap, sync::Arc};

/// One shard's answer, as the worker sent it.
pub(crate) struct Answer {
    pub lists: Vec<Vec<Candidate>>,
    pub rows: Vec<RowOut>,
    pub covered: Vec<Covered>,
}

/// How the lists of one query become its result.
pub(crate) struct Shape {
    /// The order of each list.
    pub orders: Vec<Order>,
    /// `Some` fuses every list into one (`query.rank`); `None` keeps one
    /// result per list (`query.rank_many`).
    pub fusion: Option<fusion::Fusion>,
    /// The depth of every list.
    pub depth: usize,
    /// The rerank order and how many fused rows it takes.
    pub rerank: Option<(Order, usize)>,
    pub limit: usize,
}

impl Shape {
    pub(super) fn worker_depth(&self) -> usize {
        // The worker may return enough candidates for the final limit or
        // rerank pool. The gateway still merges each list at self.depth.
        let pool = self.rerank.map_or(0, |(_, pool)| pool);
        self.depth
            .max(self.limit)
            .max(pool)
            .min(nabedra_vector::types::MAX_LIMIT)
    }
}

pub(crate) fn order(op: RankOp) -> Order {
    match op {
        RankOp::L2 => Order::LowerFirst,
        _ => Order::HigherFirst,
    }
}

/// The order-preserving bytes of a key: the gateway's tie-break is the key
/// order of the table (`compare_primary`).
pub(crate) fn key_bytes(key: &Key) -> Arc<[u8]> {
    match key {
        Key::Int64(v) => {
            let mut b = vec![0u8];
            b.extend_from_slice(&((*v as u64) ^ (1 << 63)).to_be_bytes());
            b.into()
        }
        Key::Utf8(s) => {
            let mut b = Vec::with_capacity(s.len() + 1);
            b.push(1);
            b.extend_from_slice(s.as_bytes());
            b.into()
        }
    }
}

/// A result row: the worker's row and its `_score`.
pub(crate) struct Ranked<'a> {
    pub row: &'a RowOut,
    pub score: f32,
}

fn malformed() -> Fail {
    Fail::Final(super::unavailable("a search worker sent a malformed answer"))
}

type RowsByKey<'a> = HashMap<Arc<[u8]>, (&'a RowOut, Option<f32>)>;

/// The answers' rows by key, each with its rerank value, after checking every
/// candidate against its answer: a row inside the spans the worker covered,
/// finite scores, at most the worker's requested depth per list.
fn rows<'a>(answers: &'a [Answer], shape: &Shape) -> Result<RowsByKey<'a>, Fail> {
    let mut rows = HashMap::new();
    for answer in answers {
        if answer.lists.len() != shape.orders.len()
            || answer.lists.iter().any(|l| l.len() > shape.worker_depth())
        {
            return Err(malformed());
        }
        for c in answer.lists.iter().flatten() {
            let row = answer.rows.get(c.row as usize).ok_or_else(malformed)?;
            let rerank_ok = match (shape.rerank, c.rerank) {
                (Some(_), Some(r)) => r.is_finite(),
                (Some(_), None) => true,
                (None, r) => r.is_none(),
            };
            if !c.score.is_finite() || !rerank_ok {
                return Err(malformed());
            }
            if !coverage::contains(answer.covered.iter().map(|c| &c.span), &row.key) {
                return Err(super::stale("a search worker answered for a key it does not cover"));
            }
            rows.entry(key_bytes(&row.key)).or_insert((row, c.rerank));
        }
    }
    Ok(rows)
}

/// The result lists: one for `query.rank`, one per ranking for `query.rank_many`.
pub(crate) fn merge<'a>(answers: &'a [Answer], shape: &Shape) -> Result<Vec<Vec<Ranked<'a>>>, Fail> {
    let rows = rows(answers, shape)?;
    let merged: Vec<Vec<fusion::Candidate>> = shape
        .orders
        .iter()
        .enumerate()
        .map(|(i, order)| {
            let lists: Vec<Vec<fusion::Candidate>> = answers
                .iter()
                .map(|a| {
                    a.lists[i]
                        .iter()
                        .map(|c| fusion::Candidate {
                            key: key_bytes(&a.rows[c.row as usize].key),
                            score: c.score,
                        })
                        .collect()
                })
                .collect();
            fusion::merge(&lists, *order, shape.depth)
        })
        .collect();
    let take = shape.rerank.map_or(shape.limit, |(_, pool)| pool);
    let results: Vec<Vec<fusion::Candidate>> = match &shape.fusion {
        Some(f) => vec![fusion::fuse(&merged, f, take).map_err(|_| malformed())?],
        None => merged
            .into_iter()
            .map(|mut list| {
                list.truncate(take);
                list
            })
            .collect(),
    };
    Ok(results
        .into_iter()
        .map(|list| finish(list, &rows, shape))
        .collect())
}

/// Rerank the scored rows and append unrated rows in first-stage order.
fn finish<'a>(
    list: Vec<fusion::Candidate>,
    rows: &RowsByKey<'a>,
    shape: &Shape,
) -> Vec<Ranked<'a>> {
    let mut ranked = Vec::new();
    let mut unrated = Vec::new();
    for candidate in list {
        let Some(&(row, score)) = rows.get(&candidate.key) else { continue };
        match (shape.rerank, score) {
            (Some(_), Some(score)) => ranked.push((candidate.key, Ranked { row, score })),
            (Some(_), None) => unrated.push(Ranked { row, score: candidate.score }),
            (None, _) => ranked.push((candidate.key, Ranked { row, score: candidate.score })),
        }
    }
    if let Some((order, _)) = shape.rerank {
        ranked.sort_by(|(ka, a), (kb, b)| {
            let by = match order {
                Order::HigherFirst => b.score.total_cmp(&a.score),
                Order::LowerFirst => a.score.total_cmp(&b.score),
            };
            by.then_with(|| ka.cmp(kb))
        });
    }
    ranked.into_iter().map(|(_, row)| row).chain(unrated).take(shape.limit).collect()
}

/// A key order check the tests use: `key_bytes` keeps `compare_primary`.
#[cfg(test)]
pub(crate) fn same_order(a: &Key, b: &Key) -> bool {
    key_bytes(a).cmp(&key_bytes(b)) == crate::oltp::mvcc::store::compare_primary(a, b)
}
