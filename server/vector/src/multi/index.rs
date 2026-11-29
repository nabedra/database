//! The multi-vector index of one column: each row's MUVERA encoding (FDE) in dense indexes, which
//! choose candidates, and MaxSim over the raw tokens, which the caller computes at its own pin.
//!
//! The dense index takes at most [`MAX_DIM`] dimensions today, so the 10,240-d FDE is cut into
//! parts of at most [`PART_DIM`] coordinates, each a dense index of its own with a seed of its own.
//! The FDE dot product of a row is the sum over its parts, and a candidate is a row in the top of
//! any part. With a private `Config::internal_dim` in the dense index (contract-w2 Q14), `PART_DIM`
//! becomes [`FDE_DIM`] and there is one part. Every part gets the same pages and pins in the same
//! step, so the parts agree on positions like the columns of a table do.
//!
//! An FDE is derived data: checkpoints store it, and [`MultiIndex::identity`] names the encoding
//! (version, dimension, seed, and a digest of the encoding of a fixed probe), so a checkpoint made
//! with other hyperplanes, for example by another platform's `ln` and `cos`, is never loaded.

use std::path::PathBuf;
use std::sync::Arc;

use nabedra_rt::fs::Fs;

use super::{FDE_DIM, FDE_VERSION, MAX_TOKENS, Muvera, Tokens};
use crate::index::{Config, DirectionCodec, Filter, Index, Pin, Query, RangeStatus, ReadAt, Store};
use crate::runtime::Budget;
use crate::types::{
    Change, ColumnType, CommitTs, Error, Key, MAX_DIM, MAX_LIMIT, Op, Page, Pos, RangeId, Record,
    Result, Row, Schema,
};

/// Coordinates of one part.
pub const PART_DIM: usize = MAX_DIM;

/// A row of a multi-vector column: its tokens, row-major, and the filter columns.
#[derive(Clone, PartialEq, Debug)]
pub struct MultiRow {
    /// `None` is a null list: the row never ranks on this column.
    pub tokens: Option<Arc<[f32]>>,
    pub cols: Vec<crate::types::Value>,
}

#[derive(Clone, PartialEq, Debug)]
pub enum MultiChange {
    Row {
        key: Key,
        commit_ts: CommitTs,
        row: Option<MultiRow>,
    },
    Closed(CommitTs),
}

/// A candidate of the FDE ranking: the version a part scored. Its score is not a result: the caller
/// scores it with MaxSim from the raw tokens of the same version.
#[derive(Clone, PartialEq, Debug)]
pub struct Candidate {
    pub range: RangeId,
    pub key: Key,
    pub at: Pos,
    pub commit_ts: CommitTs,
}

/// The pins of every part, taken in one step.
#[derive(Clone)]
pub struct MultiPin(Vec<Pin>);

pub struct MultiIndex {
    dim: usize,
    seed: u64,
    muvera: Muvera,
    parts: Vec<Index<DirectionCodec>>,
}

/// The parts' ranges of coordinates.
fn spans() -> impl Iterator<Item = std::ops::Range<usize>> {
    (0..FDE_DIM)
        .step_by(PART_DIM)
        .map(|start| start..(start + PART_DIM).min(FDE_DIM))
}

impl MultiIndex {
    /// An empty index for tokens of `dim` dimensions. `dir` keeps one checkpoint per part.
    pub fn new(
        dim: usize,
        seed: u64,
        columns: Vec<ColumnType>,
        partition_by: Option<usize>,
        shards: usize,
        dir: Option<(Arc<dyn Fs>, PathBuf)>,
    ) -> Result<Self> {
        Self::make(dim, seed, columns, partition_by, shards, dir, false).map(|(index, _)| index)
    }

    /// Starts from the parts' checkpoints in `dir`. A damaged part takes its ranges out of service.
    pub fn recover(
        dim: usize,
        seed: u64,
        columns: Vec<ColumnType>,
        partition_by: Option<usize>,
        shards: usize,
        dir: (Arc<dyn Fs>, PathBuf),
    ) -> Result<(Self, Vec<crate::index::Damage>)> {
        Self::make(dim, seed, columns, partition_by, shards, Some(dir), true)
    }

    fn make(
        dim: usize,
        seed: u64,
        columns: Vec<ColumnType>,
        partition_by: Option<usize>,
        shards: usize,
        dir: Option<(Arc<dyn Fs>, PathBuf)>,
        recover: bool,
    ) -> Result<(Self, Vec<crate::index::Damage>)> {
        let muvera = Muvera::new(dim, seed)?;
        let mut parts = Vec::new();
        let mut damage = Vec::new();
        for (i, span) in spans().enumerate() {
            let schema = Schema {
                dim: span.len(),
                columns: columns.clone(),
                partition_by,
            };
            let codec = DirectionCodec::new(span.len(), part_seed(seed, i))?;
            let store = dir
                .as_ref()
                .map(|(fs, path)| Store::new(fs.clone(), path.join(format!("part-{i}"))));
            let cfg = Config::new(schema, shards);
            match (store, recover) {
                (Some(store), true) => {
                    let (part, found) = Index::recover(cfg, codec, store)?;
                    damage.extend(found);
                    parts.push(part);
                }
                (store, _) => parts.push(Index::new(cfg, codec, store)?),
            }
        }
        let index = MultiIndex {
            dim,
            seed,
            muvera,
            parts,
        };
        Ok((index, damage))
    }

    pub fn dim(&self) -> usize {
        self.dim
    }

    /// Names the encoding: a checkpoint, a peer copy or a replica of another identity is not used.
    pub fn identity(&self) -> String {
        identity_of(&self.muvera, self.dim, self.seed)
    }

    /// The FDE of a row's tokens, `None` for a null or empty list or tokens that do not fit.
    fn fde(&self, tokens: &[f32]) -> Result<Option<Vec<f32>>> {
        let tokens = Tokens::new(self.dim, tokens).map_err(|_| bad_row())?;
        self.muvera.document(tokens)
    }

    /// The rows of each part for the rows of the column.
    fn split(&self, row: Option<&MultiRow>) -> Result<Vec<Option<Row>>> {
        let Some(row) = row else {
            return Ok(vec![None; self.parts.len()]);
        };
        let fde = match &row.tokens {
            Some(t) => self.fde(t)?,
            None => None,
        };
        let part = |span: std::ops::Range<usize>| {
            Some(Row {
                vec: fde.as_ref().map(|f| Arc::from(&f[span])),
                cols: row.cols.clone(),
                image: Arc::from(&[][..]),
            })
        };
        Ok(spans().map(part).collect())
    }

    fn pages(&self, after: Pos, through: Pos, records: &[(Pos, MultiChange)]) -> Result<Vec<Page>> {
        let mut pages: Vec<Page> = (0..self.parts.len())
            .map(|_| Page {
                after,
                through,
                records: Vec::with_capacity(records.len()),
            })
            .collect();
        for (at, change) in records {
            let rows = match change {
                MultiChange::Closed(ts) => {
                    for p in &mut pages {
                        p.records.push(Record {
                            at: *at,
                            change: Change::Closed(*ts),
                        });
                    }
                    continue;
                }
                MultiChange::Row { row, .. } => self.split(row.as_ref())?,
            };
            let MultiChange::Row { key, commit_ts, .. } = change else {
                continue;
            };
            for (p, row) in pages.iter_mut().zip(rows) {
                p.records.push(Record {
                    at: *at,
                    change: Change::Row {
                        key: key.clone(),
                        commit_ts: *commit_ts,
                        row,
                    },
                });
            }
        }
        Ok(pages)
    }

    // ----- Ranges: the same steps as the dense index, on every part.

    pub fn status(&self, id: RangeId) -> Result<RangeStatus> {
        let mut parts = self.parts.iter().map(|p| p.status(id));
        let mut status = parts.next().ok_or(Error::Internal("no part"))??;
        for s in parts {
            let s = s?;
            status.serving &= s.serving;
            status.applied = status.applied.min(s.applied);
            status.delivered = status.delivered.min(s.delivered);
            status.low = status.low.max(s.low);
            status.bound = status.bound.max(s.bound);
            status.closed = status.closed.min(s.closed);
            status.damage = status.damage.or(s.damage);
        }
        Ok(status)
    }

    pub fn begin_load(&mut self, id: RangeId, at: Pos, bound: CommitTs) -> Result<()> {
        self.parts
            .iter_mut()
            .try_for_each(|p| p.begin_load(id, at, bound))
    }

    pub fn load_rows(&mut self, id: RangeId, rows: &[(Key, CommitTs, MultiRow)]) -> Result<()> {
        let mut per_part: Vec<Vec<(Key, CommitTs, Row)>> = vec![Vec::new(); self.parts.len()];
        for (key, ts, row) in rows {
            for (out, part_row) in per_part.iter_mut().zip(self.split(Some(row))?) {
                if let Some(r) = part_row {
                    out.push((key.clone(), *ts, r));
                }
            }
        }
        for (part, rows) in self.parts.iter_mut().zip(per_part) {
            load_all(part, id, &rows)?;
        }
        Ok(())
    }

    pub fn finish_load(&mut self, id: RangeId) -> Result<()> {
        self.parts.iter_mut().try_for_each(|p| {
            p.run();
            p.finish_load(id)
        })
    }

    pub fn caught_up(&mut self, id: RangeId, barrier: Pos) -> Result<()> {
        self.parts
            .iter_mut()
            .try_for_each(|p| p.caught_up(id, barrier))
    }

    /// Applies the changes `(after, through]` to every part and returns the position all reached.
    pub fn apply(
        &mut self,
        id: RangeId,
        after: Pos,
        through: Pos,
        records: &[(Pos, MultiChange)],
    ) -> Result<Pos> {
        let pages = self.pages(after, through, records)?;
        let mut taken = Pos::MAX;
        for (part, page) in self.parts.iter_mut().zip(pages) {
            taken = taken.min(apply_all(part, id, page)?);
        }
        Ok(taken)
    }

    pub fn advance_low(&mut self, id: RangeId, low: Pos) -> Result<()> {
        self.parts
            .iter_mut()
            .try_for_each(|p| p.advance_low(id, low))
    }

    pub fn drop_range(&mut self, id: RangeId) -> Result<()> {
        self.parts.iter_mut().try_for_each(|p| p.drop_range(id))
    }

    /// Pins every part in one step.
    pub fn pin(
        &mut self,
        ranges: &[(RangeId, ReadAt)],
        filter: Option<&Filter>,
    ) -> Result<MultiPin> {
        let pins = self.parts.iter_mut().map(|p| p.pin(ranges, filter));
        Ok(MultiPin(pins.collect::<Result<_>>()?))
    }

    pub fn maintain(&mut self, parts: usize) -> bool {
        self.parts
            .iter_mut()
            .fold(false, |done, p| p.maintain(parts) || done)
    }

    pub fn checkpoint(&mut self) -> Result<()> {
        self.parts.iter_mut().try_for_each(Index::checkpoint)
    }

    /// The versions of the best `n` rows of each part by FDE dot product, each version once.
    pub fn candidates(
        &self,
        pin: &MultiPin,
        query: Tokens<'_>,
        n: usize,
        filter: Option<&Filter>,
        recall: f64,
        budget: Budget,
    ) -> Result<Vec<Candidate>> {
        if query.len() > MAX_TOKENS {
            return Err(Error::InvalidQuery("too many vectors in the list"));
        }
        let fde = self.muvera.query(query)?;
        let mut out: Vec<Candidate> = Vec::new();
        for ((part, pin), span) in self.parts.iter().zip(&pin.0).zip(spans()) {
            let q = Query {
                op: Op::Dot,
                vec: fde[span].to_vec(),
                limit: n.clamp(1, MAX_LIMIT),
                filter: filter.cloned(),
                exact: false,
                recall,
            };
            for hit in part.search_within(pin, &q, budget)? {
                out.push(Candidate {
                    range: hit.range,
                    key: hit.key,
                    at: hit.at,
                    commit_ts: hit.commit_ts,
                });
            }
        }
        out.sort_by(|a, b| (a.range, &a.key).cmp(&(b.range, &b.key)));
        out.dedup_by(|a, b| a.range == b.range && a.key == b.key);
        Ok(out)
    }
}

/// [`MultiIndex::identity`] of an index of these tokens and seed.
pub fn encoding_identity(dim: usize, seed: u64) -> Result<String> {
    Ok(identity_of(&Muvera::new(dim, seed)?, dim, seed))
}

/// The version, the shape, the seed, and a digest of the FDE of a fixed probe, which differs
/// where the hyperplanes do (VEC-BUG-fde-planes-use-platform-libm).
fn identity_of(muvera: &Muvera, dim: usize, seed: u64) -> String {
    let probe: Vec<f32> = (0..dim * 3)
        .map(|i| ((i * 7919 % 211) as f32 - 105.0) / 64.0)
        .collect();
    let digest = Tokens::new(dim, &probe)
        .and_then(|t| muvera.document(t))
        .ok()
        .flatten()
        .map_or(0, |fde| {
            fnv(fde.iter().flat_map(|x| x.to_bits().to_le_bytes()))
        });
    format!("muvera/{FDE_VERSION}/{dim}/{seed}/{digest:016x}/parts-{PART_DIM}")
}

fn part_seed(seed: u64, part: usize) -> u64 {
    seed ^ (part as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

fn fnv(bytes: impl Iterator<Item = u8>) -> u64 {
    bytes.fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn bad_row() -> Error {
    Error::InvalidFeed("a vector list does not fit the column")
}

/// Applies a whole page to a dense index: a page the cores could take only in part is taken in
/// steps, each after the cores finished the last one. The position it reached comes back.
pub(crate) fn apply_all<C: crate::index::Codec>(
    index: &mut Index<C>,
    id: RangeId,
    mut page: Page,
) -> Result<Pos> {
    // Each step takes at least one position, so this many steps take any page.
    for _ in 0..=page.records.len() {
        let taken = match index.apply(id, &page) {
            Ok(taken) => taken,
            Err(Error::Busy) => page.after,
            Err(e) => return Err(e),
        };
        index.run();
        if taken >= page.through {
            return Ok(index.status(id)?.applied);
        }
        page.records.retain(|r| r.at > taken);
        page.after = taken;
    }
    Err(Error::Busy)
}

/// Loads snapshot rows into a dense index, in steps when its cores are busy.
pub(crate) fn load_all<C: crate::index::Codec>(
    index: &mut Index<C>,
    id: RangeId,
    rows: &[(Key, CommitTs, Row)],
) -> Result<()> {
    for chunk in rows.chunks(1024) {
        match index.load_rows(id, chunk) {
            Err(Error::Busy) => {
                index.run();
                index.load_rows(id, chunk)?;
            }
            other => other?,
        }
        index.run();
    }
    Ok(())
}
