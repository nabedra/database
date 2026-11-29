//! The search worker's table index (owner: W, contract-w2 2.8): one [`TableIndex`] per assigned
//! table composes the dense, impact and multi-vector indexes of its columns over the ranges it
//! holds, applies feed pages, pins every column in one step and answers [`TableQuery`]s. Pure: no
//! I/O except through `nabedra-rt` `Fs`, no serde. Specs: `specs/vector/{latest,snapshot,route,
//! assign,lifecycle}` (worker side) and `LocalIndex`, whose rules each column index keeps.
//!
//! Beside the column indexes the table keeps its own row map: per range and key the versions the
//! feed delivered, with the whole row (filter columns, vectors, texts and the row image). It is
//! what a pin reads its selected columns, rerank vectors and exact multi-vector scores from, and it
//! checks every hit of a column index: the version a column scored must be the one the row map
//! shows at the pin, so all rankings of a query see one read point. A version stays while a cut
//! that is retained, or a pin, may see it; the bound of a range is the newest timestamp that
//! superseded a version it dropped, or the largest of an installed snapshot (DB-8).
//!
//! A range is `Loading` while a snapshot is installed (the old generation was dropped first, Q8),
//! `CatchingUp` until it applied a barrier taken after the install or recovery, then `Serving`. A
//! column added later is `syncing` on every range until the range is installed again
//! (IndexLifecycle `StartSync`/`FinishSync`). Every install, drop or re-tag makes a new
//! generation, and pins of an older one fail.

mod manifest;
mod mutant;
#[cfg(test)]
mod tests;

pub use manifest::RangeTag;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Weak};

use nabedra_rt::fs::Fs;

use crate::impact::{self, ImpactIndex, RamStore};
use crate::index::{self, Damage, DirectionCodec, Filter, Index, RangeStatus, ReadAt, Store};
use crate::multi::index::{
    MultiChange, MultiIndex, MultiPin, MultiRow, apply_all, encoding_identity, load_all,
};
use crate::multi::{MaxSim, Tokens};
use crate::runtime::{Budget, Meter, Usage};
use crate::types::{
    Change, ColumnType, CommitTs, Error, Key, MAX_LIMIT, Op, Page, Pos, RangeId, Record, Result,
    Row, Schema, Value,
};
use mutant::mutant;

/// Superseded versions stay this long for `snapshot` queries (plan section 4).
pub const RETAIN_MS: u64 = 10_000;
/// The reason of a refusal for a column the range's applied search schema does not serve (DB-9).
pub const NOT_SERVED: &str = "the column is not served by the range's search schema";

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    /// Cores of each dense index.
    pub shards: usize,
    pub retain_ms: u64,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        WorkerConfig {
            shards: 1,
            retain_ms: RETAIN_MS,
        }
    }
}

#[derive(Clone, PartialEq, Debug)]
pub struct TableSpec {
    pub table_id: u128,
    /// The filter columns, in the order of a row's `cols`.
    pub filter_columns: Vec<(String, ColumnType)>,
    pub partition_by: Option<usize>,
    pub columns: Vec<ColumnSpec>,
}

/// One search column incarnation. Ids are never reused.
#[derive(Clone, PartialEq, Debug)]
pub enum ColumnSpec {
    Dense { id: u16, dim: usize, seed: u64 },
    Sparse { id: u16 },
    Text { id: u16, language: String },
    Multi { id: u16, dim: usize, seed: u64 },
}

impl ColumnSpec {
    pub fn id(&self) -> u16 {
        match self {
            ColumnSpec::Dense { id, .. }
            | ColumnSpec::Sparse { id }
            | ColumnSpec::Text { id, .. }
            | ColumnSpec::Multi { id, .. } => *id,
        }
    }
}

/// The changes of one log index of a range.
#[derive(Clone, PartialEq, Debug)]
pub struct FeedEntry {
    pub at: Pos,
    pub term: u64,
    pub changes: Vec<FeedChange>,
}

#[derive(Clone, PartialEq, Debug)]
pub enum FeedChange {
    /// `None` deletes the key.
    Row {
        key: Key,
        commit_ts: CommitTs,
        row: Option<FeedRow>,
    },
    Closed {
        ts: CommitTs,
        unix_ms: u64,
    },
    /// The range's search schema from here on: the published vector columns and full-text columns.
    Schema {
        epoch: u64,
        serving: Vec<u16>,
        text: Vec<u16>,
        fenced: Vec<u16>,
    },
}

/// `(column, indices, weights)` of a sparse vector, indices strictly ascending.
pub type SparseColumn = (u16, Arc<[u32]>, Arc<[f32]>);
pub type SparseRef<'a> = (&'a Arc<[u32]>, &'a Arc<[f32]>);

/// A whole row as the feed carries it.
#[derive(Clone, PartialEq, Debug, Default)]
pub struct FeedRow {
    pub cols: Vec<Value>,
    pub texts: Vec<(u16, Arc<str>)>,
    pub dense: Vec<(u16, Arc<[f32]>)>,
    pub sparse: Vec<SparseColumn>,
    /// `(column, tokens, values)`, row-major.
    pub multi: Vec<(u16, usize, Arc<[f32]>)>,
    /// The canonical row JSON.
    pub image: Arc<[u8]>,
}

impl FeedRow {
    pub fn dense(&self, id: u16) -> Option<&Arc<[f32]>> {
        self.dense.iter().find(|(c, _)| *c == id).map(|(_, v)| v)
    }
    pub fn text(&self, id: u16) -> Option<&Arc<str>> {
        self.texts.iter().find(|(c, _)| *c == id).map(|(_, t)| t)
    }
    pub fn sparse(&self, id: u16) -> Option<SparseRef<'_>> {
        self.sparse
            .iter()
            .find(|(c, ..)| *c == id)
            .map(|(_, i, w)| (i, w))
    }
    pub fn multi(&self, id: u16) -> Option<&Arc<[f32]>> {
        self.multi.iter().find(|(c, ..)| *c == id).map(|(.., v)| v)
    }

    /// The bytes the row holds, for budgets and reports.
    pub fn bytes(&self) -> u64 {
        let value = |v: &Value| match v {
            Value::Text(t) => t.len() + 16,
            Value::Tags(t) => t.iter().map(|t| t.len() + 16).sum::<usize>() + 16,
            _ => 16,
        };
        let n = self.cols.iter().map(value).sum::<usize>()
            + self.texts.iter().map(|(_, t)| t.len() + 24).sum::<usize>()
            + self
                .dense
                .iter()
                .map(|(_, v)| v.len() * 4 + 24)
                .sum::<usize>()
            + (self.sparse.iter())
                .map(|(_, i, w)| (i.len() + w.len()) * 4 + 40)
                .sum::<usize>()
            + self
                .multi
                .iter()
                .map(|(.., v)| v.len() * 4 + 32)
                .sum::<usize>()
            + self.image.len()
            + 128;
        n as u64
    }
}

/// A key span of a range in key bytes: start inclusive, end exclusive, `None` unbounded.
pub type KeySpanBytes = (Option<Key>, Option<Key>);

pub fn in_span(span: &KeySpanBytes, key: &[u8]) -> bool {
    span.0.as_ref().is_none_or(|s| **s <= *key) && span.1.as_ref().is_none_or(|e| *key < **e)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RankOp {
    Cosine,
    Dot,
    L2,
    /// BM25 of a text.
    Match,
}

#[derive(Clone, PartialEq, Debug)]
pub enum Probe {
    Dense(Vec<f32>),
    Sparse {
        indices: Vec<u32>,
        weights: Vec<f32>,
    },
    /// Row-major tokens of the column's dimension.
    Tokens(Vec<f32>),
    Text(String),
}

#[derive(Clone, PartialEq, Debug)]
pub struct Ranking {
    pub column: u16,
    pub op: RankOp,
    pub probe: Probe,
    /// Table-wide BM25 counts, for `match`.
    pub stats: Option<impact::Stats>,
}

#[derive(Clone, PartialEq, Debug)]
pub struct TableQuery {
    pub rankings: Vec<Ranking>,
    pub limit: usize,
    /// Rows per list: the gateway fuses lists truncated here.
    pub candidates: usize,
    pub recall: f64,
    pub exact: bool,
    pub filter: Option<Filter>,
    /// Scored for every row of every list, at the same pin.
    pub rerank: Option<Ranking>,
}

/// One row of a list: its place in [`TableResult::rows`].
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct Scored {
    pub row: usize,
    pub score: f32,
    pub rerank: Option<f32>,
}

#[derive(Clone, PartialEq, Debug)]
pub struct HitRow {
    pub range: RangeId,
    pub key: Key,
    pub at: Pos,
    pub commit_ts: CommitTs,
    pub row: Arc<FeedRow>,
}

#[derive(Clone, PartialEq, Debug)]
pub struct TableResult {
    /// One list per ranking, best first, then by key.
    pub lists: Vec<Vec<Scored>>,
    pub rows: Vec<HitRow>,
    pub usage: Usage,
}

/// What a pin covers.
#[derive(Clone, Debug)]
pub struct PinRequest<'a> {
    pub reads: &'a [(RangeId, ReadAt)],
    pub filter: Option<&'a Filter>,
    /// The columns the query ranks or reranks on.
    pub columns: &'a [u16],
    /// An exact query scores multi-vector columns from the row map and pins no FDE.
    pub exact: bool,
}

/// The state of a range, for the process layer and reports.
#[derive(Clone, PartialEq, Debug)]
pub struct TableRangeStatus {
    pub serving: bool,
    pub loading: bool,
    pub damage: Option<String>,
    pub applied: Pos,
    pub term: u64,
    pub low: Pos,
    pub bound: CommitTs,
    pub floor: Option<(CommitTs, u64)>,
    pub generation: u64,
    pub schema_epoch: u64,
    pub syncing: Vec<u16>,
    pub tag: RangeTag,
    /// A re-tagged split child: it tails from its chain start (`TailFrom::Start`).
    pub from_start: bool,
}

#[derive(Clone, PartialEq, Debug)]
enum Service {
    Loading(Pos),
    CatchingUp,
    Serving,
    Out(String),
}

#[derive(Clone, PartialEq, Debug)]
struct Version {
    at: Pos,
    ts: CommitTs,
    row: Option<Arc<FeedRow>>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Point {
    pos: Pos,
    cut: CommitTs,
}

#[derive(Clone, Debug, Default)]
struct RangeSchema {
    epoch: u64,
    serving: Vec<u16>,
    text: Vec<u16>,
    fenced: Vec<u16>,
}

#[derive(Clone, Debug)]
struct Range {
    generation: u64,
    service: Service,
    term: u64,
    /// The row map applied up to here.
    pos: Pos,
    low: Pos,
    bound: CommitTs,
    keys: BTreeMap<Key, Vec<Version>>,
    /// Versions that superseded another one, in log order.
    touches: VecDeque<(Pos, CommitTs, Key)>,
    closed: Option<(CommitTs, u64)>,
    schema: RangeSchema,
    syncing: BTreeSet<u16>,
    /// `(now_ms, pos)` of applies, for retention by time.
    history: VecDeque<(u64, Pos)>,
    tag: RangeTag,
    from_start: bool,
    bytes: u64,
}

impl Range {
    fn new(generation: u64, service: Service, bound: CommitTs) -> Range {
        Range {
            generation,
            service,
            term: 0,
            pos: 0,
            low: 0,
            bound,
            keys: BTreeMap::new(),
            touches: VecDeque::new(),
            closed: None,
            schema: RangeSchema::default(),
            syncing: BTreeSet::new(),
            history: VecDeque::new(),
            tag: RangeTag::default(),
            from_start: false,
            bytes: 0,
        }
    }

    /// The version of a key that a read point sees.
    fn visible(&self, key: &[u8], p: Point) -> Option<&Version> {
        let all = mutant("expose_prepared");
        let sees = |v: &&Version| (v.at <= p.pos || all) && v.ts <= p.cut;
        self.keys.get(key)?.iter().rev().find(sees)
    }

    fn insert(&mut self, key: &Key, at: Pos, ts: CommitTs, row: Option<FeedRow>) -> Result<()> {
        let versions = match (self.keys.get_mut(key), &row) {
            (None, None) => return Ok(()),
            (Some(v), _) => v,
            (None, Some(_)) => self.keys.entry(key.clone()).or_default(),
        };
        if versions.last().is_some_and(|v| v.ts >= ts || v.at >= at) {
            return Err(Error::InvalidFeed("a key's versions are out of order"));
        }
        self.bytes =
            (self.bytes).saturating_add(row.as_ref().map_or(32, FeedRow::bytes) + key.len() as u64);
        versions.push(Version {
            at,
            ts,
            row: row.map(Arc::new),
        });
        if versions.len() > 1 {
            self.touches.push_back((at, ts, key.clone()));
        }
        Ok(())
    }
}

/// The index of one search column.
enum Column {
    Dense(Box<Index<DirectionCodec>>),
    Impact(Box<ImpactIndex<RamStore>>),
    Multi(Box<MultiIndex>),
}

enum ColumnPin {
    Dense(index::Pin),
    Impact(impact::Pin),
    Multi(MultiPin),
}

struct PinInner {
    points: BTreeMap<RangeId, (u64, Point)>,
    columns: BTreeMap<u16, ColumnPin>,
}

/// A read point per range and a pin of every column index the query uses, fixed in one step.
#[derive(Clone)]
pub struct TablePin(Arc<PinInner>);

impl TablePin {
    /// The position each range is read at.
    pub fn positions(&self) -> Vec<(RangeId, Pos)> {
        self.0
            .points
            .iter()
            .map(|(r, (_, p))| (*r, p.pos))
            .collect()
    }
}

pub struct TableIndex {
    spec: TableSpec,
    cfg: WorkerConfig,
    columns: BTreeMap<u16, (ColumnSpec, Column)>,
    ranges: BTreeMap<RangeId, Range>,
    pins: Vec<Weak<PinInner>>,
    dir: Option<(Arc<dyn Fs>, PathBuf)>,
    next_generation: u64,
    /// The largest assignment epoch of this table the worker dropped (SearchAssign `RecvDrop`).
    dropped_epoch: u64,
}

fn column_types(spec: &TableSpec) -> Vec<ColumnType> {
    spec.filter_columns.iter().map(|(_, t)| *t).collect()
}

fn fits(spec: &TableSpec, row: &FeedRow) -> bool {
    row.cols.len() == spec.filter_columns.len()
        && row
            .cols
            .iter()
            .zip(&spec.filter_columns)
            .all(|(v, (_, t))| v.kind() == *t)
}

impl TableIndex {
    pub fn new(
        spec: TableSpec,
        cfg: WorkerConfig,
        dir: Option<(Arc<dyn Fs>, PathBuf)>,
    ) -> Result<Self> {
        let mut table = TableIndex {
            spec: TableSpec {
                columns: Vec::new(),
                ..spec.clone()
            },
            cfg,
            columns: BTreeMap::new(),
            ranges: BTreeMap::new(),
            pins: Vec::new(),
            dir,
            next_generation: 0,
            dropped_epoch: 0,
        };
        for col in spec.columns {
            table.add_column(col)?;
        }
        Ok(table)
    }

    pub fn spec(&self) -> &TableSpec {
        &self.spec
    }

    fn column_dir(&self, col: &ColumnSpec) -> Option<(Arc<dyn Fs>, PathBuf)> {
        let (fs, dir) = self.dir.as_ref()?;
        let name = format!(
            "col-{}-{:016x}",
            col.id(),
            manifest::digest(&self.identity_of(col))
        );
        Some((fs.clone(), dir.join(name)))
    }

    fn make_column(&self, col: &ColumnSpec, recover: bool) -> Result<(Column, Vec<Damage>)> {
        let types = column_types(&self.spec);
        let dir = self.column_dir(col);
        let shards = self.cfg.shards;
        Ok(match col {
            ColumnSpec::Dense { dim, seed, .. } => {
                let schema = Schema {
                    dim: *dim,
                    columns: types,
                    partition_by: self.spec.partition_by,
                };
                let cfg = index::Config::new(schema, shards);
                let codec = DirectionCodec::new(*dim, *seed)?;
                let store = dir.map(|(fs, d)| Store::new(fs, d));
                match (store, recover) {
                    (Some(store), true) => {
                        let (i, damage) = Index::recover(cfg, codec, store)?;
                        (Column::Dense(Box::new(i)), damage)
                    }
                    (store, _) => (
                        Column::Dense(Box::new(Index::new(cfg, codec, store)?)),
                        Vec::new(),
                    ),
                }
            }
            ColumnSpec::Sparse { .. } | ColumnSpec::Text { .. } => {
                let kind = match col {
                    ColumnSpec::Text { language, .. } => impact::Kind::Text(language.clone()),
                    _ => impact::Kind::Sparse,
                };
                let cfg = impact::Config::new(kind, types);
                let ck = dir.map(|(fs, d)| impact::Checkpoints::new(fs, d));
                match (ck, recover) {
                    (Some(ck), true) => {
                        let (i, damage) = ImpactIndex::recover(cfg, RamStore::default(), ck)?;
                        (Column::Impact(Box::new(i)), damage)
                    }
                    (ck, _) => {
                        let i = ImpactIndex::new(cfg, RamStore::default(), ck)?;
                        (Column::Impact(Box::new(i)), Vec::new())
                    }
                }
            }
            ColumnSpec::Multi { dim, seed, .. } => {
                let by = self.spec.partition_by;
                match (dir, recover) {
                    (Some(dir), true) => {
                        let (i, damage) = MultiIndex::recover(*dim, *seed, types, by, shards, dir)?;
                        (Column::Multi(Box::new(i)), damage)
                    }
                    (dir, _) => {
                        let i = MultiIndex::new(*dim, *seed, types, by, shards, dir)?;
                        (Column::Multi(Box::new(i)), Vec::new())
                    }
                }
            }
        })
    }

    /// The identity of a column incarnation: its id, kind, dimensions, codec and its seed, the
    /// analyzer's format, the FDE's encoding. A checkpoint of another identity is never used.
    fn identity_of(&self, col: &ColumnSpec) -> String {
        match col {
            ColumnSpec::Dense { id, dim, seed } => format!("dense/{id}/{dim}/direction/{seed}"),
            ColumnSpec::Sparse { id } => format!("sparse/{id}"),
            ColumnSpec::Text { id, language } => match crate::text::Analyzer::new(language) {
                Ok(a) => format!("text/{id}/{}", a.format()),
                Err(_) => format!("text/{id}/invalid"),
            },
            ColumnSpec::Multi { id, dim, seed } => match self.columns.get(id) {
                Some((_, Column::Multi(m))) => format!("multi/{id}/{}", m.identity()),
                _ => match encoding_identity(*dim, *seed) {
                    Ok(identity) => format!("multi/{id}/{identity}"),
                    Err(_) => format!("multi/{id}/invalid"),
                },
            },
        }
    }

    /// Adds a column incarnation. Every range holds it as `syncing` until it is installed again.
    pub fn add_column(&mut self, col: ColumnSpec) -> Result<()> {
        let id = col.id();
        if self.columns.contains_key(&id) {
            return Err(Error::InvalidQuery("the column exists"));
        }
        let (column, _) = self.make_column(&col, false)?;
        for r in self.ranges.values_mut() {
            r.syncing.insert(id);
        }
        self.spec.columns.push(col.clone());
        self.columns.insert(id, (col, column));
        Ok(())
    }

    pub fn drop_column(&mut self, id: u16) -> Result<()> {
        self.columns
            .remove(&id)
            .ok_or(Error::InvalidQuery("no such column"))?;
        self.spec.columns.retain(|c| c.id() != id);
        for r in self.ranges.values_mut() {
            r.syncing.remove(&id);
        }
        Ok(())
    }

    // ----- Ranges.

    fn range(&self, id: RangeId) -> Result<&Range> {
        let r = self.ranges.get(&id).ok_or(Error::NotHeld(id))?;
        match &r.service {
            Service::Out(reason) => Err(Error::OutOfService {
                range: id,
                reason: reason.clone(),
            }),
            _ => Ok(r),
        }
    }

    fn range_mut(&mut self, id: RangeId) -> Result<&mut Range> {
        self.range(id)?;
        self.ranges.get_mut(&id).ok_or(Error::NotHeld(id))
    }

    pub fn ranges(&self) -> Vec<RangeId> {
        self.ranges.keys().copied().collect()
    }

    /// The columns that hold a range: every column but the syncing ones.
    fn holding(&self, id: RangeId) -> Vec<u16> {
        let syncing = self.ranges.get(&id).map(|r| &r.syncing);
        (self.columns.keys())
            .filter(|c| syncing.is_none_or(|s| !s.contains(c)))
            .copied()
            .collect()
    }

    fn column_status(&self, c: u16, id: RangeId) -> Result<RangeStatus> {
        match self.columns.get(&c).map(|(_, col)| col) {
            Some(Column::Dense(i)) => i.status(id),
            Some(Column::Impact(i)) => i.status(id),
            Some(Column::Multi(i)) => i.status(id),
            None => Err(Error::Internal("no such column")),
        }
    }

    /// The position every column and the row map of a range applied.
    pub fn applied(&self, id: RangeId) -> Result<Pos> {
        let r = self.range(id)?;
        if let Service::Loading(at) = r.service
            && mutant("position_before_install")
        {
            return Ok(at);
        }
        let mut pos = r.pos;
        for c in self.holding(id) {
            pos = pos.min(self.column_status(c, id)?.applied);
        }
        Ok(pos)
    }

    /// The newest closed timestamp of the range, once every column holds it.
    pub fn floor(&self, id: RangeId) -> Option<(CommitTs, u64)> {
        let r = self.range(id).ok()?;
        let (ts, ms) = r.closed?;
        let all = (self.holding(id).into_iter()).all(|c| {
            self.column_status(c, id)
                .is_ok_and(|s| s.closed >= ts && s.applied >= r.pos)
        });
        all.then_some((ts, ms))
    }

    /// The oldest servable cut (DB-8).
    pub fn bound(&self, id: RangeId) -> CommitTs {
        let Ok(r) = self.range(id) else {
            return CommitTs::MAX;
        };
        (self.holding(id).into_iter())
            .filter_map(|c| self.column_status(c, id).ok())
            .fold(r.bound, |b, s| b.max(s.bound))
    }

    /// The published columns of the range's applied search schema.
    pub fn serving(&self, id: RangeId) -> &[u16] {
        self.ranges.get(&id).map_or(&[], |r| &r.schema.serving)
    }

    /// The columns named by a catch-up barrier for this range, from its applied search schema.
    pub fn catch_up_columns(&self, id: RangeId) -> Vec<u16> {
        self.ranges
            .get(&id)
            .map(|r| r.schema.fenced.clone())
            .unwrap_or_default()
    }

    pub fn status(&self, id: RangeId) -> Result<TableRangeStatus> {
        let r = self.ranges.get(&id).ok_or(Error::NotHeld(id))?;
        let damage = match &r.service {
            Service::Out(reason) => Some(reason.clone()),
            _ => None,
        };
        Ok(TableRangeStatus {
            serving: r.service == Service::Serving,
            loading: matches!(r.service, Service::Loading(_)),
            applied: self.applied(id).unwrap_or(0),
            term: r.term,
            low: r.low,
            bound: self.bound(id),
            floor: self.floor(id),
            generation: r.generation,
            schema_epoch: r.schema.epoch,
            syncing: r.syncing.iter().copied().collect(),
            tag: r.tag.clone(),
            from_start: r.from_start,
            damage,
        })
    }

    /// Bytes the row maps hold.
    pub fn memory_used(&self) -> u64 {
        self.ranges
            .values()
            .fold(0, |n, r| n.saturating_add(r.bytes))
    }

    pub fn set_tag(&mut self, id: RangeId, tag: RangeTag) -> Result<()> {
        self.range_mut(id)?.tag = tag;
        Ok(())
    }

    /// The search schema a snapshot install found.
    pub fn set_schema(
        &mut self,
        id: RangeId,
        epoch: u64,
        serving: Vec<u16>,
        text: Vec<u16>,
        fenced: Vec<u16>,
    ) -> Result<()> {
        let r = self.range_mut(id)?;
        if epoch >= r.schema.epoch {
            r.schema = RangeSchema {
                epoch,
                serving,
                text,
                fenced,
            };
        }
        Ok(())
    }

    pub fn dropped_epoch(&self) -> u64 {
        self.dropped_epoch
    }

    pub fn set_dropped_epoch(&mut self, epoch: u64) {
        self.dropped_epoch = self.dropped_epoch.max(epoch);
    }

    fn new_generation(&mut self) -> u64 {
        self.next_generation = self.next_generation.saturating_add(1);
        self.next_generation
    }

    /// Takes the range out of service: only another install brings it back.
    pub fn fail_range(&mut self, id: RangeId, reason: &str) {
        let generation = self.new_generation();
        if let Some(r) = self.ranges.get_mut(&id) {
            *r = Range {
                tag: r.tag.clone(),
                ..Range::new(generation, Service::Out(reason.to_owned()), 0)
            };
        }
        let _ = self.forget(id);
        for (_, col) in self.columns.values_mut() {
            let _ = match col {
                Column::Dense(i) => i.drop_range(id),
                Column::Impact(i) => i.drop_range(id),
                Column::Multi(i) => i.drop_range(id),
            };
        }
    }

    /// `DropRange`: the range moved away. Its rows go at once, in the manifest first, and pins of
    /// it fail.
    pub fn drop_range(&mut self, id: RangeId) -> Result<()> {
        self.forget(id)?;
        for (_, col) in self.columns.values_mut() {
            match col {
                Column::Dense(i) => i.drop_range(id)?,
                Column::Impact(i) => i.drop_range(id)?,
                Column::Multi(i) => i.drop_range(id)?,
            }
        }
        self.ranges.remove(&id);
        Ok(())
    }

    // ----- Install (SearchLatest `StartInstall`/`FinishInstall`, drop then load: Q8).

    /// Drops what is held of the range and starts a generation that a range snapshot at `at`
    /// fills. `bound` is the snapshot's (DB-8). The range serves nothing until `caught_up`.
    pub fn begin_install(&mut self, id: RangeId, at: Pos, bound: CommitTs) -> Result<()> {
        let tag = self
            .ranges
            .get(&id)
            .map(|r| r.tag.clone())
            .unwrap_or_default();
        self.drop_range(id)?;
        for (_, col) in self.columns.values_mut() {
            match col {
                Column::Dense(i) => i.begin_load(id, at, bound)?,
                Column::Impact(i) => i.begin_load(id, at, bound)?,
                Column::Multi(i) => i.begin_load(id, at, bound)?,
            }
        }
        let generation = self.new_generation();
        let mut range = Range::new(generation, Service::Loading(at), bound);
        range.tag = tag;
        self.ranges.insert(id, range);
        Ok(())
    }

    /// Adds rows of the snapshot: the newest live version of each key at its position.
    pub fn install_rows(&mut self, id: RangeId, rows: &[(Key, CommitTs, FeedRow)]) -> Result<()> {
        let Service::Loading(at) = self.range(id)?.service else {
            return Err(Error::InvalidFeed("no snapshot is being installed"));
        };
        if rows.iter().any(|(_, _, row)| !fits(&self.spec, row)) {
            self.fail_range(id, "a snapshot row does not fit the table");
            return Err(Error::InvalidFeed("invalid snapshot"));
        }
        if let Err(e) = self.load_columns(id, rows) {
            self.fail_range(id, "a column refused the snapshot");
            return Err(e);
        }
        let r = self.range_mut(id)?;
        let mut repeats = false;
        for (key, ts, row) in rows {
            repeats |=
                r.keys.contains_key(key) || r.insert(key, at, *ts, Some(row.clone())).is_err();
            r.bound = r.bound.max(*ts);
        }
        if repeats {
            self.fail_range(id, "the snapshot repeats a key");
            return Err(Error::InvalidFeed("invalid snapshot"));
        }
        Ok(())
    }

    fn load_columns(&mut self, id: RangeId, rows: &[(Key, CommitTs, FeedRow)]) -> Result<()> {
        for (c, (_, col)) in self.columns.iter_mut() {
            let c = *c;
            match col {
                Column::Dense(i) => {
                    let rows: Vec<_> = rows
                        .iter()
                        .map(|(k, ts, row)| (k.clone(), *ts, dense_row(c, row)))
                        .collect();
                    load_all(i.as_mut(), id, &rows)?;
                }
                Column::Impact(i) => {
                    let rows: Vec<_> = rows
                        .iter()
                        .map(|(k, ts, row)| (k.clone(), *ts, impact_row(c, row)))
                        .collect();
                    i.load_rows(id, &rows)?;
                }
                Column::Multi(i) => {
                    let rows: Vec<_> = rows
                        .iter()
                        .map(|(k, ts, row)| (k.clone(), *ts, multi_row(c, row)))
                        .collect();
                    i.load_rows(id, &rows)?;
                }
            }
        }
        Ok(())
    }

    /// The snapshot is whole: the range applied its position and catches up from there.
    pub fn finish_install(&mut self, id: RangeId) -> Result<()> {
        let Service::Loading(at) = self.range(id)?.service else {
            return Err(Error::InvalidFeed("no snapshot is being installed"));
        };
        for (_, col) in self.columns.values_mut() {
            match col {
                Column::Dense(i) => {
                    i.run();
                    i.finish_load(id)?
                }
                Column::Impact(i) => i.finish_load(id)?,
                Column::Multi(i) => i.finish_load(id)?,
            }
        }
        let r = self.range_mut(id)?;
        (r.pos, r.low, r.service) = (at, at, Service::CatchingUp);
        Ok(())
    }

    /// Serves the range once every column applied a barrier taken after the install or recovery.
    pub fn caught_up(&mut self, id: RangeId, barrier: Pos) -> Result<()> {
        let applied = self.applied(id)?;
        if matches!(self.range(id)?.service, Service::Loading(_)) || applied < barrier {
            return Err(Error::Behind { range: id, applied });
        }
        for c in self.holding(id) {
            match self.columns.get_mut(&c).map(|(_, col)| col) {
                Some(Column::Dense(i)) => i.caught_up(id, barrier)?,
                Some(Column::Impact(i)) => i.caught_up(id, barrier)?,
                Some(Column::Multi(i)) => i.caught_up(id, barrier)?,
                None => {}
            }
        }
        self.range_mut(id)?.service = Service::Serving;
        Ok(())
    }

    // ----- Feed (SearchLatest `TakePage`).

    /// Takes the entries `(after, through]` of a range's feed and returns the position every
    /// column and the row map reached. A page may repeat or overlap the position, never skip it;
    /// a gap is refused and changes nothing. A page that breaks a rule of the feed takes the range
    /// out of service, and it resyncs.
    pub fn apply(
        &mut self,
        id: RangeId,
        after: Pos,
        through: Pos,
        entries: &[FeedEntry],
        now_ms: u64,
    ) -> Result<Pos> {
        let applied = self.applied(id)?;
        let r = self.range(id)?;
        if let Service::Loading(at) = r.service {
            return Err(Error::Gap { delivered: at });
        }
        if after > applied && !mutant("gap_in_tail") {
            return Err(Error::Gap { delivered: applied });
        }
        let ordered = entries
            .windows(2)
            .all(|w| w[0].at < w[1].at && w[0].term <= w[1].term);
        let inside = entries.iter().all(|e| after < e.at && e.at <= through);
        // A term never goes back after what the row map applied (repeats may be older).
        let older = entries
            .iter()
            .find(|e| e.at > r.pos)
            .is_some_and(|e| e.term < r.term);
        if !ordered || !inside || older || through < after {
            return Err(Error::InvalidFeed("a page is not in log order"));
        }
        let rows_ok = entries.iter().flat_map(|e| &e.changes).all(|c| match c {
            FeedChange::Row { row: Some(row), .. } => fits(&self.spec, row),
            _ => true,
        });
        if !rows_ok {
            self.fail_range(id, "a row does not fit the table");
            return Err(Error::InvalidFeed("a row does not fit the table"));
        }
        if let Err(e) = self.apply_columns(id, after, through, entries) {
            self.fail_range(id, "a column refused the feed");
            return Err(e);
        }
        let r = self.range_mut(id)?;
        let mut result = Ok(());
        let start = r.pos;
        for e in entries.iter().filter(|e| e.at > start) {
            for change in &e.changes {
                let step = match change {
                    FeedChange::Row {
                        key,
                        commit_ts,
                        row,
                    } => r.insert(key, e.at, *commit_ts, row.clone()),
                    FeedChange::Closed { ts, unix_ms } => {
                        if r.closed.is_none_or(|(c, _)| c < *ts) {
                            r.closed = Some((*ts, *unix_ms));
                        }
                        Ok(())
                    }
                    FeedChange::Schema {
                        epoch,
                        serving,
                        text,
                        fenced,
                    } => {
                        if *epoch >= r.schema.epoch {
                            r.schema = RangeSchema {
                                epoch: *epoch,
                                serving: serving.clone(),
                                text: text.clone(),
                                fenced: fenced.clone(),
                            };
                        }
                        Ok(())
                    }
                };
                result = result.and(step);
            }
            r.term = r.term.max(e.term);
        }
        if let Err(e) = result {
            self.fail_range(id, "the feed is invalid");
            return Err(e);
        }
        let r = self.range_mut(id)?;
        r.pos = r.pos.max(through);
        if r.history.back().is_none_or(|(_, p)| *p < r.pos) {
            r.history.push_back((now_ms, r.pos));
        }
        self.applied(id)
    }

    fn apply_columns(
        &mut self,
        id: RangeId,
        after: Pos,
        through: Pos,
        entries: &[FeedEntry],
    ) -> Result<()> {
        for c in self.holding(id) {
            let Some((_, col)) = self.columns.get_mut(&c) else {
                continue;
            };
            match col {
                Column::Dense(i) => {
                    let records = records(entries, |row| row.map(|r| dense_row(c, r)));
                    apply_all(
                        i.as_mut(),
                        id,
                        Page {
                            after,
                            through,
                            records,
                        },
                    )?;
                }
                Column::Impact(i) => {
                    let records = impact_records(entries, c);
                    i.apply(
                        id,
                        &impact::Page {
                            after,
                            through,
                            records,
                        },
                    )?;
                }
                Column::Multi(i) => {
                    let as_row = |row: Option<&FeedRow>| {
                        row.map(|r| Row {
                            vec: r.multi(c).cloned(),
                            cols: r.cols.clone(),
                            image: Arc::from(&[][..]),
                        })
                    };
                    let records: Vec<(Pos, MultiChange)> = (records(entries, as_row).into_iter())
                        .map(|r| match r.change {
                            Change::Row {
                                key,
                                commit_ts,
                                row,
                            } => (
                                r.at,
                                MultiChange::Row {
                                    key,
                                    commit_ts,
                                    row: row.map(|row| MultiRow {
                                        tokens: row.vec,
                                        cols: row.cols,
                                    }),
                                },
                            ),
                            Change::Closed(ts) => (r.at, MultiChange::Closed(ts)),
                        })
                        .collect();
                    i.apply(id, after, through, &records)?;
                }
            }
        }
        Ok(())
    }

    // ----- Retention (SearchSnapshot `Forget`, `Retained`).

    /// Moves every range's retention to the position it applied `retain_ms` ago.
    pub fn retain(&mut self, now_ms: u64) {
        let keep = self.cfg.retain_ms;
        let old = |t: u64| t.saturating_add(keep) <= now_ms;
        let ids: Vec<RangeId> = self.ranges.keys().copied().collect();
        for id in ids {
            let Some(r) = self.ranges.get_mut(&id) else {
                continue;
            };
            if !matches!(r.service, Service::Serving | Service::CatchingUp) {
                continue;
            }
            while r.history.len() > 1 && old(r.history[1].0) {
                r.history.pop_front();
            }
            let low = match r.history.front() {
                Some(&(t, p)) if old(t) => p,
                _ => continue,
            };
            self.advance_low(id, low);
        }
    }

    /// `AdvanceLow` on every column and the row map.
    pub fn advance_low(&mut self, id: RangeId, low: Pos) {
        let Ok(applied) = self.applied(id) else {
            return;
        };
        let low = low.min(applied);
        for c in self.holding(id) {
            let _ = match self.columns.get_mut(&c).map(|(_, col)| col) {
                Some(Column::Dense(i)) => i.advance_low(id, low),
                Some(Column::Impact(i)) => i.advance_low(id, low),
                Some(Column::Multi(i)) => i.advance_low(id, low),
                None => Ok(()),
            };
        }
        self.pins.retain(|p| p.strong_count() > 0);
        let pins: Vec<Arc<PinInner>> = self.pins.iter().filter_map(Weak::upgrade).collect();
        let Some(r) = self.ranges.get_mut(&id) else {
            return;
        };
        r.low = r.low.max(low);
        let generation = r.generation;
        let held = |at: Pos, ts: CommitTs| {
            pins.iter().any(|p| {
                p.points
                    .get(&id)
                    .is_some_and(|(g, pt)| *g == generation && !(at <= pt.pos && ts <= pt.cut))
            })
        };
        while let Some((at, ts, key)) = r.touches.front().cloned()
            && at <= r.low
            && !held(at, ts)
        {
            r.touches.pop_front();
            r.bound = r.bound.max(ts);
            let Some(versions) = r.keys.get_mut(&key) else {
                continue;
            };
            let gone: Vec<Version> = versions.extract_if(.., |v| v.at < at).collect();
            let freed: u64 = gone
                .iter()
                .map(|v| v.row.as_ref().map_or(32, |r| r.bytes()))
                .sum();
            r.bytes = r.bytes.saturating_sub(freed);
            if versions.len() == 1 && versions[0].row.is_none() {
                r.keys.remove(&key);
            }
        }
    }

    // ----- Split (SearchRoute `Retag`).

    /// Moves the rows of a frozen split source to its two children once every source entry up to
    /// the freeze is here. The children inherit what a cut may see: the newest version of each key
    /// at the freeze, and a bound that refuses older cuts. Each child tails from its chain start.
    pub fn retag(
        &mut self,
        parent: RangeId,
        frozen_at: Pos,
        children: [(RangeId, KeySpanBytes); 2],
    ) -> Result<()> {
        let applied = self.applied(parent)?;
        if applied < frozen_at && !mutant("prefix_retag_before_cut") {
            return Err(Error::Behind {
                range: parent,
                applied,
            });
        }
        let r = self.range(parent)?;
        let point = Point {
            pos: frozen_at.min(applied),
            cut: CommitTs::MAX,
        };
        let schema = r.schema.clone();
        let mut bound = self.bound(parent);
        for versions in r.keys.values() {
            for v in versions.iter().filter(|v| v.at <= point.pos) {
                bound = bound.max(v.ts);
            }
        }
        if mutant("prefix_retag_drops_retained") {
            bound = 0;
        }
        let rows: Vec<(Key, CommitTs, FeedRow)> = (r.keys.iter())
            .filter_map(|(k, _)| {
                let v = r.visible(k, point)?;
                Some((k.clone(), v.ts, FeedRow::clone(v.row.as_ref()?)))
            })
            .collect();
        for (child, span) in children {
            let mine: Vec<_> = rows
                .iter()
                .filter(|(k, ..)| in_span(&span, k))
                .cloned()
                .collect();
            self.begin_install(child, 0, bound)?;
            self.install_rows(child, &mine)?;
            self.finish_install(child)?;
            let c = self.range_mut(child)?;
            c.schema = schema.clone();
            c.from_start = true;
        }
        self.drop_range(parent)
    }

    // ----- Pins and queries (SearchLatest/SearchSnapshot/IndexLifecycle `ServeRange`).

    /// `StartScan` across the table: a read point per range and a pin of every column the query
    /// uses, in one step. A range serves only whole and caught up, a column only ready on the range
    /// and in its applied search schema, a `latest` read only at or after its barrier, and a cut
    /// only between the range's bound and its closed floor.
    pub fn pin(&mut self, req: &PinRequest<'_>) -> Result<TablePin> {
        if let Some(f) = req.filter {
            f.check(&Schema {
                dim: 0,
                columns: column_types(&self.spec),
                partition_by: None,
            })?;
        }
        let mut points = BTreeMap::new();
        let mut reads = Vec::with_capacity(req.reads.len());
        for &(id, read) in req.reads {
            let applied = self.applied(id)?;
            let r = self.range(id)?;
            let loading = matches!(r.service, Service::Loading(_));
            if r.service != Service::Serving && !(loading && mutant("position_before_install")) {
                return Err(Error::Behind { range: id, applied });
            }
            for c in req.columns {
                if !self.columns.contains_key(c) {
                    return Err(Error::InvalidQuery(NOT_SERVED));
                }
                if r.syncing.contains(c) && !mutant("serve_while_syncing") {
                    return Err(Error::Behind { range: id, applied });
                }
                if !r.schema.serving.contains(c) && !r.schema.text.contains(c) {
                    return Err(Error::InvalidQuery(NOT_SERVED));
                }
            }
            let (point, column_read) = match read {
                ReadAt::Latest { barrier } => {
                    if barrier > applied && !mutant("serve_before_catchup") {
                        return Err(Error::Behind { range: id, applied });
                    }
                    (
                        Point {
                            pos: applied,
                            cut: CommitTs::MAX,
                        },
                        ReadAt::Position(applied),
                    )
                }
                ReadAt::Position(p) if p < r.low => return Err(Error::CutTooOld { oldest: r.low }),
                ReadAt::Position(p) if p > applied => {
                    return Err(Error::CutTooNew { newest: applied });
                }
                ReadAt::Position(p) => (
                    Point {
                        pos: p,
                        cut: CommitTs::MAX,
                    },
                    read,
                ),
                ReadAt::Cut(ts) => {
                    let bound = self.bound(id);
                    if ts < bound && !mutant("serve_below_retained") {
                        return Err(Error::CutTooOld { oldest: bound });
                    }
                    match self.floor(id) {
                        _ if mutant("serve_above_floor") => {}
                        None => return Err(Error::CutTooNew { newest: 0 }),
                        Some((f, _)) if ts > f => return Err(Error::CutTooNew { newest: f }),
                        Some(_) => {}
                    }
                    (
                        Point {
                            pos: applied,
                            cut: ts,
                        },
                        read,
                    )
                }
            };
            points.insert(id, (r.generation, point));
            reads.push((id, column_read));
        }
        let mut columns = BTreeMap::new();
        for c in req.columns {
            let pin = match self.columns.get_mut(c).map(|(_, col)| col) {
                Some(Column::Dense(i)) => ColumnPin::Dense(i.pin(&reads, req.filter)?),
                Some(Column::Impact(i)) => ColumnPin::Impact(i.pin(&reads)?),
                Some(Column::Multi(_)) if req.exact => continue,
                Some(Column::Multi(i)) => ColumnPin::Multi(i.pin(&reads, req.filter)?),
                None => return Err(Error::InvalidQuery(NOT_SERVED)),
            };
            columns.insert(*c, pin);
        }
        let inner = Arc::new(PinInner { points, columns });
        self.pins.retain(|p| p.strong_count() > 0);
        self.pins.push(Arc::downgrade(&inner));
        Ok(TablePin(inner))
    }

    /// Every ranking and the rerank of one query, on one pin. Nothing of a query that runs out of
    /// its budget is returned.
    pub fn search(&self, pin: &TablePin, q: &TableQuery, budget: Budget) -> Result<TableResult> {
        for (id, (generation, _)) in &pin.0.points {
            if self
                .ranges
                .get(id)
                .is_none_or(|r| r.generation != *generation)
            {
                return Err(Error::PinFailed);
            }
        }
        if q.rankings.is_empty() || !(1..=MAX_LIMIT).contains(&q.limit) {
            return Err(Error::InvalidQuery("rankings or limit out of bounds"));
        }
        let n = q.candidates.max(q.limit).clamp(1, MAX_LIMIT);
        let mut meter = Meter::new(budget);
        let mut rows: Vec<HitRow> = Vec::new();
        let mut places: BTreeMap<(RangeId, Key), usize> = BTreeMap::new();
        let mut lists = Vec::with_capacity(q.rankings.len());
        for ranking in &q.rankings {
            let hits = self.rank(pin, ranking, q, n, budget, &mut meter)?;
            let mut list = Vec::with_capacity(hits.len());
            for (range, key, at, score) in hits {
                meter.grow(key.len() as u64 + 64)?;
                let place = match places.get(&(range, key.clone())) {
                    Some(&i) => i,
                    None => {
                        let (version, _) = self.row_at(pin, range, &key)?;
                        let row = version
                            .row
                            .clone()
                            .ok_or(Error::Internal("a hit is deleted at its pin"))?;
                        if version.at != at {
                            return Err(Error::Internal(
                                "a column and the row map disagree at the pin",
                            ));
                        }
                        meter.grow(row.bytes())?;
                        rows.push(HitRow {
                            range,
                            key: key.clone(),
                            at,
                            commit_ts: version.ts,
                            row,
                        });
                        places.insert((range, key), rows.len() - 1);
                        rows.len() - 1
                    }
                };
                list.push(Scored {
                    row: place,
                    score,
                    rerank: None,
                });
            }
            lists.push(list);
        }
        if let Some(rerank) = &q.rerank {
            let scores: Vec<Option<f32>> = match (rerank.op, &rerank.probe) {
                (RankOp::Match, Probe::Text(text)) => {
                    let Some((_, Column::Impact(index))) = self.columns.get(&rerank.column) else {
                        return Err(Error::InvalidQuery("the rerank does not fit the column"));
                    };
                    let Some(ColumnPin::Impact(pin)) = pin.0.columns.get(&rerank.column) else {
                        return Err(Error::Internal("the column is not pinned"));
                    };
                    let stats = rerank
                        .stats
                        .as_ref()
                        .ok_or(Error::InvalidQuery("match rerank requires table-wide counts"))?;
                    let prepared = index.prepare_text(pin, text, Some(stats))?;
                    rows.iter()
                        .map(|h| {
                            index.score_match(pin, &prepared, (h.range, &h.key, h.at), &mut meter)
                        })
                        .collect::<Result<_>>()?
                }
                _ => rows.iter()
                    .map(|h| self.score_row(rerank, &h.row, &mut meter))
                    .collect::<Result<_>>()?,
            };
            for s in lists.iter_mut().flatten() {
                s.rerank = scores[s.row];
            }
        }
        if let Some(what) = meter.over() {
            return Err(Error::OverBudget(what));
        }
        Ok(TableResult {
            lists,
            rows,
            usage: meter.used(),
        })
    }

    /// The version of a key a pin sees.
    fn row_at(&self, pin: &TablePin, range: RangeId, key: &[u8]) -> Result<(&Version, Point)> {
        let (_, point) = pin
            .0
            .points
            .get(&range)
            .ok_or(Error::Internal("a hit of an unpinned range"))?;
        let r = self.ranges.get(&range).ok_or(Error::PinFailed)?;
        let v = r
            .visible(key, *point)
            .ok_or(Error::Internal("a hit is not visible at its pin"))?;
        Ok((v, *point))
    }

    /// The hits of one ranking: `(range, key, at, score)`, best first, then by key.
    fn rank(
        &self,
        pin: &TablePin,
        ranking: &Ranking,
        q: &TableQuery,
        n: usize,
        budget: Budget,
        meter: &mut Meter,
    ) -> Result<Vec<(RangeId, Key, Pos, f32)>> {
        let (spec, col) = self
            .columns
            .get(&ranking.column)
            .ok_or(Error::InvalidQuery(NOT_SERVED))?;
        let column_pin = pin.0.columns.get(&ranking.column);
        let bad = Error::InvalidQuery("the ranking does not fit the column");
        let mut hits: Vec<(RangeId, Key, Pos, f32)> = match (col, column_pin, &ranking.probe) {
            (Column::Dense(i), Some(ColumnPin::Dense(p)), Probe::Dense(v)) => {
                let query = index::Query {
                    op: dense_op(ranking.op).ok_or(bad)?,
                    vec: v.clone(),
                    limit: n,
                    filter: q.filter.clone(),
                    exact: q.exact,
                    recall: q.recall,
                };
                let hits = i.search_within(p, &query, budget)?;
                // The rows `finish` built for the hits are held too (VEC-BUG-hit-rows-outside-the-memory-meter).
                for h in &hits {
                    meter.grow(dense_row_bytes(&h.row))?;
                }
                hits.into_iter()
                    .map(|h| (h.range, h.key, h.at, h.score))
                    .collect()
            }
            (Column::Impact(i), Some(ColumnPin::Impact(p)), probe) => {
                let (op, probe) = match (ranking.op, probe, spec) {
                    (RankOp::Match, Probe::Text(t), ColumnSpec::Text { .. }) => {
                        (impact::Op::Match, impact::Probe::Text(t.clone()))
                    }
                    (
                        RankOp::Dot | RankOp::Cosine,
                        Probe::Sparse { indices, weights },
                        ColumnSpec::Sparse { .. },
                    ) => {
                        let op = if ranking.op == RankOp::Dot {
                            impact::Op::Dot
                        } else {
                            impact::Op::Cosine
                        };
                        (
                            op,
                            impact::Probe::Sparse {
                                indices: indices.clone(),
                                weights: weights.clone(),
                            },
                        )
                    }
                    _ => return Err(bad),
                };
                let query = impact::Query {
                    op,
                    probe,
                    limit: n,
                    filter: q.filter.clone(),
                    exact: q.exact,
                    stats: ranking.stats.clone(),
                };
                (i.search(p, &query)?.into_iter())
                    .map(|h| (h.range, h.key, h.at, h.score))
                    .collect()
            }
            (Column::Multi(i), column_pin, Probe::Tokens(t)) => {
                let ColumnSpec::Multi { dim, .. } = spec else {
                    return Err(bad);
                };
                let op = dense_op(ranking.op).ok_or(bad)?;
                let tokens = Tokens::new(*dim, t)?;
                let maxsim = MaxSim::new(op, tokens)?;
                let mut scored = Vec::new();
                let mut score =
                    |range: RangeId, key: &Key, v: &Version, meter: &mut Meter| -> Result<()> {
                        let Some(row) = &v.row else { return Ok(()) };
                        if q.filter.as_ref().is_some_and(|f| !f.matches(&row.cols)) {
                            return Ok(());
                        }
                        let Some(doc) = row.multi(ranking.column) else {
                            return Ok(());
                        };
                        meter.cpu((doc.len() as u64).saturating_mul(tokens.len() as u64))?;
                        if let Some(s) = maxsim.score(Tokens::new(*dim, doc)?)? {
                            scored.push((range, key.clone(), v.at, s));
                        }
                        Ok(())
                    };
                match column_pin {
                    _ if q.exact => {
                        for (range, (_, point)) in &pin.0.points {
                            let r = self.ranges.get(range).ok_or(Error::PinFailed)?;
                            for key in r.keys.keys() {
                                if let Some(v) = r.visible(key, *point) {
                                    score(*range, key, v, meter)?;
                                }
                            }
                        }
                    }
                    Some(ColumnPin::Multi(p)) => {
                        let wide = n.saturating_mul(4).clamp(1, MAX_LIMIT);
                        for c in
                            i.candidates(p, tokens, wide, q.filter.as_ref(), q.recall, budget)?
                        {
                            let (v, _) = self.row_at(pin, c.range, &c.key)?;
                            if v.at != c.at {
                                return Err(Error::Internal(
                                    "a column and the row map disagree at the pin",
                                ));
                            }
                            score(c.range, &c.key, v, meter)?;
                        }
                    }
                    _ => return Err(Error::Internal("the column is not pinned")),
                }
                scored
            }
            (_, None, _) => return Err(Error::Internal("the column is not pinned")),
            _ => return Err(bad),
        };
        let l2 = ranking.op == RankOp::L2;
        hits.sort_by(|a, b| {
            let by = if l2 {
                a.3.total_cmp(&b.3)
            } else {
                b.3.total_cmp(&a.3)
            };
            by.then_with(|| a.1.cmp(&b.1)).then(a.0.cmp(&b.0))
        });
        hits.truncate(n);
        Ok(hits)
    }

    /// The score of a row under a ranking, from the row's own values (rerank).
    fn score_row(
        &self,
        ranking: &Ranking,
        row: &FeedRow,
        meter: &mut Meter,
    ) -> Result<Option<f32>> {
        let (spec, _) = self
            .columns
            .get(&ranking.column)
            .ok_or(Error::InvalidQuery(NOT_SERVED))?;
        let bad = Error::InvalidQuery("the rerank does not fit the column");
        match (spec, &ranking.probe) {
            (ColumnSpec::Dense { .. }, Probe::Dense(q)) => {
                let Some(v) = row.dense(ranking.column) else {
                    return Ok(None);
                };
                meter.cpu(v.len() as u64)?;
                Ok(index::exact(dense_op(ranking.op).ok_or(bad)?, q, v))
            }
            (ColumnSpec::Multi { dim, .. }, Probe::Tokens(q)) => {
                let Some(doc) = row.multi(ranking.column) else {
                    return Ok(None);
                };
                meter.cpu((doc.len() as u64).saturating_mul((q.len() / dim.max(&1)) as u64))?;
                let maxsim = MaxSim::new(dense_op(ranking.op).ok_or(bad)?, Tokens::new(*dim, q)?)?;
                maxsim.score(Tokens::new(*dim, doc)?)
            }
            (ColumnSpec::Sparse { .. }, Probe::Sparse { indices, weights }) => {
                let Some((di, dw)) = row.sparse(ranking.column) else {
                    return Ok(None);
                };
                meter.cpu((di.len() + indices.len()) as u64)?;
                Ok(sparse_score(ranking.op, indices, weights, di, dw))
            }
            _ => Err(bad),
        }
    }

    /// The local BM25 counts of the newest versions of some ranges, for a `match` text.
    pub fn counts(&self, column: u16, ranges: &[RangeId], text: &str) -> Result<impact::Stats> {
        match self.columns.get(&column).map(|(_, c)| c) {
            Some(Column::Impact(i)) => i.counts(ranges, text),
            _ => Err(Error::InvalidQuery(NOT_SERVED)),
        }
    }

    /// Background work of every column: partition moves and segment merges.
    pub fn maintain(&mut self, parts: usize) -> bool {
        let mut done = false;
        for (_, col) in self.columns.values_mut() {
            done |= match col {
                Column::Dense(i) => {
                    let d = i.maintain(parts);
                    i.run();
                    d
                }
                Column::Impact(i) => i.maintain().unwrap_or(false),
                Column::Multi(i) => i.maintain(parts),
            };
        }
        done
    }
}

fn dense_op(op: RankOp) -> Option<Op> {
    match op {
        RankOp::Cosine => Some(Op::Cosine),
        RankOp::Dot => Some(Op::Dot),
        RankOp::L2 => Some(Op::L2),
        RankOp::Match => None,
    }
}

fn dense_row(c: u16, row: &FeedRow) -> Row {
    Row {
        vec: row.dense(c).cloned(),
        cols: row.cols.clone(),
        image: Arc::from(&[][..]),
    }
}

fn dense_row_bytes(row: &Row) -> u64 {
    let value = |v: &Value| match v {
        Value::Text(t) => t.len() + 16,
        Value::Tags(t) => t.iter().map(|t| t.len() + 16).sum::<usize>() + 16,
        _ => 16,
    };
    let n = row.cols.iter().map(value).sum::<usize>()
        + row.vec.as_ref().map_or(0, |v| v.len() * 4)
        + row.image.len()
        + 64;
    n as u64
}

fn multi_row(c: u16, row: &FeedRow) -> MultiRow {
    MultiRow {
        tokens: row.multi(c).cloned(),
        cols: row.cols.clone(),
    }
}

fn impact_row(c: u16, row: &FeedRow) -> impact::Row {
    let doc = match (row.text(c), row.sparse(c)) {
        (Some(t), _) => Some(impact::Doc::Text(t.clone())),
        (None, Some((i, w))) => Some(impact::Doc::Sparse {
            indices: i.clone(),
            weights: w.clone(),
        }),
        _ => None,
    };
    impact::Row {
        doc,
        cols: row.cols.clone(),
        image: Arc::from(&[][..]),
    }
}

/// The dense records of entries; `Schema` changes are the table's own.
fn records(entries: &[FeedEntry], row: impl Fn(Option<&FeedRow>) -> Option<Row>) -> Vec<Record> {
    let mut out = Vec::new();
    for e in entries {
        for change in &e.changes {
            let change = match change {
                FeedChange::Row {
                    key,
                    commit_ts,
                    row: r,
                } => Change::Row {
                    key: key.clone(),
                    commit_ts: *commit_ts,
                    row: row(r.as_ref()),
                },
                FeedChange::Closed { ts, .. } => Change::Closed(*ts),
                FeedChange::Schema { .. } => continue,
            };
            out.push(Record { at: e.at, change });
        }
    }
    out
}

fn impact_records(entries: &[FeedEntry], c: u16) -> Vec<impact::Record> {
    let mut out = Vec::new();
    for e in entries {
        for change in &e.changes {
            let change = match change {
                FeedChange::Row {
                    key,
                    commit_ts,
                    row,
                } => impact::Change::Row {
                    key: key.clone(),
                    commit_ts: *commit_ts,
                    row: row.as_ref().map(|r| impact_row(c, r)),
                },
                FeedChange::Closed { ts, .. } => impact::Change::Closed(*ts),
                FeedChange::Schema { .. } => continue,
            };
            out.push(impact::Record { at: e.at, change });
        }
    }
    out
}

/// Sparse dot or cosine of a query and a row, one f64 sum in index order, rounded once.
fn sparse_score(op: RankOp, qi: &[u32], qw: &[f32], di: &[u32], dw: &[f32]) -> Option<f32> {
    let (mut dot, mut i, mut j) = (0.0f64, 0, 0);
    while i < qi.len() && j < di.len() {
        match qi[i].cmp(&di[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                dot += f64::from(*qw.get(i)?) * f64::from(*dw.get(j)?);
                i += 1;
                j += 1;
            }
        }
    }
    let norm = |w: &[f32]| {
        w.iter()
            .map(|x| f64::from(*x) * f64::from(*x))
            .sum::<f64>()
            .sqrt()
    };
    let score = match op {
        RankOp::Dot => dot,
        RankOp::Cosine => {
            let n = norm(qw) * norm(dw);
            if n == 0.0 {
                return None;
            }
            dot / n
        }
        _ => return None,
    };
    Some(score as f32 + 0.0)
}
