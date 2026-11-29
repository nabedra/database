//! The worker-level checkpoint of a table (contract-w2 2.8, VS10): every column checkpoints into a
//! directory named after its identity, then the row maps go to one checksummed file, then
//! `worker.manifest`, written by rename once everything it names is synced, names the row file, the
//! column identities (codec kind and seed, analyzer format, FDE encoding) and per range its tag
//! (group format version, routing epoch), term, position, retention, bound, floor and schema.
//!
//! Recovery takes the minimum position of the row map and the columns of each range, and every
//! part ignores the overlap of the pages that follow. A column whose identity the manifest does not
//! name starts empty and is `syncing` on every range; a damaged file, or a column that lost a range,
//! takes the range out of service, and it resyncs. Dropping a range takes it out of the manifest
//! first, so a crash never brings a replaced generation back beside a newer column checkpoint.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crc_fast::CrcAlgorithm;
use nabedra_rt::fs::{Fs, OpenMode};

use super::mutant::mutant;
use super::{
    Column, FeedRow, Range, RangeSchema, Service, TableIndex, TableSpec, Version, WorkerConfig,
};
use crate::index::Damage;
use crate::types::{Error, Key, RangeId, Result, Value};

const MANIFEST: &str = "worker.manifest";
const MANIFEST_TMP: &str = "worker.manifest.tmp";
const MAGIC: &[u8; 8] = b"NBWMAN02";
const ROWS_MAGIC: &[u8; 8] = b"NBWROW01";

/// What the process layer knows of a range's group: a recovered range whose tag differs from the
/// current route resyncs.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct RangeTag {
    pub group_format_version: u32,
    pub routing_epoch: u64,
}

pub(super) fn digest(s: &str) -> u64 {
    s.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn crc32c(bytes: &[u8]) -> u32 {
    crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, bytes) as u32
}

fn damaged(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why.to_owned())
}

fn io_error(e: io::Error) -> Error {
    Error::Io(e.to_string())
}

fn rows_name(n: u64) -> String {
    format!("rows-{n:016x}")
}

#[derive(Default)]
struct Out(Vec<u8>);

impl Out {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }
    fn u16(&mut self, v: u16) {
        self.0.extend(v.to_le_bytes());
    }
    fn u32(&mut self, v: u32) {
        self.0.extend(v.to_le_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.0.extend(v.to_le_bytes());
    }
    fn u128(&mut self, v: u128) {
        self.0.extend(v.to_le_bytes());
    }
    fn len(&mut self, n: usize) {
        self.u32(n as u32);
    }
    fn bytes(&mut self, b: &[u8]) {
        self.len(b.len());
        self.0.extend(b);
    }
    fn f32s(&mut self, v: &[f32]) {
        self.len(v.len());
        v.iter().for_each(|x| self.0.extend(x.to_le_bytes()));
    }
    fn u16s(&mut self, v: &[u16]) {
        self.len(v.len());
        v.iter().for_each(|x| self.u16(*x));
    }
    fn finish(mut self) -> Vec<u8> {
        let crc = crc32c(&self.0);
        self.u32(crc);
        self.0
    }
}

struct In<'a>(&'a [u8]);

impl<'a> In<'a> {
    /// The body of checksummed bytes after the magic.
    fn open(bytes: &'a [u8], magic: &[u8; 8]) -> io::Result<In<'a>> {
        let (body, crc) = bytes
            .split_at_checked(bytes.len().saturating_sub(4))
            .ok_or_else(|| damaged("short"))?;
        let crc = u32::from_le_bytes(crc.try_into().map_err(|_| damaged("short"))?);
        if crc32c(body) != crc {
            return Err(damaged("the checksum is wrong"));
        }
        let rest = body
            .strip_prefix(magic.as_slice())
            .ok_or_else(|| damaged("not a worker checkpoint"))?;
        Ok(In(rest))
    }
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        let (head, rest) = self
            .0
            .split_at_checked(n)
            .ok_or_else(|| damaged("truncated"))?;
        self.0 = rest;
        Ok(head)
    }
    fn arr<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        self.take(N)?.try_into().map_err(|_| damaged("truncated"))
    }
    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.arr::<1>()?[0])
    }
    fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.arr()?))
    }
    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.arr()?))
    }
    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.arr()?))
    }
    fn u128(&mut self) -> io::Result<u128> {
        Ok(u128::from_le_bytes(self.arr()?))
    }
    /// A count of items of at least `min` bytes each: never more than the bytes left allow.
    fn count(&mut self, min: usize) -> io::Result<usize> {
        let n = self.u32()? as usize;
        if n.saturating_mul(min.max(1)) > self.0.len() {
            return Err(damaged("a count exceeds the file"));
        }
        Ok(n)
    }
    fn bytes(&mut self) -> io::Result<&'a [u8]> {
        let n = self.count(1)?;
        self.take(n)
    }
    fn str(&mut self) -> io::Result<&'a str> {
        std::str::from_utf8(self.bytes()?).map_err(|_| damaged("not UTF-8"))
    }
    fn f32s(&mut self) -> io::Result<Arc<[f32]>> {
        let n = self.count(4)?;
        let b = self.take(n * 4)?;
        Ok(b.chunks_exact(4)
            .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect())
    }
    fn u32s(&mut self) -> io::Result<Arc<[u32]>> {
        let n = self.count(4)?;
        let b = self.take(n * 4)?;
        Ok(b.chunks_exact(4)
            .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect())
    }
    fn u16s(&mut self) -> io::Result<Vec<u16>> {
        let n = self.count(2)?;
        (0..n).map(|_| self.u16()).collect()
    }
}

fn put_value(o: &mut Out, v: &Value) {
    match v {
        Value::Bool(b) => {
            o.u8(0);
            o.u8(u8::from(*b));
        }
        Value::Int(i) => {
            o.u8(1);
            o.u64(*i as u64);
        }
        Value::Float(f) => {
            o.u8(2);
            o.u64(f.to_bits());
        }
        Value::Text(t) => {
            o.u8(3);
            o.bytes(t.as_bytes());
        }
        Value::Tags(tags) => {
            o.u8(4);
            o.len(tags.len());
            tags.iter().for_each(|t| o.bytes(t.as_bytes()));
        }
    }
}

fn get_value(i: &mut In<'_>) -> io::Result<Value> {
    Ok(match i.u8()? {
        0 => Value::Bool(i.u8()? != 0),
        1 => Value::Int(i.u64()? as i64),
        2 => Value::Float(f64::from_bits(i.u64()?)),
        3 => Value::Text(i.str()?.into()),
        4 => {
            let n = i.count(4)?;
            let tags: io::Result<Vec<Arc<str>>> = (0..n).map(|_| Ok(i.str()?.into())).collect();
            Value::Tags(tags?.into())
        }
        _ => return Err(damaged("an unknown value")),
    })
}

fn put_row(o: &mut Out, r: &FeedRow) {
    o.len(r.cols.len());
    r.cols.iter().for_each(|v| put_value(o, v));
    o.len(r.texts.len());
    for (c, t) in &r.texts {
        o.u16(*c);
        o.bytes(t.as_bytes());
    }
    o.len(r.dense.len());
    for (c, v) in &r.dense {
        o.u16(*c);
        o.f32s(v);
    }
    o.len(r.sparse.len());
    for (c, idx, w) in &r.sparse {
        o.u16(*c);
        o.len(idx.len());
        idx.iter().for_each(|x| o.u32(*x));
        o.f32s(w);
    }
    o.len(r.multi.len());
    for (c, n, v) in &r.multi {
        o.u16(*c);
        o.u32(*n as u32);
        o.f32s(v);
    }
    o.bytes(&r.image);
}

fn get_row(i: &mut In<'_>) -> io::Result<FeedRow> {
    let n = i.count(2)?;
    let cols = (0..n).map(|_| get_value(i)).collect::<io::Result<_>>()?;
    let n = i.count(6)?;
    let texts = (0..n)
        .map(|_| Ok((i.u16()?, i.str()?.into())))
        .collect::<io::Result<_>>()?;
    let n = i.count(6)?;
    let dense = (0..n)
        .map(|_| Ok((i.u16()?, i.f32s()?)))
        .collect::<io::Result<_>>()?;
    let n = i.count(10)?;
    let sparse = (0..n)
        .map(|_| Ok((i.u16()?, i.u32s()?, i.f32s()?)))
        .collect::<io::Result<_>>()?;
    let n = i.count(10)?;
    let multi = (0..n)
        .map(|_| Ok((i.u16()?, i.u32()? as usize, i.f32s()?)))
        .collect::<io::Result<_>>()?;
    let image = i.bytes()?.into();
    Ok(FeedRow {
        cols,
        texts,
        dense,
        sparse,
        multi,
        image,
    })
}

/// A range as the manifest names it.
struct Head {
    id: RangeId,
    tag: RangeTag,
    term: u64,
    pos: u64,
    low: u64,
    bound: u64,
    closed: Option<(u64, u64)>,
    schema: RangeSchema,
    syncing: Vec<u16>,
    from_start: bool,
}

struct Manifest {
    table_id: u128,
    dropped_epoch: u64,
    rows: u64,
    identities: Vec<String>,
    ranges: Vec<Head>,
}

impl Manifest {
    fn encode(&self) -> Vec<u8> {
        let mut o = Out::default();
        o.0.extend(MAGIC);
        o.u128(self.table_id);
        o.u64(self.dropped_epoch);
        o.u64(self.rows);
        o.len(self.identities.len());
        self.identities.iter().for_each(|s| o.bytes(s.as_bytes()));
        o.len(self.ranges.len());
        for h in &self.ranges {
            o.u128(h.id.0);
            o.u32(h.tag.group_format_version);
            o.u64(h.tag.routing_epoch);
            [h.term, h.pos, h.low, h.bound]
                .iter()
                .for_each(|v| o.u64(*v));
            o.u8(u8::from(h.closed.is_some()));
            let (ts, ms) = h.closed.unwrap_or_default();
            o.u64(ts);
            o.u64(ms);
            o.u64(h.schema.epoch);
            o.u16s(&h.schema.serving);
            o.u16s(&h.schema.text);
            o.u16s(&h.schema.fenced);
            o.u16s(&h.syncing);
            o.u8(u8::from(h.from_start));
        }
        o.finish()
    }

    fn decode(bytes: &[u8]) -> io::Result<Manifest> {
        let mut i = In::open(bytes, MAGIC)?;
        let table_id = i.u128()?;
        let dropped_epoch = i.u64()?;
        let rows = i.u64()?;
        let n = i.count(4)?;
        let identities = (0..n)
            .map(|_| Ok(i.str()?.to_owned()))
            .collect::<io::Result<_>>()?;
        let n = i.count(16)?;
        let mut ranges = Vec::with_capacity(n);
        for _ in 0..n {
            let id = RangeId(i.u128()?);
            let tag = RangeTag {
                group_format_version: i.u32()?,
                routing_epoch: i.u64()?,
            };
            let (term, pos, low, bound) = (i.u64()?, i.u64()?, i.u64()?, i.u64()?);
            let has = i.u8()? != 0;
            let (ts, ms) = (i.u64()?, i.u64()?);
            let schema = RangeSchema {
                epoch: i.u64()?,
                serving: i.u16s()?,
                text: i.u16s()?,
                fenced: i.u16s()?,
            };
            let syncing = i.u16s()?;
            let from_start = i.u8()? != 0;
            ranges.push(Head {
                id,
                tag,
                term,
                pos,
                low,
                bound,
                closed: has.then_some((ts, ms)),
                schema,
                syncing,
                from_start,
            });
        }
        Ok(Manifest {
            table_id,
            dropped_epoch,
            rows,
            identities,
            ranges,
        })
    }
}

fn read_file(fs: &dyn Fs, path: &Path) -> io::Result<Option<Vec<u8>>> {
    if !fs.exists(path)? {
        return Ok(None);
    }
    let file = fs.open(path, OpenMode::Read)?;
    let len = usize::try_from(file.len()?).map_err(|_| damaged("too large"))?;
    let mut buf = Vec::new();
    buf.try_reserve_exact(len)
        .map_err(|_| damaged("too large"))?;
    buf.resize(len, 0);
    file.read_exact_at(&mut buf, 0)?;
    Ok(Some(buf))
}

fn write_file(fs: &dyn Fs, dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let path = dir.join(name);
    if fs.exists(&path)? {
        fs.remove(&path)?;
    }
    let file = fs.open(&path, OpenMode::CreateNew)?;
    file.write_all_at(bytes, 0)?;
    file.sync_data()
}

/// Publishes a manifest by rename. The rename is durable only once the directory that holds it is
/// synced (LSM-10).
fn install(fs: &dyn Fs, dir: &Path, manifest: &Manifest) -> io::Result<()> {
    write_file(fs, dir, MANIFEST_TMP, &manifest.encode())?;
    fs.rename(&dir.join(MANIFEST_TMP), &dir.join(MANIFEST))?;
    if mutant("manifest_without_dir_sync") {
        return Ok(());
    }
    fs.sync_dir(dir)
}

fn load(fs: &dyn Fs, dir: &Path) -> io::Result<Option<Manifest>> {
    read_file(fs, &dir.join(MANIFEST))?
        .map(|b| Manifest::decode(&b))
        .transpose()
}

fn rows_numbers(fs: &dyn Fs, dir: &Path) -> Vec<u64> {
    let name =
        |p: &PathBuf| u64::from_str_radix(p.file_name()?.to_str()?.strip_prefix("rows-")?, 16).ok();
    fs.list(dir)
        .unwrap_or_default()
        .iter()
        .filter_map(name)
        .collect()
}

impl TableIndex {
    /// Checkpoints every column, then the row maps, then publishes the manifest by rename.
    pub fn checkpoint(&mut self) -> Result<()> {
        let (fs, dir) = self
            .dir
            .clone()
            .ok_or(Error::Internal("no checkpoint directory"))?;
        for (_, col) in self.columns.values_mut() {
            match col {
                Column::Dense(i) => i.checkpoint()?,
                Column::Impact(i) => i.checkpoint()?,
                Column::Multi(i) => i.checkpoint()?,
            }
        }
        let held: Vec<(&RangeId, &Range)> = (self.ranges.iter())
            .filter(|(_, r)| matches!(r.service, Service::CatchingUp | Service::Serving))
            .collect();
        let mut o = Out::default();
        o.0.extend(ROWS_MAGIC);
        o.len(held.len());
        for (id, r) in &held {
            o.u128(id.0);
            o.len(r.keys.len());
            for (key, versions) in &r.keys {
                o.bytes(key);
                o.len(versions.len());
                for v in versions {
                    o.u64(v.at);
                    o.u64(v.ts);
                    o.u8(u8::from(v.row.is_some()));
                    if let Some(row) = &v.row {
                        put_row(&mut o, row);
                    }
                }
            }
        }
        let number = rows_numbers(fs.as_ref(), &dir)
            .into_iter()
            .max()
            .map_or(0, |n| n.saturating_add(1));
        let io = (|| {
            // A new directory is durable once every parent it was linked into is synced.
            // Every ancestor, as `index/checkpoint.rs` `prepare` does: a relative directory's
            // first link is in the working directory.
            fs.create_dir_all(&dir)?;
            for parent in dir.ancestors().skip(1) {
                if mutant("checkpoint_dir_without_parent_sync") {
                    break;
                }
                let parent = if parent.as_os_str().is_empty() {
                    Path::new(".")
                } else {
                    parent
                };
                fs.sync_dir(parent)?;
            }
            write_file(fs.as_ref(), &dir, &rows_name(number), &o.finish())?;
            fs.sync_dir(&dir)
        })();
        io.map_err(io_error)?;
        let heads = held.iter().map(|(id, r)| Head {
            id: **id,
            tag: r.tag.clone(),
            term: r.term,
            pos: r.pos,
            low: r.low,
            bound: r.bound,
            closed: r.closed,
            schema: r.schema.clone(),
            syncing: r.syncing.iter().copied().collect(),
            from_start: r.from_start,
        });
        let manifest = Manifest {
            table_id: self.spec.table_id,
            dropped_epoch: self.dropped_epoch,
            rows: number,
            identities: self
                .spec
                .columns
                .iter()
                .map(|c| self.identity_of(c))
                .collect(),
            ranges: heads.collect(),
        };
        install(fs.as_ref(), &dir, &manifest).map_err(io_error)?;
        for n in rows_numbers(fs.as_ref(), &dir) {
            if n != number {
                let _ = fs.remove(&dir.join(rows_name(n)));
            }
        }
        Ok(())
    }

    /// Takes a range out of the installed manifest, so that a crash cannot bring it back.
    pub(super) fn forget(&self, id: RangeId) -> Result<()> {
        let Some((fs, dir)) = &self.dir else {
            return Ok(());
        };
        let forget = || -> io::Result<()> {
            let Some(mut m) = load(fs.as_ref(), dir)? else {
                return Ok(());
            };
            if m.ranges.iter().all(|h| h.id != id) {
                return Ok(());
            }
            m.ranges.retain(|h| h.id != id);
            install(fs.as_ref(), dir, &m)
        };
        forget().map_err(io_error)
    }

    /// Starts from the installed checkpoint of `dir`, or empty without one. Every recovered range
    /// serves after `caught_up`; the damage lists the ranges that have to resync.
    pub fn recover(
        spec: TableSpec,
        cfg: WorkerConfig,
        dir: (Arc<dyn Fs>, PathBuf),
    ) -> Result<(Self, Vec<Damage>)> {
        let (fs, path) = dir.clone();
        let columns = spec.columns.clone();
        let mut table = TableIndex::new(
            TableSpec {
                columns: Vec::new(),
                ..spec
            },
            cfg,
            Some(dir),
        )?;
        let manifest = match load(fs.as_ref(), &path) {
            Ok(Some(m)) if m.table_id == table.spec.table_id => m,
            found => {
                for col in columns {
                    table.add_column(col)?;
                }
                let damage = match found {
                    Ok(None) => Vec::new(),
                    Ok(Some(_)) => vec![damage(
                        MANIFEST,
                        Vec::new(),
                        "the checkpoint is of another table",
                    )],
                    Err(e) => vec![damage(MANIFEST, Vec::new(), &e.to_string())],
                };
                return Ok((table, damage));
            }
        };
        let mut found = Vec::new();
        let mut fresh = BTreeSet::new();
        for col in columns {
            let known = manifest.identities.contains(&table.identity_of(&col));
            let (column, damage) = table.make_column(&col, known)?;
            found.extend(damage);
            if !known {
                fresh.insert(col.id());
            }
            table.spec.columns.push(col.clone());
            table.columns.insert(col.id(), (col, column));
        }
        table.dropped_epoch = manifest.dropped_epoch;
        let rows = read_file(fs.as_ref(), &path.join(rows_name(manifest.rows)))
            .and_then(|b| b.ok_or_else(|| damaged("the row file is missing")))
            .and_then(|b| decode_rows(&b));
        let mut rows = match rows {
            Ok(rows) => rows,
            Err(e) => {
                let ids = manifest.ranges.iter().map(|h| h.id).collect();
                found.push(damage(&rows_name(manifest.rows), ids, &e.to_string()));
                BTreeMap::new()
            }
        };
        for h in manifest.ranges {
            let generation = table.new_generation();
            let mut r = Range::new(generation, Service::CatchingUp, h.bound);
            r.keys = rows.remove(&h.id).unwrap_or_default();
            let mut touches: Vec<_> = (r.keys.iter())
                .flat_map(|(k, vs)| vs.iter().skip(1).map(move |v| (v.at, v.ts, k.clone())))
                .collect();
            touches.sort();
            r.touches = touches.into();
            r.bytes = (r.keys.iter())
                .flat_map(|(k, vs)| {
                    vs.iter()
                        .map(move |v| k.len() as u64 + v.row.as_ref().map_or(32, |r| r.bytes()))
                })
                .sum();
            (r.term, r.pos, r.low, r.closed, r.schema) = (h.term, h.pos, h.low, h.closed, h.schema);
            r.syncing = h.syncing.into_iter().chain(fresh.iter().copied()).collect();
            (r.tag, r.from_start) = (h.tag, h.from_start);
            table.ranges.insert(h.id, r);
        }
        let mut out: BTreeSet<RangeId> = found
            .iter()
            .flat_map(|d| d.ranges.iter().copied())
            .collect();
        if found.iter().any(|d| d.ranges.is_empty()) {
            out.extend(table.ranges.keys().copied());
        }
        for id in table.ranges.keys().copied().collect::<Vec<_>>() {
            let lost = (table.holding(id).into_iter()).any(|c| {
                table
                    .column_status(c, id)
                    .map_or(true, |s| s.damage.is_some())
            });
            if lost && out.insert(id) {
                found.push(damage(
                    "column",
                    vec![id],
                    "a column checkpoint does not hold the range",
                ));
            }
        }
        for id in out {
            table.fail_range(id, "the checkpoint is damaged");
        }
        Ok((table, found))
    }
}

fn damage(file: &str, ranges: Vec<RangeId>, reason: &str) -> Damage {
    Damage {
        file: file.to_owned(),
        ranges,
        reason: reason.to_owned(),
    }
}

fn decode_rows(bytes: &[u8]) -> io::Result<BTreeMap<RangeId, BTreeMap<Key, Vec<Version>>>> {
    let mut i = In::open(bytes, ROWS_MAGIC)?;
    let mut out = BTreeMap::new();
    let n = i.count(20)?;
    for _ in 0..n {
        let id = RangeId(i.u128()?);
        let keys = i.count(8)?;
        let mut map = BTreeMap::new();
        for _ in 0..keys {
            let key: Key = i.bytes()?.into();
            let n = i.count(17)?;
            let mut versions = Vec::with_capacity(n);
            for _ in 0..n {
                let (at, ts) = (i.u64()?, i.u64()?);
                let row = match i.u8()? {
                    0 => None,
                    _ => Some(Arc::new(get_row(&mut i)?)),
                };
                versions.push(Version { at, ts, row });
            }
            if versions
                .windows(2)
                .any(|w| w[0].at >= w[1].at || w[0].ts >= w[1].ts)
            {
                return Err(damaged("a key's versions are out of order"));
            }
            map.insert(key, versions);
        }
        out.insert(id, map);
    }
    Ok(out)
}

#[cfg(test)]
pub(super) fn corrupt_manifest(fs: &dyn Fs, dir: &Path) {
    let mut bytes = read_file(fs, &dir.join(MANIFEST)).unwrap().unwrap();
    bytes[20] ^= 1;
    write_file(fs, dir, MANIFEST, &bytes).unwrap();
}
