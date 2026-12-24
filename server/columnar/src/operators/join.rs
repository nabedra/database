//! Joining two sides by key.
//!
//! The smaller side is kept in a table and the other one passes by. When the smaller side does not
//! fit, both are divided by key into files and each pair of parts is joined alone. A part that
//! doesn't get smaller, because one key fills it, is read in blocks that do fit.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use arrow_buffer::NullBuffer;
use arrow_schema::{Field, Schema, SchemaRef};

use super::key::{By, Encoder};
use super::memory::{Held, Space};
use super::order::{Gather, even, fit};
use super::rows::{Rows, batch, batch_bytes, compact, held_bytes, joined, parts, placement, take};
use super::run::{Run, RunReader, RunWriter};
use super::table::{NONE, Table};
use super::{BATCH, PIECE_BYTES, TEXT_LIMIT};
use crate::{Error, Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum How {
    Inner,
    Left,
    Right,
    Full,
    /// The left rows that have a match, once each.
    Semi,
    /// The left rows that have none.
    Anti,
}

/// Says for each pair of rows, the left columns and then the right ones, whether they match.
/// Empty is no.
pub type Condition = Arc<dyn Fn(&RecordBatch) -> Result<BooleanArray> + Send + Sync>;

/// Leaves the left columns and then the right ones. `Semi` and `Anti` leave the left ones.
///
/// Rows come out in the order of the larger side, or part by part when the smaller one didn't fit
/// in memory. The same input and memory always give the same order.
#[derive(Clone)]
pub struct Join {
    /// Columns of the left and of the right that have to be equal, with the same types. An empty
    /// value equals nothing. Without any, all pairs are tried.
    pub on: Vec<(usize, usize)>,
    pub how: How,
    /// What else a pair has to meet.
    pub condition: Option<Condition>,
}

impl Join {
    pub fn run(&self, left: Rows, right: Rows, space: &Space) -> Result<Rows> {
        let plan = Arc::new(self.plan(left.schema(), right.schema(), space)?);
        let sides = [Side::Rows(left), Side::Rows(right)];
        let tasks = vec![Task::Join {
            sides,
            level: 0,
            before: usize::MAX,
        }];
        Ok(Rows::new(
            Arc::clone(&plan.output),
            Joined {
                plan,
                tasks,
                now: None,
                ready: Vec::new(),
            },
        ))
    }

    /// The columns the join leaves.
    pub fn output(&self, left: &SchemaRef, right: &SchemaRef) -> SchemaRef {
        self.schemas(left, right).1
    }

    /// Keeps one whole side in memory, so that several threads can pass parts of the other by it.
    /// Gives the batches back when they don't fit.
    pub fn lookup(
        &self,
        side: Built,
        batches: Vec<RecordBatch>,
        other: &SchemaRef,
        own: &SchemaRef,
        space: &Space,
    ) -> Result<std::result::Result<Lookup, Vec<RecordBatch>>> {
        let (left, right, side) = match side {
            Built::Left => (own, other, 0),
            Built::Right => (other, own, 1),
        };
        let plan = self.plan(left, right, space)?;
        let text: usize = batches.iter().map(batch_bytes).sum();
        let mut held = space.hold();
        if text > TEXT_LIMIT || !held.set(batches.iter().map(table_cost).sum()) {
            return Ok(Err(batches));
        }
        let track = plan.tracks(side);
        let table = Arc::new(InTable::new(&plan, side, batches, track)?);
        held.set(table.size().min(held.bytes()));
        Ok(Ok(Lookup {
            plan: Arc::new(plan),
            side,
            table,
            _held: Arc::new(held),
        }))
    }

    fn schemas(&self, left: &SchemaRef, right: &SchemaRef) -> (SchemaRef, SchemaRef) {
        let schemas = [left, right];
        let optional = |schema: &Schema, empty: bool| -> Vec<Field> {
            let field = |f: &Arc<Field>| f.as_ref().clone().with_nullable(empty || f.is_nullable());
            schema.fields().iter().map(field).collect()
        };
        let mut both = optional(schemas[0], false);
        both.extend(optional(schemas[1], false));
        let output = if matches!(self.how, How::Semi | How::Anti) {
            Arc::clone(schemas[0])
        } else {
            let mut fields = optional(schemas[0], matches!(self.how, How::Right | How::Full));
            fields.extend(optional(
                schemas[1],
                matches!(self.how, How::Left | How::Full),
            ));
            Arc::new(Schema::new(fields))
        };
        (Arc::new(Schema::new(both)), output)
    }

    fn plan(&self, left: &SchemaRef, right: &SchemaRef, space: &Space) -> Result<Plan> {
        for (a, b) in &self.on {
            let (x, y) = (super::rows::kind(left, *a)?, super::rows::kind(right, *b)?);
            if x != y {
                let (a, b) = (left.field(*a).name(), right.field(*b).name());
                return Err(Error::Type(format!("'{a}' is {x} and '{b}' is {y}")));
            }
            super::key::bits(x)?;
        }
        let (pairs, output) = self.schemas(left, right);
        let keys = [
            self.on.iter().map(|on| on.0).collect::<Vec<_>>(),
            self.on.iter().map(|on| on.1).collect(),
        ];
        Ok(Plan {
            how: self.how,
            condition: self.condition.clone(),
            keys,
            schemas: [Arc::clone(left), Arc::clone(right)],
            pairs,
            output,
            space: space.clone(),
        })
    }
}

/// The side a [`Lookup`] keeps in memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Built {
    Left,
    Right,
}

/// One side of a join in memory. Clones share it.
#[derive(Clone)]
pub struct Lookup {
    plan: Arc<Plan>,
    side: usize,
    table: Arc<InTable>,
    _held: Arc<Held>,
}

impl Lookup {
    /// Joins some rows of the other side, in their order.
    pub fn pass(&self, rows: Rows) -> Result<Rows> {
        let mut probe = Probe::new(
            &self.plan,
            self.side,
            Arc::clone(&self.table),
            Side::Rows(rows),
            self.plan.space.hold(),
        )?;
        probe.shared = true;
        Ok(Rows::new(
            Arc::clone(&self.plan.output),
            Joined {
                plan: Arc::clone(&self.plan),
                tasks: Vec::new(),
                now: Some(probe),
                ready: Vec::new(),
            },
        ))
    }

    /// Whether [`Lookup::rest`] can have rows.
    pub fn owes(&self) -> bool {
        self.plan.tracks(self.side)
    }

    /// The rows of the side in memory that leave alone. Call it when all the others have passed.
    pub fn rest(&self) -> Rows {
        let schema = Arc::clone(&self.plan.output);
        if !self.owes() {
            return Rows::new(schema, None);
        }
        let (plan, table) = (Arc::clone(&self.plan), Arc::clone(&self.table));
        let (side, mut left) = chosen(&plan, self.side, &table.rows, &table.found());
        let batches = std::iter::from_fn(move || {
            let next = left.next(BATCH).transpose()?;
            Some(next.and_then(|(columns, count)| plan.alone(side, columns, count)))
        });
        Rows::new(schema, batches)
    }
}

struct Plan {
    how: How,
    condition: Option<Condition>,
    /// The key columns of the left and of the right.
    keys: [Vec<usize>; 2],
    schemas: [SchemaRef; 2],
    /// Both sides together, as the condition sees them.
    pairs: SchemaRef,
    output: SchemaRef,
    space: Space,
}

impl Plan {
    /// Whether rows of a side without a match leave too.
    fn keeps(&self, side: usize) -> bool {
        match self.how {
            How::Full => true,
            How::Left | How::Anti => side == 0,
            How::Right => side == 1,
            How::Inner | How::Semi => false,
        }
    }

    /// Whether only left rows leave, each at most once.
    fn once(&self) -> bool {
        matches!(self.how, How::Semi | How::Anti)
    }

    /// Whether it matters which rows of the side in a table found a match.
    fn tracks(&self, side: usize) -> bool {
        self.keeps(side) || self.once() && side == 0
    }

    fn encoder(&self, side: usize) -> Result<Encoder> {
        let schema = &self.schemas[side];
        let by = self.keys[side].iter().copied().map(By::asc);
        Encoder::new(|column| schema.field(column).data_type(), by)
    }

    /// Rows of one side, with the other side empty.
    fn alone(&self, side: usize, own: Vec<ArrayRef>, count: usize) -> Result<RecordBatch> {
        if self.once() {
            return batch(&self.output, own, count);
        }
        let other = self.schemas[1 - side].fields().iter();
        let other: Vec<ArrayRef> = other
            .map(|field| arrow_array::new_null_array(field.data_type(), count))
            .collect();
        let [left, right] = if side == 0 {
            [own, other]
        } else {
            [other, own]
        };
        batch(&self.output, [left, right].concat(), count)
    }
}

/// Which rows have a value in every key column.
fn complete(rows: &RecordBatch, keys: &[usize]) -> Option<NullBuffer> {
    let nulls = keys.iter().fold(None, |all: Option<NullBuffer>, key| {
        NullBuffer::union(all.as_ref(), rows.column(*key).nulls())
    });
    nulls.filter(|nulls| nulls.null_count() > 0)
}

enum Side {
    Rows(Rows),
    /// Batches that were already read with their memory, and the rest.
    Begun(std::vec::IntoIter<RecordBatch>, Held, Box<Side>),
    Run(Run, RunReader),
}

impl Iterator for Side {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Rows(rows) => rows.next(),
            Self::Begun(first, held, rest) => first.next().map(Ok).or_else(|| {
                held.set(0);
                rest.next()
            }),
            Self::Run(_, reader) => reader.next(),
        }
    }
}

enum Task {
    /// Two sides, how many times they were divided, and the size of the smaller one before.
    Join {
        sides: [Side; 2],
        level: u64,
        before: usize,
    },
    /// Two sides that are not divided further.
    Blocks { runs: [Run; 2] },
    /// Rows of a side that can't match.
    Alone { side: usize, rows: RunReader },
}

struct Joined {
    plan: Arc<Plan>,
    /// What is left, the next one last.
    tasks: Vec<Task>,
    now: Option<Probe>,
    /// Batches to give, the next one last.
    ready: Vec<RecordBatch>,
}

/// Memory for a side in a table: its rows, a copy of them side by side, keys and places.
fn table_cost(rows: &RecordBatch) -> usize {
    3 * batch_bytes(rows) + 72 * rows.num_rows()
}

impl Joined {
    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(next) = self.ready.pop() {
                if next.num_rows() > 0 {
                    return Ok(Some(next));
                }
                continue;
            }
            if let Some(probe) = &mut self.now {
                if !probe.advance(&self.plan, &mut self.ready)? {
                    self.now = None;
                }
                self.ready.reverse();
                continue;
            }
            match self.tasks.pop() {
                None => return Ok(None),
                Some(Task::Alone { side, mut rows }) => {
                    if let Some(next) = rows.next().transpose()? {
                        let rows_now = next.columns().to_vec();
                        self.ready
                            .push(self.plan.alone(side, rows_now, next.num_rows())?);
                        self.tasks.push(Task::Alone { side, rows });
                    }
                }
                Some(Task::Join {
                    sides,
                    level,
                    before,
                }) => self.begin(sides, level, before)?,
                Some(Task::Blocks { runs }) => {
                    self.now = Some(Probe::blocks(&self.plan, runs)?);
                }
            }
        }
    }

    /// Reads both sides in turn until one ends. That is the smaller one, and it goes in a table.
    fn begin(&mut self, mut sides: [Side; 2], level: u64, before: usize) -> Result<()> {
        let mut held = [self.plan.space.hold(), self.plan.space.hold()];
        let mut read: [Vec<RecordBatch>; 2] = [Vec::new(), Vec::new()];
        let mut bytes = [0usize; 2];
        let mut text = 0;
        let ended = loop {
            // Sizes of files are known, so only the smaller one is read.
            let side = match &sides {
                [Side::Run(left, _), Side::Run(right, _)] => usize::from(right.size < left.size),
                _ => usize::from(bytes[1] < bytes[0]),
            };
            let Some(next) = sides[side].next().transpose()? else {
                break Some(side);
            };
            let next = compact(next)?;
            let size = batch_bytes(&next);
            text += size;
            let cost = held[side].bytes() + table_cost(&next);
            let fits = held[side].reach(cost) && text <= TEXT_LIMIT;
            if !fits {
                // It is in memory until it is written.
                held[side].need(cost)?;
            }
            bytes[side] += size + 1;
            read[side].push(next);
            // One batch is always taken.
            if !fits && read[side].len() > 1 {
                break None;
            }
        };
        let [left, right] = sides;
        let [a, b] = read;
        let [mine, others] = held;
        if let Some(side) = ended {
            let (rows, held, other) = if side == 0 {
                (a, mine, Side::Begun(b.into_iter(), others, Box::new(right)))
            } else {
                (b, others, Side::Begun(a.into_iter(), mine, Box::new(left)))
            };
            self.now = Some(Probe::table(&self.plan, side, rows, other, held)?);
            return Ok(());
        }
        let sides = [
            Side::Begun(a.into_iter(), mine, Box::new(left)),
            Side::Begun(b.into_iter(), others, Box::new(right)),
        ];
        // Once a division barely helps, one key has most of the rows.
        let smaller = |sides: &[Side; 2]| {
            let size = |side: &Side| match side {
                Side::Begun(_, _, rest) => match rest.as_ref() {
                    Side::Run(run, _) => run.size,
                    _ => usize::MAX,
                },
                _ => usize::MAX,
            };
            size(&sides[0]).min(size(&sides[1]))
        };
        let now = smaller(&sides);
        if self.plan.keys[0].is_empty() || level > 0 && now > before / 2 {
            let mut runs = Vec::new();
            for (side, rows) in sides.into_iter().enumerate() {
                // What was divided before is in a file that can be read again.
                if let Side::Begun(_, _, rest) = &rows
                    && let Side::Run(run, _) = rest.as_ref()
                {
                    runs.push(run.clone());
                    continue;
                }
                let schema = &self.plan.schemas[side];
                let mut writer = RunWriter::new(schema, &self.plan.space)?;
                for next in rows {
                    writer.write(next?)?;
                }
                runs.push(writer.finish()?);
            }
            if let Ok(runs) = <[Run; 2]>::try_from(runs) {
                self.tasks.push(Task::Blocks { runs });
            }
            return Ok(());
        }
        self.divide(sides, level, now)
    }

    fn divide(&mut self, sides: [Side; 2], level: u64, before: usize) -> Result<()> {
        const PARTS: usize = 16;
        let mut runs: Vec<Vec<Run>> = Vec::new();
        for (side, rows) in sides.into_iter().enumerate() {
            let schema = &self.plan.schemas[side];
            let space = &self.plan.space;
            let mut files = (0..PARTS)
                .map(|_| Ok((RunWriter::new(schema, space)?, Vec::new(), 0)))
                .collect::<Result<Vec<_>>>()?;
            let mut alone = RunWriter::new(schema, space)?;
            let (mut held, mut waits) = (space.hold(), 0);
            for next in rows {
                let next = next?;
                let hashes = placement(&next, &self.plan.keys[side], 1 + level)?;
                let nulls = complete(&next, &self.plan.keys[side]);
                let mut lonely = Vec::new();
                for (rows, file) in parts(&hashes, PARTS).into_iter().zip(&mut files) {
                    let (mut matching, mut single) = (rows, Vec::new());
                    if let Some(nulls) = &nulls {
                        (matching, single) = matching
                            .into_iter()
                            .partition(|row| nulls.is_valid(*row as usize));
                    }
                    lonely.extend(single);
                    if matching.is_empty() {
                        continue;
                    }
                    let count = matching.len();
                    let part = take(next.columns(), &UInt32Array::from(matching))?;
                    let part = batch(schema, part, count)?;
                    let (writer, waiting, size) = file;
                    *size += held_bytes(&part);
                    waits += held_bytes(&part);
                    waiting.push(part);
                    if *size > PIECE_BYTES / 2 {
                        writer.write(joined(schema, std::mem::take(waiting))?)?;
                        waits -= std::mem::take(size);
                    }
                }
                held.need(waits)?;
                if self.plan.keeps(side) && !lonely.is_empty() {
                    let count = lonely.len();
                    let rows = take(next.columns(), &UInt32Array::from(lonely))?;
                    alone.write(batch(schema, rows, count)?)?;
                }
            }
            let mut made = Vec::new();
            for (mut writer, waiting, _) in files {
                if !waiting.is_empty() {
                    writer.write(joined(schema, waiting)?)?;
                }
                made.push(writer.finish()?);
            }
            runs.push(made);
            if self.plan.keeps(side) {
                let rows = alone.finish()?.read()?;
                self.tasks.push(Task::Alone { side, rows });
            }
        }
        let (right, left) = (
            runs.pop().unwrap_or_default(),
            runs.pop().unwrap_or_default(),
        );
        for (left, right) in left.into_iter().zip(right).rev() {
            let (a, b) = (left.read()?, right.read()?);
            let sides = [Side::Run(left, a), Side::Run(right, b)];
            self.tasks.push(Task::Join {
                sides,
                level: level + 1,
                before,
            });
        }
        Ok(())
    }
}

impl Iterator for Joined {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

/// The rows of one side in memory, by key.
struct InTable {
    rows: RecordBatch,
    table: Table,
    /// Where the rows of each key start in `order`. Empty when each row has a key of its own.
    starts: Vec<u32>,
    order: Vec<u32>,
    /// Rows that found a match, when that matters.
    matched: Vec<AtomicBool>,
    even: bool,
}

impl InTable {
    /// What it takes once it is made.
    fn size(&self) -> usize {
        batch_bytes(&self.rows)
            + self.table.size()
            + 4 * (self.starts.capacity() + self.order.capacity())
            + self.matched.capacity()
    }

    /// The rows that found a match.
    fn found(&self) -> Vec<bool> {
        let found = self.matched.iter();
        found.map(|row| row.load(Ordering::Relaxed)).collect()
    }

    fn new(plan: &Plan, side: usize, batches: Vec<RecordBatch>, track: bool) -> Result<Self> {
        let rows = joined(&plan.schemas[side], batches)?;
        let count = rows.num_rows();
        let mut table = Table::default();
        let (mut starts, mut order) = (Vec::new(), Vec::new());
        if !plan.keys[side].is_empty() {
            let keys = plan.encoder(side)?.encode(rows.columns(), count)?;
            let (mut ids, mut fresh) = (Vec::new(), Vec::new());
            table.insert(&keys, &mut ids, &mut fresh);
            let nulls = complete(&rows, &plan.keys[side]);
            if nulls.is_some() || table.len() < count {
                // Rows with an empty key stay in the table, but nothing finds them.
                starts = vec![0u32; table.len() + 1];
                let valid = |row: usize| nulls.as_ref().is_none_or(|nulls| nulls.is_valid(row));
                for (row, id) in ids.iter().enumerate() {
                    starts[*id as usize + 1] += u32::from(valid(row));
                }
                for id in 0..table.len() {
                    starts[id + 1] += starts[id];
                }
                let mut next = starts.clone();
                order = vec![0; starts[table.len()] as usize];
                for (row, id) in ids.iter().enumerate() {
                    if valid(row) {
                        let place = &mut next[*id as usize];
                        order[*place as usize] = row as u32;
                        *place += 1;
                    }
                }
            }
        }
        Ok(Self {
            even: even(rows.columns()),
            matched: if track {
                (0..count).map(|_| AtomicBool::new(false)).collect()
            } else {
                Vec::new()
            },
            rows,
            table,
            starts,
            order,
        })
    }
}

/// A batch of the other side and how far its pairs were made.
struct Passing {
    rows: RecordBatch,
    /// The key of each row in the table, or `NONE`.
    ids: Vec<u32>,
    row: usize,
    /// Matches of `row` that were given.
    given: usize,
    matched: Vec<bool>,
    even: bool,
    /// Rows of the other side before this batch.
    before: usize,
}

/// The other side passing by a table, or by several, one block after the other.
struct Probe {
    side: usize,
    built: Arc<InTable>,
    /// Others pass by the same table, so none of them says what it owes.
    shared: bool,
    encoder: Encoder,
    rows: Side,
    passing: Option<Passing>,
    /// Without blocks, a row without a match leaves at once.
    blocks: Option<Blocks>,
    before: usize,
    /// Rows of a side that leave alone, or for having a match.
    leaving: Option<(usize, Gather)>,
    ended: bool,
    held: Held,
}

/// What is left of the smaller side, and what is known of every row of the other.
struct Blocks {
    build: RunReader,
    next: Option<RecordBatch>,
    probe: Run,
    matched: Vec<bool>,
    last: bool,
}

impl Probe {
    fn table(
        plan: &Plan,
        side: usize,
        rows: Vec<RecordBatch>,
        other: Side,
        mut held: Held,
    ) -> Result<Self> {
        let built = Arc::new(InTable::new(plan, side, rows, plan.tracks(side))?);
        held.set(built.size().min(held.bytes()));
        Self::new(plan, side, built, other, held)
    }

    fn new(plan: &Plan, side: usize, built: Arc<InTable>, other: Side, held: Held) -> Result<Self> {
        Ok(Self {
            side,
            built,
            shared: false,
            encoder: plan.encoder(1 - side)?,
            rows: other,
            passing: None,
            blocks: None,
            before: 0,
            leaving: None,
            ended: false,
            held,
        })
    }

    fn blocks(plan: &Plan, runs: [Run; 2]) -> Result<Self> {
        let side = usize::from(runs[1].size < runs[0].size);
        let [left, right] = runs;
        let (build, probe) = if side == 0 {
            (left, right)
        } else {
            (right, left)
        };
        let other = Side::Run(probe.clone(), probe.read()?);
        let mut made = Self::table(plan, side, Vec::new(), other, plan.space.hold())?;
        made.blocks = Some(Blocks {
            build: build.read()?,
            next: None,
            probe,
            matched: Vec::new(),
            last: false,
        });
        made.load(plan)?;
        Ok(made)
    }

    /// Reads the next block that fits. False when there are no more.
    fn load(&mut self, plan: &Plan) -> Result<bool> {
        let Some(blocks) = &mut self.blocks else {
            return Ok(false);
        };
        let mut rows = Vec::new();
        let mut text = 0;
        self.held.set(0);
        loop {
            let next = match blocks.next.take() {
                Some(next) => Some(next),
                None => blocks.build.next().transpose()?,
            };
            let Some(next) = next else { break };
            let next = compact(next)?;
            text += batch_bytes(&next);
            let cost = self.held.bytes() + table_cost(&next);
            if !self.held.reach(cost) || text > TEXT_LIMIT {
                if !rows.is_empty() {
                    blocks.next = Some(next);
                    break;
                }
                self.held.need(cost)?;
            }
            rows.push(next);
        }
        if rows.is_empty() {
            return Ok(false);
        }
        self.built = Arc::new(InTable::new(plan, self.side, rows, plan.tracks(self.side))?);
        self.held.set(self.built.size().min(self.held.bytes()));
        self.rows = Side::Run(blocks.probe.clone(), blocks.probe.read()?);
        self.before = 0;
        Ok(true)
    }

    /// Adds some batches to `out`, in order. False at the end.
    fn advance(&mut self, plan: &Plan, out: &mut Vec<RecordBatch>) -> Result<bool> {
        if let Some((side, rows)) = &mut self.leaving {
            if let Some((columns, count)) = rows.next(BATCH)? {
                out.push(plan.alone(*side, columns, count)?);
            } else {
                self.leaving = None;
            }
            return Ok(true);
        }
        if self.ended {
            return Ok(false);
        }
        if self.passing.is_none() {
            let Some(rows) = self.rows.next().transpose()? else {
                return self.end(plan);
            };
            let count = rows.num_rows();
            if let Some(blocks) = self.blocks.as_ref().filter(|blocks| blocks.last) {
                let matched = &blocks.matched[self.before..self.before + count];
                self.leaving = Some(chosen(plan, 1 - self.side, &rows, matched));
                self.before += count;
                return Ok(true);
            }
            let mut ids = Vec::new();
            if !plan.keys[0].is_empty() {
                let keys = &plan.keys[1 - self.side];
                let codes = self.encoder.encode(rows.columns(), count)?;
                self.built.table.find(&codes, &mut ids);
                if let Some(nulls) = complete(&rows, keys) {
                    ids.iter_mut().enumerate().for_each(|(row, id)| {
                        if nulls.is_null(row) {
                            *id = NONE;
                        }
                    });
                }
            }
            self.passing = Some(Passing {
                ids,
                row: 0,
                given: 0,
                matched: vec![false; count],
                even: even(rows.columns()),
                before: self.before,
                rows,
            });
            self.before += count;
        }
        let Some(mut passing) = self.passing.take() else {
            return Ok(true);
        };
        if self.pass(plan, &mut passing, out)? {
            self.passed(plan, &passing);
        } else {
            self.passing = Some(passing);
        }
        Ok(true)
    }

    /// Makes the next pairs of a batch. True when it made the last ones.
    fn pass(
        &mut self,
        plan: &Plan,
        passing: &mut Passing,
        out: &mut Vec<RecordBatch>,
    ) -> Result<bool> {
        let built = &*self.built;
        let count = passing.rows.num_rows();
        // Rows without a match can take their place among the others when nothing else decides.
        let inline = plan.keeps(1 - self.side)
            && !plan.once()
            && plan.condition.is_none()
            && self.blocks.is_none();
        let (mut probe, mut build): (Vec<u32>, Vec<u32>) =
            (Vec::with_capacity(BATCH), Vec::with_capacity(BATCH));
        if plan.once() && plan.condition.is_none() && !plan.keys[0].is_empty() {
            // No pairs are needed to know which rows have a match.
            for (row, id) in passing.ids.iter().enumerate() {
                if *id == NONE {
                    continue;
                }
                let (start, end) = matches(built, *id);
                passing.matched[row] = end > start;
                if self.side == 0 {
                    for place in start..end {
                        let row = if built.starts.is_empty() {
                            place
                        } else {
                            built.order[place] as usize
                        };
                        built.matched[row].store(true, Ordering::Relaxed);
                    }
                }
            }
            return Ok(true);
        }
        if plan.keys[0].is_empty() {
            let all = built.rows.num_rows();
            while passing.row < count && probe.len() < BATCH {
                let end = all.min(passing.given + BATCH - probe.len());
                build.extend(passing.given as u32..end as u32);
                probe.resize(build.len(), passing.row as u32);
                passing.given = end;
                if end == all {
                    if all == 0 && inline {
                        probe.push(passing.row as u32);
                        build.push(NONE);
                    }
                    (passing.row, passing.given) = (passing.row + 1, 0);
                }
            }
        } else {
            while passing.row < count && probe.len() < BATCH {
                let row = passing.row;
                let id = passing.ids[row];
                let (start, end) = if id == NONE {
                    (0, 0)
                } else {
                    matches(built, id)
                };
                if start == end {
                    if inline {
                        probe.push(row as u32);
                        build.push(NONE);
                    }
                    passing.row += 1;
                    continue;
                }
                let from = start + passing.given;
                let to = end.min(from + BATCH - probe.len());
                if built.starts.is_empty() {
                    build.extend(from as u32..to as u32);
                } else {
                    build.extend_from_slice(&built.order[from..to]);
                }
                probe.resize(build.len(), row as u32);
                passing.given += to - from;
                if to == end {
                    (passing.row, passing.given) = (row + 1, 0);
                }
            }
        }
        let done = passing.row == count;
        let (mut probe, mut build) = (probe.as_slice(), build.as_slice());
        while !probe.is_empty() {
            let mut rows = probe.len();
            if !passing.even {
                rows = rows.min(fit(passing.rows.columns(), &probe[..rows]));
            }
            if !built.even {
                rows = rows.min(fit(built.rows.columns(), &build[..rows]));
            }
            let ((a, more), (b, other)) = (probe.split_at(rows), build.split_at(rows));
            (probe, build) = (more, other);
            self::pairs(plan, built, self.side, passing, a, b, out)?;
        }
        Ok(done)
    }

    /// Notes what a batch found, and lets go the rows that are owed after all its pairs.
    fn passed(&mut self, plan: &Plan, passing: &Passing) {
        let side = 1 - self.side;
        if let Some(blocks) = &mut self.blocks {
            let end = passing.before + passing.matched.len();
            blocks.matched.resize(end.max(blocks.matched.len()), false);
            let known = &mut blocks.matched[passing.before..end];
            known
                .iter_mut()
                .zip(&passing.matched)
                .for_each(|(known, now)| *known |= now);
            return;
        }
        let inline = !plan.once() && plan.condition.is_none();
        if plan.keeps(side) && !inline || plan.once() && side == 0 {
            self.leaving = Some(chosen(plan, side, &passing.rows, &passing.matched));
        }
    }

    /// The other side ended: rows of the table that are owed, and then the next block.
    fn end(&mut self, plan: &Plan) -> Result<bool> {
        if self.blocks.as_ref().is_some_and(|blocks| blocks.last) {
            self.ended = true;
            return Ok(true);
        }
        if self.shared {
            self.ended = true;
            return Ok(true);
        }
        if !self.built.matched.is_empty() {
            let matched = self.built.found();
            self.leaving = Some(chosen(plan, self.side, &self.built.rows, &matched));
        }
        if self.load(plan)? {
            return Ok(true);
        }
        // Every block has passed, so it is known what each row of the other side found.
        let side = 1 - self.side;
        match &mut self.blocks {
            Some(blocks) if plan.keeps(side) || plan.once() && side == 0 => {
                blocks.last = true;
                self.rows = Side::Run(blocks.probe.clone(), blocks.probe.read()?);
                self.before = 0;
            }
            _ => self.ended = true,
        }
        Ok(true)
    }
}

/// The places of a key's rows in the table.
fn matches(built: &InTable, id: u32) -> (usize, usize) {
    let id = id as usize;
    if built.starts.is_empty() {
        (id, id + 1)
    } else {
        (built.starts[id] as usize, built.starts[id + 1] as usize)
    }
}

/// The rows of a side that leave by themselves: with a match in `Semi`, and otherwise without.
fn chosen(plan: &Plan, side: usize, rows: &RecordBatch, matched: &[bool]) -> (usize, Gather) {
    let wanted = plan.how == How::Semi;
    let picked = matched
        .iter()
        .enumerate()
        .filter(|(_, matched)| **matched == wanted);
    let picked = picked.map(|(row, _)| row as u32).collect();
    (side, Gather::new(rows.columns().to_vec(), picked))
}

/// Rows of a side for some pairs, where `NONE` is an empty row.
/// The columns in `known` are taken from there.
fn picked(from: &RecordBatch, rows: &[u32], known: &[(usize, &ArrayRef)]) -> Result<Vec<ArrayRef>> {
    let whole = rows.len() == from.num_rows()
        && rows.iter().enumerate().all(|(at, row)| at == *row as usize);
    if whole {
        return Ok(from.columns().to_vec());
    }
    let rows = if rows.contains(&NONE) {
        let rows = rows.iter().map(|row| (*row != NONE).then_some(*row));
        rows.collect::<UInt32Array>()
    } else {
        UInt32Array::from(rows.to_vec())
    };
    let columns = from.columns().iter().enumerate();
    let columns = columns.map(
        |(at, column)| match known.iter().find(|(known, _)| *known == at) {
            Some((_, array)) => Ok(Arc::clone(array)),
            None => Ok(arrow_select::take::take(column, &rows, None)?),
        },
    );
    columns.collect()
}

/// Checks some pairs, notes who found a match and gives the ones that leave.
fn pairs(
    plan: &Plan,
    built: &InTable,
    side: usize,
    passing: &mut Passing,
    probe: &[u32],
    build: &[u32],
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    let mut mask = None;
    let mut made = None;
    if !plan.once() || plan.condition.is_some() {
        let other = picked(&passing.rows, probe, &[])?;
        // A key that is equal has the same bytes on both sides, and is already here.
        let known: Vec<(usize, &ArrayRef)> = if build.contains(&NONE) {
            Vec::new()
        } else {
            let keys = plan.keys[side].iter().zip(&plan.keys[1 - side]);
            let same = |array: &ArrayRef| {
                let kind = array.data_type();
                !kind.is_floating() && !kind.is_nested()
            };
            keys.map(|(built, passing)| (*built, &other[*passing]))
                .filter(|(_, array)| same(array))
                .collect()
        };
        let one = picked(&built.rows, build, &known)?;
        let columns = if side == 0 {
            [one, other]
        } else {
            [other, one]
        }
        .concat();
        if let Some(condition) = &plan.condition {
            let all = batch(&plan.pairs, columns.clone(), probe.len())?;
            let met = condition(&all)?;
            if met.len() != probe.len() {
                return Err(Error::Type(
                    "a condition gave another number of rows".into(),
                ));
            }
            mask = Some(if met.null_count() > 0 {
                arrow_select::filter::prep_null_mask_filter(&met)
            } else {
                met
            });
        }
        made = Some(columns);
    }
    let track = !built.matched.is_empty();
    for (at, (row, other)) in probe.iter().zip(build).enumerate() {
        if *other != NONE && mask.as_ref().is_none_or(|mask| mask.value(at)) {
            passing.matched[*row as usize] = true;
            if track {
                built.matched[*other as usize].store(true, Ordering::Relaxed);
            }
        }
    }
    if plan.once() {
        return Ok(());
    }
    let Some(columns) = made else { return Ok(()) };
    match mask {
        Some(mask) if mask.true_count() < mask.len() => {
            let rows = mask.true_count();
            let columns = columns
                .iter()
                .map(|array| Ok(arrow_select::filter::filter(array, &mask)?))
                .collect::<Result<Vec<_>>>()?;
            out.push(batch(&plan.output, columns, rows)?);
        }
        _ => out.push(batch(&plan.output, columns, probe.len())?),
    }
    Ok(())
}
