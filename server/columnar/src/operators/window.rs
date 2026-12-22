//! Ranks and totals over other rows.
//!
//! The rows are sorted by group and order. Each function then reads them from the start to the end
//! with readers of its own: one where its frame ends and one where it begins. So a group can be
//! larger than memory. Totals of a whole group come from [`Total`], whose groups are in the same
//! order.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Int64Type, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use super::frame::{Edge, Slide, slide};
use super::key::{By, Encoder, Keys};
use super::memory::{Held, Space};
use super::rows::{Rows, batch, kind};
use super::run::{Picks, Run, RunReader, Spool};
use super::sort::Sorter;
use super::total::{Finish, Function, Total};
use super::{BATCH, BATCH_BYTES};
use crate::{Error, Result};

/// What a window gives next to each row. All but `Total` need an order.
#[derive(Clone, Debug, PartialEq)]
pub enum WindowFunction {
    RowNumber,
    Rank,
    DenseRank,
    /// The number, from 1, of the row's part when its group is divided into this many.
    Buckets(usize),
    /// The value `rows` rows before, or this row's value in the column `default`.
    Previous {
        column: usize,
        rows: usize,
        default: Option<usize>,
    },
    /// The value `rows` rows after, or this row's value in the column `default`.
    Next {
        column: usize,
        rows: usize,
        default: Option<usize>,
    },
    /// The value in the first row of the frame.
    First(usize),
    /// The value in the last row of the frame.
    Last(usize),
    /// Without an order the total of the group. Otherwise of the frame, exact even when the
    /// function has an error.
    Total(Function),
}

/// The start of a frame. It always ends at this row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Last {
    /// This many rows, with this one.
    Rows(usize),
    /// The rows at most this much before in the order, which is one date or timestamp. Rows equal
    /// to this one are in.
    Seconds(i64),
}

/// One column of a window. Without `last`, a frame goes from the first row of the group to this
/// one, with the rows equal to it in the order.
#[derive(Clone, Debug, PartialEq)]
pub struct Over {
    pub name: String,
    pub function: WindowFunction,
    pub last: Option<Last>,
}

/// Adds columns computed over the rows with the same values in `per`, in an order.
///
/// Rows come out by group and order. Those that are equal in the order are ordered by all their
/// columns, so a row's number does not depend on how it arrived.
#[derive(Clone, Debug, Default)]
pub struct Window {
    pub per: Vec<usize>,
    pub order: Vec<By>,
    pub functions: Vec<Over>,
}

impl Window {
    pub fn run(&self, rows: Rows, space: &Space) -> Result<Rows> {
        let input = Arc::clone(rows.schema());
        let mut fields: Vec<Field> = input.fields().iter().map(|f| f.as_ref().clone()).collect();
        for over in &self.functions {
            let (kind, empty) = self.output(&input, over)?;
            fields.push(Field::new(&over.name, kind, empty));
        }
        let schema = Arc::new(Schema::new(fields));
        let by: Vec<By> = self
            .per
            .iter()
            .copied()
            .map(By::asc)
            .chain(self.order.iter().copied())
            .collect();
        let mut sorter = Sorter::new(&input, &by, true, None, space)?;
        // One total for all the functions of whole groups, and for the size of the groups.
        let mut total = Total {
            keys: self.per.clone(),
            functions: Vec::new(),
        };
        for over in &self.functions {
            match &over.function {
                WindowFunction::Total(function) if self.order.is_empty() => {
                    total.functions.push((over.name.clone(), function.clone()));
                }
                WindowFunction::Buckets(_) => {
                    total
                        .functions
                        .push((over.name.clone(), Function::CountRows));
                }
                _ => {}
            }
        }
        let mut totals = if total.functions.is_empty() {
            None
        } else {
            Some(total.work(&input, space)?)
        };
        let (window, output, space) = (self.clone(), Arc::clone(&schema), space.clone());
        Ok(Rows::later(schema, move || {
            for next in rows {
                let next = next?;
                if let Some(totals) = &mut totals {
                    totals.push(&next)?;
                }
                sorter.push(next)?;
            }
            let totals = totals.map(|totals| totals.finish()).transpose()?;
            Windowed::new(&window, &input, output, sorter, totals, &space)
        }))
    }

    /// Checks a function and gives the type of its column, and whether it can be empty.
    fn output(&self, input: &Schema, over: &Over) -> Result<(DataType, bool)> {
        let refuse = |why: &str| Err(Error::Type(format!("'{}' {why}", over.name)));
        if self.order.is_empty() {
            if !matches!(over.function, WindowFunction::Total(_)) {
                return refuse("needs an order");
            }
            if over.last.is_some() {
                return refuse("needs an order to have last rows");
            }
        }
        match over.last {
            Some(Last::Rows(0)) => return refuse("needs at least one row"),
            Some(Last::Seconds(seconds)) => {
                let [by] = self.order.as_slice() else {
                    return refuse("needs an order of one date or timestamp to have last seconds");
                };
                let of = kind(input, by.column)?;
                if !matches!(of, DataType::Date32 | DataType::Timestamp(..)) || seconds < 0 {
                    return refuse("needs an order of one date or timestamp to have last seconds");
                }
            }
            _ => {}
        }
        Ok(match &over.function {
            WindowFunction::RowNumber | WindowFunction::Rank | WindowFunction::DenseRank => {
                (DataType::Int64, false)
            }
            WindowFunction::Buckets(0) => return refuse("needs at least one bucket"),
            WindowFunction::Buckets(_) => (DataType::Int64, false),
            WindowFunction::Previous {
                column, default, ..
            }
            | WindowFunction::Next {
                column, default, ..
            } => {
                let of = kind(input, *column)?;
                if let Some(default) = default
                    && kind(input, *default)? != of
                {
                    return refuse("has a default of another type");
                }
                (of.clone(), true)
            }
            WindowFunction::First(column) | WindowFunction::Last(column) => {
                (kind(input, *column)?.clone(), true)
            }
            WindowFunction::Total(function) => function.output(input)?,
        })
    }
}

/// Where each group and each set of equal rows begins.
struct Marks {
    groups: Encoder,
    order: Encoder,
    last: Option<(Keys, Keys)>,
}

impl Marks {
    fn add(&mut self, rows: &RecordBatch) -> Result<(BooleanArray, BooleanArray)> {
        let (columns, count) = (rows.columns(), rows.num_rows());
        let groups = self.groups.encode(columns, count)?;
        let order = self.order.encode(columns, count)?;
        let begins = |keys: &Keys, last: Option<&Keys>| -> Vec<bool> {
            (0..count)
                .map(|row| match (row, last) {
                    (0, None) => true,
                    (0, Some(last)) => !keys.same(0, last, 0),
                    _ => !keys.same(row, keys, row - 1),
                })
                .collect()
        };
        let group = begins(&groups, self.last.as_ref().map(|last| &last.0));
        let mut peer = begins(&order, self.last.as_ref().map(|last| &last.1));
        peer.iter_mut()
            .zip(&group)
            .for_each(|(peer, group)| *peer |= *group);
        self.last = Some((groups.only(count - 1), order.only(count - 1)));
        Ok((group.into(), peer.into()))
    }
}

/// Reads the sorted rows once, from any place on.
struct Cursor {
    reader: RunReader,
    /// Columns of the input.
    width: usize,
    columns: Vec<ArrayRef>,
    groups: BooleanArray,
    peers: BooleanArray,
    row: usize,
    /// Rows before this one, and before the first of its group.
    at: u64,
    first: u64,
}

impl Cursor {
    fn new(run: &Run, width: usize) -> Result<Self> {
        let none = BooleanArray::from(Vec::<bool>::new());
        Ok(Self {
            reader: run.read()?,
            width,
            columns: Vec::new(),
            groups: none.clone(),
            peers: none,
            row: 0,
            at: 0,
            first: 0,
        })
    }

    /// Whether there is a row here. Reads the next batch when it has to.
    fn ready(&mut self) -> Result<bool> {
        while self.row == self.groups.len() {
            let Some(next) = self.reader.next().transpose()? else {
                return Ok(false);
            };
            self.groups = next.column(self.width).as_boolean().clone();
            self.peers = next.column(self.width + 1).as_boolean().clone();
            self.columns = next.columns()[..self.width].to_vec();
            self.row = 0;
        }
        if self.groups.value(self.row) {
            self.first = self.at;
        }
        Ok(true)
    }

    fn step(&mut self, rows: usize) {
        self.row += rows;
        self.at += rows as u64;
    }

    /// Goes to the row with this number. False when there are not so many.
    fn seek(&mut self, to: u64) -> Result<bool> {
        while self.at < to {
            if !self.ready()? {
                return Ok(false);
            }
            self.step(1);
        }
        self.ready()
    }

    /// The rest of this batch, up to a number of rows.
    fn rest(&self, rows: u64) -> Range<usize> {
        self.row..self.row + rows.min((self.groups.len() - self.row) as u64) as usize
    }
}

/// A column of the window that reads the rows by itself.
trait Column: Send {
    /// The next rows of the column.
    fn next(&mut self, rows: usize) -> Result<ArrayRef>;
}

/// The total of a frame for each row.
struct Framed {
    slide: Box<dyn Slide>,
    /// Reads the rows that enter.
    end: Cursor,
    /// Reads the rows that leave.
    start: Option<Cursor>,
    last: Option<Last>,
    order: Option<By>,
    /// Rows whose frame is known, or will be when the rows equal to them have entered.
    owed: u64,
    known: bool,
    /// The place in time of the rows that entered last.
    now: Option<i64>,
    held: Held,
    /// How it goes on when the frame doesn't fit in memory.
    distinct: Option<Distinct>,
    /// Rows of the column that were given.
    given: u64,
}

/// What a running `count_distinct` is made from again when its values don't fit in memory.
struct Distinct {
    columns: Vec<usize>,
    input: SchemaRef,
    run: Run,
    space: Space,
}

impl Distinct {
    /// The same rows with one column, that has a value where one of the group is there for the
    /// first time. Counting it gives the different values so far, and holds none of them.
    fn firsts(&self) -> Result<(Framed, Held)> {
        let width = self.input.fields().len();
        let number = |name: &str| Field::new(name, DataType::Int64, false);
        let mut fields = vec![number("group"), number("at")];
        fields.extend(self.columns.iter().map(|at| self.input.field(*at).clone()));
        let schema = Arc::new(Schema::new(fields));
        let values = || (2..schema.fields().len()).map(By::asc);
        let by: Vec<By> = [By::asc(0)].into_iter().chain(values()).collect();
        let by = [by, vec![By::asc(1)]].concat();
        let mut sorter = Sorter::new(&schema, &by, false, None, &self.space)?;
        let (mut group, mut at) = (0, 0);
        for rows in self.run.read()? {
            let rows = rows?;
            let begins = rows.column(width).as_boolean().values().iter();
            let groups = begins.map(|begins| {
                group += i64::from(begins);
                group
            });
            let groups: Int64Array = groups.collect::<Vec<_>>().into();
            let places = Int64Array::from_iter_values(at..at + rows.num_rows() as i64);
            at += rows.num_rows() as i64;
            let mut columns: Vec<ArrayRef> = vec![Arc::new(groups), Arc::new(places)];
            columns.extend(self.columns.iter().map(|at| Arc::clone(rows.column(*at))));
            sorter.push(batch(&schema, columns, rows.num_rows())?)?;
        }

        let of = |column: usize| schema.field(column).data_type();
        let mut marks = Marks {
            groups: Encoder::new(of, [By::asc(0)].into_iter())?,
            order: Encoder::new(of, values())?,
            last: None,
        };
        let place = Arc::new(Schema::new(vec![number("at")]));
        let mut places = Sorter::new(&place, &[By::asc(0)], false, None, &self.space)?;
        for rows in sorter.finish()? {
            let rows = rows?;
            let (_, new) = marks.add(&rows)?;
            let there = |row: &usize| {
                new.value(*row) && rows.columns()[2..].iter().all(|value| value.is_valid(*row))
            };
            let at = rows.column(1).as_primitive::<Int64Type>();
            let firsts = (0..rows.num_rows()).filter(there).map(|row| at.value(row));
            let firsts = Int64Array::from_iter_values(firsts);
            let count = firsts.len();
            if count > 0 {
                places.push(batch(&place, vec![Arc::new(firsts)], count)?)?;
            }
        }

        let marked = Arc::new(Schema::new(vec![
            Field::new("first", DataType::Boolean, true),
            Field::new("group", DataType::Boolean, false),
            Field::new("peer", DataType::Boolean, false),
        ]));
        let mut spool = Spool::new(&marked, &self.space);
        let mut places = places.finish()?.fuse();
        let (mut these, mut row, mut at) = (Int64Array::from(Vec::<i64>::new()), 0, 0);
        for rows in self.run.read()? {
            let rows = rows?;
            let mut firsts = Vec::with_capacity(rows.num_rows());
            for _ in 0..rows.num_rows() {
                if row == these.len()
                    && let Some(next) = places.next().transpose()?
                {
                    (these, row) = (next.column(0).as_primitive().clone(), 0);
                }
                let first = row < these.len() && these.value(row) == at;
                firsts.push(first.then_some(true));
                row += usize::from(first);
                at += 1;
            }
            let columns = vec![
                Arc::new(BooleanArray::from(firsts)) as ArrayRef,
                Arc::clone(rows.column(width)),
                Arc::clone(rows.column(width + 1)),
            ];
            spool.push(batch(&marked, columns, rows.num_rows())?)?;
        }
        let (run, held) = spool.finish()?;
        let count = slide(&Function::Count(0), &marked, false)?;
        Ok((Framed::new(count, &run, 1, None, None, &self.space)?, held))
    }
}

impl Framed {
    fn new(
        slide: Box<dyn Slide>,
        run: &Run,
        width: usize,
        last: Option<Last>,
        order: Option<By>,
        space: &Space,
    ) -> Result<Self> {
        Ok(Self {
            slide,
            end: Cursor::new(run, width)?,
            start: last.map(|_| Cursor::new(run, width)).transpose()?,
            last,
            order,
            owed: 0,
            known: false,
            now: None,
            held: space.hold(),
            distinct: None,
            given: 0,
        })
    }

    /// Starts again with files, and goes on after the rows that were given.
    fn restart(&mut self, distinct: &Distinct) -> Result<()> {
        self.slide = slide(&Function::CountRows, &distinct.input, false)?;
        self.held.set(0);
        let given = self.given;
        (*self, self.held) = distinct.firsts()?;
        while self.given < given {
            self.next((given - self.given).min(BATCH as u64) as usize)?;
        }
        Ok(())
    }

    /// Adds the next rows that have the same frame. False when there are no more.
    fn enter(&mut self) -> Result<bool> {
        loop {
            if !self.end.ready()? {
                self.known = self.owed > 0;
                break;
            }
            let row = self.end.row;
            let alone = matches!(self.last, Some(Last::Rows(_)));
            if self.owed > 0 && (alone || self.end.peers.value(row)) {
                self.known = true;
                break;
            }
            if self.end.groups.value(row) {
                self.slide.clear();
                self.slide.start(&self.end.columns, row);
                if let Some(start) = &mut self.start {
                    start.seek(self.end.at)?;
                }
            }
            if let (Some(Last::Seconds(_)), Some(by)) = (self.last, self.order) {
                self.now = seconds_of(&self.end.columns[by.column], row);
            }
            let mut to = row + 1;
            if !alone {
                while to < self.end.peers.len() && !self.end.peers.value(to) {
                    to += 1;
                }
            }
            self.slide.add(&self.end.columns, row..to)?;
            self.owed += (to - row) as u64;
            self.end.step(to - row);
        }
        if self.known {
            self.leave()?;
        }
        Ok(self.known)
    }

    /// Takes out the rows that are no longer in the frame.
    fn leave(&mut self) -> Result<()> {
        let Some(start) = &mut self.start else {
            return Ok(());
        };
        let mut moved = false;
        match (self.last, self.order) {
            (Some(Last::Rows(rows)), _) => {
                let to = self.end.at.saturating_sub(rows as u64);
                while start.at < to && start.ready()? {
                    let rows = start.rest(to - start.at);
                    start.step(rows.len());
                    self.slide.remove(&start.columns, rows)?;
                    moved = true;
                }
            }
            (Some(Last::Seconds(seconds)), Some(by)) => {
                let span = i128::from(seconds) * per_second(&self.end, by.column);
                while start.ready()? {
                    let row = start.row;
                    let inside = match (seconds_of(&start.columns[by.column], row), self.now) {
                        (None, None) => true,
                        (Some(then), Some(now)) => {
                            let ago = i128::from(now) - i128::from(then);
                            (if by.descending { -ago } else { ago }) <= span
                        }
                        _ => false,
                    };
                    if inside {
                        break;
                    }
                    start.step(1);
                    self.slide.remove(&start.columns, row..row + 1)?;
                    moved = true;
                }
            }
            _ => {}
        }
        if moved && start.ready()? {
            self.slide.start(&start.columns, start.row);
        }
        Ok(())
    }
}

/// A date in days or a timestamp in its unit.
fn seconds_of(array: &ArrayRef, row: usize) -> Option<i64> {
    array.is_valid(row).then(|| match array.data_type() {
        DataType::Date32 => i64::from(array.as_primitive::<Date32Type>().value(row)) * 86_400,
        DataType::Timestamp(TimeUnit::Second, _) => {
            array.as_primitive::<TimestampSecondType>().value(row)
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            array.as_primitive::<TimestampMillisecondType>().value(row)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            array.as_primitive::<TimestampMicrosecondType>().value(row)
        }
        _ => array.as_primitive::<TimestampNanosecondType>().value(row),
    })
}

fn per_second(cursor: &Cursor, column: usize) -> i128 {
    match cursor.columns.get(column).map(|array| array.data_type()) {
        Some(DataType::Timestamp(TimeUnit::Millisecond, _)) => 1_000,
        Some(DataType::Timestamp(TimeUnit::Microsecond, _)) => 1_000_000,
        Some(DataType::Timestamp(TimeUnit::Nanosecond, _)) => 1_000_000_000,
        _ => 1,
    }
}

impl Column for Framed {
    fn next(&mut self, rows: usize) -> Result<ArrayRef> {
        let mut left = rows as u64;
        while left > 0 {
            if !self.known && !self.enter()? {
                break;
            }
            let times = self.owed.min(left);
            self.slide.emit(times as usize)?;
            self.owed -= times;
            self.known = self.owed > 0;
            left -= times;
            // A frame that has to be in memory asks once it is larger than a batch.
            let size = self.slide.size();
            if size > BATCH_BYTES && !self.held.set(size) {
                let Some(distinct) = self.distinct.take() else {
                    return Err(Error::Resources {
                        needed: size as u64,
                    });
                };
                self.restart(&distinct)?;
                return self.next(rows);
            }
        }
        self.given += rows as u64 - left;
        self.slide.take()
    }
}

/// `previous` and `next`: the value some rows away.
struct Shifted {
    column: usize,
    default: Option<usize>,
    rows: u64,
    ahead: bool,
    here: Cursor,
    there: Cursor,
    out: Picks,
    none: ArrayRef,
}

impl Column for Shifted {
    fn next(&mut self, rows: usize) -> Result<ArrayRef> {
        for _ in 0..rows {
            if !self.here.ready()? {
                break;
            }
            let at = self.here.at;
            let found = if self.ahead {
                self.there.seek(at.saturating_add(self.rows))? && self.there.first <= at
            } else {
                at >= self.here.first + self.rows && self.there.seek(at - self.rows)?
            };
            if found {
                self.out
                    .push(&self.there.columns[self.column], self.there.row, 1);
            } else if let Some(default) = self.default {
                self.out.push(&self.here.columns[default], self.here.row, 1);
            } else {
                self.out.push(&self.none, 0, 1);
            }
            self.here.step(1);
        }
        self.out.take(self.none.data_type())
    }
}

/// How each function is computed.
enum Way {
    RowNumber,
    Rank,
    DenseRank,
    /// Which of the totals of whole groups it is.
    Whole(usize),
    Buckets(i64, usize),
    Reads(Box<dyn Column>),
}

struct Windowed {
    schema: SchemaRef,
    width: usize,
    rows: Box<dyn Iterator<Item = Result<RecordBatch>> + Send>,
    ways: Vec<Way>,
    kinds: Vec<DataType>,
    totals: Option<Finish>,
    /// Results of whole groups, and the row of this one.
    group: Option<(RecordBatch, usize)>,
    keys: usize,
    /// Rows of this group so far, those before the ones equal to the last, and different ones.
    number: i64,
    rank: i64,
    dense: i64,
    /// A part of a batch, when results are long.
    waiting: Vec<RecordBatch>,
    longest: usize,
    _held: Option<Held>,
}

impl Windowed {
    fn new(
        window: &Window,
        input: &SchemaRef,
        schema: SchemaRef,
        sorter: Sorter,
        totals: Option<Finish>,
        space: &Space,
    ) -> Result<Self> {
        let width = input.fields().len();
        let kinds: Vec<DataType> = schema.fields()[width..]
            .iter()
            .map(|field| field.data_type().clone())
            .collect();
        let mut fields = input.fields().to_vec();
        fields.push(Arc::new(Field::new("group", DataType::Boolean, false)));
        fields.push(Arc::new(Field::new("peer", DataType::Boolean, false)));
        let marked = Arc::new(Schema::new(fields));
        let of = |column: usize| input.field(column).data_type();
        let mut marks = Marks {
            groups: Encoder::new(of, window.per.iter().copied().map(By::asc))?,
            order: Encoder::new(of, window.order.iter().copied())?,
            last: None,
        };
        let same = Arc::clone(&marked);
        let sorted = sorter.finish()?.map(move |rows| {
            let rows = rows?;
            let (group, peer) = marks.add(&rows)?;
            let mut columns = rows.columns().to_vec();
            columns.push(Arc::new(group));
            columns.push(Arc::new(peer));
            batch(&same, columns, rows.num_rows())
        });
        let reads = |over: &Over| {
            !matches!(
                over.function,
                WindowFunction::RowNumber
                    | WindowFunction::Rank
                    | WindowFunction::DenseRank
                    | WindowFunction::Buckets(_)
            ) && !window.order.is_empty()
        };
        let (rows, run, held): (Box<dyn Iterator<Item = _> + Send>, _, _) =
            if window.functions.iter().any(reads) {
                let mut spool = Spool::new(&marked, space);
                for rows in sorted {
                    spool.push(rows?)?;
                }
                let (run, held) = spool.finish()?;
                (Box::new(run.read()?), Some(run), Some(held))
            } else {
                (Box::new(sorted), None, None)
            };
        let mut whole = 0;
        let mut ways = Vec::new();
        for (over, kind) in window.functions.iter().zip(&kinds) {
            let none = arrow_array::new_null_array(kind, 1);
            let cursor = || Cursor::new(run.as_ref().expect("kept for these functions"), width);
            let shifted = |column: usize, rows: usize, default: Option<usize>, ahead| {
                Ok::<_, Error>(Way::Reads(Box::new(Shifted {
                    column,
                    default,
                    rows: rows as u64,
                    ahead,
                    here: cursor()?,
                    there: cursor()?,
                    out: Picks::default(),
                    none: Arc::clone(&none),
                })))
            };
            let framed = |slide| {
                let run = run.as_ref().expect("kept for these functions");
                let order = window.order.first().copied();
                let mut framed = Framed::new(slide, run, width, over.last, order, space)?;
                if let WindowFunction::Total(Function::CountDistinct { columns, .. }) =
                    &over.function
                    && over.last.is_none()
                {
                    framed.distinct = Some(Distinct {
                        columns: columns.clone(),
                        input: Arc::clone(input),
                        run: run.clone(),
                        space: space.clone(),
                    });
                }
                Ok::<_, Error>(Way::Reads(Box::new(framed)))
            };
            let edge = |column: usize, first| {
                let (out, none) = (Picks::default(), Arc::clone(&none));
                framed(Box::new(Edge {
                    column,
                    first,
                    now: None,
                    out,
                    none,
                }))
            };
            ways.push(match &over.function {
                WindowFunction::RowNumber => Way::RowNumber,
                WindowFunction::Rank => Way::Rank,
                WindowFunction::DenseRank => Way::DenseRank,
                WindowFunction::Buckets(buckets) => {
                    whole += 1;
                    Way::Buckets(i64::try_from(*buckets).unwrap_or(i64::MAX), whole - 1)
                }
                WindowFunction::Total(_) if window.order.is_empty() => {
                    whole += 1;
                    Way::Whole(whole - 1)
                }
                WindowFunction::Total(function) => {
                    framed(slide(function, input, over.last.is_some())?)?
                }
                WindowFunction::Previous {
                    column,
                    rows,
                    default,
                } => shifted(*column, *rows, *default, false)?,
                WindowFunction::Next {
                    column,
                    rows,
                    default,
                } => shifted(*column, *rows, *default, true)?,
                WindowFunction::First(column) => edge(*column, true)?,
                WindowFunction::Last(column) => edge(*column, false)?,
            });
        }
        // A list for each row can be long, so fewer of them leave together.
        let lists = kinds.iter().any(|kind| matches!(kind, DataType::List(_)));
        Ok(Self {
            schema,
            width,
            rows,
            ways,
            kinds,
            totals,
            group: None,
            keys: window.per.len(),
            number: 0,
            rank: 0,
            dense: 0,
            waiting: Vec::new(),
            longest: if lists { 128 } else { usize::MAX },
            _held: held,
        })
    }

    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        let rows = match self.waiting.pop() {
            Some(rows) => rows,
            None => match self.rows.next().transpose()? {
                Some(rows) => rows,
                None => return Ok(None),
            },
        };
        let count = rows.num_rows().min(self.longest);
        if count < rows.num_rows() {
            self.waiting
                .push(rows.slice(count, rows.num_rows() - count));
        }
        let rows = rows.slice(0, count);
        let groups = rows.column(self.width).as_boolean();
        let peers = rows.column(self.width + 1).as_boolean();
        let mut numbers: Vec<Vec<i64>> = self
            .ways
            .iter()
            .map(|way| match way {
                Way::Whole(_) | Way::Reads(_) => Vec::new(),
                _ => Vec::with_capacity(count),
            })
            .collect();
        let mut picks: Vec<Picks> = self.ways.iter().map(|_| Picks::default()).collect();
        let mut row = 0;
        while row < count {
            if groups.value(row) {
                (self.number, self.rank, self.dense) = (0, 0, 0);
                if let Some(totals) = &mut self.totals {
                    self.group = match self.group.take() {
                        Some((results, at)) if at + 1 < results.num_rows() => {
                            Some((results, at + 1))
                        }
                        _ => totals.next().transpose()?.map(|results| (results, 0)),
                    };
                }
            }
            // Until the next group.
            let mut end = row + 1;
            while end < count && !groups.value(end) {
                end += 1;
            }
            let (number, rank, dense) = (self.number, self.rank, self.dense);
            for (at, way) in self.ways.iter().enumerate() {
                let out = &mut numbers[at];
                let whole = |total: &usize| {
                    let (results, row) = self.group.as_ref().expect("each group has its totals");
                    (results.column(self.keys + total), *row)
                };
                match way {
                    Way::RowNumber => out.extend(number + 1..=number + (end - row) as i64),
                    Way::Rank => {
                        let mut rank = rank;
                        out.extend((row..end).map(|at| {
                            if peers.value(at) {
                                rank = number + (at - row) as i64 + 1;
                            }
                            rank
                        }));
                    }
                    Way::DenseRank => {
                        let mut dense = dense;
                        out.extend((row..end).map(|at| {
                            dense += i64::from(peers.value(at));
                            dense
                        }));
                    }
                    Way::Whole(total) => {
                        let (results, group) = whole(total);
                        picks[at].push(results, group, end - row);
                    }
                    Way::Buckets(buckets, total) => {
                        let (results, group) = whole(total);
                        let size = results.as_primitive::<Int64Type>().value(group);
                        // The first `more` buckets have one row more than the others.
                        let (each, more) = (size / buckets, size % buckets);
                        let long = more * (each + 1);
                        out.extend((number..number + (end - row) as i64).map(|at| {
                            if at < long {
                                at / (each + 1) + 1
                            } else {
                                more + (at - long) / each + 1
                            }
                        }));
                    }
                    Way::Reads(_) => {}
                }
            }
            for at in row..end {
                if peers.value(at) {
                    self.rank = self.number + (at - row) as i64 + 1;
                    self.dense += 1;
                }
            }
            self.number += (end - row) as i64;
            row = end;
        }
        let mut columns = rows.columns()[..self.width].to_vec();
        for (at, way) in self.ways.iter_mut().enumerate() {
            columns.push(match way {
                Way::Reads(column) => column.next(count).map_err(|error| Error::Column {
                    column: self.schema.field(self.width + at).name().clone(),
                    error: Box::new(error),
                })?,
                Way::Whole(_) => picks[at].take(&self.kinds[at])?,
                _ => Arc::new(Int64Array::from(std::mem::take(&mut numbers[at]))),
            });
        }
        Ok(Some(batch(&self.schema, columns, count)?))
    }
}

impl Iterator for Windowed {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}
