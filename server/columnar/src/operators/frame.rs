//! Totals of a frame: the rows a window looks at from one row. Rows enter at one end and leave at
//! the other, so a frame of any length costs the same for each row.

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type,
};
use arrow_array::{Array, ArrayRef, Int64Array, ListArray, PrimitiveArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Schema};

use super::BATCH;
use super::key::{By, Encoder, Keys, codes};
use super::least::{least_columns, least_order};
use super::measure::{Correlation, Count, Flags, FloatSum, Measure, Single, Variance, valid};
use super::rows::bytes_of;
use super::run::Picks;
use super::table::Table;
use super::total::{Function, is_float, scale, whole_sum};
use super::values::{interpolate, position};
use crate::{Error, Result};

/// The total of one frame that moves forward.
pub(super) trait Slide: Send {
    fn clear(&mut self);
    /// Adds the next rows.
    fn add(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()>;
    /// Takes out the first rows.
    fn remove(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()>;
    /// Says which row is the first of the frame now.
    fn start(&mut self, _: &[ArrayRef], _: usize) {}
    /// Gives the total as the result of the next `times` rows.
    fn emit(&mut self, times: usize) -> Result<()>;
    fn take(&mut self) -> Result<ArrayRef>;
    /// Bytes that grow with the frame.
    fn size(&self) -> usize {
        0
    }
}

/// The slide of a total. `sliding` says that rows will leave. Approximate functions are exact here.
pub(super) fn slide(function: &Function, input: &Schema, sliding: bool) -> Result<Box<dyn Slide>> {
    let of = |column: usize| input.field(column).data_type();
    Ok(match function {
        Function::CountRows => One::boxed(Count(None)),
        Function::Count(column) => One::boxed(Count(Some(*column))),
        Function::Sum(column) | Function::Avg(column) => {
            let average = matches!(function, Function::Avg(_));
            if is_float(of(*column)) {
                One::boxed(FloatSum {
                    column: *column,
                    average,
                })
            } else {
                One::boxed(whole_sum(*column, of(*column), average))
            }
        }
        Function::Stddev(column) | Function::Variance(column) => One::boxed(Variance {
            column: *column,
            scale: scale(of(*column)),
            root: matches!(function, Function::Stddev(_)),
        }),
        Function::Correlation(a, b) => One::boxed(Correlation(*a, *b)),
        Function::Any(column) => One::boxed(Flags {
            column: *column,
            all: false,
        }),
        Function::All(column) => One::boxed(Flags {
            column: *column,
            all: true,
        }),
        Function::Min(column) => Best::boxed(vec![*column], input, false, sliding)?,
        Function::Max(column) => Best::boxed(vec![*column], input, true, sliding)?,
        Function::MinBy { value, by } => Best::boxed(vec![*by, *value], input, false, sliding)?,
        Function::MaxBy { value, by } => Best::boxed(vec![*by, *value], input, true, sliding)?,
        Function::CountDistinct { columns, .. } => {
            let encoder = Encoder::new(of, columns.iter().copied().map(By::asc))?;
            Box::new(Distinct {
                columns: columns.clone(),
                encoder,
                table: Table::default(),
                counts: Vec::new(),
                group: 0,
                different: 0,
                recent: VecDeque::new(),
                out: Vec::new(),
            })
        }
        Function::Percentile { column, at, .. } => Box::new(Percentile {
            column: *column,
            at: *at,
            of: of(*column).clone(),
            sorted: Vec::new(),
            count: 0,
            out: Vec::new(),
        }),
        Function::ToList(column) => Box::new(List {
            column: *column,
            of: of(*column).clone(),
            rows: VecDeque::new(),
            ends: Ends::default(),
            bytes: 0,
            out: Picks::default(),
            out_bytes: 0,
            offsets: vec![0],
        }),
    })
}

/// A total with one cell that can also take values out.
struct One<M: Measure> {
    measure: M,
    cell: M::Cell,
    out: M::Out,
}

impl<M: Measure> One<M> {
    fn boxed(measure: M) -> Box<dyn Slide> {
        Box::new(Self {
            cell: measure.empty(),
            measure,
            out: M::Out::default(),
        })
    }
}

impl<M: Measure> Slide for One<M> {
    fn clear(&mut self) {
        self.cell = self.measure.empty();
    }

    fn add(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        self.measure
            .feed(columns, rows, false, &mut Single(&mut self.cell))?;
        Ok(())
    }

    fn remove(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        self.measure
            .feed(columns, rows, true, &mut Single(&mut self.cell))?;
        Ok(())
    }

    fn emit(&mut self, times: usize) -> Result<()> {
        self.measure.finish(&self.cell, times, &mut self.out)
    }

    fn take(&mut self) -> Result<ArrayRef> {
        self.measure.done(std::mem::take(&mut self.out))
    }
}

/// Numbers of the first row in the frame and of the one after the last.
#[derive(Default)]
struct Ends {
    first: u64,
    next: u64,
}

/// `min`, `max`, `min_by` and `max_by`: the rows that are better than all that came after them.
struct Best {
    columns: Vec<usize>,
    encoder: Encoder,
    sliding: bool,
    batch: Option<Arc<Compared>>,
    rows: VecDeque<(u64, Arc<Compared>, usize)>,
    /// Bytes of the batches that `rows` keep. A batch stays whole while one of its rows does.
    bytes: usize,
    ends: Ends,
    out: Picks,
    none: ArrayRef,
}

/// A batch in the form that is compared.
struct Compared {
    from: ArrayRef,
    columns: Vec<ArrayRef>,
    keys: Keys,
    bytes: usize,
}

impl Best {
    fn push(&mut self, number: u64, batch: &Arc<Compared>, row: usize) {
        let known = self
            .rows
            .back()
            .is_some_and(|(_, last, _)| Arc::ptr_eq(last, batch));
        self.bytes += if known { 0 } else { batch.bytes };
        self.rows.push_back((number, Arc::clone(batch), row));
    }

    /// Takes a row from one end. Rows of a batch are next to each other.
    fn drop_row(&mut self, first: bool) {
        let gone = if first {
            self.rows.pop_front()
        } else {
            self.rows.pop_back()
        };
        let next = if first {
            self.rows.front()
        } else {
            self.rows.back()
        };
        if let Some((_, batch, _)) = gone
            && !next.is_some_and(|(_, next, _)| Arc::ptr_eq(next, &batch))
        {
            self.bytes -= batch.bytes;
        }
    }
}

impl Best {
    fn boxed(
        columns: Vec<usize>,
        input: &Schema,
        max: bool,
        sliding: bool,
    ) -> Result<Box<dyn Slide>> {
        let kinds: Vec<DataType> = columns
            .iter()
            .map(|column| input.field(*column).data_type().clone())
            .collect();
        Ok(Box::new(Self {
            encoder: least_order(&kinds, max)?,
            none: arrow_array::new_null_array(&kinds[kinds.len() - 1], 1),
            columns,
            sliding,
            batch: None,
            rows: VecDeque::new(),
            bytes: 0,
            ends: Ends::default(),
            out: Picks::default(),
        }))
    }
}

impl Slide for Best {
    fn clear(&mut self) {
        self.rows.clear();
        self.bytes = 0;
        self.ends.first = self.ends.next;
    }

    fn add(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        let from = &columns[self.columns[0]];
        let batch = match &self.batch {
            Some(batch) if Arc::ptr_eq(&batch.from, from) => Arc::clone(batch),
            _ => {
                let used = least_columns(columns, &self.columns)?;
                let keys = self.encoder.encode(&used, from.len())?;
                let values = used.iter().map(|c| bytes_of(c, 0..c.len()));
                let made = Compared {
                    bytes: keys.size() + values.sum::<usize>(),
                    from: Arc::clone(from),
                    columns: used,
                    keys,
                };
                Arc::clone(self.batch.insert(Arc::new(made)))
            }
        };
        for row in rows {
            let number = self.ends.next;
            self.ends.next += 1;
            if from.is_null(row) {
                continue;
            }
            while let Some((_, other, at)) = self.rows.back()
                && other.keys.compare(*at, &batch.keys, row).is_gt()
            {
                self.drop_row(false);
            }
            if self.sliding || self.rows.is_empty() {
                self.push(number, &batch, row);
            }
        }
        Ok(())
    }

    fn remove(&mut self, _: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        self.ends.first += rows.len() as u64;
        while self
            .rows
            .front()
            .is_some_and(|(number, _, _)| *number < self.ends.first)
        {
            self.drop_row(true);
        }
        Ok(())
    }

    fn emit(&mut self, times: usize) -> Result<()> {
        match self.rows.front() {
            Some((_, batch, row)) => {
                self.out
                    .push(&batch.columns[batch.columns.len() - 1], *row, times);
            }
            None => self.out.push(&self.none, 0, times),
        }
        Ok(())
    }

    fn take(&mut self) -> Result<ArrayRef> {
        self.out.take(self.none.data_type())
    }

    fn size(&self) -> usize {
        self.bytes + self.rows.capacity() * size_of::<(u64, Arc<Compared>, usize)>()
    }
}

/// `count_distinct`: how many times each value is in the frame.
struct Distinct {
    columns: Vec<usize>,
    encoder: Encoder,
    table: Table,
    /// The group that counted a value last, and how many times it is in the frame.
    counts: Vec<(u64, i64)>,
    group: u64,
    different: i64,
    /// Numbers of the values of the last two batches, the one that enters and the one that leaves.
    recent: VecDeque<(ArrayRef, Arc<Vec<u32>>)>,
    out: Vec<i64>,
}

impl Distinct {
    /// Forgets the values that are no longer in the frame, once they are most of the table.
    fn forget(&mut self) {
        if self.table.len() < 2 * BATCH + 2 * self.different as usize {
            return;
        }
        let group = self.group;
        let kept = |(last, count): &(u64, i64)| *last == group && *count > 0;
        let there: Vec<bool> = self.counts.iter().map(kept).collect();
        self.table.retain(&there);
        self.counts.retain(kept);
        self.counts.shrink_to_fit();
        // They have the old numbers.
        self.recent.clear();
    }

    fn change(&mut self, columns: &[ArrayRef], rows: Range<usize>, by: i64) -> Result<()> {
        let from = &columns[self.columns[0]];
        let known = self
            .recent
            .iter()
            .find(|(array, _)| Arc::ptr_eq(array, from));
        let ids = match known {
            Some((_, ids)) => Arc::clone(ids),
            None => {
                self.forget();
                let (mut ids, mut fresh) = (Vec::new(), Vec::new());
                self.table.insert(
                    &self.encoder.encode(columns, from.len())?,
                    &mut ids,
                    &mut fresh,
                );
                self.counts.resize(self.table.len(), (0, 0));
                let ids = Arc::new(ids);
                self.recent.push_back((Arc::clone(from), Arc::clone(&ids)));
                if self.recent.len() > 2 {
                    self.recent.pop_front();
                }
                ids
            }
        };
        let used: Vec<&ArrayRef> = self
            .columns
            .iter()
            .map(|column| &columns[*column])
            .collect();
        let (group, counts, different) = (self.group, &mut self.counts, &mut self.different);
        valid(&used, rows, |row| {
            let (last, count) = &mut counts[ids[row] as usize];
            if *last != group {
                (*last, *count) = (group, 0);
            }
            let before = *count > 0;
            *count += by;
            *different += i64::from(*count > 0) - i64::from(before);
        });
        Ok(())
    }
}

impl Slide for Distinct {
    fn clear(&mut self) {
        self.group += 1;
        self.different = 0;
    }

    fn add(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        self.change(columns, rows, 1)
    }

    fn remove(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        self.change(columns, rows, -1)
    }

    fn emit(&mut self, times: usize) -> Result<()> {
        self.out.resize(self.out.len() + times, self.different);
        Ok(())
    }

    fn take(&mut self) -> Result<ArrayRef> {
        Ok(Arc::new(Int64Array::from(std::mem::take(&mut self.out))))
    }

    fn size(&self) -> usize {
        self.table.size() + 16 * self.counts.capacity()
    }
}

/// `count_distinct` without the values: the columns are the numbers of the rows with the same value
/// before and after each one, and whether it counts.
#[derive(Default)]
pub(super) struct Neighbours {
    ends: Ends,
    different: i64,
    out: Vec<i64>,
}

impl Neighbours {
    /// Where a neighbour is, if there is one.
    fn number(column: &ArrayRef, row: usize) -> Option<u64> {
        let numbers = column.as_primitive::<Int64Type>();
        numbers.is_valid(row).then(|| numbers.value(row) as u64)
    }
}

impl Slide for Neighbours {
    fn clear(&mut self) {
        self.ends.first = self.ends.next;
        self.different = 0;
    }

    fn add(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        let counts = columns[2].as_boolean();
        for row in rows {
            let there = Self::number(&columns[0], row).is_some_and(|at| at >= self.ends.first);
            self.different += i64::from(counts.value(row) && !there);
            self.ends.next += 1;
        }
        Ok(())
    }

    fn remove(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        let counts = columns[2].as_boolean();
        for row in rows {
            let stays = Self::number(&columns[1], row).is_some_and(|at| at < self.ends.next);
            self.different -= i64::from(counts.value(row) && !stays);
            self.ends.first += 1;
        }
        Ok(())
    }

    fn emit(&mut self, times: usize) -> Result<()> {
        self.out.resize(self.out.len() + times, self.different);
        Ok(())
    }

    fn take(&mut self) -> Result<ArrayRef> {
        Ok(Arc::new(Int64Array::from(std::mem::take(&mut self.out))))
    }
}

/// `percentile`: the values in order, in parts short enough to insert into.
struct Percentile {
    column: usize,
    at: f64,
    of: DataType,
    sorted: Vec<Vec<u128>>,
    count: u64,
    out: Vec<Option<(u128, u128, f64)>>,
}

const PART: usize = 1024;

impl Percentile {
    /// The part that holds a value or where it belongs.
    fn part(&self, value: u128) -> usize {
        let after = self.sorted.partition_point(|part| part[0] <= value);
        after.saturating_sub(1)
    }

    fn get(&self, mut place: u64) -> u128 {
        for part in &self.sorted {
            if place < part.len() as u64 {
                return part[place as usize];
            }
            place -= part.len() as u64;
        }
        0
    }

    fn each(
        &mut self,
        columns: &[ArrayRef],
        rows: Range<usize>,
        mut change: impl FnMut(&mut Self, u128),
    ) -> Result<()> {
        let array = &columns[self.column];
        let mut values = Vec::with_capacity(rows.len());
        codes(array, rows, true, |row, code| {
            if array.is_valid(row) {
                values.push(code);
            }
        })?;
        values.into_iter().for_each(|value| change(self, value));
        Ok(())
    }
}

impl Slide for Percentile {
    fn clear(&mut self) {
        self.sorted.clear();
        self.count = 0;
    }

    fn add(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        self.each(columns, rows, |all, value| {
            all.count += 1;
            if all.sorted.is_empty() {
                all.sorted.push(vec![value]);
                return;
            }
            let at = all.part(value);
            let part = &mut all.sorted[at];
            part.insert(part.partition_point(|other| *other <= value), value);
            if part.len() > 2 * PART {
                let half = part.split_off(PART);
                all.sorted.insert(at + 1, half);
            }
        })
    }

    fn remove(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        self.each(columns, rows, |all, value| {
            let at = all.part(value);
            let part = &mut all.sorted[at];
            if let Ok(place) = part.binary_search(&value) {
                part.remove(place);
                all.count -= 1;
                if part.is_empty() {
                    all.sorted.remove(at);
                }
            }
        })
    }

    fn emit(&mut self, times: usize) -> Result<()> {
        let value = (self.count > 0).then(|| {
            let (first, second, part) = position(self.count, self.at);
            (self.get(first), self.get(second), part)
        });
        self.out.resize(self.out.len() + times, value);
        Ok(())
    }

    fn take(&mut self) -> Result<ArrayRef> {
        let out = std::mem::take(&mut self.out);
        let low = decode(
            &self.of,
            out.iter().map(|value| value.map(|(low, _, _)| low)),
        );
        let high = decode(
            &self.of,
            out.iter().map(|value| value.map(|(_, high, _)| high)),
        );
        let parts: Vec<f64> = out
            .iter()
            .map(|value| value.map_or(0.0, |(_, _, p)| p))
            .collect();
        interpolate(&low, &high, &parts)
    }

    fn size(&self) -> usize {
        self.sorted.len() * 2 * PART * 16
    }
}

/// Turns codes back into numbers.
fn decode(of: &DataType, codes: impl Iterator<Item = Option<u128>>) -> ArrayRef {
    fn make<T: ArrowPrimitiveType>(
        of: &DataType,
        codes: impl Iterator<Item = Option<u128>>,
        back: impl Fn(u128) -> T::Native,
    ) -> ArrayRef {
        let made: PrimitiveArray<T> = codes.map(|code| code.map(&back)).collect();
        Arc::new(made.with_data_type(of.clone()))
    }
    match of {
        DataType::Int8 => make::<Int8Type>(of, codes, |code| (code as u8 ^ 0x80) as i8),
        DataType::Int16 => make::<Int16Type>(of, codes, |code| (code as u16 ^ 0x8000) as i16),
        DataType::Int32 => make::<Int32Type>(of, codes, |code| (code as u32 ^ 1 << 31) as i32),
        DataType::Int64 => make::<Int64Type>(of, codes, |code| (code as u64 ^ 1 << 63) as i64),
        DataType::Float32 => make::<Float32Type>(of, codes, |code| {
            let bits = code as u32;
            f32::from_bits(if bits >> 31 == 1 {
                bits ^ 1 << 31
            } else {
                !bits
            })
        }),
        DataType::Float64 => make::<Float64Type>(of, codes, |code| {
            let bits = code as u64;
            f64::from_bits(if bits >> 63 == 1 {
                bits ^ 1 << 63
            } else {
                !bits
            })
        }),
        _ => {
            let digits = if let DataType::Decimal128(digits, _) = of {
                *digits
            } else {
                38
            };
            let edge = 10i128.pow(u32::from(digits));
            make::<Decimal128Type>(of, codes, |code| (code as i128).wrapping_sub(edge))
        }
    }
}

/// `to_list`: the values of the frame in the order of its rows.
struct List {
    column: usize,
    of: DataType,
    rows: VecDeque<(u64, ArrayRef, usize)>,
    ends: Ends,
    bytes: usize,
    out: Picks,
    out_bytes: usize,
    offsets: Vec<i32>,
}

impl Slide for List {
    fn clear(&mut self) {
        self.rows.clear();
        self.ends.first = self.ends.next;
        self.bytes = 0;
    }

    fn add(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        let array = &columns[self.column];
        for row in rows {
            if array.is_valid(row) {
                self.bytes += bytes_of(array, row..row + 1);
                self.rows
                    .push_back((self.ends.next, Arc::clone(array), row));
            }
            self.ends.next += 1;
        }
        Ok(())
    }

    fn remove(&mut self, _: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        self.ends.first += rows.len() as u64;
        while let Some((number, array, row)) = self.rows.front()
            && *number < self.ends.first
        {
            self.bytes -= bytes_of(array, *row..*row + 1);
            self.rows.pop_front();
        }
        Ok(())
    }

    fn emit(&mut self, times: usize) -> Result<()> {
        for _ in 0..times {
            self.rows
                .iter()
                .for_each(|(_, array, row)| self.out.push(array, *row, 1));
            let end = i32::try_from(self.out.rows.len());
            self.offsets
                .push(end.map_err(|_| Error::Overflow("to_list"))?);
            self.out_bytes += self.bytes;
        }
        Ok(())
    }

    fn take(&mut self) -> Result<ArrayRef> {
        self.out_bytes = 0;
        let items = self.out.take(&self.of)?;
        let offsets = OffsetBuffer::new(std::mem::replace(&mut self.offsets, vec![0]).into());
        let item = Arc::new(Field::new_list_field(self.of.clone(), true));
        Ok(Arc::new(ListArray::try_new(item, offsets, items, None)?))
    }

    fn size(&self) -> usize {
        self.bytes + 32 * self.rows.capacity() + self.out_bytes + 16 * self.out.rows.capacity()
    }
}

/// `first` and `last`.
pub(super) struct Edge {
    pub column: usize,
    pub first: bool,
    pub now: Option<(ArrayRef, usize)>,
    pub out: Picks,
    pub none: ArrayRef,
}

impl Slide for Edge {
    fn clear(&mut self) {
        self.now = None;
    }

    fn add(&mut self, columns: &[ArrayRef], rows: Range<usize>) -> Result<()> {
        if !self.first && !rows.is_empty() {
            self.now = Some((Arc::clone(&columns[self.column]), rows.end - 1));
        }
        Ok(())
    }

    fn remove(&mut self, _: &[ArrayRef], _: Range<usize>) -> Result<()> {
        Ok(())
    }

    fn start(&mut self, columns: &[ArrayRef], row: usize) {
        if self.first {
            self.now = Some((Arc::clone(&columns[self.column]), row));
        }
    }

    fn emit(&mut self, times: usize) -> Result<()> {
        match &self.now {
            Some((array, row)) => self.out.push(array, *row, times),
            None => self.out.push(&self.none, 0, times),
        }
        Ok(())
    }

    fn take(&mut self) -> Result<ArrayRef> {
        self.out.take(self.none.data_type())
    }
}
