//! Totals that need every value of a group: exact distinct counts, exact percentiles and lists.
//!
//! In memory the values wait with the number of their group. When memory runs out they are written
//! in the order of group and value, so in the end each group is read from the files in one pass,
//! however many values it has.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type,
};
use arrow_array::{
    Array, ArrayRef, Decimal128Array, Float64Array, Int64Array, ListArray, RecordBatch,
    StructArray, UInt32Array,
};
use arrow_buffer::{OffsetBuffer, i256};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};

use super::BATCH;
use super::exact::decode;
use super::key::{By, Encoder, Keys, canonical};
use super::memory::{Held, Space};
use super::order::{Gather, order};
use super::rows::{batch, bytes_of, compact_columns, concat, take};
use super::run::{Merge, Orders, Picks, Run, RunWriter};
use super::table::Table;
use crate::{Error, Result};

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Kind {
    Distinct,
    Percentile(f64),
    List,
}

pub(super) struct Values {
    pub kind: Kind,
    /// Columns of the input it reads.
    pub columns: Vec<usize>,
    kinds: Vec<DataType>,
    /// Finds the pairs of group and value that were there before.
    seen: Option<(Encoder, Table)>,
    ids: Vec<u32>,
    parts: Vec<Vec<ArrayRef>>,
    bytes: usize,
    /// Group keys and values, as they are in the files.
    schema: SchemaRef,
    keys: usize,
    runs: Vec<Run>,
}

fn has_floats(kind: &DataType) -> bool {
    match kind {
        DataType::Float32 | DataType::Float64 => true,
        DataType::List(item) => has_floats(item.data_type()),
        DataType::Struct(fields) => fields.iter().any(|field| has_floats(field.data_type())),
        _ => false,
    }
}

impl Values {
    pub fn new(
        kind: Kind,
        columns: Vec<usize>,
        kinds: Vec<DataType>,
        keys: &[Field],
    ) -> Result<Self> {
        let seen = if kind == Kind::Distinct {
            let group = DataType::UInt32;
            let of = |at: usize| if at == 0 { &group } else { &kinds[at - 1] };
            Some((
                Encoder::new(of, (0..=kinds.len()).map(By::asc))?,
                Table::default(),
            ))
        } else {
            Encoder::new(|at| &kinds[at], (0..kinds.len()).map(By::asc))?;
            None
        };
        let mut fields = keys.to_vec();
        fields.extend(
            kinds
                .iter()
                .map(|kind| Field::new("value", kind.clone(), false)),
        );
        Ok(Self {
            kind,
            columns,
            kinds,
            seen,
            ids: Vec::new(),
            parts: Vec::new(),
            bytes: 0,
            schema: Arc::new(Schema::new(fields)),
            keys: keys.len(),
            runs: Vec::new(),
        })
    }

    /// The type of its items in a state.
    pub fn item(&self) -> DataType {
        match self.kinds.as_slice() {
            [one] => one.clone(),
            many => DataType::Struct(
                many.iter()
                    .map(|kind| Field::new("value", kind.clone(), false))
                    .collect(),
            ),
        }
    }

    pub fn list(&self) -> DataType {
        DataType::new_list(self.item(), true)
    }

    /// Two zeros are one value, but a list keeps both, so there their order has to be settled.
    fn ties(&self) -> bool {
        self.kind == Kind::List && self.kinds.iter().any(has_floats)
    }

    pub fn push(&mut self, ids: &[u32], values: &[ArrayRef]) -> Result<()> {
        let mut values = values.to_vec();
        let mut ids = ids.to_vec();
        if values.iter().any(|array| array.null_count() > 0) {
            let rows: Vec<u32> = (0..ids.len() as u32)
                .filter(|row| values.iter().all(|array| array.is_valid(*row as usize)))
                .collect();
            ids = rows.iter().map(|row| ids[*row as usize]).collect();
            values = take(&values, &UInt32Array::from(rows))?;
        }
        if let Some((encoder, table)) = &mut self.seen {
            let mut columns = vec![Arc::new(UInt32Array::from(ids.clone())) as ArrayRef];
            columns.extend(values.iter().cloned());
            let (mut found, mut fresh) = (Vec::new(), Vec::new());
            table.insert(
                &encoder.encode(&columns, ids.len())?,
                &mut found,
                &mut fresh,
            );
            if fresh.len() < ids.len() {
                ids = fresh.iter().map(|row| ids[*row as usize]).collect();
                values = take(&values, &UInt32Array::from(fresh))?;
            }
        } else {
            for array in &mut values {
                *array = canonical(array, false)?;
            }
        }
        if !ids.is_empty() {
            let values = compact_columns(values)?;
            self.bytes += values
                .iter()
                .map(|array| bytes_of(array, 0..array.len()))
                .sum::<usize>();
            self.ids.extend(ids);
            self.parts.push(values);
        }
        Ok(())
    }

    /// Adds lists that `Pieces::lists` gave.
    pub fn load(&mut self, groups: &[u32], lists: &ArrayRef) -> Result<()> {
        let lists = lists.as_list::<i32>();
        let offsets = lists.value_offsets();
        let (mut ids, mut rows) = (Vec::new(), Vec::new());
        for (row, id) in groups.iter().enumerate() {
            if lists.is_valid(row) {
                let items = offsets[row] as u32..offsets[row + 1] as u32;
                ids.resize(ids.len() + items.len(), *id);
                rows.extend(items);
            }
        }
        if ids.is_empty() {
            return Ok(());
        }
        let items = arrow_select::take::take(lists.values(), &UInt32Array::from(rows), None)?;
        if self.kinds.len() == 1 {
            return self.push(&ids, &[items]);
        }
        let columns = items.as_struct().columns().to_vec();
        self.push(&ids, &columns)
    }

    /// The values, a copy of them in order, and their keys while they are sorted.
    pub fn size(&self) -> usize {
        let table = self.seen.as_ref().map_or(0, |(_, table)| table.size());
        3 * self.bytes + 44 * self.ids.capacity() + table
    }

    pub fn size_with(&self, rows: usize, bytes: usize) -> usize {
        let table = self.seen.as_ref();
        3 * (self.bytes + bytes)
            + 88 * (self.ids.len() + rows)
            + table.map_or(0, |(_, table)| table.size_with(rows, bytes + 16 * rows))
    }

    pub fn text(&self) -> usize {
        self.bytes
    }

    /// Takes the values in the order of `rank`, which gives the place of each group.
    pub fn pieces(&mut self, rank: &[u32]) -> Result<Pieces> {
        let ids = std::mem::take(&mut self.ids);
        let rows = ids.len();
        let ranks: UInt32Array = ids.iter().map(|id| rank[*id as usize]).collect();
        let mut columns = vec![Arc::new(ranks) as ArrayRef];
        columns.extend(concat(&self.kinds, std::mem::take(&mut self.parts))?);
        self.bytes = 0;
        if let Some((_, table)) = &mut self.seen {
            table.clear();
        }
        let by: Vec<By> = (0..columns.len()).map(By::asc).collect();
        let order = order(&by, &columns, rows, self.ties())?;
        columns[0] = Arc::new(UInt32Array::from(ids));
        Ok(Pieces {
            rows: Gather::new(columns, order),
            list: self.list(),
        })
    }

    pub fn spill(&mut self, rank: &[u32], keys: &[ArrayRef], space: &Space) -> Result<()> {
        if self.ids.is_empty() {
            return Ok(());
        }
        let mut writer = RunWriter::new(&self.schema, space)?;
        let mut pieces = self.pieces(rank)?;
        while let Some((groups, values)) = pieces.next()? {
            let rows = groups.len();
            let mut columns = take(keys, &groups)?;
            columns.extend(values);
            writer.write(batch(&self.schema, columns, rows)?)?;
        }
        let run = writer.finish()?;
        let orders = self.orders();
        super::run::add(&mut self.runs, run, &self.schema, &orders, space)
    }

    fn all_kinds(&self) -> Vec<DataType> {
        let fields = self.schema.fields().iter();
        fields.map(|field| field.data_type().clone()).collect()
    }

    /// The order of its files: groups, and the values of each.
    fn orders(&self) -> Orders {
        let (kinds, ties) = (self.all_kinds(), self.ties());
        Box::new(move || {
            let make = || Encoder::new(|at| &kinds[at], (0..kinds.len()).map(By::asc));
            Ok((make()?, if ties { Some(make()?.exact()) } else { None }))
        })
    }

    /// Where the values of each group are read from, when `order` are the groups in order.
    pub fn source(mut self, order: &[u32]) -> Result<Source> {
        if self.kind == Kind::Distinct {
            let mut counts = vec![0i64; order.len()];
            self.ids.iter().for_each(|id| counts[*id as usize] += 1);
            return Ok(Source::Counts(
                order.iter().map(|id| counts[*id as usize]).collect(),
            ));
        }
        let mut rank = vec![0; order.len()];
        let mut starts = vec![0usize; order.len() + 1];
        order
            .iter()
            .enumerate()
            .for_each(|(place, id)| rank[*id as usize] = place as u32);
        self.ids
            .iter()
            .for_each(|id| starts[rank[*id as usize] as usize + 1] += 1);
        for place in 0..order.len() {
            starts[place + 1] += starts[place];
        }
        let rows = self.pieces(&rank)?.rows;
        Ok(Source::Memory {
            values: Arc::clone(&rows.columns[1]),
            rows: rows.rows,
            starts,
        })
    }

    /// The same when they are in files. The caller has written the last ones.
    pub fn merged(self, space: &Space) -> Result<Source> {
        let (kinds, orders) = (self.all_kinds(), self.orders());
        let (keys, all) = (self.keys, kinds.len());
        let of = |at: usize| &kinds[at];
        let groups = Encoder::new(of, (0..keys).map(By::asc))?;
        let values = Encoder::new(of, (keys..all).map(By::asc))?;
        let rows = Merge::new(&self.schema, self.runs, &orders, space)?;
        Ok(Source::Files(Box::new(Files {
            rows,
            keys,
            groups,
            values,
            open: None,
            last: None,
        })))
    }
}

/// Values in the order of their group.
pub(super) struct Pieces {
    rows: Gather,
    list: DataType,
}

impl Pieces {
    /// The group of each value, and the values.
    fn next(&mut self) -> Result<Option<(UInt32Array, Vec<ArrayRef>)>> {
        Ok(self.rows.next(BATCH)?.map(|(mut columns, _)| {
            let groups = columns
                .remove(0)
                .as_primitive::<arrow_array::types::UInt32Type>()
                .clone();
            (groups, columns)
        }))
    }

    /// Some groups and a list of values for each. A group with many values comes several times.
    pub fn lists(&mut self) -> Result<Option<(UInt32Array, ArrayRef)>> {
        let Some((ids, values)) = self.next()? else {
            return Ok(None);
        };
        let (mut groups, mut offsets) = (Vec::new(), Vec::new());
        for (row, id) in ids.values().iter().enumerate() {
            if groups.last() != Some(id) {
                groups.push(*id);
                offsets.push(row as i32);
            }
        }
        offsets.push(ids.len() as i32);
        let DataType::List(item) = &self.list else {
            unreachable!("a list")
        };
        let items = match item.data_type() {
            DataType::Struct(fields) if values.len() > 1 => {
                Arc::new(StructArray::try_new(Fields::clone(fields), values, None)?) as ArrayRef
            }
            _ => Arc::clone(&values[0]),
        };
        let offsets = OffsetBuffer::new(offsets.into());
        let lists = ListArray::try_new(Arc::clone(item), offsets, items, None)?;
        Ok(Some((UInt32Array::from(groups), Arc::new(lists))))
    }
}

pub(super) enum Source {
    /// How many different values each group has.
    Counts(Vec<i64>),
    Memory {
        values: ArrayRef,
        rows: Vec<u32>,
        starts: Vec<usize>,
    },
    Files(Box<Files>),
}

pub(super) struct Files {
    rows: Merge,
    keys: usize,
    groups: Encoder,
    values: Encoder,
    open: Option<Open>,
    /// The value before the next one, to count each once.
    last: Option<Keys>,
}

/// The batch being read.
struct Open {
    batch: RecordBatch,
    groups: Keys,
    values: Option<Keys>,
    row: usize,
}

impl Files {
    /// The next rows of this group in one batch.
    fn next(
        &mut self,
        keys: &Keys,
        group: usize,
        distinct: bool,
    ) -> Result<Option<(usize, usize)>> {
        while self
            .open
            .as_ref()
            .is_none_or(|open| open.row == open.batch.num_rows())
        {
            let Some(batch) = self.rows.next().transpose()? else {
                return Ok(None);
            };
            let (columns, rows) = (batch.columns(), batch.num_rows());
            let groups = self.groups.encode(columns, rows)?;
            let values = distinct
                .then(|| self.values.encode(columns, rows))
                .transpose()?;
            self.open = Some(Open {
                groups,
                values,
                batch,
                row: 0,
            });
        }
        let Some(open) = &mut self.open else {
            return Ok(None);
        };
        let start = open.row;
        while open.row < open.batch.num_rows() && open.groups.same(open.row, keys, group) {
            open.row += 1;
        }
        Ok((open.row > start).then_some((start, open.row)))
    }
}

/// Finished groups of one function that are not yet an array.
pub(super) struct Reduced {
    kind: Kind,
    of: DataType,
    list: DataType,
    counts: Vec<i64>,
    low: Picks,
    high: Picks,
    parts: Vec<f64>,
    offsets: Vec<i32>,
    none: ArrayRef,
    /// Bytes it holds and will need.
    pub bytes: usize,
    held: Held,
}

/// Bytes of values that are read before their memory is asked for.
const UNASKED: usize = 64 << 10;

impl Reduced {
    pub fn new(values: &Values, held: Held) -> Self {
        Self {
            kind: values.kind,
            of: values.kinds[0].clone(),
            list: values.list(),
            counts: Vec::new(),
            low: Picks::default(),
            high: Picks::default(),
            parts: Vec::new(),
            offsets: vec![0],
            none: arrow_array::new_null_array(&values.kinds[0], 1),
            bytes: 0,
            held,
        }
    }

    /// Asks for the values it has, a copy of them side by side and their places. One list can't be
    /// divided, so when it is too large the query ends here, before the list is in memory.
    fn ask(&mut self) -> Result<()> {
        let bytes = 2 * self.bytes + 24 * self.low.rows.len();
        if bytes > self.held.bytes() + UNASKED {
            self.held.need(bytes + bytes / 4)?;
        }
        if self.bytes > i32::MAX as usize {
            // The items of an array are addressed with 32 bits.
            return Err(Error::Overflow("to_list"));
        }
        Ok(())
    }

    /// Adds the group at `place`, whose key is there in `keys` too when it reads from files.
    /// `count` is how many values it has, where a percentile needs to know before reading them.
    pub fn add(
        &mut self,
        from: &mut Source,
        place: usize,
        keys: Option<&Keys>,
        count: u64,
    ) -> Result<()> {
        let many = match from {
            Source::Memory { starts, .. } => (starts[place + 1] - starts[place]) as u64,
            _ => count,
        };
        let wanted = match self.kind {
            Kind::Percentile(at) if many > 0 => {
                let (first, second, part) = position(many, at);
                self.parts.push(part);
                Some((first as usize, second as usize))
            }
            Kind::Percentile(_) => {
                self.parts.push(0.0);
                self.low.push(&self.none, 0, 1);
                self.high.push(&self.none, 0, 1);
                return Ok(());
            }
            _ => None,
        };
        match from {
            Source::Counts(counts) => self.counts.push(counts[place]),
            Source::Memory {
                values,
                rows,
                starts,
            } => {
                let rows = &rows[starts[place]..starts[place + 1]];
                if let Some((first, second)) = wanted {
                    self.low.push(values, rows[first] as usize, 1);
                    self.high.push(values, rows[second] as usize, 1);
                } else {
                    for row in rows {
                        self.bytes += bytes_of(values, *row as usize..*row as usize + 1);
                        self.low.push(values, *row as usize, 1);
                    }
                    self.ask()?;
                }
            }
            Source::Files(files) => {
                let keys = keys.expect("groups in files have keys");
                let distinct = self.kind == Kind::Distinct;
                let (mut seen, mut count) = (0, 0);
                files.last = None;
                while let Some((start, end)) = files.next(keys, place, distinct)? {
                    let open = files.open.as_ref().expect("it gave rows");
                    let values = open.batch.column(files.keys);
                    if let Some(keys) = &open.values {
                        for row in start..end {
                            let again = if row > start {
                                keys.same(row, keys, row - 1)
                            } else {
                                files
                                    .last
                                    .as_ref()
                                    .is_some_and(|last| keys.same(row, last, 0))
                            };
                            count += i64::from(!again);
                        }
                        files.last = Some(keys.only(end - 1));
                    } else if let Some((first, second)) = wanted {
                        for (place, to) in [(first, &mut self.low), (second, &mut self.high)] {
                            if (seen..seen + end - start).contains(&place) {
                                let held = to.arrays.len();
                                to.push(values, start + place - seen, 1);
                                if to.arrays.len() > held {
                                    self.bytes += bytes_of(values, 0..values.len());
                                }
                            }
                        }
                    } else {
                        self.bytes += bytes_of(values, start..end);
                        let values = Arc::clone(values);
                        self.ask()?;
                        (start..end).for_each(|row| self.low.push(&values, row, 1));
                    }
                    seen += end - start;
                }
                if distinct {
                    self.counts.push(count);
                }
            }
        }
        if self.kind == Kind::List {
            let end = i32::try_from(self.low.rows.len());
            self.offsets
                .push(end.map_err(|_| Error::Overflow("to_list"))?);
        }
        Ok(())
    }

    /// The results, and the memory that lists of them hold.
    pub fn finish(mut self) -> Result<(ArrayRef, Held)> {
        let made: ArrayRef = match self.kind {
            Kind::Distinct => Arc::new(Int64Array::from(self.counts)),
            Kind::Percentile(_) => interpolate(
                &self.low.take(&self.of)?,
                &self.high.take(&self.of)?,
                &self.parts,
            )?,
            Kind::List => {
                let items = self.low.take(&self.of)?;
                let DataType::List(item) = self.list else {
                    unreachable!("a list")
                };
                let offsets = OffsetBuffer::new(self.offsets.into());
                Arc::new(ListArray::try_new(item, offsets, items, None)?)
            }
        };
        self.held.set(self.bytes);
        Ok((made, self.held))
    }
}

/// The two places among `count` values around a percentile, and how far it is between them.
pub(super) fn position(count: u64, at: f64) -> (u64, u64, f64) {
    let place = (count - 1) as f64 * at;
    let first = (place.floor() as u64).min(count - 1);
    (
        first,
        (place.ceil() as u64).min(count - 1),
        place - place.floor(),
    )
}

/// The value at `part` of the way from `low` to `high`. Decimals keep their type and integers
/// become floats.
pub(super) fn interpolate(low: &ArrayRef, high: &ArrayRef, parts: &[f64]) -> Result<ArrayRef> {
    fn floats<T>(low: &ArrayRef, high: &ArrayRef, parts: &[f64]) -> ArrayRef
    where
        T: ArrowPrimitiveType<Native: Into<f64>>,
    {
        let (low, high) = (low.as_primitive::<T>(), high.as_primitive::<T>());
        let between = |(row, part): (usize, &f64)| {
            low.is_valid(row).then(|| {
                let (a, b): (f64, f64) = (low.value(row).into(), high.value(row).into());
                if *part == 0.0 || a == b {
                    return a;
                }
                let step = b - a;
                if step.is_finite() || a.is_infinite() || b.is_infinite() {
                    a + step * part
                } else {
                    // Two finite numbers whose distance is beyond the largest float.
                    a * (1.0 - part) + b * part
                }
            })
        };
        Arc::new(
            parts
                .iter()
                .enumerate()
                .map(between)
                .collect::<Float64Array>(),
        )
    }
    Ok(match low.data_type() {
        DataType::Int8 => floats::<Int8Type>(low, high, parts),
        DataType::Int16 => floats::<Int16Type>(low, high, parts),
        DataType::Int32 => floats::<Int32Type>(low, high, parts),
        DataType::Float32 => floats::<Float32Type>(low, high, parts),
        DataType::Float64 => floats::<Float64Type>(low, high, parts),
        DataType::Int64 => {
            let (low, high) = (
                low.as_primitive::<Int64Type>(),
                high.as_primitive::<Int64Type>(),
            );
            let between = |(row, part): (usize, &f64)| {
                low.is_valid(row).then(|| {
                    let (a, b) = (low.value(row), high.value(row));
                    a as f64 + (i128::from(b) - i128::from(a)) as f64 * part
                })
            };
            Arc::new(
                parts
                    .iter()
                    .enumerate()
                    .map(between)
                    .collect::<Float64Array>(),
            )
        }
        _ => {
            let of = low.data_type().clone();
            let (low, high) = (
                low.as_primitive::<Decimal128Type>(),
                high.as_primitive::<Decimal128Type>(),
            );
            let between = |(row, part): (usize, &f64)| {
                low.is_valid(row).then(|| {
                    let (a, b) = (low.value(row), high.value(row));
                    let step = i256::from_i128(b).wrapping_sub(i256::from_i128(a));
                    let (whole, exponent) = decode(*part);
                    let down = exponent.unsigned_abs();
                    if whole == 0 || down > 250 {
                        return a;
                    }
                    let half = i256::ONE << (down - 1) as u8;
                    let step = step.wrapping_mul(i256::from_i128(whole)).wrapping_add(half);
                    a.wrapping_add((step >> down as u8).as_i128())
                })
            };
            let made: Decimal128Array = parts.iter().enumerate().map(between).collect();
            Arc::new(made.with_data_type(of))
        }
    })
}
