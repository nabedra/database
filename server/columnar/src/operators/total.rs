//! Totals of groups.
//!
//! Groups come out in the order of their keys, empty keys last. So the result has the same bytes
//! in memory, through temporary files, and when parts of the rows were totalled elsewhere.

use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use super::key::{By, Encoder, Keys, canonical};
use super::least::Least;
use super::measure::{
    Cells, Correlation, Count, Extreme, Flags, FloatSum, Gives, State, Variance, WholeSum,
};
use super::memory::{Held, Space};
use super::order::{even, fit, order};
use super::rows::{Rows, batch, batch_bytes, bytes_of, concat, kind, split, take};
use super::run::{Merge, Orders, Run, RunWriter};
use super::sketch::{ApproxDistinct, ApproxPercentile, check_error};
use super::table::Table;
use super::values::{Kind, Pieces, Reduced, Source, Values};
use super::{BATCH, BATCH_BYTES, PIECE_BYTES, TEXT_LIMIT};
use crate::{Error, Result};

/// A total of the columns at these positions. Empty values are left out of all but `CountRows`.
/// Without values, counts are 0, `ToList` is an empty list and the others are empty.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Function {
    CountRows,
    Count(usize),
    /// Different values of one column, or of several together. With `error` it is approximate and
    /// within that part of the exact count, 99 times in 100.
    CountDistinct {
        columns: Vec<usize>,
        error: Option<f64>,
    },
    /// Exact. Integers give 64 bits, decimals 38 digits, and floats are rounded once.
    Sum(usize),
    /// Rounded once. Decimals give four decimals more.
    Avg(usize),
    Min(usize),
    Max(usize),
    /// `at` goes from 0 to 1, and 0.5 is the median. Decimals keep their type, others give a
    /// float. With `error` it is approximate and within that part of the exact value.
    Percentile {
        column: usize,
        at: f64,
        error: Option<f64>,
    },
    /// Of a sample. Empty with fewer than two values.
    Stddev(usize),
    /// Of a sample. Empty with fewer than two values.
    Variance(usize),
    /// Empty when one of the two columns never changes.
    Correlation(usize, usize),
    Any(usize),
    All(usize),
    /// `value` in the row with the smallest `by`. Among equal ones, the smallest `value`.
    MinBy {
        value: usize,
        by: usize,
    },
    /// `value` in the row with the largest `by`. Among equal ones, the smallest `value`.
    MaxBy {
        value: usize,
        by: usize,
    },
    /// The values in their own order, because rows have none.
    ToList(usize),
}

/// Totals for each different value of the columns `keys`, or one for all the rows without keys.
///
/// To divide the work, call `partial` on each part of the rows and `finish` on all that they gave.
/// `merge` makes one state of several. All of them give the same bytes as `run` in the end.
#[derive(Clone, Debug, Default)]
pub struct Total {
    pub keys: Vec<usize>,
    /// The name of each result, and what it is.
    pub functions: Vec<(String, Function)>,
}

impl Total {
    pub fn run(&self, rows: Rows, space: &Space) -> Result<Rows> {
        let plan = Plan::new(self, rows.schema())?;
        let schema = Arc::clone(&plan.output);
        self.start(plan, rows, false, false, schema, space)
    }

    /// Gives states instead of results. It uses no disk: without memory it gives what it has.
    pub fn partial(&self, rows: Rows, space: &Space) -> Result<Rows> {
        let plan = Plan::new(self, rows.schema())?;
        let schema = Arc::clone(&plan.states);
        self.start(plan, rows, false, true, schema, space)
    }

    /// Joins states into fewer. `input` is the schema of the rows that were given to `partial`.
    pub fn merge(&self, input: &Schema, states: Rows, space: &Space) -> Result<Rows> {
        let plan = Plan::new(self, input)?;
        let schema = Arc::clone(&plan.states);
        self.start(plan, states, true, true, schema, space)
    }

    /// Turns states into results. `input` is the schema of the rows that were given to `partial`.
    pub fn finish(&self, input: &Schema, states: Rows, space: &Space) -> Result<Rows> {
        let plan = Plan::new(self, input)?;
        let schema = Arc::clone(&plan.output);
        self.start(plan, states, true, false, schema, space)
    }

    /// The work of `run`, for an operator that shares its rows.
    pub(super) fn work(&self, input: &Schema, space: &Space) -> Result<Work> {
        Work::new(Plan::new(self, input)?, false, space)
    }

    fn start(
        &self,
        plan: Plan,
        rows: Rows,
        from_states: bool,
        to_states: bool,
        schema: SchemaRef,
        space: &Space,
    ) -> Result<Rows> {
        if from_states {
            let (given, wanted) = (rows.schema().fields(), plan.states.fields());
            let same = given.len() == wanted.len()
                && given
                    .iter()
                    .zip(wanted)
                    .all(|(a, b)| a.data_type() == b.data_type());
            if !same {
                return Err(Error::Type("these are not states of this total".into()));
            }
        }
        let mut work = Work::new(plan, from_states, space)?;
        if to_states {
            return Ok(Rows::later(schema, move || {
                Ok(Partial {
                    rows,
                    work,
                    leaving: None,
                    next: None,
                    ended: false,
                })
            }));
        }
        Ok(Rows::later(schema, move || {
            for next in rows {
                work.push(&next?)?;
            }
            work.finish()
        }))
    }
}

/// Where the result of a function comes from.
enum Output {
    State(usize),
    /// Values, and the state that counts them when a percentile needs it.
    Values(usize, Option<usize>),
}

struct Plan {
    total: Total,
    input: SchemaRef,
    keys: Vec<Field>,
    outputs: Vec<Output>,
    output: SchemaRef,
    /// Keys, the columns of each state, and a list for each function that needs all values.
    states: SchemaRef,
    /// Keys and the columns of each state, as they are in temporary files.
    main: SchemaRef,
}

struct Groups {
    encoder: Encoder,
    table: Table,
    /// How many there are. Without keys there is always one.
    count: usize,
    /// Rows it took.
    rows: usize,
    keys: Vec<Vec<ArrayRef>>,
    key_bytes: usize,
    states: Vec<Box<dyn State>>,
    values: Vec<Values>,
}

fn is_number(kind: &DataType) -> bool {
    matches!(
        kind,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(..)
    )
}

fn wants(name: &str, wanted: &str, kind: &DataType, right: bool) -> Result<()> {
    if right {
        return Ok(());
    }
    Err(Error::Type(format!("{name} takes {wanted}, not {kind}")))
}

/// `min` or `max`, with a fast form for values of a fixed size.
fn extreme(column: usize, max: bool, of: &DataType) -> Result<Box<dyn State>> {
    macro_rules! cells {
        ($kind:ty) => {
            Cells::boxed(Extreme::<$kind> {
                column,
                max,
                kind: of.clone(),
                values: PhantomData,
            })
        };
    }
    Ok(match of {
        DataType::Int8 => cells!(Int8Type),
        DataType::Int16 => cells!(Int16Type),
        DataType::Int32 => cells!(Int32Type),
        DataType::Int64 => cells!(Int64Type),
        DataType::Float32 => cells!(Float32Type),
        DataType::Float64 => cells!(Float64Type),
        DataType::Date32 => cells!(Date32Type),
        DataType::Decimal128(..) => cells!(Decimal128Type),
        DataType::Timestamp(TimeUnit::Second, _) => cells!(TimestampSecondType),
        DataType::Timestamp(TimeUnit::Millisecond, _) => cells!(TimestampMillisecondType),
        DataType::Timestamp(TimeUnit::Microsecond, _) => cells!(TimestampMicrosecondType),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => cells!(TimestampNanosecondType),
        _ => Box::new(Least::new(vec![column], vec![of.clone()], max)?),
    })
}

/// The measure of `sum` or `avg` of integers and decimals.
pub(super) fn whole_sum(column: usize, of: &DataType, average: bool) -> WholeSum {
    let gives = match of {
        DataType::Decimal128(digits, scale) if average => {
            let more = 38i8.saturating_sub(*scale).clamp(0, 4);
            let digits = (digits + more.unsigned_abs()).min(38);
            Gives::Average {
                digits,
                scale: scale + more,
                more: u32::from(more.unsigned_abs()),
            }
        }
        DataType::Decimal128(_, scale) => Gives::Decimal { scale: *scale },
        _ if average => Gives::Float,
        _ => Gives::Int,
    };
    WholeSum { column, gives }
}

pub(super) fn is_float(kind: &DataType) -> bool {
    matches!(kind, DataType::Float32 | DataType::Float64)
}

pub(super) fn scale(kind: &DataType) -> i8 {
    if let DataType::Decimal128(_, scale) = kind {
        *scale
    } else {
        0
    }
}

impl Function {
    /// Checks the types and gives the type of the result, and whether it can be empty.
    pub(super) fn output(&self, input: &Schema) -> Result<(DataType, bool)> {
        let of = |column: usize| kind(input, column);
        let number = |name, column| {
            let of = of(column)?;
            wants(name, "a number", of, is_number(of))?;
            Ok::<_, Error>(of.clone())
        };
        let flag = |name, column| {
            let of = of(column)?;
            wants(name, "a bool", of, of == &DataType::Boolean)?;
            Ok::<_, Error>((DataType::Boolean, true))
        };
        let ordered = |column| {
            super::key::bits(of(column)?)?;
            Ok::<_, Error>(of(column)?.clone())
        };
        Ok(match self {
            Self::CountRows => (DataType::Int64, false),
            Self::Count(column) => {
                of(*column)?;
                (DataType::Int64, false)
            }
            Self::CountDistinct { columns, error } => {
                if columns.is_empty() {
                    return Err(Error::Type(
                        "count_distinct takes at least one column".into(),
                    ));
                }
                for column in columns {
                    ordered(*column)?;
                }
                error.map(check_error).transpose()?;
                (DataType::Int64, false)
            }
            Self::Sum(column) => match number("sum", *column)? {
                DataType::Float32 | DataType::Float64 => (DataType::Float64, true),
                DataType::Decimal128(_, scale) => (DataType::Decimal128(38, scale), true),
                _ => (DataType::Int64, true),
            },
            Self::Avg(column) => match whole_sum(0, &number("avg", *column)?, true).gives {
                Gives::Average { digits, scale, .. } => (DataType::Decimal128(digits, scale), true),
                _ => (DataType::Float64, true),
            },
            Self::Min(column) | Self::Max(column) => (ordered(*column)?, true),
            Self::Percentile { column, at, error } => {
                if !(0.0..=1.0).contains(at) {
                    return Err(Error::Type(format!("percentile takes 0 to 1, not {at}")));
                }
                error.map(check_error).transpose()?;
                match number("percentile", *column)? {
                    same @ DataType::Decimal128(..) => (same, true),
                    _ => (DataType::Float64, true),
                }
            }
            Self::Stddev(column) => (number("stddev", *column).map(|_| DataType::Float64)?, true),
            Self::Variance(column) => (
                number("variance", *column).map(|_| DataType::Float64)?,
                true,
            ),
            Self::Correlation(a, b) => {
                number("correlation", *a)?;
                (number("correlation", *b).map(|_| DataType::Float64)?, true)
            }
            Self::Any(column) => flag("any", *column)?,
            Self::All(column) => flag("all", *column)?,
            Self::MinBy { value, by } | Self::MaxBy { value, by } => {
                ordered(*by)?;
                (ordered(*value)?, true)
            }
            Self::ToList(column) => (DataType::new_list(ordered(*column)?, true), false),
        })
    }
}

impl Plan {
    /// The order of its files.
    fn orders(&self) -> Orders {
        let kinds = self.key_kinds();
        Box::new(move || {
            let keys = (0..kinds.len()).map(By::asc);
            Ok((Encoder::new(|key| &kinds[key], keys)?, None))
        })
    }

    fn new(total: &Total, input: &Schema) -> Result<Self> {
        let keys = total
            .keys
            .iter()
            .map(|column| {
                kind(input, *column)?;
                Ok(input.field(*column).clone())
            })
            .collect::<Result<Vec<_>>>()?;
        let mut output = keys.clone();
        for (name, function) in &total.functions {
            let (kind, empty) = function.output(input)?;
            output.push(Field::new(name, kind, empty));
        }
        let mut plan = Self {
            total: total.clone(),
            input: Arc::new(input.clone()),
            keys,
            outputs: Vec::new(),
            output: Arc::new(Schema::new(output)),
            states: Arc::new(Schema::empty()),
            main: Arc::new(Schema::empty()),
        };
        let groups = plan.groups()?;
        let mut fields = plan.keys.clone();
        for state in &groups.states {
            fields.extend(
                state
                    .kinds()
                    .into_iter()
                    .map(|kind| Field::new("state", kind, true)),
            );
        }
        plan.main = Arc::new(Schema::new(fields.clone()));
        fields.extend(
            groups
                .values
                .iter()
                .map(|values| Field::new("values", values.list(), true)),
        );
        plan.states = Arc::new(Schema::new(fields));
        let (mut states, mut values) = (0, 0);
        for (_, function) in &total.functions {
            plan.outputs.push(match function {
                Function::Percentile { error: None, .. } => {
                    (states, values) = (states + 1, values + 1);
                    Output::Values(values - 1, Some(states - 1))
                }
                Function::CountDistinct { error: None, .. } | Function::ToList(_) => {
                    values += 1;
                    Output::Values(values - 1, None)
                }
                _ => {
                    states += 1;
                    Output::State(states - 1)
                }
            });
        }
        Ok(plan)
    }

    fn kind(&self, column: usize) -> &DataType {
        self.input.field(column).data_type()
    }

    /// No groups yet, with a state for each function.
    fn groups(&self) -> Result<Groups> {
        let mut states: Vec<Box<dyn State>> = Vec::new();
        let mut values = Vec::new();
        for (_, function) in &self.total.functions {
            let mut all = |kind, columns: &[usize]| {
                let kinds = columns
                    .iter()
                    .map(|column| self.kind(*column).clone())
                    .collect();
                values.push(Values::new(kind, columns.to_vec(), kinds, &self.keys)?);
                Ok::<_, Error>(())
            };
            states.push(match function {
                Function::CountRows => Cells::boxed(Count(None)),
                Function::Count(column) => Cells::boxed(Count(Some(*column))),
                Function::CountDistinct {
                    columns,
                    error: Some(error),
                } => {
                    let by = columns.iter().copied().map(By::asc);
                    let encoder = Encoder::new(|column| self.kind(column), by)?;
                    Cells::boxed(ApproxDistinct::new(columns.clone(), encoder, *error))
                }
                Function::CountDistinct {
                    columns,
                    error: None,
                } => {
                    all(Kind::Distinct, columns)?;
                    continue;
                }
                Function::ToList(column) => {
                    all(Kind::List, &[*column])?;
                    continue;
                }
                Function::Percentile {
                    column,
                    at,
                    error: None,
                } => {
                    all(Kind::Percentile(*at), &[*column])?;
                    Cells::boxed(Count(Some(*column)))
                }
                Function::Percentile {
                    column,
                    at,
                    error: Some(error),
                } => {
                    let kind = self.kind(*column).clone();
                    Cells::boxed(ApproxPercentile::new(*column, *at, kind, *error))
                }
                Function::Sum(column) if is_float(self.kind(*column)) => Cells::boxed(FloatSum {
                    column: *column,
                    average: false,
                }),
                Function::Avg(column) if is_float(self.kind(*column)) => Cells::boxed(FloatSum {
                    column: *column,
                    average: true,
                }),
                Function::Sum(column) => {
                    Cells::boxed(whole_sum(*column, self.kind(*column), false))
                }
                Function::Avg(column) => Cells::boxed(whole_sum(*column, self.kind(*column), true)),
                Function::Min(column) => extreme(*column, false, self.kind(*column))?,
                Function::Max(column) => extreme(*column, true, self.kind(*column))?,
                Function::Stddev(column) | Function::Variance(column) => Cells::boxed(Variance {
                    column: *column,
                    scale: scale(self.kind(*column)),
                    root: matches!(function, Function::Stddev(_)),
                }),
                Function::Correlation(a, b) => Cells::boxed(Correlation(*a, *b)),
                Function::Any(column) => Cells::boxed(Flags {
                    column: *column,
                    all: false,
                }),
                Function::All(column) => Cells::boxed(Flags {
                    column: *column,
                    all: true,
                }),
                Function::MinBy { value, by } | Function::MaxBy { value, by } => {
                    let kinds = vec![self.kind(*by).clone(), self.kind(*value).clone()];
                    let max = matches!(function, Function::MaxBy { .. });
                    Box::new(Least::new(vec![*by, *value], kinds, max)?)
                }
            });
        }
        Ok(Groups {
            encoder: Encoder::new(
                |column| self.keys[column].data_type(),
                (0..self.keys.len()).map(By::asc),
            )?,
            table: Table::default(),
            count: usize::from(self.keys.is_empty()),
            rows: 0,
            keys: Vec::new(),
            key_bytes: 0,
            states,
            values,
        })
    }

    fn key_kinds(&self) -> Vec<DataType> {
        self.keys
            .iter()
            .map(|field| field.data_type().clone())
            .collect()
    }

    /// Adds the name of the function to an error in making its result.
    fn named(&self, function: usize, error: Error) -> Error {
        let column = self.total.functions[function].0.clone();
        Error::Column {
            column,
            error: Box::new(error),
        }
    }
}

impl Groups {
    fn size(&self) -> usize {
        // Putting them in order takes a copy of the keys and what they are compared by, without the table.
        self.table.size().max(2 * self.key_bytes)
            + self.key_bytes
            // The order in which they leave.
            + 40 * self.count
            + self.states.iter().map(|state| state.size()).sum::<usize>()
            + self.values.iter().map(Values::size).sum::<usize>()
    }

    /// The most it could take with one more batch.
    fn size_with(&self, rows: usize, bytes: usize) -> usize {
        let groups = self.count + rows;
        let table = self.table.size_with(rows, bytes + 16 * rows);
        table.max(2 * (self.key_bytes + bytes))
            + self.key_bytes
            + bytes
            + 40 * groups
            + self
                .states
                .iter()
                .map(|state| state.size_with(groups) + bytes)
                .sum::<usize>()
            + self
                .values
                .iter()
                .map(|values| values.size_with(rows, bytes))
                .sum::<usize>()
    }

    /// Whether a column of text could pass what one array addresses.
    fn full(&self) -> bool {
        self.count > u32::MAX as usize / 2
            || self.key_bytes > TEXT_LIMIT
            || self.values.iter().any(|values| values.text() > TEXT_LIMIT)
    }

    /// Whether memory is freed when its groups leave. The states of one group are small.
    fn can_leave(&self) -> bool {
        self.rows > 0 && (self.count > 1 || !self.values.is_empty())
    }

    /// The group of each row, making those that are new.
    fn find(&mut self, keys: &[ArrayRef], rows: usize) -> Result<Vec<u32>> {
        self.rows += rows;
        if keys.is_empty() {
            self.count = 1;
            return Ok(vec![0; rows]);
        }
        let (mut ids, mut fresh) = (Vec::new(), Vec::new());
        self.table
            .insert(&self.encoder.encode(keys, rows)?, &mut ids, &mut fresh);
        if !fresh.is_empty() {
            let fresh = UInt32Array::from(fresh);
            let made = take(keys, &fresh)?
                .iter()
                .map(|array| canonical(array, true))
                .collect::<Result<Vec<_>>>()?;
            self.key_bytes += made
                .iter()
                .map(|array| bytes_of(array, 0..fresh.len()))
                .sum::<usize>();
            self.keys.push(made);
        }
        self.count = self.table.len();
        Ok(ids)
    }

    fn absorb(
        &mut self,
        plan: &Plan,
        columns: &[ArrayRef],
        rows: usize,
        states: bool,
    ) -> Result<()> {
        let keys: Vec<ArrayRef> = if states {
            columns[..plan.keys.len()].to_vec()
        } else {
            plan.total
                .keys
                .iter()
                .map(|column| Arc::clone(&columns[*column]))
                .collect()
        };
        let ids = self.find(&keys, rows)?;
        for state in &mut self.states {
            state.grow(self.count);
        }
        if !states {
            for state in &mut self.states {
                state.update(&ids, columns)?;
            }
            for values in &mut self.values {
                let own: Vec<ArrayRef> = values
                    .columns
                    .iter()
                    .map(|column| Arc::clone(&columns[*column]))
                    .collect();
                values.push(&ids, &own)?;
            }
            return Ok(());
        }
        let mut at = plan.keys.len();
        for state in &mut self.states {
            let width = state.kinds().len();
            state.load(&ids, &columns[at..at + width])?;
            at += width;
        }
        // Temporary files keep the values apart.
        for (values, lists) in self.values.iter_mut().zip(&columns[at..]) {
            values.load(&ids, lists)?;
        }
        Ok(())
    }

    /// Joins the parts of the keys, and gives the groups in their order.
    fn sorted(&mut self, plan: &Plan) -> Result<(Vec<ArrayRef>, Vec<u32>)> {
        self.table.clear();
        for state in &mut self.states {
            state.grow(self.count);
        }
        let keys = concat(&plan.key_kinds(), std::mem::take(&mut self.keys))?;
        let by: Vec<By> = (0..keys.len()).map(By::asc).collect();
        let order = if keys.is_empty() {
            vec![0]
        } else {
            order(&by, &keys, self.count, false)?
        };
        Ok((keys, order))
    }

    /// How many of these groups fit in a batch.
    fn fit(&self, keys: &[ArrayRef], groups: &[u32]) -> usize {
        let groups = &groups[..groups.len().min(BATCH)];
        let mut fits = if even(keys) {
            groups.len()
        } else {
            fit(keys, groups)
        };
        let mut bytes = 0;
        for (at, group) in groups[..fits].iter().enumerate() {
            bytes += self
                .states
                .iter()
                .map(|state| state.weight(*group))
                .sum::<usize>();
            if bytes > BATCH_BYTES && at > 0 {
                fits = at;
                break;
            }
        }
        fits
    }

    fn saved(&self, keys: &[ArrayRef], groups: &[u32]) -> Result<Vec<ArrayRef>> {
        let mut columns = take(keys, &UInt32Array::from(groups.to_vec()))?;
        for state in &self.states {
            columns.extend(state.save(groups)?);
        }
        Ok(columns)
    }
}

/// The place of each group in `order`.
fn ranks(order: &[u32]) -> Vec<u32> {
    let mut ranks = vec![0; order.len()];
    order
        .iter()
        .enumerate()
        .for_each(|(place, group)| ranks[*group as usize] = place as u32);
    ranks
}

/// Rows being totalled.
pub(super) struct Work {
    plan: Plan,
    groups: Groups,
    held: Held,
    space: Space,
    runs: Vec<Run>,
    from_states: bool,
}

impl Work {
    fn new(plan: Plan, from_states: bool, space: &Space) -> Result<Self> {
        Ok(Self {
            groups: plan.groups()?,
            plan,
            held: space.hold(),
            space: space.clone(),
            runs: Vec::new(),
            from_states,
        })
    }

    pub fn push(&mut self, next: &RecordBatch) -> Result<()> {
        let mut parts = Vec::new();
        split(next.clone(), BATCH, 4 * PIECE_BYTES, &mut parts);
        for part in parts {
            if !self.fits(&part) {
                if self.groups.can_leave() {
                    self.spill()?;
                }
                self.must_fit(&part)?;
            }
            let rows = part.num_rows();
            self.groups
                .absorb(&self.plan, part.columns(), rows, self.from_states)?;
            self.settle()?;
        }
        Ok(())
    }

    pub fn finish(self) -> Result<Finish> {
        Finish::new(self)
    }

    fn size_with(&self, part: &RecordBatch) -> usize {
        self.groups.size_with(part.num_rows(), batch_bytes(part))
    }

    fn fits(&mut self, part: &RecordBatch) -> bool {
        self.held.reach(self.size_with(part)) && !self.groups.full()
    }

    /// For groups that have to take this part, because they are empty or can't leave.
    fn must_fit(&mut self, part: &RecordBatch) -> Result<()> {
        self.held.need(self.size_with(part))
    }

    /// Holds what the groups came to take, which is less than what `fits` asked for.
    fn settle(&mut self) -> Result<()> {
        self.held.need(self.groups.size())
    }

    /// Writes the groups in the order of their keys, and their values apart.
    fn spill(&mut self) -> Result<()> {
        let (keys, order) = self.groups.sorted(&self.plan)?;
        let mut writer = RunWriter::new(&self.plan.main, &self.space)?;
        let mut left = order.as_slice();
        while !left.is_empty() {
            let (now, rest) = left.split_at(self.groups.fit(&keys, left));
            writer.write(batch(
                &self.plan.main,
                self.groups.saved(&keys, now)?,
                now.len(),
            )?)?;
            left = rest;
        }
        let run = writer.finish()?;
        let ranks = ranks(&order);
        for state in &mut self.groups.states {
            state.clear();
        }
        (self.groups.key_bytes, self.groups.rows) = (0, 0);
        self.groups.count = usize::from(self.plan.keys.is_empty());
        for values in &mut self.groups.values {
            values.spill(&ranks, &keys, &self.space)?;
        }
        self.held.set(0);
        let orders = self.plan.orders();
        super::run::add(&mut self.runs, run, &self.plan.main, &orders, &self.space)
    }
}

/// Gives the results of groups in the order of their keys.
pub(super) struct Finish {
    plan: Plan,
    groups: Groups,
    keys: Vec<ArrayRef>,
    order: Vec<u32>,
    at: usize,
    sources: Vec<Source>,
    /// The groups in the files that are still to come. The last one that was read is open.
    files: Option<Merge>,
    codes: Option<Keys>,
    /// Functions that need every value, for their types.
    shapes: Vec<Values>,
    /// The memory of the groups.
    held: Held,
    space: Space,
    /// The memory of the values in the last batch, until the next one is asked for.
    lists: Vec<Held>,
}

impl Finish {
    fn new(mut work: Work) -> Result<Self> {
        let shapes = work.plan.groups()?.values;
        if work.runs.is_empty() {
            let (keys, order) = work.groups.sorted(&work.plan)?;
            let sources = std::mem::take(&mut work.groups.values)
                .into_iter()
                .map(|values| values.source(&order))
                .collect::<Result<_>>()?;
            return Ok(Self {
                plan: work.plan,
                groups: work.groups,
                keys,
                order,
                at: 0,
                sources,
                files: None,
                codes: None,
                shapes,
                held: work.held,
                space: work.space,
                lists: Vec::new(),
            });
        }
        if work.groups.rows > 0 {
            work.spill()?;
        }
        let sources = std::mem::take(&mut work.groups.values)
            .into_iter()
            .map(|values| values.merged(&work.space))
            .collect::<Result<_>>()?;
        let orders = work.plan.orders();
        Ok(Self {
            files: Some(Merge::new(
                &work.plan.main,
                work.runs,
                &orders,
                &work.space,
            )?),
            groups: Groups {
                count: 0,
                ..work.plan.groups()?
            },
            plan: work.plan,
            keys: Vec::new(),
            order: Vec::new(),
            at: 0,
            sources,
            codes: None,
            shapes,
            held: work.held,
            space: work.space,
            lists: Vec::new(),
        })
    }

    /// Reads groups until one is complete: the next one has begun or there are no more.
    fn read(&mut self) -> Result<()> {
        let Some(files) = &mut self.files else {
            return Ok(());
        };
        // The last group of before is still open, and starts again from its state.
        let open = if self.groups.count > 0 {
            let last = [self.groups.count as u32 - 1];
            Some(self.groups.saved(&self.keys, &last)?)
        } else {
            None
        };
        let mut groups = Groups {
            count: 0,
            ..self.plan.groups()?
        };
        // Only their readers are left of the values.
        groups.values = Vec::new();
        if let Some(open) = open {
            groups.absorb(&self.plan, &open, 1, true)?;
        }
        let mut ended = false;
        while !ended && groups.count.max(1) == 1 {
            match files.next().transpose()? {
                Some(next) => {
                    let (rows, bytes) = (next.num_rows(), batch_bytes(&next));
                    self.held
                        .need(self.groups.size() + groups.size_with(rows, bytes))?;
                    groups.absorb(&self.plan, next.columns(), rows, true)?;
                }
                None => ended = true,
            }
        }
        let complete = if ended {
            groups.count
        } else {
            groups.count - 1
        };
        self.keys = concat(&self.plan.key_kinds(), groups.keys.clone())?;
        self.codes = Some(groups.encoder.encode(&self.keys, groups.count)?);
        self.order = (0..complete as u32).collect();
        self.at = 0;
        self.groups = groups;
        self.held.need(self.groups.size())?;
        if ended {
            self.files = None;
        }
        Ok(())
    }

    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        while self.at == self.order.len() {
            if self.files.is_none() {
                return Ok(None);
            }
            self.read()?;
        }
        self.lists.clear();
        let left = &self.order[self.at..];
        let mut rows = self.groups.fit(&self.keys, left);
        let mut reduced: Vec<Option<ArrayRef>> = Vec::new();
        if !self.sources.is_empty() {
            let mut counts = Vec::new();
            for output in &self.plan.outputs {
                if let Output::Values(_, count) = output {
                    counts.push(match count {
                        Some(state) => Some(self.groups.states[*state].finish(&left[..rows])?),
                        None => None,
                    });
                }
            }
            let shapes = self.shapes.iter();
            let mut made: Vec<Reduced> = shapes
                .map(|values| Reduced::new(values, self.space.hold()))
                .collect();
            for (at, group) in left[..rows].iter().enumerate() {
                let place = if self.codes.is_some() {
                    *group as usize
                } else {
                    self.at + at
                };
                for ((made, source), count) in made.iter_mut().zip(&mut self.sources).zip(&counts) {
                    let count = count
                        .as_ref()
                        .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
                    let count = count.map_or(0, |count| count.value(at) as u64);
                    made.add(source, place, self.codes.as_ref(), count)?;
                }
                if made.iter().map(|made| made.bytes).sum::<usize>() > BATCH_BYTES {
                    rows = at + 1;
                    break;
                }
            }
            for made in made {
                let (array, held) = made.finish()?;
                reduced.push(Some(array));
                self.lists.push(held);
            }
        }
        let now = &left[..rows];
        let mut columns = take(&self.keys, &UInt32Array::from(now.to_vec()))?;
        for (function, output) in self.plan.outputs.iter().enumerate() {
            columns.push(match output {
                Output::Values(values, _) => reduced[*values].take().expect("each is used once"),
                Output::State(state) => self.groups.states[*state]
                    .finish(now)
                    .map_err(|error| self.plan.named(function, error))?,
            });
        }
        self.at += rows;
        Ok(Some(batch(&self.plan.output, columns, rows)?))
    }
}

impl Iterator for Finish {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

/// Gives states. When memory is refused, the groups it has leave and it starts again.
struct Partial {
    rows: Rows,
    work: Work,
    leaving: Option<Leaving>,
    /// A batch that did not fit beside the groups that leave.
    next: Option<RecordBatch>,
    ended: bool,
}

struct Leaving {
    groups: Groups,
    keys: Vec<ArrayRef>,
    order: Vec<u32>,
    at: usize,
    /// The values of each function that needs them, one function after the other.
    lists: Vec<Option<Pieces>>,
}

impl Leaving {
    fn new(plan: &Plan, mut groups: Groups) -> Result<Self> {
        let (keys, order) = groups.sorted(plan)?;
        let ranks = ranks(&order);
        let lists = groups
            .values
            .iter_mut()
            .map(|values| values.pieces(&ranks).map(Some))
            .collect::<Result<_>>()?;
        Ok(Self {
            groups,
            keys,
            order,
            at: 0,
            lists,
        })
    }

    fn next(&mut self, plan: &Plan) -> Result<Option<RecordBatch>> {
        let left = &self.order[self.at..];
        let first_list = plan.main.fields().len();
        if !left.is_empty() {
            let now = &left[..self.groups.fit(&self.keys, left)];
            self.at += now.len();
            let mut columns = self.groups.saved(&self.keys, now)?;
            for field in &plan.states.fields()[first_list..] {
                columns.push(arrow_array::new_null_array(field.data_type(), now.len()));
            }
            return Ok(Some(batch(&plan.states, columns, now.len())?));
        }
        for (at, lists) in self.lists.iter_mut().enumerate() {
            let Some(pieces) = lists else { continue };
            if let Some((groups, list)) = pieces.lists()? {
                let mut columns = take(&self.keys, &groups)?;
                for (place, field) in plan.states.fields().iter().enumerate().skip(columns.len()) {
                    columns.push(if place == first_list + at {
                        Arc::clone(&list)
                    } else {
                        arrow_array::new_null_array(field.data_type(), groups.len())
                    });
                }
                return Ok(Some(batch(&plan.states, columns, groups.len())?));
            }
            *lists = None;
        }
        Ok(None)
    }
}

impl Partial {
    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(leaving) = &mut self.leaving {
                if let Some(batch) = leaving.next(&self.work.plan)? {
                    return Ok(Some(batch));
                }
                self.leaving = None;
                self.work.held.set(0);
            }
            if self.ended {
                return Ok(None);
            }
            let next = match self.next.take() {
                Some(next) => Some(next),
                None => self.rows.next().transpose()?,
            };
            let Some(next) = next else {
                self.ended = true;
                self.leave()?;
                continue;
            };
            let work = &mut self.work;
            if !work.fits(&next) {
                if work.groups.can_leave() {
                    // It waits for the next groups, which start empty.
                    self.next = Some(next);
                    self.leave()?;
                    continue;
                }
                work.must_fit(&next)?;
            }
            let rows = next.num_rows();
            work.groups
                .absorb(&work.plan, next.columns(), rows, work.from_states)?;
            work.settle()?;
        }
    }

    fn leave(&mut self) -> Result<()> {
        let groups = std::mem::replace(&mut self.work.groups, self.work.plan.groups()?);
        self.leaving = Some(Leaving::new(&self.work.plan, groups)?);
        Ok(())
    }
}

impl Iterator for Partial {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}
