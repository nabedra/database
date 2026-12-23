//! Batches with their schema, and the operators that need no memory.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::key::{By, Encoder, text};
use super::{BATCH, BATCH_BYTES, Space, Total};
use crate::{Error, Result};

type Batches = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

/// Batches of one schema, made as they are asked for. After an error there are no more, and what
/// the operator held is given back.
pub struct Rows {
    schema: SchemaRef,
    batches: Batches,
}

impl Rows {
    pub fn new<I>(schema: SchemaRef, batches: I) -> Self
    where
        I: IntoIterator<Item = Result<RecordBatch>>,
        I::IntoIter: Send + 'static,
    {
        Self {
            schema,
            batches: Box::new(batches.into_iter()),
        }
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Rows of an operator that does its work when the first batch is asked for.
    pub(super) fn later<I>(
        schema: SchemaRef,
        start: impl FnOnce() -> Result<I> + Send + 'static,
    ) -> Self
    where
        I: Iterator<Item = Result<RecordBatch>> + Send + 'static,
    {
        let mut start = Some(start);
        let mut running: Option<I> = None;
        let batches = std::iter::from_fn(move || {
            if let Some(start) = start.take() {
                match start() {
                    Ok(batches) => running = Some(batches),
                    Err(error) => return Some(Err(error)),
                }
            }
            running.as_mut()?.next()
        });
        Self {
            schema,
            batches: Box::new(batches),
        }
    }

    pub(super) fn kind(&self, column: usize) -> Result<&DataType> {
        kind(&self.schema, column)
    }
}

impl Iterator for Rows {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let last = loop {
            match self.batches.next() {
                Some(Ok(batch)) if batch.num_rows() == 0 => {}
                Some(Ok(batch)) => return Some(Ok(batch)),
                other => break other,
            }
        };
        // Rows that ended give back what they held, although something still keeps them.
        self.batches = Box::new(std::iter::empty());
        last
    }
}

pub(super) fn kind(schema: &Schema, column: usize) -> Result<&DataType> {
    schema
        .fields()
        .get(column)
        .map(|field| field.data_type())
        .ok_or_else(|| {
            Error::Type(format!(
                "there is no column {column} in {} columns",
                schema.fields().len()
            ))
        })
}

pub(super) fn batch(
    schema: &SchemaRef,
    columns: Vec<ArrayRef>,
    rows: usize,
) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &options,
    )?)
}

/// A copy of some columns. Those of a batch from a file keep all of it in memory.
pub(super) fn alone(rows: &RecordBatch, columns: &[usize]) -> Result<Vec<ArrayRef>> {
    let columns: Vec<ArrayRef> = columns.iter().map(|at| rows.column(*at).clone()).collect();
    let all = (0..rows.num_rows() as u32).collect::<Vec<_>>();
    take(&columns, &UInt32Array::from(all))
}

pub(super) fn take(columns: &[ArrayRef], rows: &UInt32Array) -> Result<Vec<ArrayRef>> {
    columns
        .iter()
        .map(|array| Ok(arrow_select::take::take(array, rows, None)?))
        .collect()
}

/// Joins the parts of each column. Takes the parts, so each is freed as soon as it is copied.
pub(super) fn concat(kinds: &[DataType], mut parts: Vec<Vec<ArrayRef>>) -> Result<Vec<ArrayRef>> {
    kinds
        .iter()
        .enumerate()
        .map(|(column, kind)| {
            let arrays: Vec<ArrayRef> = parts
                .iter_mut()
                .map(|part| {
                    std::mem::replace(
                        &mut part[column],
                        arrow_array::new_empty_array(&DataType::Null),
                    )
                })
                .collect();
            concat_one(kind, &arrays)
        })
        .collect()
}

pub(super) fn concat_one(kind: &DataType, arrays: &[ArrayRef]) -> Result<ArrayRef> {
    match arrays {
        [] => Ok(arrow_array::new_empty_array(kind)),
        [one] => Ok(Arc::clone(one)),
        many => {
            let many: Vec<&dyn Array> = many.iter().map(AsRef::as_ref).collect();
            Ok(arrow_select::concat::concat(&many)?)
        }
    }
}

/// The bytes these rows take, counting every value and not the buffers they share.
pub(super) fn bytes_of(array: &dyn Array, rows: Range<usize>) -> usize {
    let len = rows.len();
    let nulls = if array.nulls().is_some() {
        len.div_ceil(8)
    } else {
        0
    };
    nulls
        + match array.data_type() {
            DataType::Boolean => len.div_ceil(8),
            DataType::List(_) => {
                let list = array.as_list::<i32>();
                let offsets = list.value_offsets();
                let items = offsets[rows.start] as usize..offsets[rows.end] as usize;
                4 * len + bytes_of(list.values(), items)
            }
            DataType::Struct(_) => array
                .as_struct()
                .columns()
                .iter()
                .map(|column| bytes_of(column, rows.clone()))
                .sum(),
            kind => match text(array) {
                Some((offsets, _)) => 4 * len + (offsets[rows.end] - offsets[rows.start]) as usize,
                None => kind.primitive_width().unwrap_or(16) * len,
            },
        }
}

pub(super) fn batch_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|array| bytes_of(array, 0..batch.num_rows()))
        .sum()
}

/// Cuts a batch until each part has at most `rows` rows, and `bytes` bytes or one row.
pub(super) fn split(batch: RecordBatch, rows: usize, bytes: usize, out: &mut Vec<RecordBatch>) {
    let len = batch.num_rows();
    if len > 1 && (len > rows || batch_bytes(&batch) > bytes) {
        let half = if len > rows {
            (len / 2).next_multiple_of(rows).min(len - 1)
        } else {
            len / 2
        };
        split(batch.slice(0, half), rows, bytes, out);
        split(batch.slice(half, len - half), rows, bytes, out);
    } else {
        out.push(batch);
    }
}

/// The hash of a batch's key columns that decides where a row goes. `level` gives independent ones.
pub(super) fn placement(batch: &RecordBatch, keys: &[usize], level: u64) -> Result<Vec<u64>> {
    let schema = batch.schema_ref();
    for key in keys {
        kind(schema, *key)?;
    }
    let by = keys.iter().copied().map(By::asc);
    let encoder = Encoder::new(|column| schema.field(column).data_type(), by)?;
    Ok(encoder
        .encode(batch.columns(), batch.num_rows())?
        .hashes(1 + level))
}

/// The rows of each part, given the hash of every row.
pub(super) fn parts(hashes: &[u64], parts: usize) -> Vec<Vec<u32>> {
    let mut out = vec![Vec::with_capacity(hashes.len() / parts + 16); parts];
    for (row, hash) in hashes.iter().enumerate() {
        out[((u128::from(*hash) * parts as u128) >> 64) as usize].push(row as u32);
    }
    out
}

/// Divides a batch by key. Equal keys go to the same part on every machine, so a total, or a join
/// whose two sides are divided by their keys, can run on each part alone.
pub fn divide(batch: &RecordBatch, keys: &[usize], into: usize) -> Result<Vec<RecordBatch>> {
    if into <= 1 {
        return Ok(vec![batch.clone()]);
    }
    parts(&placement(batch, keys, 0)?, into)
        .into_iter()
        .map(|rows| {
            let rows = UInt32Array::from(rows);
            self::batch(
                batch.schema_ref(),
                take(batch.columns(), &rows)?,
                rows.len(),
            )
        })
        .collect()
}

/// Each different row once, in the order of its columns.
pub fn distinct(rows: Rows, space: &Space) -> Result<Rows> {
    let schema = Arc::clone(rows.schema());
    let total = Total {
        keys: (0..schema.fields().len()).collect(),
        functions: Vec::new(),
    };
    let rows = total.run(rows, space)?;
    let same = Arc::clone(&schema);
    Ok(Rows::new(
        schema,
        rows.map(move |part| {
            let part = part?;
            let count = part.num_rows();
            batch(&same, part.columns().to_vec(), count)
        }),
    ))
}

/// The rows of the first, then those of the second, with the names of the first.
pub fn union(first: Rows, second: Rows) -> Result<Rows> {
    let (a, b) = (first.schema().fields(), second.schema().fields());
    if a.len() != b.len() {
        return Err(Error::Type(format!(
            "a union of {} and {} columns",
            a.len(),
            b.len()
        )));
    }
    let mut fields = Vec::with_capacity(a.len());
    for (a, b) in a.iter().zip(b) {
        if a.data_type() != b.data_type() {
            return Err(Error::Type(format!(
                "a union of '{}' of type {} and '{}' of type {}",
                a.name(),
                a.data_type(),
                b.name(),
                b.data_type()
            )));
        }
        fields.push(
            a.as_ref()
                .clone()
                .with_nullable(a.is_nullable() || b.is_nullable()),
        );
    }
    let schema = Arc::new(Schema::new(fields));
    let same = Arc::clone(&schema);
    Ok(Rows::new(
        schema,
        first.chain(second).map(move |part| {
            let part = part?;
            let count = part.num_rows();
            batch(&same, part.columns().to_vec(), count)
        }),
    ))
}

/// One row for each item of the list in `column`, which becomes the item. An empty list and an
/// empty value leave no row.
pub fn explode(mut rows: Rows, column: usize) -> Result<Rows> {
    let DataType::List(item) = rows.kind(column)? else {
        return Err(Error::Type(format!("column {column} is not a list")));
    };
    let mut fields: Vec<Field> = rows
        .schema
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields[column] = Field::new(
        fields[column].name(),
        item.data_type().clone(),
        item.is_nullable(),
    );
    let schema = Arc::new(Schema::new(fields));
    let same = Arc::clone(&schema);
    // The batch being exploded, its next row and the next item of that row.
    let mut open: Option<(RecordBatch, usize, usize)> = None;
    let batches = std::iter::from_fn(move || {
        loop {
            if open.is_none() {
                match rows.next()? {
                    Ok(next) => open = Some((next, 0, 0)),
                    Err(error) => return Some(Err(error)),
                }
            }
            let (from, row, item) = open.as_mut()?;
            let list = from.column(column).as_list::<i32>();
            let offsets = list.value_offsets();
            let (mut parents, mut items) = (Vec::new(), Vec::new());
            let mut bytes = 0;
            while *row < from.num_rows() && parents.len() < BATCH && bytes < BATCH_BYTES {
                let start = offsets[*row] as usize + *item;
                let end = offsets[*row + 1] as usize;
                if start == end || list.is_null(*row) {
                    (*row, *item) = (*row + 1, 0);
                    continue;
                }
                bytes += from
                    .columns()
                    .iter()
                    .enumerate()
                    .fold(0, |sum, (at, array)| {
                        sum + if at == column {
                            bytes_of(list.values(), start..start + 1)
                        } else {
                            bytes_of(array, *row..*row + 1)
                        }
                    });
                parents.push(*row as u32);
                items.push(start as u32);
                *item += 1;
            }
            if parents.is_empty() {
                open = None;
                continue;
            }
            let count = parents.len();
            let (parents, items) = (UInt32Array::from(parents), UInt32Array::from(items));
            let columns = from.columns().iter().enumerate().map(|(at, array)| {
                if at == column {
                    Ok(arrow_select::take::take(list.values(), &items, None)?)
                } else {
                    Ok(arrow_select::take::take(array, &parents, None)?)
                }
            });
            return Some(
                columns
                    .collect::<Result<Vec<_>>>()
                    .and_then(|made| batch(&same, made, count)),
            );
        }
    });
    Ok(Rows::new(schema, batches))
}
