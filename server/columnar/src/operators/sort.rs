//! Sorting, with runs in temporary files when the rows don't fit in memory.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::{DataType, SchemaRef};

use super::key::{By, Encoder, Keys};
use super::memory::{Held, Space};
use super::order::{Gather, order};
use super::rows::{Rows, batch, batch_bytes, compact, concat, take};
use super::run::{Merge, Orders, Run, RunWriter};
use super::{BATCH, TEXT_LIMIT};
use crate::Result;

/// Sorts rows. Rows that are equal in `by` are ordered by all their columns, so neither the order
/// of the input nor the memory changes the result. With `limit` it leaves the first rows, and
/// forgets the others as it reads.
pub fn sort(rows: Rows, by: &[By], limit: Option<usize>, space: &Space) -> Result<Rows> {
    let schema = Arc::clone(rows.schema());
    let mut sorter = Sorter::new(&schema, by, true, limit, space)?;
    Ok(Rows::later(schema, move || {
        for batch in rows {
            sorter.push(batch?)?;
        }
        sorter.finish()
    }))
}

pub(super) struct Sorter {
    schema: SchemaRef,
    kinds: Vec<DataType>,
    by: Vec<By>,
    ties: bool,
    limit: Option<usize>,
    space: Space,
    encoder: Encoder,
    held: Held,
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
    /// The key of the last row that can still be among the first `limit`.
    last: Option<Keys>,
    runs: Vec<Run>,
    /// Bytes of the runs that stayed in memory.
    resident: usize,
}

impl Sorter {
    pub fn new(
        schema: &SchemaRef,
        by: &[By],
        ties: bool,
        limit: Option<usize>,
        space: &Space,
    ) -> Result<Self> {
        for by in by {
            super::rows::kind(schema, by.column)?;
        }
        let kinds: Vec<DataType> = schema
            .fields()
            .iter()
            .map(|field| field.data_type().clone())
            .collect();
        if ties {
            // Every column decides between equal rows, so every type has to have an order.
            Encoder::new(|column| &kinds[column], (0..kinds.len()).map(By::asc))?;
        }
        Ok(Self {
            schema: Arc::clone(schema),
            by: by.to_vec(),
            ties,
            limit,
            space: space.clone(),
            encoder: Encoder::new(|column| &kinds[column], by.iter().copied())?,
            kinds,
            held: space.hold(),
            batches: Vec::new(),
            rows: 0,
            bytes: 0,
            last: None,
            runs: Vec::new(),
            resident: 0,
        })
    }

    pub fn push(&mut self, mut batch: RecordBatch) -> Result<()> {
        if self.limit == Some(0) {
            return Ok(());
        }
        if let Some(last) = &self.last {
            let keys = self.encoder.encode(batch.columns(), batch.num_rows())?;
            let kept: Vec<u32> = (0..batch.num_rows() as u32)
                .filter(|row| keys.compare(*row as usize, last, 0) != Ordering::Greater)
                .collect();
            if kept.is_empty() {
                return Ok(());
            }
            if kept.len() < batch.num_rows() {
                let columns = take(batch.columns(), &UInt32Array::from(kept))?;
                let rows = columns[0].len();
                batch = super::rows::batch(&self.schema, columns, rows)?;
            }
        }
        let batch = compact(batch)?;
        let bytes = batch_bytes(&batch);
        // The rows, a copy of them side by side, their keys and their numbers.
        let cost = 3 * bytes + 40 * batch.num_rows();
        if !self.held.reach(self.held.bytes() + cost) {
            self.spill()?;
            // It goes on with this batch alone.
            self.held.need(self.held.bytes() + cost)?;
        } else if self.bytes + bytes > TEXT_LIMIT
            || self.rows + batch.num_rows() > u32::MAX as usize
        {
            let sorted = self.sorted()?;
            let batches = sorted.collect::<Result<Vec<_>>>()?;
            let run = Run::memory(batches);
            self.resident += run.size;
            self.runs.push(run);
            self.held.set(self.resident + cost);
        }
        self.bytes += bytes;
        self.rows += batch.num_rows();
        self.batches.push(batch);
        // A top-n sorts what it has from time to time and keeps its first rows.
        if let Some(limit) = self.limit
            && self.rows >= limit.saturating_mul(2).saturating_add(4 * BATCH)
        {
            let batches = self.sorted()?.collect::<Result<Vec<_>>>()?;
            if let Some(end) = batches.last() {
                let keys = self.encoder.encode(end.columns(), end.num_rows())?;
                self.last = Some(keys.only(end.num_rows() - 1));
            }
            self.rows = batches.iter().map(RecordBatch::num_rows).sum();
            self.bytes = batches.iter().map(batch_bytes).sum();
            self.batches = batches;
            self.held
                .set(self.resident + 3 * self.bytes + 40 * self.rows);
        }
        Ok(())
    }

    /// The rows held now, sorted. Leaves none.
    fn sorted(&mut self) -> Result<Sorted> {
        let batches = std::mem::take(&mut self.batches);
        let rows = std::mem::take(&mut self.rows);
        self.bytes = 0;
        let parts = batches
            .into_iter()
            .map(|batch| batch.columns().to_vec())
            .collect();
        let columns = concat(&self.kinds, parts)?;
        let mut order = order(&self.by, &columns, rows, self.ties)?;
        if let Some(limit) = self.limit {
            order.truncate(limit);
        }
        Ok(Sorted {
            schema: Arc::clone(&self.schema),
            rows: Gather::new(columns, order),
        })
    }

    fn spill(&mut self) -> Result<()> {
        if self.batches.is_empty() {
            return Ok(());
        }
        let mut writer = RunWriter::new(&self.schema, &self.space)?;
        for batch in self.sorted()? {
            writer.write(batch?)?;
        }
        let run = writer.finish()?;
        self.held.set(self.resident);
        let orders = self.orders();
        super::run::add(&mut self.runs, run, &self.schema, &orders, &self.space)
    }

    fn orders(&self) -> Orders {
        let (kinds, by, ties) = (self.kinds.clone(), self.by.clone(), self.ties);
        Box::new(move || {
            let kind = |column: usize| &kinds[column];
            let ties = ties
                .then(|| Encoder::new(kind, (0..kinds.len()).map(By::asc)).map(Encoder::exact))
                .transpose()?;
            Ok((Encoder::new(kind, by.iter().copied())?, ties))
        })
    }

    pub fn finish(mut self) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> {
        if self.runs.is_empty() {
            let sorted = self.sorted()?;
            let held = self.held;
            return Ok(Box::new(sorted.inspect(move |_| {
                let _until_the_end = &held;
            })));
        }
        self.spill()?;
        let orders = self.orders();
        let merge = Merge::new(&self.schema, self.runs, &orders, &self.space)?;
        let mut left = self.limit.unwrap_or(usize::MAX);
        let held = self.held;
        Ok(Box::new(merge.map_while(move |batch| {
            let _until_the_end = &held;
            if left == 0 {
                return None;
            }
            Some(batch.map(|batch| {
                let rows = batch.num_rows().min(left);
                left -= rows;
                batch.slice(0, rows)
            }))
        })))
    }
}

/// Rows in memory, gathered in order a batch at a time.
struct Sorted {
    schema: SchemaRef,
    rows: Gather,
}

impl Iterator for Sorted {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.rows.next(BATCH) {
            Ok(None) => None,
            Ok(Some((columns, rows))) => Some(batch(&self.schema, columns, rows)),
            Err(error) => Some(Err(error)),
        }
    }
}
