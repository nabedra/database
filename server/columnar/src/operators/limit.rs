//! The first rows, of everything or of each group.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::key::{By, Encoder, Keys};
use super::memory::{Held, Space};
use super::rows::{Rows, batch, take};
use super::sort::Sorter;
use super::table::{NONE, Table};
use crate::Result;

/// Leaves out the first `skip` rows and gives the next `rows`. Stops reading when it has them.
pub fn limit(from: Rows, rows: usize, skip: usize) -> Rows {
    let schema = Arc::clone(from.schema());
    let (mut left, mut skip) = (rows, skip);
    let mut from = Some(from);
    Rows::new(
        schema,
        std::iter::from_fn(move || {
            loop {
                if left == 0 {
                    from = None;
                }
                let batch = match from.as_mut()?.next()? {
                    Ok(batch) => batch,
                    Err(error) => return Some(Err(error)),
                };
                let out = skip.min(batch.num_rows());
                skip -= out;
                let rows = (batch.num_rows() - out).min(left);
                if rows > 0 {
                    left -= rows;
                    return Some(Ok(batch.slice(out, rows)));
                }
            }
        }),
    )
}

/// For each value of the columns `per`, leaves out the first `skip` rows and gives the next
/// `rows`. The rows keep their order.
pub fn limit_per(
    from: Rows,
    per: &[usize],
    rows: usize,
    skip: usize,
    space: &Space,
) -> Result<Rows> {
    let schema = Arc::clone(from.schema());
    for column in per {
        from.kind(*column)?;
    }
    let by = per.iter().copied().map(By::asc);
    let encoder = Encoder::new(|column| schema.field(column).data_type(), by)?;
    let state = PerGroup {
        schema: Arc::clone(&schema),
        per: per.to_vec(),
        encoder,
        window: (skip as u64, (skip as u64).saturating_add(rows as u64)),
        table: Table::default(),
        seen: Vec::new(),
        held: space.hold(),
        space: space.clone(),
    };
    Ok(Rows::later(schema, move || Ok(state.run(from))))
}

struct PerGroup {
    schema: SchemaRef,
    per: Vec<usize>,
    encoder: Encoder,
    /// The first row of a group to give, and the first after them.
    window: (u64, u64),
    table: Table,
    seen: Vec<u64>,
    held: Held,
    space: Space,
}

impl PerGroup {
    fn run(mut self, mut from: Rows) -> impl Iterator<Item = Result<RecordBatch>> + Send {
        let mut rest: Option<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> = None;
        std::iter::from_fn(move || {
            if let Some(rest) = &mut rest {
                return rest.next();
            }
            let batch = match from.next()? {
                Ok(batch) => batch,
                Err(error) => return Some(Err(error)),
            };
            let made = (|| {
                let keys = self.encoder.encode(batch.columns(), batch.num_rows())?;
                let rows = batch.num_rows();
                let size = self.table.size_with(rows, keys.size()) + 16 * (self.table.len() + rows);
                if self.held.set(size) {
                    return self.pick(&batch, &keys);
                }
                let mut others = self.outside(batch, &mut from)?;
                let first = others.next();
                rest = Some(others);
                first.unwrap_or_else(|| Ok(RecordBatch::new_empty(Arc::clone(&self.schema))))
            })();
            Some(made)
        })
    }

    fn pick(&mut self, from: &RecordBatch, keys: &Keys) -> Result<RecordBatch> {
        let (mut ids, mut fresh) = (Vec::new(), Vec::new());
        self.table.insert(keys, &mut ids, &mut fresh);
        self.seen.resize(self.table.len(), 0);
        let mut kept = Vec::new();
        for (row, id) in ids.iter().enumerate() {
            let seen = &mut self.seen[*id as usize];
            if (self.window.0..self.window.1).contains(seen) {
                kept.push(row as u32);
            }
            *seen += 1;
        }
        self.held.set(self.table.size() + 8 * self.seen.capacity());
        self.taken(from, kept)
    }

    fn taken(&self, from: &RecordBatch, rows: Vec<u32>) -> Result<RecordBatch> {
        if rows.len() == from.num_rows() {
            return Ok(from.clone());
        }
        let rows = UInt32Array::from(rows);
        batch(
            &self.schema,
            take(from.columns(), &rows)?,
            arrow_array::Array::len(&rows),
        )
    }

    /// Memory is full, so no group is added. Rows of the groups it knows are decided at once.
    /// The others are sorted by group, and what is left is put back in the order of the input.
    fn outside(
        &mut self,
        first: RecordBatch,
        from: &mut Rows,
    ) -> Result<Box<dyn Iterator<Item = Result<RecordBatch>> + Send>> {
        let place = self.schema.fields().len();
        let mut fields = self.schema.fields().to_vec();
        fields.push(Arc::new(Field::new("place", DataType::Int64, false)));
        let numbered = Arc::new(Schema::new(fields));
        let by_place = [By::asc(place)];
        let by_group: Vec<By> = self
            .per
            .iter()
            .copied()
            .map(By::asc)
            .chain(by_place)
            .collect();
        let mut kept = Sorter::new(&numbered, &by_place, false, None, &self.space)?;
        let mut unknown = Sorter::new(&numbered, &by_group, false, None, &self.space)?;
        let mut at = 0i64;
        for next in std::iter::once(Ok(first)).chain(from) {
            let next = next?;
            let rows = next.num_rows();
            let keys = self.encoder.encode(next.columns(), rows)?;
            let mut columns = next.columns().to_vec();
            columns.push(Arc::new(Int64Array::from_iter_values(at..at + rows as i64)) as ArrayRef);
            at += rows as i64;
            let mut ids = Vec::new();
            self.table.find(&keys, &mut ids);
            let (mut known, mut others) = (Vec::new(), Vec::new());
            for (row, id) in ids.iter().enumerate() {
                if *id == NONE {
                    others.push(row as u32);
                    continue;
                }
                let seen = &mut self.seen[*id as usize];
                if (self.window.0..self.window.1).contains(seen) {
                    known.push(row as u32);
                }
                *seen += 1;
            }
            for (sorter, rows) in [(&mut kept, known), (&mut unknown, others)] {
                if !rows.is_empty() {
                    let count = rows.len();
                    let rows = take(&columns, &UInt32Array::from(rows))?;
                    sorter.push(batch(&numbered, rows, count)?)?;
                }
            }
        }
        self.table.clear();
        self.seen = Vec::new();
        self.held.set(0);
        let mut open: Option<(Keys, u64)> = None;
        for next in unknown.finish()? {
            let next = next?;
            let keys = self.encoder.encode(next.columns(), next.num_rows())?;
            let mut rows = Vec::new();
            for row in 0..next.num_rows() {
                let seen = match &open {
                    Some((key, seen)) if row == 0 && keys.same(0, key, 0) => *seen,
                    Some((_, seen)) if row > 0 && keys.same(row, &keys, row - 1) => *seen,
                    _ => 0,
                };
                if (self.window.0..self.window.1).contains(&seen) {
                    rows.push(row as u32);
                }
                match &mut open {
                    Some((_, last)) => *last = seen + 1,
                    None => open = Some((keys.only(row), 1)),
                }
            }
            if let Some((key, _)) = &mut open {
                *key = keys.only(next.num_rows() - 1);
            }
            if !rows.is_empty() {
                let count = rows.len();
                let rows = take(next.columns(), &UInt32Array::from(rows))?;
                kept.push(batch(&numbered, rows, count)?)?;
            }
        }
        let schema = Arc::clone(&self.schema);
        Ok(Box::new(kept.finish()?.map(move |next| {
            let next = next?;
            batch(&schema, next.columns()[..place].to_vec(), next.num_rows())
        })))
    }
}
