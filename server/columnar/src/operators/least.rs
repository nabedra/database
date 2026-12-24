//! `min`, `max`, `min_by` and `max_by` of any type: the first row of each group in an order.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, UInt32Array};
use arrow_schema::DataType;

use super::key::{By, Encoder, Keys, canonical};
use super::measure::State;
use super::rows::{bytes_of, take};
use super::run::gather;
use super::table::NONE;
use super::{BATCH, BATCH_BYTES};
use crate::Result;

/// The order of a `Least` over its own columns: the first decides, the others settle ties.
pub(super) fn least_order(kinds: &[DataType], max: bool) -> Result<Encoder> {
    let by = (0..kinds.len()).map(|at| {
        if at == 0 && max {
            By::desc(0)
        } else {
            By::asc(at)
        }
    });
    Ok(Encoder::new(|column| &kinds[column], by)?.exact())
}

/// What decides, in the form that is compared. Zeros are the same when another column follows.
pub(super) fn least_columns(columns: &[ArrayRef], used: &[usize]) -> Result<Vec<ArrayRef>> {
    used.iter()
        .enumerate()
        .map(|(at, column)| canonical(&columns[*column], at == 0 && used.len() > 1))
        .collect()
}

/// Keeps the best row of each group. The first column is what is compared, and the last what is
/// given. They are the same one in `min` and `max`.
pub(super) struct Least {
    columns: Vec<usize>,
    kinds: Vec<DataType>,
    encoder: Encoder,
    best: Best,
    /// The part and the row of each group's best row, or `NONE`.
    places: Vec<(u32, u32)>,
    parts: Vec<Vec<ArrayRef>>,
    part_rows: usize,
    part_bytes: usize,
    /// Bytes of the parts when only rows in use were in them.
    live_bytes: usize,
    /// The best row of this batch for each group, or `NONE`.
    now: Vec<u32>,
}

/// The key of each group's best row.
enum Best {
    Numbers(Vec<u128>),
    /// Start and length in the bytes. Bytes of replaced keys stay until there are too many.
    Bytes {
        data: Vec<u8>,
        places: Vec<(usize, usize)>,
        live: usize,
    },
}

impl Best {
    fn new(numbers: bool) -> Self {
        if numbers {
            Self::Numbers(Vec::new())
        } else {
            Self::Bytes {
                data: Vec::new(),
                places: Vec::new(),
                live: 0,
            }
        }
    }

    fn grow(&mut self, groups: usize) {
        match self {
            Self::Numbers(keys) => keys.resize(groups.max(keys.len()), 0),
            Self::Bytes { places, .. } => places.resize(groups.max(places.len()), (0, 0)),
        }
    }

    fn compare(&self, group: usize, keys: &Keys, row: usize) -> Ordering {
        match (self, keys) {
            (Self::Numbers(best), Keys::Numbers(keys)) => best[group].cmp(&keys[row]),
            (Self::Bytes { data, places, .. }, Keys::Bytes(keys)) => {
                let (start, len) = places[group];
                data[start..start + len].cmp(keys.row(row))
            }
            _ => unreachable!("keys of one encoder"),
        }
    }

    fn set(&mut self, group: usize, keys: &Keys, row: usize) {
        match (self, keys) {
            (Self::Numbers(best), Keys::Numbers(keys)) => best[group] = keys[row],
            (Self::Bytes { data, places, live }, Keys::Bytes(keys)) => {
                let key = keys.row(row);
                *live = *live + key.len() - places[group].1;
                places[group] = (data.len(), key.len());
                data.extend_from_slice(key);
                if data.len() > 2 * *live + 65536 {
                    let mut packed = Vec::with_capacity(*live);
                    for (start, len) in places.iter_mut() {
                        let at = packed.len();
                        packed.extend_from_slice(&data[*start..*start + *len]);
                        *start = at;
                    }
                    *data = packed;
                }
            }
            _ => unreachable!("keys of one encoder"),
        }
    }

    fn size(&self) -> usize {
        match self {
            Self::Numbers(keys) => keys.capacity() * 16,
            Self::Bytes { data, places, .. } => data.capacity() + places.capacity() * 16,
        }
    }
}

impl Least {
    pub fn new(columns: Vec<usize>, kinds: Vec<DataType>, max: bool) -> Result<Self> {
        let encoder = least_order(&kinds, max)?;
        Ok(Self {
            columns,
            kinds,
            best: Best::new(encoder.fixed()),
            encoder,
            places: Vec::new(),
            parts: Vec::new(),
            part_rows: 0,
            part_bytes: 0,
            live_bytes: 0,
            now: Vec::new(),
        })
    }

    fn offer(&mut self, ids: &[u32], columns: &[ArrayRef]) -> Result<()> {
        let keys = self.encoder.encode(columns, ids.len())?;
        let mut touched = Vec::new();
        for (row, id) in ids.iter().enumerate() {
            let group = *id as usize;
            if columns[0].is_null(row) {
                continue;
            }
            let now = self.now[group];
            let better = if now != NONE {
                keys.compare(row, &keys, now as usize).is_lt()
            } else {
                self.places[group].0 == NONE || self.best.compare(group, &keys, row).is_gt()
            };
            if better {
                if now == NONE {
                    touched.push(*id);
                }
                self.now[group] = row as u32;
            }
        }
        if touched.is_empty() {
            return Ok(());
        }
        let part = self.parts.len() as u32;
        let mut rows = Vec::with_capacity(touched.len());
        for (at, id) in touched.iter().enumerate() {
            let group = *id as usize;
            let row = std::mem::replace(&mut self.now[group], NONE);
            self.best.set(group, &keys, row as usize);
            self.places[group] = (part, at as u32);
            rows.push(row);
        }
        let made = take(columns, &UInt32Array::from(rows))?;
        self.part_rows += touched.len();
        self.part_bytes += made
            .iter()
            .map(|array| bytes_of(array, 0..array.len()))
            .sum::<usize>();
        self.parts.push(made);
        // Rows that were replaced go when they are more than the ones in use.
        if self.part_rows > 2 * self.places.len() + 4 * BATCH
            || self.part_bytes > 2 * self.live_bytes + 2 * BATCH_BYTES
            || self.parts.len() > 4096
        {
            let groups: Vec<u32> = (0..self.places.len() as u32).collect();
            let live = self.gathered(&groups)?;
            self.part_rows = groups.len();
            self.part_bytes = live
                .iter()
                .map(|array| bytes_of(array, 0..array.len()))
                .sum();
            self.live_bytes = self.part_bytes;
            self.parts = vec![live];
            for (group, place) in self.places.iter_mut().enumerate() {
                if place.0 != NONE {
                    *place = (0, group as u32);
                }
            }
        }
        Ok(())
    }

    fn column(&self, column: usize, groups: &[u32]) -> Result<ArrayRef> {
        let kind = &self.kinds[column];
        let mut arrays = vec![arrow_array::new_null_array(kind, 1)];
        arrays.extend(self.parts.iter().map(|part| Arc::clone(&part[column])));
        let place = |group: &u32| match self.places[*group as usize] {
            (NONE, _) => (0, 0),
            (part, row) => (part as usize + 1, row as usize),
        };
        let picked = gather(kind, &arrays, &groups.iter().map(place).collect::<Vec<_>>())?;
        canonical(&picked, false)
    }

    fn gathered(&self, groups: &[u32]) -> Result<Vec<ArrayRef>> {
        (0..self.kinds.len())
            .map(|column| self.column(column, groups))
            .collect()
    }
}

impl State for Least {
    fn grow(&mut self, groups: usize) {
        if groups > self.places.len() {
            self.places.resize(groups, (NONE, 0));
            self.now.resize(groups, NONE);
            self.best.grow(groups);
        }
    }

    fn update(&mut self, ids: &[u32], columns: &[ArrayRef]) -> Result<()> {
        self.offer(ids, &least_columns(columns, &self.columns)?)
    }

    fn kinds(&self) -> Vec<DataType> {
        self.kinds.clone()
    }

    fn save(&self, groups: &[u32]) -> Result<Vec<ArrayRef>> {
        self.gathered(groups)
    }

    fn load(&mut self, ids: &[u32], states: &[ArrayRef]) -> Result<()> {
        self.offer(ids, states)
    }

    fn finish(&self, groups: &[u32]) -> Result<ArrayRef> {
        self.column(self.kinds.len() - 1, groups)
    }

    fn clear(&mut self) {
        self.best = Best::new(self.encoder.fixed());
        self.places = Vec::new();
        self.now = Vec::new();
        self.parts = Vec::new();
        (self.part_rows, self.part_bytes, self.live_bytes) = (0, 0, 0);
    }

    /// The rows, and a copy of those in use, which is made to forget the others.
    fn size(&self) -> usize {
        self.best.size()
            + self.places.capacity() * 8
            + self.now.capacity() * 4
            + self.part_bytes
            + self.live_bytes
    }

    fn size_with(&self, groups: usize) -> usize {
        self.size() + 2 * 28 * groups.saturating_sub(self.places.len())
    }

    fn weight(&self, group: u32) -> usize {
        match self.places[group as usize] {
            (NONE, _) => 0,
            (part, row) => {
                let row = row as usize;
                self.parts[part as usize]
                    .iter()
                    .map(|array| bytes_of(array, row..row + 1))
                    .sum()
            }
        }
    }
}
