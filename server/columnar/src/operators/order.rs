//! The order of rows that are all in memory.

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, UInt32Array};
use arrow_schema::DataType;

use super::key::{By, Encoder, Keys, codes, text};
use super::rows::{bytes_of, take};
use super::{BATCH, BATCH_BYTES};
use crate::Result;

/// The rows of `columns` in order. With `ties`, equal rows are ordered by all their columns, so
/// the result does not depend on how they arrived.
pub(super) fn order(by: &[By], columns: &[ArrayRef], rows: usize, ties: bool) -> Result<Vec<u32>> {
    let mut equal = Vec::new();
    let mut note = |start: usize, end: usize| {
        if ties && end - start > 1 {
            equal.push(start..end);
        }
    };
    let mut out: Vec<u32>;
    if let Some((bits, keys)) = pack(by, columns, rows)? {
        let low = (rows.max(2) - 1).ilog2() + 1;
        let mask = (1u128 << low) - 1;
        if bits + low <= 64 {
            let mut keys: Vec<u64> = keys
                .iter()
                .enumerate()
                .map(|(row, key)| (*key as u64) << low | row as u64)
                .collect();
            keys.sort_unstable();
            out = keys.iter().map(|key| (key & mask as u64) as u32).collect();
            runs(rows, |a, b| keys[a] >> low == keys[b] >> low, &mut note);
        } else {
            let mut keys = keys;
            keys.iter_mut()
                .enumerate()
                .for_each(|(row, key)| *key = *key << low | row as u128);
            keys.sort_unstable();
            out = keys.iter().map(|key| (key & mask) as u32).collect();
            runs(rows, |a, b| keys[a] >> low == keys[b] >> low, &mut note);
        }
    } else {
        let keys = Encoder::new(|column| columns[column].data_type(), by.iter().copied())?
            .encode(columns, rows)?;
        out = by_keys(&keys, (0..rows as u32).collect());
        runs(
            rows,
            |a, b| keys.same(out[a] as usize, &keys, out[b] as usize),
            &mut note,
        );
    }
    // Equal rows, some thousands at a time.
    let mut first = 0;
    while first < equal.len() {
        let mut last = first;
        let mut picked = Vec::new();
        while last < equal.len() && (last == first || picked.len() < 8 * BATCH) {
            picked.extend_from_slice(&out[equal[last].clone()]);
            last += 1;
        }
        let part = take(columns, &UInt32Array::from(picked.clone()))?;
        let keys = Encoder::new(
            |column| part[column].data_type(),
            (0..part.len()).map(By::asc),
        )?
        .exact()
        .encode(&part, picked.len())?;
        let mut start = 0;
        for range in &equal[first..last] {
            let end = start + range.len();
            let sorted = by_keys(&keys, (start as u32..end as u32).collect());
            for (place, row) in range.clone().zip(sorted) {
                out[place] = picked[row as usize];
            }
            start = end;
        }
        first = last;
    }
    Ok(out)
}

/// Calls `note` with each longest range of equal neighbours.
fn runs(rows: usize, same: impl Fn(usize, usize) -> bool, mut note: impl FnMut(usize, usize)) {
    let mut start = 0;
    for row in 1..rows {
        if !same(row - 1, row) {
            note(start, row);
            start = row;
        }
    }
    note(start, rows);
}

fn by_keys(keys: &Keys, rows: Vec<u32>) -> Vec<u32> {
    let head = |row: u32| match keys {
        Keys::Numbers(keys) => keys[row as usize],
        Keys::Bytes(keys) => keys.head(row as usize),
    };
    let mut heads: Vec<(u128, u32)> = rows.into_iter().map(|row| (head(row), row)).collect();
    heads.sort_unstable_by(|a, b| {
        a.0.cmp(&b.0).then_with(|| match keys {
            Keys::Numbers(_) => a.1.cmp(&b.1),
            Keys::Bytes(keys) => keys
                .row(a.1 as usize)
                .cmp(keys.row(b.1 as usize))
                .then(a.1.cmp(&b.1)),
        })
    });
    heads.into_iter().map(|(_, row)| row).collect()
}

/// The longest text that packs with its length.
const SHORT: usize = 14;

/// Codes of a column: fixed values as they are, short text as its bytes and its length.
fn each(array: &dyn Array, width: usize, mut put: impl FnMut(usize, u128)) -> Result<()> {
    let Some((offsets, bytes)) = text(array) else {
        return codes(array, 0..array.len(), false, put);
    };
    for row in 0..array.len() {
        let value = &bytes[offsets[row] as usize..offsets[row + 1] as usize];
        let mut head = [0u8; 16];
        let len = value.len().min(width);
        head[16 - width..16 - width + len].copy_from_slice(&value[..len]);
        put(row, u128::from_be_bytes(head) << 4 | len as u128);
    }
    Ok(())
}

/// Fits the keys into as few bits as these rows need, leaving room for the number of the row.
fn pack(by: &[By], columns: &[ArrayRef], rows: usize) -> Result<Option<(u32, Vec<u128>)>> {
    let room = 128 - (rows.max(2).ilog2() + 1);
    let mut total = 0;
    let mut plan = Vec::with_capacity(by.len());
    for by in by {
        let array = columns[by.column].as_ref();
        let nulls = array.nulls().filter(|nulls| nulls.null_count() > 0);
        let mut width = 0;
        if let Some((offsets, _)) = text(array) {
            width = offsets
                .windows(2)
                .map(|pair| (pair[1] - pair[0]) as usize)
                .max()
                .unwrap_or(0);
            if width > SHORT {
                return Ok(None);
            }
        } else if matches!(array.data_type(), DataType::List(_) | DataType::Struct(_)) {
            return Ok(None);
        }
        let (mut low, mut high) = (u128::MAX, 0);
        match nulls {
            None => each(array, width, |_, code| {
                low = low.min(code);
                high = high.max(code);
            })?,
            Some(nulls) => each(array, width, |row, code| {
                if nulls.is_valid(row) {
                    low = low.min(code);
                    high = high.max(code);
                }
            })?,
        }
        let range = high.saturating_sub(low);
        let Some(last) = range.checked_add(u128::from(nulls.is_some())) else {
            return Ok(None);
        };
        let bits = 128 - last.leading_zeros();
        total += bits;
        if total > room {
            return Ok(None);
        }
        plan.push((by, nulls, width, low, high, range, bits));
    }
    let mut out = vec![0u128; rows];
    for (by, nulls, width, low, high, range, bits) in plan {
        if bits == 0 {
            continue;
        }
        let array = columns[by.column].as_ref();
        let first = u128::from(nulls.is_some() && by.nulls_first);
        let null = if by.nulls_first { 0 } else { range + 1 };
        let code = |code: u128| {
            first
                + if by.descending {
                    high.wrapping_sub(code)
                } else {
                    code.wrapping_sub(low)
                }
        };
        match nulls {
            None => each(array, width, |row, value| {
                out[row] = out[row] << bits | code(value)
            })?,
            Some(nulls) => each(array, width, |row, value| {
                let value = if nulls.is_valid(row) {
                    code(value)
                } else {
                    null
                };
                out[row] = out[row] << bits | value;
            })?,
        }
    }
    Ok(Some((total, out)))
}

/// Gives columns in the order of `rows`, one batch at a time, cut by the real size of the rows.
pub(super) struct Gather {
    pub columns: Vec<ArrayRef>,
    pub rows: Vec<u32>,
    at: usize,
    even: bool,
}

impl Gather {
    pub fn new(columns: Vec<ArrayRef>, rows: Vec<u32>) -> Self {
        let even = even(&columns);
        Self {
            columns,
            rows,
            at: 0,
            even,
        }
    }

    /// The next rows, at most `rows` of them.
    pub fn next(&mut self, rows: usize) -> Result<Option<(Vec<ArrayRef>, usize)>> {
        if self.at == self.rows.len() {
            return Ok(None);
        }
        let ahead = &self.rows[self.at..(self.at + rows).min(self.rows.len())];
        let rows = if self.even {
            ahead.len()
        } else {
            fit(&self.columns, ahead)
        };
        let picked = UInt32Array::from(ahead[..rows].to_vec());
        self.at += rows;
        Ok(Some((take(&self.columns, &picked)?, rows)))
    }
}

/// Whether any `BATCH` rows are sure to fit in a batch.
pub(super) fn even(columns: &[ArrayRef]) -> bool {
    let widest = |array: &ArrayRef| match array.data_type() {
        DataType::List(_) => {
            let offsets = array.as_list::<i32>().value_offsets();
            if offsets.first() == offsets.last() {
                4
            } else {
                BATCH_BYTES
            }
        }
        DataType::Struct(_) => BATCH_BYTES,
        _ => text(array).map_or_else(
            || bytes_of(array, 0..array.len().min(1)),
            |(offsets, _)| {
                offsets
                    .windows(2)
                    .map(|pair| (pair[1] - pair[0]) as usize)
                    .max()
                    .unwrap_or(0)
                    + 4
            },
        ),
    };
    columns.iter().map(widest).sum::<usize>() * BATCH <= BATCH_BYTES
}

/// How many of these rows fit in a batch. At least one. Rows equal to `NONE` have no size.
pub(super) fn fit(columns: &[ArrayRef], rows: &[u32]) -> usize {
    let mut bytes = 0;
    for (at, row) in rows.iter().enumerate() {
        let row = *row as usize;
        if columns.first().is_some_and(|column| row < column.len()) {
            bytes += columns
                .iter()
                .map(|array| bytes_of(array, row..row + 1))
                .sum::<usize>();
        }
        if bytes > BATCH_BYTES && at > 0 {
            return at;
        }
    }
    rows.len()
}
