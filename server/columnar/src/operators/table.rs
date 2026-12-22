//! A hash table that numbers different keys from 0 in the order they appear.

use std::borrow::Cow;

use super::key::{Keys, Packed, hash, hash_bytes};

/// No key.
pub(super) const NONE: u32 = u32::MAX;

/// Rows looked up together, so that the processor waits for many of them at once.
const WINDOW: usize = 1024;
/// The last byte of a view whose bytes are elsewhere. A shorter one holds its length there.
const LONG: u8 = 0xff;

#[derive(Debug, Default)]
pub(super) struct Table {
    /// 32 bits of hash, then the number of the key plus one. 0 is free. The highest bits of the
    /// hash give the place, so a larger table is filled from the smaller one alone.
    slots: Vec<u64>,
    shift: u32,
    /// Numbers, or views: 15 bytes and their length, or a place in `long`.
    keys: Vec<u128>,
    long: Vec<u8>,
    /// Numbers of the keys from `low` on, plus one, when most keys are close to each other, as ids
    /// are. They are not in `slots`. It is never larger than the slots they would need.
    direct: Vec<u32>,
    low: u128,
    /// Keys in `slots`.
    hashed: usize,
    /// How many keys there were when `direct` was last tried.
    tried: usize,
}

/// Keys of a batch as the table keeps them.
struct Probe<'a> {
    keys: Cow<'a, [u128]>,
    bytes: Option<&'a Packed>,
}

impl<'a> Probe<'a> {
    fn new(keys: &'a Keys) -> Self {
        match keys {
            Keys::Numbers(keys) => Self {
                keys: Cow::Borrowed(keys),
                bytes: None,
            },
            Keys::Bytes(packed) => {
                let view = |row: usize| {
                    let len = packed.offsets[row + 1] - packed.offsets[row];
                    if len <= 15 {
                        packed.head(row) | len as u128
                    } else {
                        u128::from(LONG)
                    }
                };
                let keys = (0..packed.offsets.len() - 1).map(view).collect();
                Self {
                    keys: Cow::Owned(keys),
                    bytes: Some(packed),
                }
            }
        }
    }

    fn is_long(&self, row: usize) -> bool {
        self.bytes.is_some() && self.keys[row] as u8 == LONG
    }

    fn tag(&self, row: usize) -> u32 {
        let hash = match self.bytes {
            Some(bytes) if self.keys[row] as u8 == LONG => hash_bytes(bytes.row(row), 0),
            _ => hash(self.keys[row], 0),
        };
        (hash >> 32) as u32
    }
}

impl Table {
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn size(&self) -> usize {
        self.slots.capacity() * 8
            + self.direct.capacity() * 4
            + self.keys.capacity() * 16
            + self.long.capacity()
    }

    /// The most bytes it could hold while it takes `rows` more keys of `bytes` bytes.
    pub fn size_with(&self, rows: usize, bytes: usize) -> usize {
        let mut slots = self.slots.len() + self.direct.len() / 2;
        if Self::slots_for(self.hashed + rows) > self.slots.len() {
            // A direct index as large as all the slots, and slots for a quarter of the keys.
            slots += Self::slots_for(self.len() + rows) * 3 / 2;
        }
        slots * 8 + 2 * (self.len() + rows) * 16 + 2 * (self.long.len() + bytes)
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }

    /// Forgets the keys that don't have `kept`, and numbers the others from 0 in the same order.
    pub fn retain(&mut self, kept: &[bool]) {
        let old = std::mem::take(self);
        let mut numbers = Vec::with_capacity(old.len());
        for (key, kept) in old.keys.iter().zip(kept) {
            numbers.push(self.keys.len() as u32);
            if !kept {
                continue;
            }
            // Only a table of bytes has long ones.
            let key = if !old.long.is_empty() && *key as u8 == LONG {
                let start = self.long.len();
                self.long.extend_from_slice(old.long(*key));
                (start as u128) << 64 | *key & u128::from(u64::MAX)
            } else {
                *key
            };
            self.keys.push(key);
        }
        self.hashed = self.len();
        self.reserve(0, false);
        let near = old.direct.iter().filter(|number| **number != 0);
        let near = near.map(|number| {
            let key = old.keys[*number as usize - 1];
            hash(key, 0) >> 32 << 32 | u64::from(*number)
        });
        for slot in old.slots.iter().copied().chain(near) {
            let id = (slot as u32).wrapping_sub(1) as usize;
            if slot != 0 && kept[id] {
                let tag = (slot >> 32) as u32;
                let place = self.free(tag);
                self.slots[place] = u64::from(tag) << 32 | u64::from(numbers[id] + 1);
            }
        }
    }

    /// Puts most keys in a direct index, when they are close enough to each other.
    fn index(&mut self, rows: usize) -> bool {
        let span = 2 * Self::slots_for(self.len() + rows);
        let low = self.keys.iter().copied().min().unwrap_or(0);
        let near = |key: &u128| *key - low < span as u128;
        let hashed = self.len() - self.keys.iter().filter(|key| near(key)).count();
        if hashed > self.len() / 4 || span > 1 << 31 {
            return false;
        }
        let size = Self::slots_for(hashed + rows);
        (self.low, self.hashed) = (low, hashed);
        self.direct = Vec::new();
        // The last one stands for every key outside.
        self.direct = vec![0; span + 1];
        self.slots = vec![0; size];
        self.shift = 32 - size.trailing_zeros();
        for id in 0..self.keys.len() {
            let key = self.keys[id];
            if near(&key) {
                self.direct[(key - low) as usize] = id as u32 + 1;
            } else {
                let tag = (hash(key, 0) >> 32) as u32;
                let place = self.free(tag);
                self.slots[place] = u64::from(tag) << 32 | (id as u64 + 1);
            }
        }
        true
    }

    /// Where a number is in the direct index, if it can be there.
    fn near(&self, key: u128) -> Option<usize> {
        let at = key.wrapping_sub(self.low);
        let span = self.direct.len().saturating_sub(1);
        (at < span as u128).then_some(at as usize)
    }

    /// The first free place for a key.
    fn free(&self, tag: u32) -> usize {
        let mut place = self.place(tag);
        while self.slots[place] != 0 {
            place = (place + 1) & (self.slots.len() - 1);
        }
        place
    }

    fn slots_for(keys: usize) -> usize {
        (keys * 3 / 2).next_power_of_two().max(2 * WINDOW)
    }

    fn reserve(&mut self, rows: usize, numbers: bool) {
        let size = Self::slots_for(self.hashed + rows);
        if size <= self.slots.len() {
            return;
        }
        if numbers && self.len() >= 4 * WINDOW && self.len() >= 2 * self.tried {
            self.tried = self.len();
            if self.index(rows) {
                return;
            }
        }
        let old = std::mem::replace(&mut self.slots, vec![0; size]);
        self.shift = 32 - size.trailing_zeros();
        for slot in old {
            if slot != 0 {
                let place = self.free((slot >> 32) as u32);
                self.slots[place] = slot;
            }
        }
    }

    fn place(&self, tag: u32) -> usize {
        (tag >> self.shift) as usize
    }

    fn same(&self, id: usize, probe: &Probe<'_>, row: usize) -> bool {
        if !probe.is_long(row) {
            return self.keys[id] == probe.keys[row];
        }
        self.keys[id] as u8 == LONG
            && Some(self.long(self.keys[id])) == probe.bytes.map(|bytes| bytes.row(row))
    }

    /// The bytes of a long view: the length in 40 bits above the mark, and the start in 64.
    fn long(&self, view: u128) -> &[u8] {
        let start = (view >> 64) as usize;
        &self.long[start..start + (view as u64 >> 8) as usize]
    }

    /// Puts the number of each row's key in `ids`, and the rows that brought a new key in `fresh`.
    pub fn insert(&mut self, keys: &Keys, ids: &mut Vec<u32>, fresh: &mut Vec<u32>) {
        self.look(&Probe::new(keys), ids, |table, probe, tag, row| {
            let id = table.keys.len() as u32;
            if let Some(at) = table.near(probe.keys[row]) {
                if table.direct[at] != 0 {
                    return table.direct[at] - 1;
                }
                table.direct[at] = id + 1;
                table.keys.push(probe.keys[row]);
                fresh.push(row as u32);
                return id;
            }
            let mut place = table.place(tag);
            loop {
                let slot = table.slots[place];
                if slot == 0 {
                    break;
                }
                let id = slot as u32 - 1;
                if (slot >> 32) as u32 == tag && table.same(id as usize, probe, row) {
                    return id;
                }
                place = (place + 1) & (table.slots.len() - 1);
            }
            let key = if probe.is_long(row) {
                let bytes = probe.bytes.expect("long keys are bytes").row(row);
                let start = table.long.len();
                table.long.extend_from_slice(bytes);
                (start as u128) << 64 | (bytes.len() as u128) << 8 | u128::from(LONG)
            } else {
                probe.keys[row]
            };
            table.keys.push(key);
            table.hashed += 1;
            table.slots[place] = u64::from(tag) << 32 | u64::from(id + 1);
            fresh.push(row as u32);
            id
        });
    }

    /// Puts the number of each row's key in `ids`, or `NONE`.
    pub fn find(&self, keys: &Keys, ids: &mut Vec<u32>) {
        ids.clear();
        if self.slots.is_empty() {
            // Nothing was ever put in it.
            let rows = match keys {
                Keys::Numbers(keys) => keys.len(),
                Keys::Bytes(packed) => packed.offsets.len() - 1,
            };
            ids.resize(rows, NONE);
            return;
        }
        let probe = Probe::new(keys);
        ids.reserve(probe.keys.len());
        for start in (0..probe.keys.len()).step_by(WINDOW) {
            let rows = WINDOW.min(probe.keys.len() - start);
            self.first(&probe, start..start + rows, ids, |tag, row| {
                if self.near(probe.keys[row]).is_some() {
                    return NONE;
                }
                let mut place = self.place(tag);
                loop {
                    let slot = self.slots[place];
                    if slot == 0 {
                        return NONE;
                    }
                    let id = slot as u32 - 1;
                    if (slot >> 32) as u32 == tag && self.same(id as usize, &probe, row) {
                        return id;
                    }
                    place = (place + 1) & (self.slots.len() - 1);
                }
            });
        }
    }

    /// Tries the first place of some rows in short loops. What `other` gives stands for the rest.
    fn first(
        &self,
        probe: &Probe<'_>,
        window: std::ops::Range<usize>,
        ids: &mut Vec<u32>,
        other: impl Fn(u32, usize) -> u32,
    ) {
        let (start, rows) = (window.start, window.len());
        let mut tags = [0u32; WINDOW];
        if !self.direct.is_empty() {
            let (low, outside) = (self.low, self.direct.len() as u128 - 1);
            for (at, key) in tags.iter_mut().zip(&probe.keys[window]) {
                *at = key.wrapping_sub(low).min(outside) as u32;
            }
            let numbers = tags[..rows].iter().map(|at| self.direct[*at as usize]);
            ids.extend(numbers.map(|number| number.wrapping_sub(1)));
            for (row, id) in ids.iter_mut().enumerate().skip(start) {
                if *id == NONE {
                    *id = other(probe.tag(row), row);
                }
            }
            return;
        }
        for (at, tag) in tags[..rows].iter_mut().enumerate() {
            *tag = probe.tag(start + at);
        }
        let mut slots = [0u64; WINDOW];
        for (slot, tag) in slots.iter_mut().zip(&tags[..rows]) {
            *slot = self.slots[self.place(*tag)];
        }
        for at in 0..rows {
            let (slot, tag, row) = (slots[at], tags[at], start + at);
            let id = (slot as u32).wrapping_sub(1);
            let hit = slot != 0 && (slot >> 32) as u32 == tag;
            ids.push(if hit && self.same(id as usize, probe, row) {
                id
            } else {
                other(tag, row)
            });
        }
    }

    /// Tries the first place of every row in short loops, and leaves the rest to `other`.
    fn look(
        &mut self,
        probe: &Probe<'_>,
        ids: &mut Vec<u32>,
        mut other: impl FnMut(&mut Self, &Probe<'_>, u32, usize) -> u32,
    ) {
        ids.clear();
        ids.reserve(probe.keys.len());
        for start in (0..probe.keys.len()).step_by(WINDOW) {
            let rows = WINDOW.min(probe.keys.len() - start);
            self.reserve(rows, probe.bytes.is_none());
            self.first(probe, start..start + rows, ids, |_, _| NONE);
            for (row, id) in ids.iter_mut().enumerate().skip(start) {
                if *id == NONE {
                    *id = other(self, probe, probe.tag(row), row);
                }
            }
        }
    }
}
