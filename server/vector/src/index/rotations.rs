//! Reuse rotations of row versions during partition moves.

use std::borrow::Cow;
use std::sync::Arc;

use super::codec::Codec;
use super::rows::{Gen, Slot};
use crate::runtime::Memory;
use crate::types::Pos;

type Version = (Gen, Slot, Pos);

struct RotatedRow {
    version: Version,
    direction: Vec<f32>,
}

/// A direct-mapped cache. The full version identity distinguishes updates and slot reuse.
pub(super) struct RotationCache {
    slots: Box<[Option<RotatedRow>]>,
    bytes: u64,
    memory: Option<Arc<Memory>>,
}

impl RotationCache {
    pub fn new(capacity: usize, memory: Option<Arc<Memory>>) -> Self {
        let bytes = capacity as u64 * size_of::<Option<RotatedRow>>() as u64;
        if memory.as_ref().is_some_and(|m| !m.try_charge_codes(bytes)) {
            return Self {
                slots: Box::new([]),
                bytes: 0,
                memory,
            };
        }
        let slots = std::iter::repeat_with(|| None).take(capacity).collect();
        Self {
            slots,
            bytes,
            memory,
        }
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    fn index(&self, slot: Slot) -> Option<usize> {
        (slot as usize).checked_rem(self.slots.len())
    }

    pub fn direction<'a>(
        &'a mut self,
        codec: &impl Codec,
        version: Version,
        dir: &[f32],
    ) -> Cow<'a, [f32]> {
        let Some(i) = self.index(version.1) else {
            return codec.rotate(dir).into();
        };
        if self.slots[i]
            .as_ref()
            .is_none_or(|row| row.version != version)
        {
            self.remove(i);
            let direction = codec.rotate(dir);
            let bytes = direction.capacity() as u64 * size_of::<f32>() as u64;
            if self
                .memory
                .as_ref()
                .is_some_and(|m| !m.try_charge_codes(bytes))
            {
                return direction.into();
            }
            self.bytes += bytes;
            self.slots[i] = Some(RotatedRow { version, direction });
        }
        self.slots[i].as_ref().unwrap().direction.as_slice().into()
    }

    fn remove(&mut self, i: usize) {
        if let Some(row) = self.slots[i].take() {
            let bytes = row.direction.capacity() as u64 * size_of::<f32>() as u64;
            self.bytes -= bytes;
            if let Some(memory) = &self.memory {
                memory.release_codes(bytes);
            }
        }
    }

    pub fn evict(&mut self, generation: Gen, slot: Slot, expired: impl FnOnce(Pos) -> bool) {
        if let Some(i) = self.index(slot)
            && let Some(row) = &self.slots[i]
            && (row.version.0, row.version.1) == (generation, slot)
            && expired(row.version.2)
        {
            self.remove(i);
        }
    }

    /// Code growth has priority over this optional cache and over in-RAM extensions.
    pub fn clear_if_over_limit(&mut self) {
        if self.bytes != 0
            && let Some(memory) = &self.memory
            && memory.over_limit()
        {
            self.slots = Box::new([]);
            memory.release_codes(std::mem::take(&mut self.bytes));
        }
    }
}

#[cfg(test)]
impl Clone for RotationCache {
    fn clone(&self) -> Self {
        Self::new(self.slots.len(), self.memory.clone())
    }
}

impl Drop for RotationCache {
    fn drop(&mut self) {
        if let Some(memory) = &self.memory {
            memory.release_codes(self.bytes);
        }
    }
}
