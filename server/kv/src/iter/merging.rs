//! A heap-based merge of [`InternalIterator`]s, forward and reverse.
//!
//! The heap holds the indices of the valid children ordered by their current key (a
//! min-heap going forward, a max-heap going backward), so each step costs one child step
//! plus O(log k) comparisons. Changing direction re-seeks every other child around the
//! current key, as LevelDB does. Equal internal keys (which a correct store never
//! produces) tie-break on the child index, so the merge is deterministic.

use std::cmp::Ordering;

use bytes::Bytes;

use crate::error::{Error, Result};
use crate::source::InternalIterator;
use crate::types::compare_internal_keys;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Direction {
    Forward,
    Reverse,
}

pub struct MergingIterator<I: InternalIterator = Box<dyn InternalIterator>> {
    children: Vec<I>,
    /// Indices of valid children; `heap[0]` is the current one.
    heap: Vec<usize>,
    direction: Direction,
    error: Option<Error>,
    scratch: Vec<u8>,
}

/// True when child `a` comes before child `b` in `direction`.
#[inline]
fn before<I: InternalIterator>(children: &[I], direction: Direction, a: usize, b: usize) -> bool {
    let order = compare_internal_keys(children[a].key(), children[b].key()).then(a.cmp(&b));
    match direction {
        Direction::Forward => order == Ordering::Less,
        Direction::Reverse => order == Ordering::Greater,
    }
}

fn sift_down<I: InternalIterator>(
    heap: &mut [usize],
    children: &[I],
    direction: Direction,
    mut i: usize,
) {
    loop {
        let left = 2 * i + 1;
        if left >= heap.len() {
            return;
        }
        let right = left + 1;
        let mut best = left;
        if right < heap.len() && before(children, direction, heap[right], heap[left]) {
            best = right;
        }
        if !before(children, direction, heap[best], heap[i]) {
            return;
        }
        heap.swap(i, best);
        i = best;
    }
}

impl<I: InternalIterator> MergingIterator<I> {
    pub fn new(children: Vec<I>) -> MergingIterator<I> {
        MergingIterator {
            heap: Vec::with_capacity(children.len()),
            children,
            direction: Direction::Forward,
            error: None,
            scratch: Vec::new(),
        }
    }

    pub fn children(&self) -> &[I] {
        &self.children
    }

    /// Rebuilds the heap from every valid child, after all of them were repositioned.
    fn rebuild(&mut self, direction: Direction) {
        self.direction = direction;
        self.heap.clear();
        if self.error.is_some() {
            return;
        }
        for (i, child) in self.children.iter().enumerate() {
            if child.valid() {
                self.heap.push(i);
            } else if let Err(error) = child.status() {
                self.error = Some(error);
                self.heap.clear();
                return;
            }
        }
        for i in (0..self.heap.len() / 2).rev() {
            sift_down(&mut self.heap, &self.children, direction, i);
        }
    }

    /// Restores the heap after the current child moved.
    fn fix_top(&mut self) {
        let top = self.heap[0];
        if !self.children[top].valid() {
            if let Err(error) = self.children[top].status() {
                self.error = Some(error);
                self.heap.clear();
                return;
            }
            self.heap.swap_remove(0);
        }
        sift_down(&mut self.heap, &self.children, self.direction, 0);
    }

    /// Positions every child except the current one strictly after (forward) or before
    /// (reverse) the current key, then rebuilds the heap in the new direction.
    fn switch_direction(&mut self, direction: Direction) {
        let current = self.heap[0];
        self.scratch.clear();
        self.scratch.extend_from_slice(self.children[current].key());
        let key = &self.scratch;
        for (i, child) in self.children.iter_mut().enumerate() {
            if i == current {
                continue;
            }
            match direction {
                Direction::Forward => {
                    child.seek(key);
                    if child.valid() && child.key() == key.as_slice() {
                        child.next();
                    }
                }
                Direction::Reverse => {
                    child.seek_for_prev(key);
                    if child.valid() && child.key() == key.as_slice() {
                        child.prev();
                    }
                }
            }
        }
        self.rebuild(direction);
    }
}

impl<I: InternalIterator> InternalIterator for MergingIterator<I> {
    fn valid(&self) -> bool {
        !self.heap.is_empty()
    }

    fn seek_to_first(&mut self) {
        self.children.iter_mut().for_each(|c| c.seek_to_first());
        self.rebuild(Direction::Forward);
    }

    fn seek_to_last(&mut self) {
        self.children.iter_mut().for_each(|c| c.seek_to_last());
        self.rebuild(Direction::Reverse);
    }

    fn seek(&mut self, target: &[u8]) {
        self.children.iter_mut().for_each(|c| c.seek(target));
        self.rebuild(Direction::Forward);
    }

    fn seek_for_prev(&mut self, target: &[u8]) {
        self.children
            .iter_mut()
            .for_each(|c| c.seek_for_prev(target));
        self.rebuild(Direction::Reverse);
    }

    fn next(&mut self) {
        debug_assert!(self.valid());
        if self.direction != Direction::Forward {
            self.switch_direction(Direction::Forward);
            if !self.valid() {
                return;
            }
        }
        self.children[self.heap[0]].next();
        self.fix_top();
    }

    fn prev(&mut self) {
        debug_assert!(self.valid());
        if self.direction != Direction::Reverse {
            self.switch_direction(Direction::Reverse);
            if !self.valid() {
                return;
            }
        }
        self.children[self.heap[0]].prev();
        self.fix_top();
    }

    fn key(&self) -> &[u8] {
        self.children[self.heap[0]].key()
    }

    fn value(&self) -> Bytes {
        self.children[self.heap[0]].value()
    }

    fn status(&self) -> Result<()> {
        match &self.error {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }
}
