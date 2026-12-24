//! What this process really holds, to compare with what its parts say they hold.
//!
//! The binary installs [`Counted`] as its allocator. A process without it counts nothing.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    sync::atomic::{AtomicI64, AtomicUsize, Ordering},
};

/// Threads count in different places, so that they don't wait for each other.
const PLACES: usize = 64;

#[repr(align(64))]
struct Place(AtomicI64);

static HELD: [Place; PLACES] = [const { Place(AtomicI64::new(0)) }; PLACES];
static NEXT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static MINE: Cell<usize> = const { Cell::new(usize::MAX) };
}

fn count(bytes: i64) {
    let place = MINE.with(|mine| {
        if mine.get() == usize::MAX {
            mine.set(NEXT.fetch_add(1, Ordering::Relaxed) % PLACES);
        }
        mine.get()
    });
    HELD[place].0.fetch_add(bytes, Ordering::Relaxed);
}

/// Bytes that are allocated now. They don't include what the allocator keeps after a `free`.
pub fn held_bytes() -> u64 {
    let sum: i64 = HELD
        .iter()
        .map(|place| place.0.load(Ordering::Relaxed))
        .sum();
    sum.max(0) as u64
}

/// The system's allocator, with a count.
pub struct Counted;

// SAFETY: every call goes to `System` unchanged, and counting neither allocates nor unwinds: the
// thread local has no destructor, so it can be used for as long as its thread runs.
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let made = unsafe { System.alloc(layout) };
        if !made.is_null() {
            count(layout.size() as i64);
        }
        made
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let made = unsafe { System.alloc_zeroed(layout) };
        if !made.is_null() {
            count(layout.size() as i64);
        }
        made
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        unsafe { System.dealloc(at, layout) };
        count(-(layout.size() as i64));
    }

    unsafe fn realloc(&self, at: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let made = unsafe { System.realloc(at, layout, size) };
        if !made.is_null() {
            count(size as i64 - layout.size() as i64);
        }
        made
    }
}
