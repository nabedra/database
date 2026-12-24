//! What this process really holds, to compare with what its parts say they hold.
//!
//! The binary installs [`Counted`] as its allocator. The system's allocator keeps large blocks after they
//! are freed: a query that used 0.8 GiB left it with 2.9 GiB more, and the system killed the server for
//! them. So large blocks come from the system one by one and go back to it, but for a few that wait on a
//! shelf to be used again, because new memory costs time. A process without `Counted` counts nothing.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    ptr,
    sync::{
        Mutex,
        atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering},
    },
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

/// Bytes that are allocated now, with the blocks on the shelves. They don't include what the system's
/// allocator keeps of small blocks after a `free`.
pub fn held_bytes() -> u64 {
    let sum: i64 = HELD
        .iter()
        .map(|place| place.0.load(Ordering::Relaxed))
        .sum();
    sum.max(0) as u64 + SHELVED.load(Ordering::Relaxed) as u64
}

/// Gives back to the system what nobody uses, when it is much. `memory` is what the process may have.
/// Call it as often as you like: it looks once in a while.
pub fn tidy(memory: u64) {
    /// Milliseconds between two looks.
    const APART: u64 = 500;
    static LAST: AtomicU64 = AtomicU64::new(0);
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    if held_bytes() == 0 {
        // Another allocator is in use, as in tests.
        return;
    }
    let start = *START.get_or_init(nabedra_rt::time::now_std);
    let now = nabedra_rt::time::elapsed(start).as_millis() as u64 + APART;
    let last = LAST.load(Ordering::Relaxed);
    if now < last + APART
        || LAST
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
    {
        return;
    }
    let held = held_bytes();
    if resident_bytes().is_some_and(|resident| resident > held + memory / 16) {
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        // SAFETY: it only gives back free memory of the allocator, which is safe for threads.
        unsafe {
            libc::malloc_trim(0);
        }
    }
}

/// Gives back the blocks on the shelves too, when memory is needed at once.
pub fn give_back() {
    for (index, shelf) in SHELVES.iter().enumerate() {
        while let Some(at) = shelf.try_lock().ok().and_then(|mut shelf| shelf.take()) {
            let bytes = shelf_bytes(index);
            SHELVED.fetch_sub(bytes, Ordering::Relaxed);
            unmap(at as *mut u8, bytes);
        }
    }
}

/// The memory that the system says this process has.
pub fn resident_bytes() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = text.split(' ').nth(1)?.parse().ok()?;
    Some(pages * PAGE as u64)
}

/// Blocks from this size on come from the system.
const LARGE: usize = 128 << 10;
const PAGE: usize = 4096;
/// Sizes with a shelf: up to 16 MiB, four between each power of two and the next.
const SIZES: usize = 29;
const ON_A_SHELF: usize = 32;
/// Bytes on all the shelves, at most.
const SHELVED_BYTES: usize = 64 << 20;

struct Shelf {
    blocks: [usize; ON_A_SHELF],
    count: usize,
}

impl Shelf {
    fn take(&mut self) -> Option<usize> {
        self.count = self.count.checked_sub(1)?;
        Some(self.blocks[self.count])
    }
}

static SHELVES: [Mutex<Shelf>; SIZES] = [const {
    Mutex::new(Shelf {
        blocks: [0; ON_A_SHELF],
        count: 0,
    })
}; SIZES];
static SHELVED: AtomicUsize = AtomicUsize::new(0);

/// The bytes that a block of this size really has, and its shelf.
fn room(size: usize) -> (usize, Option<usize>) {
    // `size` is over 2^power and up to twice that.
    let power = (size - 1).ilog2() as usize;
    let step = 1 << (power - 2);
    let steps = (size - (1 << power)).div_ceil(step);
    let index = (power - 16) * 4 + steps - 4;
    if index < SIZES {
        ((1 << power) + steps * step, Some(index))
    } else {
        (size.next_multiple_of(PAGE), None)
    }
}

fn shelf_bytes(index: usize) -> usize {
    let (power, steps) = (16 + index / 4, 4 + index % 4);
    match steps {
        4 => 1 << (power + 1),
        more => (1 << (power + 1)) + ((more - 4) << (power - 1)),
    }
}

fn is_large(layout: Layout) -> bool {
    cfg!(target_os = "linux") && layout.size() >= LARGE && layout.align() <= PAGE
}

fn map(bytes: usize) -> *mut u8 {
    // SAFETY: a new mapping touches no memory of others.
    let made = unsafe {
        libc::mmap(
            ptr::null_mut(),
            bytes,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if made == libc::MAP_FAILED {
        return ptr::null_mut();
    }
    made.cast()
}

fn unmap(at: *mut u8, bytes: usize) {
    // SAFETY: `at` came from `map` with these bytes and nobody has it any more. When the system can't
    // take the addresses back, because the process has too many pieces, it takes the memory.
    unsafe {
        if libc::munmap(at.cast(), bytes) != 0 {
            libc::madvise(at.cast(), bytes, libc::MADV_DONTNEED);
        }
    }
}

#[cfg(target_os = "linux")]
fn remap(at: *mut u8, before: usize, after: usize) -> *mut u8 {
    // SAFETY: the block has `before` bytes, and whoever has it uses only the new address from now on.
    let made = unsafe { libc::mremap(at.cast(), before, after, libc::MREMAP_MAYMOVE) };
    match made == libc::MAP_FAILED {
        true => ptr::null_mut(),
        false => made.cast(),
    }
}

/// Without this call in the system no block is a large one.
#[cfg(not(target_os = "linux"))]
fn remap(_: *mut u8, _: usize, _: usize) -> *mut u8 {
    ptr::null_mut()
}

/// A block and whether it is all zeros.
fn large(size: usize) -> (*mut u8, bool) {
    let (bytes, shelf) = room(size);
    if let Some(at) = shelf.and_then(|index| SHELVES[index].try_lock().ok()?.take()) {
        SHELVED.fetch_sub(bytes, Ordering::Relaxed);
        return (at as *mut u8, false);
    }
    (map(bytes), true)
}

fn free_large(at: *mut u8, size: usize) {
    let (bytes, shelf) = room(size);
    if let Some(index) = shelf
        && SHELVED.load(Ordering::Relaxed) + bytes <= SHELVED_BYTES
        && let Ok(mut shelf) = SHELVES[index].try_lock()
        && shelf.count < ON_A_SHELF
    {
        let count = shelf.count;
        shelf.blocks[count] = at as usize;
        shelf.count += 1;
        SHELVED.fetch_add(bytes, Ordering::Relaxed);
        return;
    }
    unmap(at, bytes);
}

/// The system's allocator with a count, and large blocks that don't stay with it.
pub struct Counted;

// SAFETY: small blocks go to `System` unchanged. A block is a large one by its layout alone, which the
// caller gives again when it frees it, and has at least its size and the alignment of a page. Counting and
// the shelves neither allocate nor unwind: the thread local has no destructor, so it can be used for as
// long as its thread runs, and nothing panics while a shelf is locked.
unsafe impl GlobalAlloc for Counted {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let made = match is_large(layout) {
            true => large(layout.size()).0,
            false => unsafe { System.alloc(layout) },
        };
        if !made.is_null() {
            count(layout.size() as i64);
        }
        made
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let made = if is_large(layout) {
            let (made, zeros) = large(layout.size());
            if !zeros {
                unsafe { made.write_bytes(0, layout.size()) };
            }
            made
        } else {
            unsafe { System.alloc_zeroed(layout) }
        };
        if !made.is_null() {
            count(layout.size() as i64);
        }
        made
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        match is_large(layout) {
            true => free_large(at, layout.size()),
            false => unsafe { System.dealloc(at, layout) },
        }
        count(-(layout.size() as i64));
    }

    unsafe fn realloc(&self, at: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: the caller promises that `size` is good for this alignment.
        let next = unsafe { Layout::from_size_align_unchecked(size, layout.align()) };
        let made = match (is_large(layout), is_large(next)) {
            (false, false) => unsafe { System.realloc(at, layout, size) },
            (true, true) => {
                let (before, after) = (room(layout.size()).0, room(size).0);
                if before == after {
                    at
                } else {
                    remap(at, before, after)
                }
            }
            _ => {
                let made = unsafe { self.alloc(next) };
                if !made.is_null() {
                    unsafe {
                        ptr::copy_nonoverlapping(at, made, layout.size().min(size));
                        self.dealloc(at, layout);
                    }
                }
                // Both have counted already.
                return made;
            }
        };
        if !made.is_null() {
            count(size as i64 - layout.size() as i64);
        }
        made
    }
}
