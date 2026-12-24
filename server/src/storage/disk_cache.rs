//! Parts of files of the bucket on this machine's own disk, so that reading them again asks the bucket
//! for nothing.
//!
//! The files of tables never change, so a copy is never old. Each part that was read is one file here.
//! It gets its name once it is whole, and has a checksum for every block, which is compared each time
//! the block is read. What a crash cut off or the disk damaged is read from the bucket again.
//!
//! The cache takes a share of what is free on the disk. It makes itself smaller when others write
//! there, such as queries that need more than the memory.
use bytes::Bytes;
use nabedra_rt::{task, time};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io,
    ops::Range,
    os::unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, FileExt, MetadataExt},
    },
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

/// The most bytes that the cache takes. 0 turns it off. Without it, three quarters of what is free.
const LIMIT: &str = "NABEDRA_CACHE_BYTES";
const MAGIC: &[u8; 8] = b"NBPART01";
/// Bytes that have one checksum.
const BLOCK: u64 = 64 << 10;
/// Magic and the checksum of the rest of the head, which has the checksums of the blocks.
const HEAD: usize = 12;
/// How often it looks at what is free.
const LOOK: Duration = Duration::from_millis(250);

/// The caches of this process.
static CACHES: Mutex<Vec<Weak<DiskCache>>> = Mutex::new(Vec::new());

/// Names a file of a bucket, whichever bucket it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Name([u8; 16]);

impl Name {
    /// `bucket` is different for every bucket and every prefix in it.
    pub fn new(bucket: &str, key: &str) -> Self {
        let hash = Sha256::new()
            .chain_update(bucket)
            .chain_update([0])
            .chain_update(key)
            .finalize();
        Self(hash[..16].try_into().expect("16 bytes"))
    }
}

struct Part {
    end: u64,
    /// What it takes on the disk.
    size: u64,
    used: u64,
}

#[derive(Default)]
struct State {
    parts: BTreeMap<(Name, u64), Part>,
    /// Each part by when it was used.
    used: BTreeMap<u64, (Name, u64)>,
    clock: u64,
    bytes: u64,
}

pub(crate) struct DiskCache {
    dir: PathBuf,
    device: u64,
    set: Option<u64>,
    state: Mutex<State>,
    next: AtomicU64,
}

/// What of a range is on the disk.
pub(super) struct Found {
    /// All the bytes of the range, with zeros where some are missing. Empty when all are.
    pub bytes: Vec<u8>,
    /// From the first byte that is missing to the last.
    pub missing: Option<Range<u64>>,
}

impl DiskCache {
    /// Opens the cache in `dir`, which nobody else may use. There is none when the setting turns it off.
    pub fn open(dir: &Path) -> io::Result<Option<Arc<Self>>> {
        let set = match std::env::var(LIMIT) {
            Ok(text) => Some(text.parse().map_err(|_| {
                let message = format!(
                    "{LIMIT} is the number of bytes that copies of files can take, such as \
                     100000000000, or 0 for none"
                );
                io::Error::new(io::ErrorKind::InvalidInput, message)
            })?),
            Err(_) => None,
        };
        if set == Some(0) {
            // What an earlier process kept there would stay for ever.
            match std::fs::remove_dir_all(dir) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                _ => return Ok(None),
            }
        }
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700).create(dir)?;
        let cache = Arc::new(Self {
            dir: dir.to_path_buf(),
            device: std::fs::metadata(dir)?.dev(),
            set,
            state: Mutex::default(),
            next: AtomicU64::new(0),
        });
        cache.find_parts()?;
        {
            let mut caches = CACHES.lock().unwrap_or_else(PoisonError::into_inner);
            caches.retain(|one| one.strong_count() > 0);
            caches.push(Arc::downgrade(&cache));
        }
        let weak = Arc::downgrade(&cache);
        task::spawn(async move {
            loop {
                time::sleep(LOOK).await;
                let Some(cache) = weak.upgrade() else { return };
                if cache.state().bytes > 0 {
                    let _ = task::spawn_blocking(move || cache.make_room(0)).await;
                }
            }
        });
        Ok(Some(cache))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn path(&self, name: Name, range: &Range<u64>) -> PathBuf {
        let hex: String = name.0.iter().map(|byte| format!("{byte:02x}")).collect();
        self.dir
            .join(format!("{hex}-{}-{}", range.start, range.end))
    }

    /// Finds what an earlier process kept, the parts that were written first as the oldest.
    fn find_parts(&self) -> io::Result<()> {
        let mut found = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let entry = entry?;
            let about = entry.metadata()?;
            match entry.file_name().to_str().and_then(named) {
                Some((name, range)) => {
                    let written = (about.mtime(), about.mtime_nsec());
                    found.push((written, name, range, about.len()));
                }
                // It wasn't finished.
                None => drop(std::fs::remove_file(entry.path())),
            }
        }
        found.sort_unstable_by_key(|(written, ..)| *written);
        let mut state = self.state();
        for (_, name, range, size) in found {
            state.add(name, range, size);
        }
        Ok(())
    }

    /// The most bytes it can have now, and nothing if the disk doesn't say what is free.
    fn limit(&self, own: u64) -> Option<u64> {
        let all = free_bytes(&self.dir)?.saturating_add(own);
        Some(match self.set {
            Some(set) => set.min(all / 10 * 9),
            None => all / 4 * 3,
        })
    }

    /// Deletes what nobody used for longest, until there is room for more bytes.
    fn make_room(&self, more: u64) -> bool {
        let own = self.state().bytes;
        let Some(limit) = self.limit(own) else {
            return false;
        };
        while self.state().bytes.saturating_add(more) > limit {
            if !self.remove_oldest() {
                return false;
            }
        }
        true
    }

    /// Whether there was one.
    fn remove_oldest(&self) -> bool {
        let old = {
            let mut state = self.state();
            let Some((name, start)) = state.used.first_key_value().map(|(_, place)| *place) else {
                return false;
            };
            (name, start..state.remove(name, start))
        };
        let _ = std::fs::remove_file(self.path(old.0, &old.1));
        true
    }

    /// Reads what there is of a range.
    pub(super) async fn read(self: &Arc<Self>, name: Name, range: Range<u64>) -> Found {
        let (there, missing) = self.state().cover(name, &range);
        if there.is_empty() {
            let (bytes, missing) = (Vec::new(), Some(range));
            return Found { bytes, missing };
        }
        let cache = Arc::clone(self);
        let all = range.clone();
        let read = task::spawn_blocking(move || cache.read_parts(name, &all, there, missing));
        read.await.unwrap_or(Found {
            bytes: Vec::new(),
            missing: Some(range),
        })
    }

    fn read_parts(
        &self,
        name: Name,
        range: &Range<u64>,
        there: Vec<(Range<u64>, Range<u64>)>,
        mut missing: Option<Range<u64>>,
    ) -> Found {
        let mut bytes = vec![0; (range.end - range.start) as usize];
        for (part, wanted) in there {
            let from = (wanted.start - range.start) as usize;
            let into = &mut bytes[from..from + (wanted.end - wanted.start) as usize];
            let path = self.path(name, &part);
            if let Err(error) = read_part(&path, &part, &wanted, into) {
                // Somebody else can have deleted it for room.
                if error.kind() != io::ErrorKind::NotFound {
                    eprintln!(
                        "nabedra-db: a copy of a part of a file is damaged, and the bucket is asked \
                         again: {}: {error}",
                        path.display()
                    );
                }
                let known = {
                    let mut state = self.state();
                    let known = state.parts.get(&(name, part.start));
                    let same = known.is_some_and(|known| known.end == part.end);
                    same.then(|| state.remove(name, part.start))
                };
                if known.is_some() {
                    let _ = std::fs::remove_file(&path);
                }
                missing = Some(match missing {
                    Some(other) => other.start.min(wanted.start)..other.end.max(wanted.end),
                    None => wanted,
                });
            }
        }
        Found { bytes, missing }
    }

    /// Keeps a part of a file that was read from the bucket. A disk that fails or is full keeps nothing,
    /// and nobody has to know.
    pub(super) async fn keep(self: &Arc<Self>, name: Name, start: u64, bytes: Bytes) {
        let range = start..start + bytes.len() as u64;
        if bytes.is_empty() || self.state().cover(name, &range).1.is_none() {
            return;
        }
        let cache = Arc::clone(self);
        let _ = task::spawn_blocking(move || cache.write_part(name, range, &bytes)).await;
    }

    fn write_part(&self, name: Name, range: Range<u64>, bytes: &[u8]) {
        let head = head_of(&range, bytes);
        let size = (head.len() + bytes.len()) as u64;
        let own = self.state().bytes;
        // One part never takes the place of most of the others.
        if self.limit(own).is_none_or(|limit| size > limit / 4) || !self.make_room(size) {
            return;
        }
        let number = self.next.fetch_add(1, Ordering::Relaxed);
        let unfinished = self.dir.join(format!("unfinished-{number}"));
        let written = File::create(&unfinished).and_then(|file| {
            file.write_all_at(&head, 0)?;
            file.write_all_at(bytes, head.len() as u64)
        });
        let path = self.path(name, &range);
        if written
            .and_then(|()| std::fs::rename(&unfinished, &path))
            .is_err()
        {
            let _ = std::fs::remove_file(&unfinished);
            return;
        }
        let gone = self.state().add(name, range, size);
        for part in gone {
            let _ = std::fs::remove_file(self.path(name, &part));
        }
    }
}

impl State {
    fn touch(&mut self, name: Name, start: u64) {
        self.clock += 1;
        let clock = self.clock;
        if let Some(part) = self.parts.get_mut(&(name, start)) {
            self.used.remove(&part.used);
            part.used = clock;
            self.used.insert(clock, (name, start));
        }
    }

    /// Adds a part, and gives back those whose place it takes.
    fn add(&mut self, name: Name, range: Range<u64>, size: u64) -> Vec<Range<u64>> {
        let gone: Vec<_> = (self.parts)
            .range((name, range.start)..(name, range.end))
            .filter(|((_, start), part)| part.end <= range.end || *start == range.start)
            .map(|((_, start), part)| *start..part.end)
            .collect();
        for part in &gone {
            self.remove(name, part.start);
        }
        self.clock += 1;
        self.bytes += size;
        self.used.insert(self.clock, (name, range.start));
        let part = Part {
            end: range.end,
            size,
            used: self.clock,
        };
        self.parts.insert((name, range.start), part);
        // The file with the same name is the new one.
        gone.into_iter().filter(|part| *part != range).collect()
    }

    /// Returns where the part ended.
    fn remove(&mut self, name: Name, start: u64) -> u64 {
        let Some(part) = self.parts.remove(&(name, start)) else {
            return start;
        };
        self.used.remove(&part.used);
        self.bytes -= part.size;
        part.end
    }

    /// The parts that have some of a range, each with what to read of it, and what none of them has.
    #[allow(clippy::type_complexity)]
    fn cover(
        &mut self,
        name: Name,
        range: &Range<u64>,
    ) -> (Vec<(Range<u64>, Range<u64>)>, Option<Range<u64>>) {
        let mut there: Vec<(Range<u64>, Range<u64>)> = Vec::new();
        let mut missing: Option<Range<u64>> = None;
        let mut at = range.start;
        while at < range.end {
            // The one that goes on furthest of those that begin before.
            let best = (self.parts.range((name, 0)..=(name, at)).rev())
                .filter(|(_, part)| part.end > at)
                .max_by_key(|(_, part)| part.end)
                .map(|((_, start), part)| *start..part.end);
            match best {
                Some(part) => {
                    let end = part.end.min(range.end);
                    there.push((part, at..end));
                    at = end;
                }
                None => {
                    let next = (self.parts.range((name, at)..(name, range.end)).next())
                        .map_or(range.end, |((_, start), _)| *start);
                    let from = missing.map_or(at, |before| before.start);
                    missing = Some(from..next);
                    at = next;
                }
            }
        }
        if let Some(gap) = &missing {
            there.retain(|(_, wanted)| !(gap.start <= wanted.start && wanted.end <= gap.end));
        }
        for (part, _) in &there {
            self.touch(name, part.start);
        }
        (there, missing)
    }
}

/// The head of a part: the checksum of each block, and one of all these and of where the part is.
fn head_of(range: &Range<u64>, bytes: &[u8]) -> Vec<u8> {
    let mut head = Vec::with_capacity(head_length(range));
    head.extend_from_slice(MAGIC);
    head.extend_from_slice(&[0; 4]);
    for block in bytes.chunks(BLOCK as usize) {
        head.extend_from_slice(&crc32fast::hash(block).to_le_bytes());
    }
    let sum = head_sum(range, &head[HEAD..]);
    head[8..HEAD].copy_from_slice(&sum.to_le_bytes());
    head
}

fn head_length(range: &Range<u64>) -> usize {
    HEAD + 4 * (range.end - range.start).div_ceil(BLOCK) as usize
}

fn head_sum(range: &Range<u64>, blocks: &[u8]) -> u32 {
    let mut sum = crc32fast::Hasher::new();
    sum.update(&range.start.to_le_bytes());
    sum.update(&range.end.to_le_bytes());
    sum.update(blocks);
    sum.finalize()
}

/// Reads some bytes of a part and compares every block they are in with its checksum.
fn read_part(
    path: &Path,
    part: &Range<u64>,
    wanted: &Range<u64>,
    into: &mut [u8],
) -> io::Result<()> {
    let damaged = || io::Error::from(io::ErrorKind::InvalidData);
    let word = |bytes: &[u8]| u32::from_le_bytes(bytes.try_into().expect("4 bytes"));
    let file = File::open(path)?;
    let mut head = vec![0; head_length(part)];
    file.read_exact_at(&mut head, 0)?;
    if &head[..8] != MAGIC || word(&head[8..HEAD]) != head_sum(part, &head[HEAD..]) {
        return Err(damaged());
    }
    let (from, to) = (wanted.start - part.start, wanted.end - part.start);
    let length = part.end - part.start;
    let mut around = Vec::new();
    for block in from / BLOCK..to.div_ceil(BLOCK) {
        let start = block * BLOCK;
        let end = (start + BLOCK).min(length);
        let at = head.len() as u64 + start;
        let sum = word(&head[HEAD + 4 * block as usize..][..4]);
        let own = start.max(from)..end.min(to);
        let target = &mut into[(own.start - from) as usize..(own.end - from) as usize];
        if own == (start..end) {
            file.read_exact_at(target, at)?;
            if crc32fast::hash(target) != sum {
                return Err(damaged());
            }
        } else {
            around.resize((end - start) as usize, 0);
            file.read_exact_at(&mut around, at)?;
            if crc32fast::hash(&around) != sum {
                return Err(damaged());
            }
            let some = (own.start - start) as usize..(own.end - start) as usize;
            target.copy_from_slice(&around[some]);
        }
    }
    Ok(())
}

/// The name and the range that the name of a finished part says.
fn named(text: &str) -> Option<(Name, Range<u64>)> {
    let mut words = text.split('-');
    let (hex, start, end) = (words.next()?, words.next()?, words.next()?);
    if words.next().is_some() || hex.len() != 32 || !hex.is_ascii() {
        return None;
    }
    let mut name = [0; 16];
    for (at, byte) in name.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * at..2 * at + 2], 16).ok()?;
    }
    let range = start.parse().ok()?..end.parse().ok()?;
    (range.start < range.end).then_some((Name(name), range))
}

fn free_bytes(dir: &Path) -> Option<u64> {
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut found = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path ends in a zero byte, and the call fills the struct when it gives 0.
    let found = unsafe {
        if libc::statvfs(path.as_ptr(), found.as_mut_ptr()) != 0 {
            return None;
        }
        found.assume_init()
    };
    Some(found.f_bavail as u64 * found.f_frsize as u64)
}

/// Has the caches of this process delete the oldest copies until so many bytes are free on the disk of
/// `dir`, or no copy is left. For those who write faster than the caches look at the disk.
pub(crate) fn make_free(dir: &Path, bytes: u64) {
    let Ok(device) = std::fs::metadata(dir).map(|about| about.dev()) else {
        return;
    };
    let caches: Vec<_> = {
        let caches = CACHES.lock().unwrap_or_else(PoisonError::into_inner);
        caches.iter().filter_map(Weak::upgrade).collect()
    };
    for cache in caches.iter().filter(|cache| cache.device == device) {
        while free_bytes(dir).is_some_and(|free| free < bytes) && cache.remove_oldest() {}
    }
}

/// The bytes that the caches of this process would give back to others who write to the disk of `dir`.
pub(crate) fn gives_back(dir: &Path) -> u64 {
    let Ok(device) = std::fs::metadata(dir).map(|about| about.dev()) else {
        return 0;
    };
    let caches = CACHES.lock().unwrap_or_else(PoisonError::into_inner);
    let same = caches.iter().filter_map(Weak::upgrade);
    same.filter(|cache| cache.device == device)
        .map(|cache| cache.state().bytes)
        .sum()
}
