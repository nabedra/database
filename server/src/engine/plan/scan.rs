//! Reading a table: only the files that can have the rows, only the columns that are used, and several
//! parts at once.
use super::{
    budget::{FileSpace, Files},
    crew::Task,
    expression::{both, describe},
    internal,
    meter::Step,
    skip::{self, Skip},
    tree::bind,
};
use crate::{
    columns::pieces::Pieces,
    engine::files::Outside,
    protocol::{ColumnType, ErrorCode, Outcome, ProtocolError, TableDescriptor},
    snapshot::{ColumnFile, Ending},
    storage::IndexedShard,
};
use arrow_array::{BooleanArray, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use nabedra_columnar::{
    Error, Result,
    functions::Bound,
    operators::{Rows, held_bytes},
};
use nabedra_protocol::check::{Column, Expr};
use std::{
    cell::Cell,
    collections::BTreeMap,
    ops::Range,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use uuid::Uuid;

/// Rows of one part of a file. Fewer would spend more on starting than on reading.
const PART_ROWS: usize = 128 << 10;
/// A file up to this size is read whole, with one request.
pub(super) const WHOLE_BYTES: u64 = 8 << 20;
/// What is read of the end of a larger one, to know where the rest is.
const END_BYTES: u64 = 128 << 10;
/// Files that are asked for before their turn.
const AHEAD: usize = 8;
/// Rows that passed a condition are put together until there are this many.
const FULL_BATCH: usize = 4096;
/// Bytes of the columns of one part.
const PART_BYTES: u64 = 64 << 20;

/// A table as it was at the moment of the query.
#[derive(Clone)]
pub(crate) struct Table {
    pub descriptor: Arc<TableDescriptor>,
    pub shards: Arc<Vec<IndexedShard>>,
    /// The rows to read, by their place in the table. All of them without it.
    pub part: Option<Range<u64>>,
    /// Files of other systems instead of those of a table. Their rows aren't known before they are read,
    /// so a place is a number of bytes.
    pub outside: Option<Arc<Outside>>,
}

impl Table {
    pub(super) fn columns(&self) -> Vec<Column> {
        let table = &self.descriptor;
        table
            .schema
            .iter()
            .map(|(name, ty)| Column {
                name: name.clone(),
                ty: ty.clone(),
                nullable: table.is_nullable(name),
            })
            .collect()
    }

    pub(super) fn rows(&self) -> u64 {
        if let Some(outside) = &self.outside {
            return outside.expected_rows();
        }
        match &self.part {
            Some(part) => part.end - part.start,
            None => self.shards.iter().map(|shard| shard.file.row_count).sum(),
        }
    }

    /// The rows to read of each file.
    fn ranges(&self) -> Vec<Range<usize>> {
        let mut start = 0;
        self.shards
            .iter()
            .map(|shard| {
                let count = shard.file.row_count;
                let own = start..start + count;
                start = own.end;
                match &self.part {
                    Some(part) => {
                        let from = part.start.clamp(own.start, own.end);
                        let to = part.end.clamp(from, own.end);
                        (from - own.start) as usize..(to - own.start) as usize
                    }
                    None => 0..count as usize,
                }
            })
            .collect()
    }

    /// The same table, with only the rows of one of several equal parts, from a file on.
    pub(super) fn one_part(&self, part: u32, parts: u32, from_file: usize) -> Self {
        let each: Vec<u64> = match &self.outside {
            Some(outside) => outside.files.iter().map(|file| file.size.max(1)).collect(),
            None => self
                .shards
                .iter()
                .map(|shard| shard.file.row_count)
                .collect(),
        };
        let all: u64 = each.iter().sum();
        let cut = |at: u32| (u128::from(all) * u128::from(at) / u128::from(parts)) as u64;
        let before: u64 = each.iter().take(from_file).sum();
        let (start, end) = (cut(part), cut(part + 1));
        Self {
            part: Some(before.clamp(start, end)..end),
            ..self.clone()
        }
    }

    /// The files of other systems to read. A whole one belongs to the part where it starts.
    pub(super) fn outside_files(&self, outside: &Outside) -> Vec<usize> {
        let mut at = 0;
        let mut found = Vec::new();
        for (number, file) in outside.files.iter().enumerate() {
            if self.part.as_ref().is_none_or(|part| part.contains(&at)) {
                found.push(number);
            }
            at += file.size.max(1);
        }
        found
    }

    /// The place of the key, whose values never repeat.
    pub(super) fn key(&self) -> Option<usize> {
        let table = &self.descriptor;
        table
            .is_keyed()
            .then(|| table.schema.position(&table.key))?
    }
}

/// Waits for bytes of a file.
pub(crate) type Coming = Box<dyn FnOnce() -> std::result::Result<Came, ProtocolError> + Send>;

/// Bytes of a file that came.
pub(crate) struct Came {
    pub pieces: Pieces,
    /// How long they were waited for before the query had a thread.
    pub before: Duration,
    /// What was asked of the bucket. Nothing when this server still had them.
    pub requests: u64,
    pub bytes: u64,
}

/// Says what else to ask for once some bytes came, and nothing when it has all.
pub(crate) type More =
    Box<dyn FnMut(&Pieces) -> std::result::Result<Vec<Range<u64>>, ProtocolError> + Send>;

/// Where the files of tables are. What it gives has to be checked.
pub(crate) trait Bucket: Send + Sync {
    /// Asks for bytes of a file without waiting for them.
    fn ask(
        &self,
        table: Uuid,
        shard: &IndexedShard,
        first: Vec<Range<u64>>,
        more: Option<More>,
    ) -> Coming;
    /// Keeps bytes that were checked, for the next query.
    fn keep(&self, shard: &IndexedShard, pieces: &Pieces);
}

/// Stops a query between two batches.
#[derive(Clone, Default)]
pub(crate) struct Stop(Arc<AtomicBool>);

impl Stop {
    pub fn now(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    pub(super) fn check(&self) -> Result<()> {
        if self.0.load(Ordering::Relaxed) {
            return Err(failed(ProtocolError::new(
                ErrorCode::Overloaded,
                "the query was cancelled",
                Outcome::NotApplied,
            )));
        }
        if UNTIL.get().is_some_and(|until| worked() > until) {
            return Err(failed(ProtocolError::new(
                ErrorCode::LimitExceeded,
                "the query is longer than a short one",
                Outcome::NotApplied,
            )));
        }
        Ok(())
    }
}

thread_local! {
    /// The processor time of this thread at which its query stops.
    static UNTIL: Cell<Option<Duration>> = const { Cell::new(None) };
}

/// Runs a query on this thread, and stops it when it has used the processor for longer than `limit`.
pub(super) fn work_at_most<T>(limit: Duration, work: impl FnOnce() -> T) -> T {
    struct Clear;
    impl Drop for Clear {
        fn drop(&mut self) {
            UNTIL.set(None);
        }
    }
    let _clear = Clear;
    UNTIL.set(Some(worked() + limit));
    work()
}

/// How long this thread has used a processor.
fn worked() -> Duration {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: it writes one timespec, which is ours.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
    Duration::new(time.tv_sec as u64, time.tv_nsec as u32)
}

pub(super) fn failed(error: ProtocolError) -> Error {
    Error::Source(Box::new(error))
}

/// What a scan does with every file.
pub(super) struct Scan {
    pub table: Table,
    /// The columns to read, in ascending order, and what they are.
    pub read: Vec<usize>,
    pub columns: Vec<Column>,
    pub all: Vec<Expr>,
    pub keep: Vec<usize>,
    pub schema: SchemaRef,
}

/// The files of a table that can have rows that meet the conditions, by their number.
pub(super) fn chosen(
    table: &Table,
    read: &[usize],
    columns: &[Column],
    all: &[Expr],
) -> Vec<usize> {
    let mut chosen = possible(table, read, columns, all);
    if table.part.is_some() {
        let ranges = table.ranges();
        chosen.retain(|number| !ranges[*number].is_empty());
    }
    chosen
}

fn possible(table: &Table, read: &[usize], columns: &[Column], all: &[Expr]) -> Vec<usize> {
    let everything = || (0..table.shards.len()).collect();
    let Some(key) = table.key() else {
        return everything();
    };
    let Some(skip) = Skip::new(all, columns, |at| read[at] == key) else {
        return everything();
    };
    let ranges: Vec<_> = table.shards.iter().map(|shard| &shard.file.range).collect();
    let bounds = skip::ranges(&columns[skip.columns[0]].ty, &ranges);
    match skip.keep(vec![bounds]) {
        Some(keep) => keep.set_indices().collect(),
        None => everything(),
    }
}

/// The rows of a file that some parts of the scan read, with their bytes.
struct Window {
    rows: Range<usize>,
    /// Those of them that can meet the conditions.
    chosen: Vec<Range<usize>>,
    file: ColumnFile,
    _space: FileSpace,
}

/// What the parts of one file share.
#[derive(Default)]
struct OneFile {
    /// Its end, when it isn't read whole.
    file: Option<ColumnFile>,
    windows: Vec<Arc<Window>>,
    /// Whether it was counted.
    seen: bool,
}

type Shared = Arc<Mutex<OneFile>>;

/// What a scan does, without the files it has in hand.
struct Work {
    scan: Scan,
    condition: Option<Condition>,
    skip: Option<Skip>,
}

struct Reader {
    work: Arc<Work>,
    files: Arc<Files>,
    bucket: Arc<dyn Bucket>,
    stop: Stop,
    step: Arc<Step>,
    ahead: Mutex<Ahead>,
}

/// Files that were asked for before the step that reads them starts, so that no CPU waits for the
/// bucket when it could work.
#[derive(Default)]
struct Ahead {
    /// The files of the scan, in order.
    numbers: Vec<usize>,
    /// How many of them were asked for.
    asked: usize,
    coming: BTreeMap<usize, (Coming, Arc<Mutex<Early>>)>,
    opened: usize,
}

/// A file whose bytes come before anybody waits for them.
struct Early {
    space: FileSpace,
    /// Its end, once it came.
    file: Option<ColumnFile>,
    /// Whether everything that is needed of it comes. It doesn't when it turns out to be more than
    /// there is memory for.
    all: bool,
}

/// Conditions together, and each alone to say which one failed.
pub(super) struct Condition {
    all: Bound,
    each: Vec<(String, Bound)>,
}

impl Condition {
    pub fn new(all: &[Expr], columns: &[Column]) -> Result<Option<Self>> {
        let Some(together) = both(all.to_vec()) else {
            return Ok(None);
        };
        let each = bind(all, columns)?;
        Ok(Some(Self {
            all: bind(&[together], columns)?.remove(0),
            each: all
                .iter()
                .map(|one| describe(one, columns))
                .zip(each)
                .collect(),
        }))
    }

    /// The rows for which it is true.
    pub fn matches(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        match self.all.matches(batch) {
            Ok(rows) => Ok(BooleanArray::new(rows, None)),
            Err(error) => {
                let found = self
                    .each
                    .iter()
                    .find(|(_, one)| one.matches(batch).is_err());
                Err(match found {
                    Some((name, _)) => named(error, name),
                    None => error,
                })
            }
        }
    }
}

/// Says in which column of the user an error is, if it isn't said yet.
pub(super) fn named(error: Error, column: &str) -> Error {
    match error {
        Error::Overflow(_) | Error::DivisionByZero | Error::Invalid { .. } => Error::Column {
            column: column.into(),
            error: Box::new(error),
        },
        other => other,
    }
}

/// The parts of a scan. `threads` is how many can run at once: a few large files are divided. Files that
/// are `read` already are left out.
pub(super) fn parts(
    scan: Scan,
    files: &Arc<Files>,
    bucket: &Arc<dyn Bucket>,
    stop: &Stop,
    step: &Arc<Step>,
    threads: usize,
    read: impl Fn(usize) -> bool,
) -> Result<(Vec<Task<Rows>>, Vec<usize>)> {
    if let Some(outside) = scan.table.outside.clone() {
        return super::outside::parts(scan, &outside, files, stop, step, threads);
    }
    let mut numbers = chosen(&scan.table, &scan.read, &scan.columns, &scan.all);
    numbers.retain(|number| !read(*number));
    let ranges = scan.table.ranges();
    let rows: usize = numbers.iter().map(|number| ranges[*number].len()).sum();
    let _ = step.seen.all.set(rows as u64);
    let part = rows.div_ceil(4 * threads.max(1)).max(PART_ROWS);
    // A part that has to be read alone can be in memory whole.
    let most = (files.at_once() / 2).min(PART_BYTES);
    let work = Work {
        condition: Condition::new(&scan.all, &scan.columns)?,
        skip: Skip::new(&scan.all, &scan.columns, |_| true),
        scan,
    };
    let work = Arc::new(work);
    let reader = Arc::new(Reader {
        work: Arc::clone(&work),
        files: Arc::clone(files),
        bucket: Arc::clone(bucket),
        stop: stop.clone(),
        step: Arc::clone(step),
        ahead: Mutex::new(Ahead {
            numbers: numbers.clone(),
            ..Ahead::default()
        }),
    });
    let mut parts: Vec<Task<Rows>> = Vec::new();
    let mut files = Vec::new();
    for number in numbers {
        let all = ranges[number].clone();
        let rows = all.len();
        let shard = &work.scan.table.shards[number];
        let count = match shard.file.byte_size <= WHOLE_BYTES {
            true => 1,
            false => (work.expected(shard).div_ceil(most) as usize).min(rows.max(1)),
        };
        let count = match threads > 1 {
            true => count.max(rows.div_ceil(part)),
            false => count,
        };
        let shared = Shared::default();
        for index in 0..count {
            let range = all.start + rows * index / count..all.start + rows * (index + 1) / count;
            let (reader, shared) = (Arc::clone(&reader), Arc::clone(&shared));
            files.push(number);
            parts.push(Box::new(move || {
                let step = Arc::clone(&reader.step);
                step.open(|| reader.open(number, range, shared))
            }));
        }
    }
    Ok((parts, files))
}

impl Reader {
    fn open(self: Arc<Self>, number: usize, rows: Range<usize>, shared: Shared) -> Result<Rows> {
        self.stop.check()?;
        let window = {
            let mut file = shared.lock().unwrap_or_else(PoisonError::into_inner);
            let ready = file
                .windows
                .iter()
                .find(|one| one.rows.start <= rows.start && rows.end <= one.rows.end);
            match ready {
                Some(window) => Arc::clone(window),
                None => {
                    let window = Arc::new(self.fetch(number, rows.clone(), &mut file)?);
                    // The parts start in order, and those that started have theirs.
                    file.windows.retain(|one| one.rows.end > rows.start);
                    file.windows.push(Arc::clone(&window));
                    window
                }
            }
        };
        // The parts keep it, and the last of them gives its memory back.
        drop(shared);
        let schema = Arc::clone(&self.work.scan.schema);
        let rows = meeting(&window.chosen, &rows);
        if rows.is_empty() {
            return Ok(Rows::new(schema, None));
        }
        let scan = &self.work.scan;
        // One batch as it was read, those that wait to be joined, and what they are joined to.
        let (_, bytes) = window.file.batch_size(&scan.read, &rows);
        let mut held = self.step.space.space.hold();
        held.need(3 * bytes)?;
        let batches = window
            .file
            .clone()
            .batches(&scan.table.descriptor, &scan.read, &rows)
            .map_err(failed)?;
        let mut batches = batches.map(|batch| batch.map_err(failed));
        let (mut ready, mut count, mut size) = (Vec::new(), 0, 0);
        let mut ended = false;
        let same = Arc::clone(&schema);
        Ok(Rows::new(
            schema,
            std::iter::from_fn(move || {
                let _until_the_end = &window;
                while !ended {
                    if let Err(error) = self.stop.check() {
                        ended = true;
                        return Some(Err(error));
                    }
                    let Some(batch) = batches.next() else {
                        ended = true;
                        break;
                    };
                    let next = batch.and_then(|batch| {
                        self.step
                            .seen
                            .rows_in
                            .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                        // Some rows can be larger than their page said.
                        let now = 3 * held_bytes(&batch);
                        if now > held.bytes() {
                            held.need(now)?;
                        }
                        self.met(&batch)
                    });
                    match next {
                        Ok(Some(batch)) => {
                            count += batch.num_rows();
                            size += held_bytes(&batch);
                            ready.push(batch);
                            if count >= FULL_BATCH || 2 * size >= bytes {
                                break;
                            }
                        }
                        Ok(None) => {}
                        Err(error) => {
                            ended = true;
                            return Some(Err(error));
                        }
                    }
                }
                (count, size) = (0, 0);
                match ready.len() {
                    0 => None,
                    1 => ready.pop().map(Ok),
                    _ => {
                        let all = arrow_select::concat::concat_batches(&same, &ready);
                        ready.clear();
                        Some(all.map_err(Error::from))
                    }
                }
            }),
        ))
    }

    /// The rows of a batch that meet the conditions, with the columns to keep.
    fn met(&self, batch: &RecordBatch) -> Result<Option<RecordBatch>> {
        met(&self.work.scan, self.work.condition.as_ref(), batch)
    }

    /// The bytes for these rows of a file, and for those after them when others will read them.
    fn fetch(&self, number: usize, rows: Range<usize>, one: &mut OneFile) -> Result<Window> {
        let work = &self.work;
        let table = &work.scan.table;
        let shard = &table.shards[number];
        let every = table.ranges()[number].clone();
        let (early, first) = {
            let mut ahead = self.ahead.lock().unwrap_or_else(PoisonError::into_inner);
            ahead.opened += usize::from(!one.seen);
            let first = ahead.opened < 2;
            (ahead.coming.remove(&number), first && !one.seen)
        };
        if !std::mem::replace(&mut one.seen, true) {
            self.step.seen.files.fetch_add(1, Ordering::Relaxed);
        }
        let mut space = None;
        if let Some((coming, early)) = early {
            self.ask_ahead(number);
            let (pieces, kept) = self.wait(coming)?;
            let early = Arc::into_inner(early)
                .ok_or_else(|| failed(internal(&"a file that came is still in use")))?;
            let early = early.into_inner().unwrap_or_else(PoisonError::into_inner);
            match early.file {
                Some(file) if early.all => {
                    let file = file.with(&pieces).map_err(failed)?;
                    self.keep(shard, &file, kept);
                    return Ok(Window {
                        chosen: work.chosen(&file, &every),
                        rows: every,
                        file,
                        _space: early.space,
                    });
                }
                Some(file) => one.file = Some(file),
                None if early.all => {
                    return self.whole(shard, &pieces, kept, every, early.space);
                }
                None => {}
            }
        } else {
            if shard.file.byte_size <= WHOLE_BYTES {
                space = Some(self.files.space(shard.file.byte_size as usize)?);
            }
            self.ask_ahead(number);
        }
        if one.file.is_none() && shard.file.byte_size > WHOLE_BYTES {
            let slot = Arc::new(Mutex::new(None));
            let more = {
                let (work, slot) = (Arc::clone(work), Arc::clone(&slot));
                let count = shard.file.row_count;
                Box::new(move |pieces: &Pieces| {
                    let ending = ColumnFile::from_end(&work.scan.table.descriptor, pieces, count)?;
                    Ok(match ending {
                        Ending::Needs(range) => vec![range],
                        Ending::Whole => Vec::new(),
                        Ending::File(file) => {
                            *slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(*file);
                            Vec::new()
                        }
                    })
                })
            };
            let first = vec![ending(shard.file.byte_size)];
            let coming = self
                .bucket
                .ask(table.descriptor.id, shard, first, Some(more));
            self.wait(coming)?;
            one.file = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
        }
        let Some(file) = &one.file else {
            // It is small, or it has no checksums for its parts.
            let size = shard.file.byte_size;
            let space = match space {
                Some(space) => space,
                None => self.files.space(size as usize)?,
            };
            let all = std::iter::once(0..size).collect();
            let coming = self.bucket.ask(table.descriptor.id, shard, all, None);
            let (pieces, kept) = self.wait(coming)?;
            return self.whole(shard, &pieces, kept, every, space);
        };
        // A query that ends with its first rows reads no others.
        let mut window = if first {
            rows.clone()
        } else {
            rows.start..every.end
        };
        let (chosen, requests, space) = loop {
            let chosen = work.chosen(file, &window);
            let requests = file.requests(&work.scan.read, &chosen);
            let bytes: u64 = requests.iter().map(|range| range.end - range.start).sum();
            if window.end == rows.end {
                break (chosen, requests, self.files.space(bytes as usize)?);
            }
            if bytes <= self.files.at_once()
                && let Some(space) = self.files.space_at_once(bytes as usize)
            {
                break (chosen, requests, space);
            }
            window.end = rows.end.max(window.start + window.len() / 2);
        };
        let file = if requests.is_empty() {
            file.clone()
        } else {
            let coming = self.bucket.ask(table.descriptor.id, shard, requests, None);
            let (pieces, kept) = self.wait(coming)?;
            let file = file.with(&pieces).map_err(failed)?;
            self.keep(shard, &file, kept);
            file
        };
        Ok(Window {
            rows: window,
            chosen,
            file,
            _space: space,
        })
    }

    /// A file that came whole, which has to match its digest.
    fn whole(
        &self,
        shard: &IndexedShard,
        pieces: &Pieces,
        kept: bool,
        rows: Range<usize>,
        space: FileSpace,
    ) -> Result<Window> {
        let bytes = pieces.get(0..shard.file.byte_size);
        let bytes = bytes.ok_or_else(|| failed(unreadable()))?;
        if !kept {
            shard
                .verify_bytes(&bytes)
                .map_err(|_| failed(unreadable()))?;
            self.bucket.keep(shard, pieces);
        }
        let table = &self.work.scan.table.descriptor;
        let file = ColumnFile::open(table, bytes, shard.file.row_count).map_err(failed)?;
        Ok(Window {
            chosen: self.work.chosen(&file, &rows),
            rows,
            file,
            _space: space,
        })
    }

    fn keep(&self, shard: &IndexedShard, file: &ColumnFile, kept: bool) {
        if !kept {
            self.bucket.keep(shard, file.pieces());
        }
    }

    /// Waits for bytes, and counts them. Those that this server still had were checked before.
    fn wait(&self, coming: Coming) -> Result<(Pieces, bool)> {
        let seen = &self.step.seen;
        let start = nabedra_rt::time::now_std();
        let came = coming();
        let waited = nabedra_rt::time::elapsed(start).as_nanos() as u64;
        seen.waited.fetch_add(waited, Ordering::Relaxed);
        let came = came.map_err(failed)?;
        let before = came.before.as_nanos() as u64;
        seen.waited.fetch_add(before, Ordering::Relaxed);
        seen.nanos.fetch_add(before, Ordering::Relaxed);
        seen.requests.fetch_add(came.requests, Ordering::Relaxed);
        seen.bytes.fetch_add(came.bytes, Ordering::Relaxed);
        Ok((came.pieces, came.requests == 0))
    }

    /// Asks for the files after this one, while there is memory for them. A query that ends with its
    /// first file asks for no other.
    fn ask_ahead(&self, number: usize) {
        let mut ahead = self.ahead.lock().unwrap_or_else(PoisonError::into_inner);
        let ahead = &mut *ahead;
        let at = ahead.numbers.partition_point(|one| *one <= number);
        ahead.asked = ahead.asked.max(at);
        if ahead.opened < 2 {
            return;
        }
        let table = &self.work.scan.table;
        while ahead.asked < ahead.numbers.len() && ahead.coming.len() < AHEAD {
            let next = ahead.numbers[ahead.asked];
            let shard = &table.shards[next];
            let size = shard.file.byte_size;
            let expected = self.work.expected(shard);
            let Some(space) = self.files.space_now(expected as usize) else {
                return;
            };
            let early = Arc::new(Mutex::new(Early {
                space,
                file: None,
                all: size <= WHOLE_BYTES,
            }));
            let coming = if size <= WHOLE_BYTES {
                let all = std::iter::once(0..size).collect();
                self.bucket.ask(table.descriptor.id, shard, all, None)
            } else {
                let more =
                    self.work
                        .all_of(shard, table.ranges()[next].clone(), Arc::clone(&early));
                let first = vec![ending(size)];
                self.bucket
                    .ask(table.descriptor.id, shard, first, Some(more))
            };
            ahead.coming.insert(next, (coming, early));
            ahead.asked += 1;
        }
    }
}

/// The rows of a batch that meet the conditions, with the columns to keep.
pub(super) fn met(
    scan: &Scan,
    condition: Option<&Condition>,
    batch: &RecordBatch,
) -> Result<Option<RecordBatch>> {
    let columns = scan
        .keep
        .iter()
        .map(|at| Arc::clone(batch.column(*at)))
        .collect();
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    let kept = RecordBatch::try_new_with_options(Arc::clone(&scan.schema), columns, &options)?;
    let Some(condition) = condition else {
        return Ok(Some(kept));
    };
    let rows = condition.matches(batch)?;
    Ok(match rows.true_count() {
        0 => None,
        all if all == batch.num_rows() => Some(kept),
        _ => Some(filter(&kept, &rows)?),
    })
}

impl Work {
    /// The rows that can meet the conditions, by the smallest and largest values of each group of the
    /// file and of its pages.
    fn chosen(&self, file: &ColumnFile, rows: &Range<usize>) -> Vec<Range<usize>> {
        let all = || vec![rows.clone()];
        let Some(skip) = &self.skip else {
            return all();
        };
        let columns: Vec<_> = skip.columns.iter().map(|at| self.scan.read[*at]).collect();
        let bounds: Option<Vec<_>> = columns.iter().map(|column| file.bounds(*column)).collect();
        // Files have one row group, which is why one answer is for all the rows.
        if let Some(keep) = bounds.and_then(|bounds| skip.keep(bounds))
            && keep.count_set_bits() == 0
        {
            return Vec::new();
        }
        let Some((pages, bounds)) = file.page_bounds(&columns) else {
            return all();
        };
        let Some(keep) = skip.keep(bounds).filter(|keep| keep.len() == pages.len()) else {
            return all();
        };
        let mut chosen: Vec<Range<usize>> = Vec::new();
        for at in keep.set_indices() {
            let page = &pages[at];
            match chosen.last_mut() {
                Some(last) if last.end == page.start => last.end = page.end,
                _ => chosen.push(page.clone()),
            }
        }
        meeting(&chosen, rows)
    }

    fn expected(&self, shard: &IndexedShard) -> u64 {
        expected(&self.scan.table.descriptor, &self.scan.read, shard)
    }

    /// Asks for all that the scan needs of a file once its end came, if its space has room for that.
    fn all_of(
        self: &Arc<Self>,
        shard: &IndexedShard,
        rows: Range<usize>,
        early: Arc<Mutex<Early>>,
    ) -> More {
        let (work, count) = (Arc::clone(self), shard.file.row_count);
        let mut early = Some(early);
        Box::new(move |pieces| {
            let Some(held) = &early else {
                return Ok(Vec::new());
            };
            let ending = ColumnFile::from_end(&work.scan.table.descriptor, pieces, count)?;
            let mut slot = held.lock().unwrap_or_else(PoisonError::into_inner);
            let wanted = match ending {
                Ending::Needs(range) => return Ok(vec![range]),
                Ending::Whole => std::iter::once(0..pieces.length()).collect(),
                Ending::File(file) => {
                    let wanted = file.requests(&work.scan.read, &work.chosen(&file, &rows));
                    slot.file = Some(*file);
                    wanted
                }
            };
            let bytes: u64 = wanted.iter().map(|range| range.end - range.start).sum();
            slot.all = slot.space.fits(bytes as usize);
            let wanted = if slot.all { wanted } else { Vec::new() };
            drop(slot);
            // Whoever waits for the file has the rest of it alone.
            early = None;
            Ok(wanted)
        })
    }
}

/// About how many bytes of a file the columns take that are read of it.
fn expected(table: &TableDescriptor, read: &[usize], shard: &IndexedShard) -> u64 {
    let size = shard.file.byte_size;
    if size <= WHOLE_BYTES {
        return size;
    }
    let rows = shard.file.row_count;
    let fixed: Vec<_> = table.schema.values().map(fixed_width).collect();
    let known: u64 = fixed.iter().flatten().map(|width| width * rows).sum();
    let others = fixed.iter().filter(|width| width.is_none()).count() as u64;
    let other = size.saturating_sub(known) / others.max(1);
    let bytes: u64 = read
        .iter()
        .map(|at| fixed[*at].map_or(other, |width| width * rows))
        .sum();
    // The levels of columns that can be empty, and blocks that are read whole.
    (bytes + bytes / 16 + (1 << 20)).min(size)
}

/// Files and bytes that a scan reads, or nothing for files of other systems, which don't say. Of files
/// that are chosen by their keys only some pages are read.
pub(super) fn reads(
    table: &Table,
    read: &[usize],
    columns: &[Column],
    all: &[Expr],
) -> Option<(usize, u64)> {
    if table.outside.is_some() {
        return None;
    }
    let numbers = chosen(table, read, columns, all);
    let by_key = numbers.len() < table.shards.len();
    let bytes = numbers.iter().map(|number| {
        let bytes = expected(&table.descriptor, read, &table.shards[*number]);
        if by_key {
            bytes.min(WHOLE_BYTES)
        } else {
            bytes
        }
    });
    Some((numbers.len(), bytes.sum()))
}

/// The last bytes of a file, which mostly have its whole footer.
pub(super) fn ending(size: u64) -> Range<u64> {
    const BLOCK: u64 = crate::snapshot::BLOCK_BYTES;
    size.saturating_sub(END_BYTES) / BLOCK * BLOCK..size
}

/// The bytes of a value in a file, when all have as many.
fn fixed_width(ty: &ColumnType) -> Option<u64> {
    use ColumnType as T;
    Some(match ty {
        T::Bool => 1,
        T::Int8 | T::Int16 | T::Int32 | T::Float32 | T::Date => 4,
        T::Int64 | T::Float64 | T::Timestamp => 8,
        T::Decimal { digits, .. } => crate::columns::decimal_width(*digits) as u64,
        T::Utf8 | T::Bytes | T::List(_) | T::Record(_) => return None,
    })
}

/// The parts of these ranges that are in `rows`.
fn meeting(ranges: &[Range<usize>], rows: &Range<usize>) -> Vec<Range<usize>> {
    ranges
        .iter()
        .map(|range| range.start.max(rows.start)..range.end.min(rows.end))
        .filter(|range| !range.is_empty())
        .collect()
}

pub(super) fn unreadable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "a file of the table can't be read from the bucket",
        Outcome::NotApplied,
    )
}

/// Some rows of a batch, also of one without columns.
pub(super) fn filter(batch: &RecordBatch, rows: &BooleanArray) -> Result<RecordBatch> {
    if batch.num_columns() == 0 {
        let options = RecordBatchOptions::new().with_row_count(Some(rows.true_count()));
        return Ok(RecordBatch::try_new_with_options(
            batch.schema(),
            Vec::new(),
            &options,
        )?);
    }
    Ok(arrow_select::filter::filter_record_batch(batch, rows)?)
}
