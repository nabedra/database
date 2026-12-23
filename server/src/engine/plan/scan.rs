//! Reading a table: only the files that can have the rows, only the columns that are used, and several
//! parts at once.
use super::{
    budget::{FileSpace, Files},
    crew::Task,
    expression::{both, describe},
    meter::Step,
    skip::{self, Skip},
    tree::bind,
};
use crate::{
    protocol::{ErrorCode, Outcome, ProtocolError, TableDescriptor},
    snapshot::ColumnFile,
    storage::IndexedShard,
};
use arrow_array::{BooleanArray, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use nabedra_columnar::{Error, Result, functions::Bound, operators::Rows};
use nabedra_protocol::check::{Column, Expr};
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

/// Rows of one part of a file. Fewer would spend more on starting than on reading.
const PART_ROWS: usize = 128 << 10;
/// Files that are asked for before their turn.
const AHEAD: usize = 8;
/// Rows that passed a condition are put together until there are this many.
const FULL_BATCH: usize = 4096;

/// A table as it was at the moment of the query.
#[derive(Clone)]
pub(crate) struct Table {
    pub descriptor: Arc<TableDescriptor>,
    pub shards: Arc<Vec<IndexedShard>>,
    /// The rows to read, by their place in the table. All of them without it.
    pub part: Option<Range<u64>>,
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
        let all: u64 = self.shards.iter().map(|shard| shard.file.row_count).sum();
        let cut = |at: u32| (u128::from(all) * u128::from(at) / u128::from(parts)) as u64;
        let before: u64 = self
            .shards
            .iter()
            .take(from_file)
            .map(|shard| shard.file.row_count)
            .sum();
        let (start, end) = (cut(part), cut(part + 1));
        Self {
            part: Some(before.clamp(start, end)..end),
            ..self.clone()
        }
    }

    /// The place of the key, whose values never repeat.
    pub(super) fn key(&self) -> Option<usize> {
        let key = &self.descriptor.key;
        self.descriptor.schema.keys().position(|name| name == key)
    }
}

/// Waits for a file.
pub(crate) type Coming = Box<dyn FnOnce() -> std::result::Result<Came, ProtocolError> + Send>;

/// A file that came.
pub(crate) struct Came {
    pub bytes: Bytes,
    /// How long it was waited for before the query had a thread.
    pub before: Duration,
    /// Whether this server still had it, so nothing was read from the bucket.
    pub kept: bool,
}

/// Where the files of tables are. It gives whole files that match their digest.
pub(crate) trait Bucket: Send + Sync {
    /// Asks for a file without waiting for it.
    fn ask(&self, table: &TableDescriptor, shard: &IndexedShard) -> Coming;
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
        Ok(())
    }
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

struct Opened {
    file: ColumnFile,
    _space: FileSpace,
}

struct Reader {
    scan: Scan,
    condition: Option<Condition>,
    skip: Option<Skip>,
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
    coming: BTreeMap<usize, (Coming, FileSpace)>,
    opened: usize,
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
    let mut numbers = chosen(&scan.table, &scan.read, &scan.columns, &scan.all);
    numbers.retain(|number| !read(*number));
    let ranges = scan.table.ranges();
    let rows: usize = numbers.iter().map(|number| ranges[*number].len()).sum();
    let part = rows.div_ceil(4 * threads.max(1)).max(PART_ROWS);
    let reader = Arc::new(Reader {
        condition: Condition::new(&scan.all, &scan.columns)?,
        skip: Skip::new(&scan.all, &scan.columns, |_| true),
        scan,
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
        let count = if threads > 1 {
            rows.div_ceil(part).max(1)
        } else {
            1
        };
        let shared = Arc::new(Mutex::new(None));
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

type Shared = Arc<Mutex<Option<Arc<Opened>>>>;

impl Reader {
    fn open(self: Arc<Self>, number: usize, rows: Range<usize>, shared: Shared) -> Result<Rows> {
        self.stop.check()?;
        let opened = {
            let mut shared = shared.lock().unwrap_or_else(PoisonError::into_inner);
            match shared.as_ref() {
                Some(opened) => Arc::clone(opened),
                None => {
                    let opened = Arc::new(self.fetch(number)?);
                    *shared = Some(Arc::clone(&opened));
                    opened
                }
            }
        };
        let schema = Arc::clone(&self.scan.schema);
        if let Some(skip) = &self.skip {
            let bounds: Option<Vec<_>> = skip
                .columns
                .iter()
                .map(|at| opened.file.bounds(self.scan.read[*at]))
                .collect();
            // Files have one row group, which is why one answer is for all the rows.
            if let Some(keep) = bounds.and_then(|bounds| skip.keep(bounds))
                && keep.count_set_bits() == 0
            {
                return Ok(Rows::new(schema, None));
            }
        }
        let table = &self.scan.table.descriptor;
        let batches = opened
            .file
            .clone()
            .batches(table, &self.scan.read, rows)
            .map_err(failed)?;
        let mut batches = batches.map(|batch| batch.map_err(failed));
        let (mut ready, mut count) = (Vec::new(), 0);
        let mut ended = false;
        let same = Arc::clone(&schema);
        Ok(Rows::new(
            schema,
            std::iter::from_fn(move || {
                let _until_the_end = &opened;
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
                        self.met(&batch)
                    });
                    match next {
                        Ok(Some(batch)) => {
                            count += batch.num_rows();
                            ready.push(batch);
                            if count >= FULL_BATCH {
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
                count = 0;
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
        let columns = self
            .scan
            .keep
            .iter()
            .map(|at| Arc::clone(batch.column(*at)))
            .collect();
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        let kept =
            RecordBatch::try_new_with_options(Arc::clone(&self.scan.schema), columns, &options)?;
        let Some(condition) = &self.condition else {
            return Ok(Some(kept));
        };
        let rows = condition.matches(batch)?;
        Ok(match rows.true_count() {
            0 => None,
            all if all == batch.num_rows() => Some(kept),
            _ => Some(filter(&kept, &rows)?),
        })
    }

    fn fetch(&self, number: usize) -> Result<Opened> {
        let table = &self.scan.table;
        let shard = &table.shards[number];
        let ready = {
            let mut ahead = self.ahead.lock().unwrap_or_else(PoisonError::into_inner);
            ahead.opened += 1;
            ahead.coming.remove(&number)
        };
        let (coming, space) = ready.unwrap_or_else(|| {
            let space = self.files.space(shard.file.byte_size as usize);
            (self.bucket.ask(&table.descriptor, shard), space)
        });
        self.ask_ahead(number);
        let seen = &self.step.seen;
        let start = nabedra_rt::time::now_std();
        let came = coming();
        let waited = nabedra_rt::time::elapsed(start).as_nanos() as u64;
        seen.waited.fetch_add(waited, Ordering::Relaxed);
        let Came {
            bytes,
            before,
            kept,
        } = came.map_err(failed)?;
        let before = before.as_nanos() as u64;
        seen.waited.fetch_add(before, Ordering::Relaxed);
        seen.nanos.fetch_add(before, Ordering::Relaxed);
        seen.files.fetch_add(1, Ordering::Relaxed);
        if !kept {
            seen.requests.fetch_add(1, Ordering::Relaxed);
            seen.bytes.fetch_add(bytes.len() as u64, Ordering::Relaxed);
        }
        let file = ColumnFile::open(&table.descriptor, bytes, shard.file.row_count);
        Ok(Opened {
            file: file.map_err(failed)?,
            _space: space,
        })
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
        let table = &self.scan.table;
        while ahead.asked < ahead.numbers.len() && ahead.coming.len() < AHEAD {
            let next = ahead.numbers[ahead.asked];
            let shard = &table.shards[next];
            let Some(space) = self.files.space_now(shard.file.byte_size as usize) else {
                return;
            };
            let coming = self.bucket.ask(&table.descriptor, shard);
            ahead.coming.insert(next, (coming, space));
            ahead.asked += 1;
        }
    }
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
