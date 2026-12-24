//! Sorted or divided rows in temporary files, and putting sorted ones together.

use std::fs::File;
use std::io::{BufReader, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::SchemaRef;

use super::key::{By, Encoder, Keys};
use super::memory::{Disk, Held, Space};
use super::rows::{Rows, batch, batch_bytes, compact, held_bytes, joined, split};
use super::{BATCH, BATCH_BYTES, PIECE_BYTES};
use crate::{Error, Resource, Result};

/// The most runs that are read at once.
const OPEN: usize = 64;

/// A file without a name: the system deletes it when it is closed, even if the process is killed.
/// Where a name can't be taken from an open file, it is deleted when dropped.
struct TempFile {
    file: File,
    named: Option<PathBuf>,
    bytes: u64,
    /// Up to where the system was told to put it on the disk.
    sent: u64,
    disk: Arc<Disk>,
}

/// Bytes that a file sends to the disk at once, and how many it can be behind.
const SEND: u64 = 1 << 20;
const BEHIND: u64 = 8 << 20;

impl TempFile {
    fn new(disk: &Arc<Disk>) -> Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let number = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = disk
                .dir
                .join(format!("columnar-{}-{number}.arrow", std::process::id()));
            match File::options()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&path)
            {
                Ok(file) => {
                    let named = std::fs::remove_file(&path).is_err().then_some(path);
                    return Ok(Self {
                        file,
                        named,
                        bytes: 0,
                        sent: 0,
                        disk: Arc::clone(disk),
                    });
                }
                // Left by a dead process with the same number.
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Sends what was written to the disk, a piece at a time. The system would gather gigabytes first, and
    /// then whoever saves a small file on the same disk waits until they are written.
    fn send(&mut self) {
        #[cfg(target_os = "linux")]
        while self.bytes - self.sent >= SEND {
            use std::os::fd::AsRawFd;
            let file = self.file.as_raw_fd();
            // SAFETY: the file is open, and nothing of it is changed. When the system can't do it, it writes
            // when it wants, as without it.
            unsafe {
                libc::sync_file_range(
                    file,
                    self.sent as i64,
                    SEND as i64,
                    libc::SYNC_FILE_RANGE_WRITE,
                );
                if let Some(before) = self.sent.checked_sub(BEHIND) {
                    let done = libc::SYNC_FILE_RANGE_WAIT_BEFORE
                        | libc::SYNC_FILE_RANGE_WRITE
                        | libc::SYNC_FILE_RANGE_WAIT_AFTER;
                    libc::sync_file_range(file, before as i64, SEND as i64, done);
                }
            }
            self.sent += SEND;
        }
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        self.disk.give(self.bytes);
        if let Some(path) = &self.named {
            // Nothing can be done about it here, and the caller clears the directory.
            let _ = std::fs::remove_file(path);
        }
    }
}

pub(super) struct RunWriter {
    file: TempFile,
    ipc: StreamWriter<Vec<u8>>,
    size: usize,
    widest: usize,
}

impl RunWriter {
    pub fn new(schema: &SchemaRef, space: &Space) -> Result<Self> {
        Ok(Self {
            file: TempFile::new(&space.disk)?,
            ipc: StreamWriter::try_new(Vec::new(), schema)?,
            size: 0,
            widest: 0,
        })
    }

    pub fn write(&mut self, batch: RecordBatch) -> Result<()> {
        let mut parts = Vec::new();
        split(batch, BATCH, PIECE_BYTES, &mut parts);
        for part in parts {
            let bytes = batch_bytes(&part);
            self.size += bytes;
            self.widest = self.widest.max(bytes);
            self.ipc.write(&part)?;
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        let bytes = self.ipc.get_mut();
        self.file.disk.take(bytes.len() as u64)?;
        self.file.bytes += bytes.len() as u64;
        self.file.file.write_all(bytes).map_err(|error| {
            if error.kind() != std::io::ErrorKind::StorageFull {
                return error.into();
            }
            // Others write to the same disk, so there is less than the query was told.
            let needed = self.file.disk.used();
            Error::Resources {
                what: Resource::Disk,
                needed,
                had: needed.saturating_sub(bytes.len() as u64),
            }
        })?;
        self.file.send();
        // Many files are written in turn, so none keeps room for its next batch.
        *bytes = Vec::new();
        Ok(())
    }

    pub fn finish(mut self) -> Result<Run> {
        self.ipc.finish()?;
        self.flush()?;
        Ok(Run {
            size: self.size,
            widest: self.widest,
            level: 1,
            stored: Stored::Disk(Arc::new(self.file)),
        })
    }
}

/// Batches that can be read any number of times.
#[derive(Clone)]
pub(super) struct Run {
    /// Bytes of its values.
    pub size: usize,
    /// Bytes of the largest batch that is read from the disk. In memory, 0.
    widest: usize,
    /// How many times its rows were written. In memory, 0.
    level: usize,
    stored: Stored,
}

#[derive(Clone)]
enum Stored {
    Memory(Arc<Vec<RecordBatch>>),
    Disk(Arc<TempFile>),
}

impl Run {
    pub fn memory(batches: Vec<RecordBatch>) -> Self {
        let size = batches.iter().map(batch_bytes).sum();
        Self {
            size,
            widest: 0,
            level: 0,
            stored: Stored::Memory(Arc::new(batches)),
        }
    }

    pub fn read(&self) -> Result<RunReader> {
        Ok(match &self.stored {
            Stored::Memory(batches) => RunReader::Memory(Arc::clone(batches), 0),
            Stored::Disk(file) => {
                let from = BufReader::with_capacity(
                    4096,
                    FileReader {
                        file: Arc::clone(file),
                        at: 0,
                    },
                );
                RunReader::Disk(Box::new(StreamReader::try_new(from, None)?))
            }
        })
    }
}

pub(super) struct FileReader {
    file: Arc<TempFile>,
    at: u64,
}

impl Read for FileReader {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let read = self.file.file.read_at(out, self.at)?;
        self.at += read as u64;
        Ok(read)
    }
}

pub(super) enum RunReader {
    Memory(Arc<Vec<RecordBatch>>, usize),
    Disk(Box<StreamReader<BufReader<FileReader>>>),
}

impl Iterator for RunReader {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Memory(batches, at) => {
                *at += 1;
                batches.get(*at - 1).cloned().map(Ok)
            }
            Self::Disk(reader) => reader.next().map(|batch| batch.map_err(Error::from)),
        }
    }
}

/// Keeps batches to read them several times: in memory while it is granted, then on disk.
pub(super) struct Spool {
    schema: SchemaRef,
    held: Held,
    batches: Vec<RecordBatch>,
    space: Space,
    writer: Option<RunWriter>,
    /// Bytes of the batches that wait to be written together.
    waiting: usize,
}

impl Spool {
    pub fn new(schema: &SchemaRef, space: &Space) -> Self {
        Self {
            schema: Arc::clone(schema),
            held: space.hold(),
            batches: Vec::new(),
            space: space.clone(),
            writer: None,
            waiting: 0,
        }
    }

    pub fn push(&mut self, batch: RecordBatch) -> Result<()> {
        let batch = compact(batch)?;
        let bytes = held_bytes(&batch);
        if self.writer.is_none() {
            if self.held.add(bytes) {
                self.batches.push(batch);
                return Ok(());
            }
            let mut writer = RunWriter::new(&self.schema, &self.space)?;
            for batch in self.batches.drain(..) {
                writer.write(batch)?;
            }
            self.held.set(0);
            self.writer = Some(writer);
        }
        self.waiting += bytes;
        self.held.need(self.waiting)?;
        self.batches.push(batch);
        if self.waiting >= PIECE_BYTES / 2 {
            self.write()?;
        }
        Ok(())
    }

    /// Writes the small batches that waited as one.
    fn write(&mut self) -> Result<()> {
        if let Some(writer) = &mut self.writer
            && !self.batches.is_empty()
        {
            writer.write(joined(&self.schema, std::mem::take(&mut self.batches))?)?;
            self.waiting = 0;
            self.held.set(0);
        }
        Ok(())
    }

    /// The batches, and the memory they hold.
    pub fn finish(mut self) -> Result<(Run, Held)> {
        self.write()?;
        let run = match self.writer {
            Some(writer) => writer.finish()?,
            None => Run::memory(self.batches),
        };
        Ok((run, self.held))
    }
}

/// Keeps rows until they are read, in memory while it is granted and then on disk.
pub struct Keeper {
    spool: Spool,
    rows: u64,
}

impl Keeper {
    pub fn new(schema: &SchemaRef, space: &Space) -> Self {
        Self {
            spool: Spool::new(schema, space),
            rows: 0,
        }
    }

    pub fn push(&mut self, batch: RecordBatch) -> Result<()> {
        self.rows += batch.num_rows() as u64;
        self.spool.push(batch)
    }

    /// Whether none of it had to go to disk so far.
    pub fn in_memory(&self) -> bool {
        self.spool.writer.is_none()
    }

    pub fn finish(self) -> Result<Kept> {
        let (rows, schema) = (self.rows, Arc::clone(&self.spool.schema));
        let (run, held) = self.spool.finish()?;
        Ok(Kept {
            schema,
            rows,
            run,
            held: Arc::new(held),
        })
    }
}

/// Rows that can be read any number of times. The last clone gives back their memory or their file.
#[derive(Clone)]
pub struct Kept {
    schema: SchemaRef,
    rows: u64,
    run: Run,
    held: Arc<Held>,
}

impl Kept {
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// How many there are.
    pub fn count(&self) -> u64 {
        self.rows
    }

    /// Bytes of the values.
    pub fn bytes(&self) -> usize {
        self.run.size
    }

    /// The batches, when all of them are in memory.
    pub fn batches(&self) -> Option<&[RecordBatch]> {
        match &self.run.stored {
            Stored::Memory(batches) => Some(batches),
            Stored::Disk(_) => None,
        }
    }

    pub fn read(&self) -> Result<Rows> {
        let held = Arc::clone(&self.held);
        let batches = self.run.read()?.inspect(move |_| {
            let _until_the_end = &held;
        });
        Ok(Rows::new(Arc::clone(&self.schema), batches))
    }
}

/// One sorted stream of parts that `sort` left in this order.
pub fn merge(parts: Vec<Kept>, schema: &SchemaRef, by: &[By], space: &Space) -> Result<Rows> {
    let kinds: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect();
    let by = by.to_vec();
    let orders: Orders = Box::new(move || {
        let kind = |column: usize| &kinds[column];
        let all = (0..kinds.len()).map(By::asc);
        let ties = Encoder::new(kind, all)?.exact();
        Ok((Encoder::new(kind, by.iter().copied())?, Some(ties)))
    });
    let (same, space) = (Arc::clone(schema), space.clone());
    Ok(Rows::later(Arc::clone(schema), move || {
        let (runs, held): (Vec<_>, Vec<_>) =
            parts.into_iter().map(|part| (part.run, part.held)).unzip();
        let merge = Merge::new(&same, runs, &orders, &space)?;
        Ok(merge.inspect(move |_| {
            let _until_the_end = &held;
        }))
    }))
}

/// Rows picked from several arrays, gathered at once.
#[derive(Default)]
pub(super) struct Picks {
    pub arrays: Vec<ArrayRef>,
    pub rows: Vec<(usize, usize)>,
}

impl Picks {
    /// Adds the row of an array `times` times.
    pub fn push(&mut self, array: &ArrayRef, row: usize, times: usize) {
        if !self
            .arrays
            .last()
            .is_some_and(|last| Arc::ptr_eq(last, array))
        {
            self.arrays.push(Arc::clone(array));
        }
        self.rows
            .resize(self.rows.len() + times, (self.arrays.len() - 1, row));
    }

    pub fn take(&mut self, kind: &arrow_schema::DataType) -> Result<ArrayRef> {
        let made = gather(kind, &self.arrays, &self.rows);
        self.arrays.clear();
        self.rows.clear();
        made
    }
}

pub(super) fn gather(
    kind: &arrow_schema::DataType,
    arrays: &[ArrayRef],
    rows: &[(usize, usize)],
) -> Result<ArrayRef> {
    if rows.is_empty() {
        return Ok(arrow_array::new_empty_array(kind));
    }
    let arrays: Vec<&dyn arrow_array::Array> = arrays.iter().map(AsRef::as_ref).collect();
    Ok(arrow_select::interleave::interleave(&arrays, rows)?)
}

struct Head {
    reader: RunReader,
    /// Its batches are in memory anyway, and counted there.
    in_memory: bool,
    /// The place of its batch in `Merge::batches`.
    batch: usize,
    keys: Keys,
    /// Keys of all the columns, made when two rows are equal in the order.
    ties: Option<Keys>,
    row: usize,
    rows: usize,
}

/// One sorted stream from several sorted runs.
pub(super) struct Merge {
    schema: SchemaRef,
    by: Encoder,
    ties: Option<Encoder>,
    heads: Vec<Head>,
    /// Numbers of `heads`, with the first row at the root of a binary heap.
    heap: Vec<usize>,
    batches: Vec<RecordBatch>,
    bytes: usize,
    /// Bytes of the batches that were read from files.
    read: usize,
    /// Bytes of the keys under the heads.
    keys: usize,
    picked: Vec<(usize, usize)>,
    held: Held,
}

/// The order of a merge: its keys and, where equal rows have to be told apart, all columns.
pub(super) type Orders = Box<dyn Fn() -> Result<(Encoder, Option<Encoder>)> + Send>;

/// Adds a sorted run. Once there are many it puts them together, because each one is an open file.
pub(super) fn add(
    runs: &mut Vec<Run>,
    run: Run,
    schema: &SchemaRef,
    orders: &Orders,
    space: &Space,
) -> Result<()> {
    runs.push(run);
    loop {
        let level = runs.last().map_or(0, |run| run.level);
        let alike = runs.iter().rev().take_while(|run| run.level == level);
        let alike = alike.count();
        if level == 0 || alike < OPEN {
            return Ok(());
        }
        let some = runs.split_off(runs.len() - alike);
        let mut writer = RunWriter::new(schema, space)?;
        for batch in Merge::new(schema, some, orders, space)? {
            writer.write(batch?)?;
        }
        let mut run = writer.finish()?;
        run.level = level + 1;
        runs.push(run);
    }
}

impl Merge {
    /// Reads as many runs at once as memory allows, but at least 8, or 2 when they have large rows,
    /// writing larger ones first when there are more.
    pub fn new(
        schema: &SchemaRef,
        mut runs: Vec<Run>,
        orders: &Orders,
        space: &Space,
    ) -> Result<Self> {
        let mut held = space.hold();
        // A batch of each run with its keys.
        let widest = runs.iter().map(|run| run.widest).max().unwrap_or(0);
        let each = 2 * widest.max(PIECE_BYTES);
        let least = (16 * PIECE_BYTES / each).clamp(2, 8);
        let mut together = runs.len().clamp(least, OPEN);
        while !held.set(together * each) {
            if together == least {
                held.need(runs.len().min(least) * each)?;
                break;
            }
            together = (together / 2).max(least);
        }
        while runs.len() > together {
            // The last pass reads `together` runs, so the first ones take only what is too many.
            let some = (runs.len() - together + 1).min(together);
            let merged = Self::open(schema, runs.drain(..some), orders()?, space.hold())?;
            let mut writer = RunWriter::new(schema, space)?;
            for batch in merged {
                writer.write(batch?)?;
            }
            runs.push(writer.finish()?);
        }
        Self::open(schema, runs.drain(..), orders()?, held)
    }

    fn open(
        schema: &SchemaRef,
        runs: impl Iterator<Item = Run>,
        (by, ties): (Encoder, Option<Encoder>),
        held: Held,
    ) -> Result<Self> {
        let mut merge = Self {
            schema: Arc::clone(schema),
            by,
            ties,
            heads: Vec::new(),
            heap: Vec::new(),
            batches: Vec::new(),
            bytes: 0,
            read: 0,
            keys: 0,
            picked: Vec::new(),
            held,
        };
        for run in runs {
            let head = Head {
                in_memory: matches!(run.stored, Stored::Memory(_)),
                reader: run.read()?,
                batch: 0,
                keys: Keys::Numbers(Vec::new()),
                ties: None,
                row: 0,
                rows: 0,
            };
            merge.heads.push(head);
            if merge.load(merge.heads.len() - 1)? {
                merge.heap.push(merge.heads.len() - 1);
            }
        }
        for at in (0..merge.heap.len() / 2).rev() {
            merge.sift(at)?;
        }
        Ok(merge)
    }

    /// Reads the next batch of a run. False at its end.
    fn load(&mut self, head: usize) -> Result<bool> {
        let from = &mut self.heads[head];
        for batch in from.reader.by_ref() {
            let batch = batch?;
            if batch.num_rows() > 0 {
                let old = from.keys.size() + from.ties.as_ref().map_or(0, Keys::size);
                from.keys = self.by.encode(batch.columns(), batch.num_rows())?;
                from.ties = None;
                (from.row, from.rows) = (0, batch.num_rows());
                from.batch = self.batches.len();
                let bytes = batch_bytes(&batch);
                self.bytes += bytes;
                self.read += if from.in_memory { 0 } else { bytes };
                self.keys = self.keys + from.keys.size() - old;
                self.batches.push(batch);
                self.count()?;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Asks for what it has: the batches and keys under the heads, and the batch it makes of them.
    fn count(&mut self) -> Result<()> {
        let bytes = self.read + self.bytes.min(BATCH_BYTES) + self.keys;
        if bytes > self.held.bytes() {
            self.held.need(bytes)?;
        }
        Ok(())
    }

    fn before(&mut self, a: usize, b: usize) -> Result<bool> {
        let (x, y) = (&self.heads[a], &self.heads[b]);
        let mut order = x.keys.compare(x.row, &y.keys, y.row);
        if order.is_eq() && self.ties.is_some() {
            self.tie(a)?;
            self.tie(b)?;
            let (x, y) = (&self.heads[a], &self.heads[b]);
            if let (Some(p), Some(q)) = (&x.ties, &y.ties) {
                order = p.compare(x.row, q, y.row);
            }
        }
        Ok(order.then(a.cmp(&b)).is_lt())
    }

    /// Makes the keys of all the columns of the batch under a head.
    fn tie(&mut self, head: usize) -> Result<()> {
        let (Some(encoder), None) = (&self.ties, &self.heads[head].ties) else {
            return Ok(());
        };
        let batch = &self.batches[self.heads[head].batch];
        let keys = encoder.encode(batch.columns(), batch.num_rows())?;
        self.keys += keys.size();
        self.heads[head].ties = Some(keys);
        self.count()
    }

    fn sift(&mut self, mut at: usize) -> Result<()> {
        loop {
            let mut first = at;
            for child in [2 * at + 1, 2 * at + 2] {
                if child < self.heap.len() && self.before(self.heap[child], self.heap[first])? {
                    first = child;
                }
            }
            if first == at {
                return Ok(());
            }
            self.heap.swap(at, first);
            at = first;
        }
    }

    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        while let Some(&head) = self.heap.first() {
            let from = &mut self.heads[head];
            self.picked.push((from.batch, from.row));
            from.row += 1;
            if from.row == from.rows && !self.load(head)? {
                self.heap.swap_remove(0);
            }
            if !self.heap.is_empty() {
                self.sift(0)?;
            }
            if self.picked.len() == BATCH || self.bytes > BATCH_BYTES + 64 * PIECE_BYTES {
                break;
            }
        }
        if self.picked.is_empty() {
            return Ok(None);
        }
        let columns = (0..self.schema.fields().len())
            .map(|at| {
                let arrays: Vec<ArrayRef> = self
                    .batches
                    .iter()
                    .map(|batch| Arc::clone(batch.column(at)))
                    .collect();
                gather(self.schema.field(at).data_type(), &arrays, &self.picked)
            })
            .collect::<Result<Vec<_>>>()?;
        let made = batch(&self.schema, columns, self.picked.len())?;
        self.picked.clear();
        // Only the batch under each head is still needed.
        let mut kept = Vec::with_capacity(self.heap.len());
        for head in &self.heap {
            let head = &mut self.heads[*head];
            kept.push(self.batches[head.batch].clone());
            head.batch = kept.len() - 1;
        }
        self.bytes = kept.iter().map(batch_bytes).sum();
        let in_files = self.heap.iter().map(|head| &self.heads[*head]);
        let in_files = in_files.filter(|head| !head.in_memory);
        self.read = in_files.map(|head| batch_bytes(&kept[head.batch])).sum();
        self.batches = kept;
        Ok(Some(made))
    }
}

impl Iterator for Merge {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}
