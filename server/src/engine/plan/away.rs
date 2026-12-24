//! The first steps of a query on other workers, a few files at a time.
//!
//! What a total, a sort with a limit or a strict condition takes from a file is small next to the file.
//! [`Query::leaves`] finds those steps, any worker does them for some files with [`do_piece`], and the
//! query goes on with what they give as if it had read the files itself. A file that no other worker
//! did is read here, so the query never depends on the others.
use super::{
    Query, Site,
    budget::Files,
    crew::Task,
    internal,
    meter::Step,
    run::Runner,
    scan::{Table, chosen},
    steps, told,
    tree::{Node, Tree},
};
use crate::{
    protocol::{ErrorCode, Outcome, ProtocolError, TableDescriptor},
    scheduling::MemoryCharge,
    storage::IndexedShard,
};
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::{reader::StreamDecoder, writer::StreamWriter};
use arrow_schema::SchemaRef;
use nabedra_columnar::{Error, Resource, operators::Rows};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, Mutex, PoisonError, atomic::Ordering},
};
use uuid::Uuid;

/// Reading less than this takes less time than asking others.
const WORTH_BYTES: u64 = 48 << 20;
/// The least and the most bytes of the files that one job reads. A larger file is alone.
const PIECE_BYTES: (u64, u64) = (16 << 20, 256 << 20);
/// Set by a test, so that a small table is worth sending, in pieces of this many bytes.
#[cfg(feature = "test-hooks")]
fn test_piece_bytes() -> Option<u64> {
    std::env::var("NABEDRA_TEST_OLAP_PIECE_BYTES")
        .ok()?
        .parse()
        .ok()
}
#[cfg(not(feature = "test-hooks"))]
fn test_piece_bytes() -> Option<u64> {
    None
}
/// How much of the rows of a file others send, at most.
const STRICT: f64 = 0.5;
/// Rows of a query that looks at rows one by one. A longer result starts sooner when it is read here.
const FEW_ROWS: f64 = 100_000.0;

/// Steps that others can do for each file of a table.
pub(crate) struct Leaf {
    /// The number of the last of these steps, and of the one that reads.
    top: usize,
    scan: usize,
    pub table: Uuid,
    /// The files that can have rows, with their number in the table.
    pub files: Vec<(usize, IndexedShard)>,
    /// The steps as [`do_piece`] reads them.
    pub work: Arc<str>,
}

impl Leaf {
    /// The files in pieces that take about as long as each other, for this many workers at once.
    pub(crate) fn pieces(&self, workers: usize, most: usize) -> Vec<&[(usize, IndexedShard)]> {
        let bytes = |files: &[(usize, IndexedShard)]| -> u64 {
            files.iter().map(|(_, shard)| shard.file.byte_size).sum()
        };
        let (least, most_bytes) = test_piece_bytes().map_or(PIECE_BYTES, |bytes| (bytes, bytes));
        let wanted = (bytes(&self.files) / (2 * workers as u64)).clamp(least, most_bytes);
        let mut pieces = Vec::new();
        let (mut start, mut size) = (0, 0);
        for (at, (_, shard)) in self.files.iter().enumerate() {
            let own = shard.file.byte_size;
            if at > start && (size + own > wanted || at - start == most) {
                pieces.push(&self.files[start..at]);
                (start, size) = (at, 0);
            }
            size += own;
        }
        pieces.push(&self.files[start..]);
        pieces
    }
}

/// What one step did there.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Did {
    pub rows_in: u64,
    pub rows_out: u64,
    pub nanos: u64,
    pub waited: u64,
    pub files: u64,
    pub requests: u64,
    pub bytes: u64,
    /// The most memory it had.
    pub memory: u64,
    pub disk: u64,
}

/// What another worker gave for some files.
pub(crate) struct Arrived {
    pub batches: Vec<RecordBatch>,
    /// The rows of each file, when no step puts files together. All of them are with the first one
    /// otherwise.
    pub rows: Vec<u64>,
    pub memory: MemoryCharge,
    pub did: Vec<Did>,
}

/// The other workers, for a query that has some.
pub(crate) trait Others: Sync {
    /// What they give for the leaves of a query, or for some files of them.
    fn gather<'a>(
        &'a self,
        leaves: Vec<Leaf>,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Away, ProtocolError>> + Send + 'a>>;
}

/// What other workers gave.
#[derive(Default)]
pub(crate) struct Away {
    /// By the last step they did, the files and their rows.
    given: ByStep,
    /// The files that a step doesn't need to read.
    read: BTreeMap<usize, BTreeSet<usize>>,
}

impl Away {
    pub(super) fn is_empty(&self) -> bool {
        self.given.is_empty()
    }

    /// `files` are the numbers of the files it is for.
    pub(crate) fn put(&mut self, leaf: &Leaf, files: &[usize], arrived: Arrived) {
        self.read.entry(leaf.scan).or_default().extend(files);
        let given = self.given.entry(leaf.top).or_default();
        given.push((files.to_vec(), arrived));
    }
}

/// What came for each step, with the numbers of the files it is for.
type ByStep = BTreeMap<usize, Vec<(Vec<usize>, Arrived)>>;

/// The same for the runner, which takes the rows of each step once.
#[derive(Default)]
pub(super) struct Given {
    rows: Mutex<ByStep>,
    read: BTreeMap<usize, BTreeSet<usize>>,
}

impl Given {
    pub fn new(away: Away, steps: &[Arc<Step>]) -> Self {
        for (top, files) in &away.given {
            for (_, arrived) in files {
                for (step, did) in steps[*top..].iter().zip(&arrived.did) {
                    for (total, more) in [
                        (&step.seen.rows_in, did.rows_in),
                        (&step.seen.rows_out, did.rows_out),
                        (&step.seen.nanos, did.nanos),
                        (&step.seen.waited, did.waited),
                        (&step.seen.files, did.files),
                        (&step.seen.requests, did.requests),
                        (&step.seen.bytes, did.bytes),
                        (&step.seen.away, did.disk),
                    ] {
                        total.fetch_add(more, Ordering::Relaxed);
                    }
                    step.space.memory.saw(did.memory);
                }
            }
        }
        Self {
            rows: Mutex::new(away.given),
            read: away.read,
        }
    }

    /// The rows for the files of a step, which have to be of this kind.
    pub fn take(&self, step: usize, schema: &SchemaRef) -> Vec<(usize, Task<Rows>)> {
        let mut rows = self.rows.lock().unwrap_or_else(PoisonError::into_inner);
        rows.remove(&step)
            .unwrap_or_default()
            .into_iter()
            .flat_map(|(files, arrived)| each_file(files, arrived))
            .map(|(file, batches, memory)| {
                let schema = Arc::clone(schema);
                let task = Box::new(move || {
                    if batches.iter().any(|batch| *batch.schema_ref() != schema) {
                        return Err(Error::Type("another worker gave other columns".into()));
                    }
                    let mut batches = batches.into_iter();
                    Ok(Rows::new(
                        schema,
                        std::iter::from_fn(move || {
                            let _memory = &memory;
                            batches.next().map(Ok)
                        }),
                    ))
                }) as Task<Rows>;
                (file, task)
            })
            .collect()
    }

    pub fn has(&self, step: usize) -> bool {
        self.rows
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&step)
    }

    pub fn is_read(&self, scan: usize, file: usize) -> bool {
        self.read
            .get(&scan)
            .is_some_and(|files| files.contains(&file))
    }
}

type OfFile = (usize, Vec<RecordBatch>, Arc<MemoryCharge>);

fn each_file(files: Vec<usize>, arrived: Arrived) -> Vec<OfFile> {
    let memory = Arc::new(arrived.memory);
    let mut batches = VecDeque::from(arrived.batches);
    let mut found = Vec::new();
    for (file, mut rows) in files.into_iter().zip(arrived.rows) {
        let mut own = Vec::new();
        while rows > 0 {
            let Some(batch) = batches.pop_front() else {
                break;
            };
            let some = rows.min(batch.num_rows() as u64) as usize;
            own.push(batch.slice(0, some));
            if some < batch.num_rows() {
                batches.push_front(batch.slice(some, batch.num_rows() - some));
            }
            rows -= some as u64;
        }
        found.push((file, own, Arc::clone(&memory)));
    }
    found
}

impl Query {
    /// The steps that are worth doing on other workers.
    pub(crate) fn leaves(&self) -> Vec<Leaf> {
        let mut leaves = Vec::new();
        self.find(&self.tree, 0, &mut leaves);
        leaves
    }

    fn find(&self, tree: &Tree, at: usize, leaves: &mut Vec<Leaf>) {
        match &tree.node {
            Node::Total { from, .. }
            | Node::Sort {
                from,
                limit: Some(_),
                ..
            } if from.row_by_row() => return leaves.extend(self.leaf(tree, at)),
            // It stops reading as soon as it has its rows.
            Node::Limit { from, per, .. } if per.is_empty() && from.row_by_row() => return,
            _ if tree.row_by_row() => {
                let (rows, all) = (self.sizes.rows(tree, false), self.sizes.rows(tree, true));
                if rows <= all * STRICT && (at > 0 || rows <= FEW_ROWS) {
                    leaves.extend(self.leaf(tree, at));
                }
                return;
            }
            _ => {}
        }
        let mut below = at + 1;
        for from in tree.inputs() {
            self.find(from, below, leaves);
            below += from.size();
        }
    }

    fn leaf(&self, tree: &Tree, top: usize) -> Option<Leaf> {
        let (mut from, mut scan) = (tree, top);
        while let Some(input) = from.inputs().pop() {
            (from, scan) = (input, scan + 1);
        }
        let Node::Scan {
            table, read, all, ..
        } = &from.node
        else {
            return None;
        };
        let files = &self.tables.0[table];
        if files.part.is_some() || files.outside.is_some() {
            return None;
        }
        let every = files.columns();
        let columns: Vec<_> = read.iter().map(|at| every[*at].clone()).collect();
        let numbers = chosen(files, read, &columns, all);
        let bytes: u64 = numbers
            .iter()
            .map(|number| files.shards[*number].file.byte_size)
            .sum();
        let worth = test_piece_bytes().map_or(WORTH_BYTES, |_| 0);
        if numbers.len() < 2 || bytes < worth {
            return None;
        }
        let work = serde_json::to_string(tree).ok()?;
        // Very deep expressions can be written and not read. They are calculated here.
        serde_json::from_str::<Tree>(&work).ok()?;
        Some(Leaf {
            top,
            scan,
            table: *table,
            files: numbers
                .into_iter()
                .map(|number| (number, files.shards[number].clone()))
                .collect(),
            work: work.into(),
        })
    }
}

/// What a worker did for a file of another one's query.
pub(crate) struct Done {
    /// The rows as an Arrow stream.
    pub bytes: Vec<u8>,
    /// As in [`Arrived`].
    pub rows: Vec<u64>,
    pub did: Vec<Did>,
}

/// Does the steps of a [`Leaf`] for some files of a table.
pub(crate) fn do_piece(
    table: &TableDescriptor,
    files: Vec<IndexedShard>,
    work: &str,
    site: &Site,
) -> Result<Done, ProtocolError> {
    let tree: Tree = serde_json::from_str(work).map_err(|error| internal(&error))?;
    let crew = site.crew();
    let budget = site.budget(&crew);
    let disk = site.temp.disk()?;
    let steps = steps(&tree, vec![Default::default(); tree.size()], &budget, &disk);
    let mut rows = vec![0; files.len()];
    let table = Table {
        descriptor: Arc::new(table.clone()),
        shards: Arc::new(files),
        part: None,
        outside: None,
    };
    let runner = Runner {
        crew,
        files: Files::new(Arc::clone(&budget)),
        bucket: Arc::clone(&site.bucket),
        tables: Arc::new(BTreeMap::from([(table.descriptor.id, table)])),
        stop: site.stop.clone(),
        steps: steps.clone(),
        given: Given::default(),
    };
    let written: nabedra_columnar::Result<_> = (|| {
        let (schema, all) = runner.piece(&tree)?;
        let mut held = steps[0].space.space.hold();
        let mut writer = StreamWriter::try_new(Vec::new(), &schema)?;
        for batch in all {
            let (file, batch) = batch?;
            rows[file as usize] += batch.num_rows() as u64;
            writer.write(&batch)?;
            // Its reader takes as much again, and both have what a task has.
            let (had, needed) = (site.granted / 3, writer.get_ref().len() as u64);
            if needed > had {
                let what = Resource::Memory;
                return Err(Error::Resources { what, needed, had });
            }
            held.need(writer.get_ref().capacity())?;
        }
        Ok(writer.into_inner()?)
    })();
    let bytes = written.map_err(told)?;
    let did = steps
        .iter()
        .map(|step| Did {
            rows_in: step.seen.rows_in.load(Ordering::Relaxed),
            rows_out: step.seen.rows_out.load(Ordering::Relaxed),
            nanos: step.seen.nanos.load(Ordering::Relaxed),
            waited: step.seen.waited.load(Ordering::Relaxed),
            files: step.seen.files.load(Ordering::Relaxed),
            requests: step.seen.requests.load(Ordering::Relaxed),
            bytes: step.seen.bytes.load(Ordering::Relaxed),
            memory: step.space.memory.peak(),
            disk: step.space.disk.written(),
        })
        .collect();
    Ok(Done { bytes, rows, did })
}

/// The batches of an Arrow stream that another worker wrote. They keep `bytes`, and little more.
pub(crate) fn read_piece(bytes: Vec<u8>, rows: u64) -> Result<Vec<RecordBatch>, ProtocolError> {
    let wrong = || {
        ProtocolError::new(
            ErrorCode::InternalError,
            "another worker gave rows that can't be read",
            Outcome::NotApplied,
        )
    };
    let mut bytes = Buffer::from_vec(bytes);
    let mut decoder = StreamDecoder::new();
    let mut batches = Vec::new();
    while !bytes.is_empty() {
        if let Some(batch) = decoder.decode(&mut bytes).map_err(|_| wrong())? {
            batches.push(batch);
        }
    }
    decoder.finish().map_err(|_| wrong())?;
    let count: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if count as u64 != rows {
        return Err(wrong());
    }
    Ok(batches)
}
