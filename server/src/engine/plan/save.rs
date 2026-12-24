//! The rows of a query as files of a table, which never pass through a client.
//!
//! [`Asked::store`] runs the query as a job of the pool. Rows that need no other table to be there go to
//! files as they come. Rows that have to meet those of a table with a key are kept in their order, and
//! [`Sorted::meet`] writes them together with the files they touch, as often as the table changes.
use super::{
    Asked, Query, Running, Site, Store, Tables,
    budget::{Budget, StepSpace},
    checked,
    expression::{cast, column},
    tree::{self, Node, Tree},
};
use crate::{
    columns,
    engine::{Equal, Merged, export::file_name, files::Folder},
    partition_size::PartitionSize,
    protocol::{ErrorCode, Outcome, ProtocolError, TableDescriptor},
    snapshot::{self, ColumnFile, EncodedPartition, FileWriter},
    storage::{
        IndexedShard, KeyRange, ObjectHash, ObjectKey, ObjectStore, PartitionFile, Storage,
        StorageError, WriteCondition,
    },
    worker_pool::{WorkerPool, WorkerRuntime},
};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use bytes::Bytes;
use nabedra_columnar::operators::{By, Keeper, Kept, Memory};
use nabedra_protocol::{check::Column, plan::Plan};
use std::{
    cmp::Ordering,
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{self, AtomicU32},
    },
};
use uuid::Uuid;

/// What a file is written in besides itself: the batches that wait for it.
const WORKING_BYTES: usize = 16 << 20;
/// Files are at least this large when there are more rows, however little memory there is.
const LEAST_BYTES: usize = 4 << 20;
/// Files that go to the bucket while the next one is made.
const UPLOADS: usize = 2;
/// How often a file is sent when the bucket doesn't answer.
const PUT_ATTEMPTS: u32 = 5;

/// How the rows of a query fit a table.
#[derive(Clone)]
pub(crate) struct Fit {
    pub table: Arc<TableDescriptor>,
    /// Which column of the query each one of the table is. One without is empty in every row.
    pub from: Vec<Option<usize>>,
}

impl Fit {
    /// The columns by their names. Those of the table that the query lacks have to accept empty values.
    pub(crate) fn new(
        table: Arc<TableDescriptor>,
        columns: &[Column],
    ) -> Result<Self, ProtocolError> {
        for one in columns {
            let Some(ty) = table.schema.get(&one.name) else {
                return Err(columns::invalid(format!(
                    "table \"{}\" has no column \"{}\". It has: {}",
                    table.name,
                    one.name,
                    names(table.schema.keys())
                )));
            };
            if !holds(ty, &one.ty) {
                return Err(columns::invalid(format!(
                    "column \"{}\" is {} in the table and {} in the query",
                    one.name, ty, one.ty
                )));
            }
        }
        let from = table
            .schema
            .keys()
            .map(|name| {
                let found = columns.iter().position(|one| one.name == *name);
                if found.is_none() && !table.is_nullable(name) {
                    return Err(columns::invalid(format!(
                        "the query has no column \"{name}\", which can't be empty in table \"{}\"",
                        table.name
                    )));
                }
                Ok(found)
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { table, from })
    }

    fn key(&self) -> Option<usize> {
        let place = self.table.schema.position(&self.table.key)?;
        self.from[place]
    }
}

fn names<'a>(names: impl Iterator<Item = &'a String>) -> String {
    names.map(String::as_str).collect::<Vec<_>>().join(", ")
}

/// Whether a column of the first type can have every value of the second.
fn holds(wide: &crate::protocol::ColumnType, ty: &crate::protocol::ColumnType) -> bool {
    use crate::protocol::ColumnType as T;
    let bits = |ty: &T| match ty {
        T::Int8 => Some(8),
        T::Int16 => Some(16),
        T::Int32 => Some(32),
        T::Int64 => Some(64),
        _ => None,
    };
    match (wide, ty) {
        (wide, ty) if wide == ty => true,
        (T::Float64, T::Float32) => true,
        (
            T::Decimal { digits, scale },
            T::Decimal {
                digits: d,
                scale: s,
            },
        ) => scale >= s && digits - scale >= d - s,
        (wide, ty) => matches!((bits(wide), bits(ty)), (Some(wide), Some(ty)) if wide >= ty),
    }
}

impl Query {
    /// What a plan gives, before it is decided where its rows go.
    pub(crate) fn columns_of(plan: &Plan, tables: &Tables) -> Result<Vec<Column>, ProtocolError> {
        Ok(checked(plan, tables)?.result().to_vec())
    }

    /// The same query with its columns in the types of the table, and its rows in the order of the key.
    fn for_table(plan: &Plan, tables: &Tables, fit: &Fit) -> Result<Self, ProtocolError> {
        let mut tree = tree::grow(&checked(plan, tables)?);
        let ty = |at: usize| {
            let place = fit.from.iter().position(|from| *from == Some(at));
            let place = place.expect("every column of the query is in the table");
            let ty = fit.table.schema.values().nth(place);
            ty.expect("a column of the table").clone()
        };
        if (0..tree.columns.len()).any(|at| ty(at) != tree.columns[at].ty) {
            let columns = tree.columns.iter().enumerate().map(|(at, one)| {
                let ty = ty(at);
                let expr = cast(column(at, one), &ty);
                (expr, Column { ty, ..one.clone() })
            });
            tree = {
                let columns = columns.collect();
                tree.project(columns)
            };
        }
        if let Some(key) = fit.key() {
            tree = Tree {
                columns: tree.columns.clone(),
                node: Node::Sort {
                    from: Box::new(tree),
                    by: vec![By::asc(key)],
                    limit: None,
                },
            };
        }
        let columns = tree.columns.clone();
        Ok(Self::of(tree, columns, tables))
    }
}

/// The files of a result, or its rows until the files of the table are known.
pub(crate) enum Made {
    Files {
        shards: Vec<IndexedShard>,
        rows: u64,
    },
    Sorted {
        rows: u64,
        /// Nothing while they are being written.
        sorted: Option<Sorted>,
    },
}

impl Made {
    pub(crate) fn rows(&self) -> u64 {
        match self {
            Self::Files { rows, .. } | Self::Sorted { rows, .. } => *rows,
        }
    }
}

/// Rows in the order of the key, each key once.
pub(crate) struct Sorted {
    fit: Fit,
    kept: Kept,
    /// Holds the memory and the disk of the rows.
    running: Running,
}

/// Where new files go.
#[derive(Clone)]
pub(crate) struct To {
    pub target: PartitionSize,
    /// The name of the files in the bucket.
    pub commit: Uuid,
    pub ordinal: Arc<AtomicU32>,
    /// Where files that other systems read go. All others go to the table.
    pub folder: Option<Arc<Folder>>,
}

impl<S> Asked<'_, S> {
    pub(crate) fn columns(&self) -> Result<Vec<Column>, ProtocolError> {
        Query::columns_of(self.plan.plan(), &self.tables)
    }

    /// Runs the query and writes its rows. With `meets`, they are kept for [`Sorted::meet`].
    pub(crate) async fn store<B: ObjectStore + 'static>(
        &self,
        fit: Fit,
        meets: bool,
        to: To,
    ) -> Result<Made, ProtocolError>
    where
        S: Store<B>,
    {
        match self.store_once(fit.clone(), meets, to.clone()).await {
            Err(_) if self.tables.again() => self.store_once(fit, meets, to).await,
            done => done,
        }
    }

    async fn store_once<B: ObjectStore + 'static>(
        &self,
        fit: Fit,
        meets: bool,
        to: To,
    ) -> Result<Made, ProtocolError>
    where
        S: Store<B>,
    {
        let query = Query::for_table(self.plan.plan(), &self.tables, &fit)?;
        let away = self.gather(&query).await?;
        let (store, handle) = (self.store.clone(), tokio::runtime::Handle::current());
        self.job(Vec::new(), move |site| {
            let mut running = query.start_in_order(site, away)?;
            if meets {
                let kept = keep(&mut running, &fit, &site.pool)?;
                running.outlive_job()?;
                return Ok(Made::Sorted {
                    rows: kept.count(),
                    sorted: Some(Sorted { fit, kept, running }),
                });
            }
            let budget = Arc::clone(&running.budget);
            let mut sender = Sender::new(&store, handle, fit.table.id, to, &budget, 0)?;
            let (every, target) = (
                KeyRange {
                    lower: None,
                    upper: None,
                },
                sender.target,
            );
            let mut rows = 0;
            let plain = sender.to.folder.is_some();
            let emit = |part| sender.send(part);
            let mut writer = match plain {
                true => FileWriter::plain(&fit.table, every, target, emit),
                false => FileWriter::new(&fit.table, every, target, emit),
            };
            for batch in checked_rows(&mut running, &fit) {
                let batch = batch?;
                rows += batch.num_rows() as u64;
                writer.push(&batch)?;
            }
            writer.finish()?;
            let shards = sender.finish()?;
            Ok(Made::Files { shards, rows })
        })
        .await
    }
}

impl Query {
    /// As `start`. A query that looks at rows one by one gives them as they come, so that one of any
    /// size needs no disk.
    fn start_in_order(&self, site: &Site, away: super::Away) -> Result<Running, ProtocolError> {
        let by_file = self.row_by_row();
        self.run(site, &self.tables, away, by_file)
    }
}

/// The rows of a query as the table has them. Says what is wrong with one that doesn't fit.
fn checked_rows<'a>(
    running: &'a mut Running,
    fit: &'a Fit,
) -> impl Iterator<Item = Result<RecordBatch, ProtocolError>> + 'a {
    let schema = Arc::new(columns::table_schema(&fit.table));
    let mut last: Option<RecordBatch> = None;
    let mut ended = false;
    std::iter::from_fn(move || {
        if ended {
            return None;
        }
        let batch = running.next().and_then(|batch| {
            let Some((_, batch)) = batch else {
                return Ok(None);
            };
            let rows = batch.num_rows();
            let columns: Vec<ArrayRef> = fit
                .from
                .iter()
                .zip(schema.fields())
                .map(|(from, field)| match from {
                    Some(at) if !field.is_nullable() && batch.column(*at).null_count() != 0 => {
                        Err(columns::invalid(format!(
                            "column \"{}\" is empty in a row, and table \"{}\" doesn't take that",
                            field.name(),
                            fit.table.name
                        )))
                    }
                    Some(at) => Ok(Arc::clone(batch.column(*at))),
                    None => Ok(new_null_array(field.data_type(), rows)),
                })
                .collect::<Result<_, _>>()?;
            let options = RecordBatchOptions::new().with_row_count(Some(rows));
            let batch = RecordBatch::try_new_with_options(Arc::clone(&schema), columns, &options)
                .map_err(|error| super::internal(&error))?;
            if fit.table.is_keyed() && rows > 0 {
                check_keys(&fit.table, last.as_ref(), &batch)?;
                last = Some(batch.slice(rows - 1, 1));
            }
            Ok(Some(batch))
        });
        ended = !matches!(batch, Ok(Some(_)));
        batch.transpose()
    })
}

/// Every key once, in rows that are sorted by it.
fn check_keys(
    table: &TableDescriptor,
    last: Option<&RecordBatch>,
    batch: &RecordBatch,
) -> Result<(), ProtocolError> {
    let twice = |at: usize| {
        let key = match snapshot::batch_key(table, batch, at) {
            crate::protocol::Key::Int64(key) => key.to_string(),
            crate::protocol::Key::Utf8(key) => {
                format!("\"{}\"", nabedra_protocol::types::shorten(&key))
            }
        };
        ProtocolError::new(
            ErrorCode::Conflict,
            format!(
                "two rows of the result have the key {key}, and \"{}\" identifies the rows of table \
                 \"{}\"",
                table.key, table.name
            ),
            Outcome::NotApplied,
        )
    };
    if let Some(last) = last
        && snapshot::compare_keys(table, last, 0, batch, 0) != Ordering::Less
    {
        return Err(twice(0));
    }
    match snapshot::equal_neighbors(table, batch) {
        Some(at) => Err(twice(at)),
        None => Ok(()),
    }
}

/// They stay after the job that ran the query, so their memory is asked of the worker beside that job's,
/// and without any they go to the disk.
fn keep(running: &mut Running, fit: &Fit, pool: &WorkerPool) -> Result<Kept, ProtocolError> {
    let schema = Arc::new(columns::table_schema(&fit.table));
    let budget = Budget::of_job(pool, 0, pool.resources().max_threads);
    let (space, temp) = (
        StepSpace::new(&budget, &running.disk),
        Arc::clone(&running.temp),
    );
    let mut keeper = Keeper::new(&schema, &space.space);
    for batch in checked_rows(running, fit) {
        let kept = keeper.push(batch?);
        kept.map_err(|error| super::told(error, &temp))?;
    }
    keeper.finish().map_err(|error| super::told(error, &temp))
}

/// Writes files and sends them to the bucket while the next ones are made.
struct Sender<B, S> {
    store: S,
    table: Uuid,
    to: To,
    /// The size of a file that there is memory for.
    target: usize,
    runtime: tokio::runtime::Handle,
    going: VecDeque<std::sync::mpsc::Receiver<Result<IndexedShard, ProtocolError>>>,
    sent: Vec<IndexedShard>,
    budget: Arc<Budget>,
    held: usize,
    backend: std::marker::PhantomData<fn() -> B>,
}

impl<B: ObjectStore + 'static, S: Store<B>> Sender<B, S> {
    /// `taken` is what else is in memory at the same time.
    fn new(
        store: &S,
        runtime: tokio::runtime::Handle,
        table: Uuid,
        to: To,
        budget: &Arc<Budget>,
        taken: usize,
    ) -> Result<Self, ProtocolError> {
        let mut target = to.target.bytes();
        let held = loop {
            // A file is made in twice its size.
            let bytes = (2 + UPLOADS) * target + WORKING_BYTES + taken;
            if budget.grow(bytes) {
                break bytes;
            }
            if target <= LEAST_BYTES {
                return Err(ProtocolError::new(
                    ErrorCode::Overloaded,
                    "the worker has no memory to write files now",
                    Outcome::NotApplied,
                ));
            }
            target = (target / 2).max(LEAST_BYTES);
        };
        Ok(Self {
            store: store.clone(),
            table,
            to,
            target,
            runtime,
            going: VecDeque::new(),
            sent: Vec::new(),
            budget: Arc::clone(budget),
            held,
            backend: std::marker::PhantomData,
        })
    }

    fn send(&mut self, part: EncodedPartition) -> Result<(), ProtocolError> {
        let ordinal = self
            .to
            .ordinal
            .fetch_update(atomic::Ordering::Relaxed, atomic::Ordering::Relaxed, |n| {
                n.checked_add(1)
            })
            .map_err(|_| too_many_files())?;
        while self.going.len() >= UPLOADS {
            self.receive()?;
        }
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let (store, table, to) = (self.store.clone(), self.table, self.to.clone());
        let work = async move {
            let sent = match to.folder {
                Some(folder) => put_plain(&folder, file_name(to.commit, ordinal), part).await,
                None => {
                    let key = ObjectKey::partition(table, to.commit, ordinal);
                    put_file(store.storage(), key, part).await
                }
            };
            let _ = sender.send(sent);
        };
        #[cfg(feature = "sim")]
        if nabedra_rt::sim::world().is_some() {
            nabedra_rt::task::block_on_inline(work);
            self.going.push_back(receiver);
            return Ok(());
        }
        nabedra_rt::task::spawn_on(&self.runtime, work);
        self.going.push_back(receiver);
        Ok(())
    }

    fn receive(&mut self) -> Result<(), ProtocolError> {
        if let Some(next) = self.going.pop_front() {
            let shard = next
                .recv()
                .map_err(|_| super::internal(&"a file was not sent"))?;
            self.sent.push(shard?);
        }
        Ok(())
    }

    /// How many files there are so far.
    fn count(&self) -> usize {
        self.sent.len() + self.going.len()
    }

    /// All files in their order, once the bucket has them.
    fn finish(mut self) -> Result<Vec<IndexedShard>, ProtocolError> {
        while !self.going.is_empty() {
            self.receive()?;
        }
        Ok(std::mem::take(&mut self.sent))
    }
}

impl<B, S> Drop for Sender<B, S> {
    fn drop(&mut self) {
        self.budget.shrink(self.held);
    }
}

fn too_many_files() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::LimitExceeded,
        "the result has too many files",
        Outcome::NotApplied,
    )
}

/// A file of an export, whose place is only its name.
async fn put_plain(
    folder: &Folder,
    name: String,
    part: EncodedPartition,
) -> Result<IndexedShard, ProtocolError> {
    let shard = IndexedShard {
        file: PartitionFile {
            object: name.as_str().into(),
            range: part.range,
            row_count: part.row_count,
            byte_size: part.bytes.len() as u64,
            payload_bytes: part.payload_bytes,
        },
        object_sha256: ObjectHash::digest(&part.bytes),
    };
    // Nobody else uses the name, so a file that is there is this one.
    folder.create(&name, part.bytes.into()).await?;
    Ok(shard)
}

/// A file with a name of its own, so sending it again changes nothing.
pub(crate) async fn put_file<B: ObjectStore>(
    storage: &Storage<B>,
    key: ObjectKey,
    part: EncodedPartition,
) -> Result<IndexedShard, ProtocolError> {
    let shard = IndexedShard {
        file: PartitionFile {
            object: key.as_str().into(),
            range: part.range,
            row_count: part.row_count,
            byte_size: part.bytes.len() as u64,
            payload_bytes: part.payload_bytes,
        },
        object_sha256: ObjectHash::digest(&part.bytes),
    };
    let mut unsure = false;
    for attempt in 1..=PUT_ATTEMPTS {
        match storage
            .put(&key, part.bytes.clone(), WriteCondition::Create)
            .await
        {
            Ok(_) => return Ok(shard),
            // Nobody else writes this name, so an earlier try has done it.
            Err(StorageError::Conflict) if unsure => return Ok(shard),
            Err(StorageError::Ambiguous | StorageError::Unavailable) if attempt < PUT_ATTEMPTS => {
                unsure = true;
                nabedra_rt::time::sleep(crate::storage::cas_retry_delay(attempt)).await;
            }
            Err(error) => return Err(crate::engine::storage_failure(error)),
        }
    }
    unreachable!("the last attempt gives its error")
}

/// Rows that are taken up to a key.
struct Ahead<'a, I> {
    table: &'a TableDescriptor,
    rows: I,
    now: Option<(RecordBatch, usize)>,
}

impl<I: Iterator<Item = Result<RecordBatch, ProtocolError>>> Ahead<'_, I> {
    fn key(&mut self) -> Result<Option<crate::protocol::Key>, ProtocolError> {
        while self
            .now
            .as_ref()
            .is_none_or(|(batch, at)| *at == batch.num_rows())
        {
            match self.rows.next().transpose()? {
                Some(batch) => self.now = Some((batch, 0)),
                None => return Ok(None),
            }
        }
        let (batch, at) = self.now.as_ref().expect("filled above");
        Ok(Some(snapshot::batch_key(self.table, batch, *at)))
    }

    /// The next rows whose keys are smaller, if there are any.
    fn below(
        &mut self,
        upper: Option<&crate::protocol::Key>,
    ) -> Option<Result<RecordBatch, ProtocolError>> {
        match self.key() {
            Ok(None) => return None,
            Ok(Some(_)) => {}
            Err(error) => return Some(Err(error)),
        }
        let (batch, at) = self.now.as_mut().expect("it has a row");
        let end = upper.map_or(batch.num_rows(), |upper| {
            snapshot::first_from(self.table, batch, *at, upper)
        });
        let some = batch.slice(*at, end - *at);
        *at = end;
        (some.num_rows() != 0).then_some(Ok(some))
    }
}

/// Files that take the place of those of a range of keys.
pub(crate) struct Change {
    pub span: KeyRange,
    pub files: Vec<IndexedShard>,
}

impl Sorted {
    /// Writes the rows together with those of the files whose keys they are between. They are given back
    /// also when that fails.
    pub(crate) async fn meet<B: ObjectStore + 'static, S: Store<B>>(
        self,
        store: &S,
        pool: &WorkerPool,
        shards: Vec<IndexedShard>,
        equal: Equal,
        to: To,
    ) -> Result<(Self, Result<Vec<Change>, ProtocolError>), ProtocolError> {
        let (request, bytes) = (pool.request_id(), pool.resources().task_memory_limit_bytes);
        let (store, handle) = (store.clone(), tokio::runtime::Handle::current());
        // The rows have memory of their own, so the files are written in that of this job.
        let budget = Budget::of_job(pool, bytes, pool.resources().max_threads);
        pool.submit_request(request, 1, bytes, move |_, runtime| {
            let changes = self.write(&store, runtime, handle, &budget, &shards, equal, to);
            Ok((self, changes))
        })
        .await?
        .receive()
        .await
    }

    #[allow(clippy::too_many_arguments)]
    fn write<B: ObjectStore + 'static, S: Store<B>>(
        &self,
        store: &S,
        runtime: &WorkerRuntime,
        handle: tokio::runtime::Handle,
        budget: &Arc<Budget>,
        shards: &[IndexedShard],
        equal: Equal,
        to: To,
    ) -> Result<Vec<Change>, ProtocolError> {
        let table = &*self.fit.table;
        let told = |error| super::told(error, &self.running.temp);
        let largest = shards.iter().map(|shard| shard.file.byte_size).max();
        let taken = largest.unwrap_or(0) as usize;
        let mut sender = Sender::new(store, handle, table.id, to, budget, taken)?;
        let mut new = Ahead {
            table,
            rows: self.kept.read().map_err(told)?.map(|one| one.map_err(told)),
            now: None,
        };
        let every: Vec<usize> = (0..table.schema.len()).collect();
        let mut changes: Vec<(KeyRange, usize)> = Vec::new();
        let mut at = 0;
        while let Some(key) = new.key()? {
            if shards.is_empty() {
                let range = KeyRange {
                    lower: None,
                    upper: None,
                };
                let target = sender.target;
                let mut writer =
                    FileWriter::new(table, range.clone(), target, |part| sender.send(part));
                while let Some(batch) = new.below(None) {
                    writer.push(&batch?)?;
                }
                writer.finish()?;
                changes.push((range, sender.count()));
                break;
            }
            let before = |shard: &IndexedShard, key: &crate::protocol::Key| {
                shard
                    .file
                    .range
                    .upper
                    .as_ref()
                    .is_some_and(|upper| upper <= key)
            };
            at += shards[at..].partition_point(|shard| before(shard, &key));
            let start = at;
            let range = KeyRange {
                lower: shards[at].file.range.lower.clone(),
                upper: None,
            };
            let target = sender.target;
            let mut writer = FileWriter::new(table, range, target, |part| sender.send(part));
            loop {
                let shard = &shards[at];
                let upper = shard.file.range.upper.clone();
                let key = ObjectKey::parse_partition(&shard.file.object, table.id)
                    .map_err(crate::engine::storage_failure)?;
                let size = shard.file.byte_size as usize;
                let bytes = runtime
                    .block_on(store.storage().read(&key, size))
                    .map_err(crate::engine::storage_failure)?
                    .bytes;
                shard
                    .verify_bytes(&bytes)
                    .map_err(|_| super::scan::unreadable())?;
                let old = ColumnFile::open(table, Bytes::from(bytes), shard.file.row_count)?;
                let rows = old.rows();
                let old = old.batches(table, &every, std::slice::from_ref(&(0..rows)))?;
                let some = std::iter::from_fn(|| new.below(upper.as_ref()));
                for batch in Merged::new(table, old, some, equal, None) {
                    self.running.stop.check().map_err(told)?;
                    writer.push(&batch?)?;
                }
                at += 1;
                let more = match new.key()? {
                    Some(key) => at < shards.len() && !before(&shards[at], &key),
                    None => false,
                };
                if !more {
                    break;
                }
            }
            let upper = shards[at - 1].file.range.upper.clone();
            writer.finish_at(upper.clone())?;
            let lower = shards[start].file.range.lower.clone();
            changes.push((KeyRange { lower, upper }, sender.count()));
        }
        let mut files = sender.finish()?.into_iter();
        let mut before = 0;
        Ok(changes
            .into_iter()
            .map(|(span, count)| {
                let files = files.by_ref().take(count - before).collect();
                before = count;
                Change { span, files }
            })
            .collect())
    }
}
