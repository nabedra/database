//! The tables of a query in the bucket.
use super::{
    Tables,
    scan::{Bucket, Came, Coming, More, Table, ending, unreadable},
};
use crate::{
    columns::pieces::Pieces,
    engine::{
        Engine, files::Outside, kept_files::KeptFiles, open_accounted_index, storage_failure,
    },
    protocol::{ErrorCode, Key, Outcome, ProtocolError, Row, TableDescriptor},
    scheduling::MemoryCharge,
    snapshot::{ColumnFile, Ending},
    storage::{
        IndexedShard, KeyRange, ObjectKey, ObjectStore, ReaderPin, Storage, StorageError,
        TableSnapshot,
    },
    worker_pool::WorkerPool,
};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use nabedra_protocol::plan::Plan;
use std::{
    collections::BTreeMap,
    marker::PhantomData,
    num::NonZeroUsize,
    ops::Range,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use uuid::Uuid;

/// Something that keeps a connection to the bucket.
pub(crate) trait Store<B: ObjectStore>: Clone + Send + Sync + 'static {
    fn storage(&self) -> &Storage<B>;
    /// The same, with reads that stop when these pins end.
    fn following(&self, pins: &[ReaderPin]) -> Self;
    /// Where the files that were read stay, if this server keeps them.
    fn kept(&self) -> Option<&Arc<KeptFiles>> {
        None
    }
}

impl<B: ObjectStore + 'static> Store<B> for Engine<B> {
    fn storage(&self) -> &Storage<B> {
        Engine::storage(self)
    }
    fn following(&self, pins: &[ReaderPin]) -> Self {
        Engine::following(self, pins)
    }
    fn kept(&self) -> Option<&Arc<KeptFiles>> {
        self.kept_files()
    }
}

impl<B: ObjectStore + 'static> Store<B> for Arc<Storage<B>> {
    fn storage(&self) -> &Storage<B> {
        self
    }
    fn following(&self, pins: &[ReaderPin]) -> Self {
        Arc::new(Storage::following(self, pins))
    }
}

/// Reads files with the runtime that the request came on, while the threads of the pool compute.
pub(super) struct Remote<B, S> {
    store: S,
    runtime: tokio::runtime::Handle,
    backend: PhantomData<fn() -> B>,
}

impl<B: ObjectStore + 'static, S: Store<B>> Remote<B, S> {
    /// Called on that runtime.
    pub fn new(store: S) -> Self {
        Self {
            store,
            runtime: tokio::runtime::Handle::current(),
            backend: PhantomData,
        }
    }
}

/// Reads of one file at the same time.
const AT_ONCE: usize = 16;

/// Reads what is asked for, and what `more` asks for after it.
async fn gather<B: ObjectStore, S: Store<B>>(
    store: &S,
    table: Uuid,
    shard: &IndexedShard,
    mut pieces: Pieces,
    first: Vec<Range<u64>>,
    mut more: Option<More>,
) -> Result<Came, ProtocolError> {
    let key = ObjectKey::parse_partition(&shard.file.object, table).map_err(storage_failure)?;
    let (mut requests, mut bytes) = (0, 0);
    let mut next = first;
    loop {
        let missing = pieces.missing(&next);
        if missing.is_empty() {
            break;
        }
        let mut coming = stream::iter(missing.into_iter().map(|range| {
            let key = &key;
            async move {
                if let Some(bytes) = store.kept().and_then(|files| files.get(shard, &range)) {
                    return Ok((range.start, bytes, false));
                }
                let read = store.storage().read_range(key, range.clone()).await;
                let bytes = read.map_err(|error| match error {
                    // The index says it is there, so the user's table isn't what is missing.
                    StorageError::NotFound => unreadable(),
                    other => storage_failure(other),
                })?;
                Ok::<_, ProtocolError>((range.start, Bytes::from(bytes), true))
            }
        }))
        .buffer_unordered(AT_ONCE);
        while let Some(came) = coming.next().await {
            let (start, own, asked) = came?;
            if asked {
                requests += 1;
                bytes += own.len() as u64;
            }
            pieces.add(start, own);
        }
        next = match &mut more {
            Some(more) => more(&pieces)?,
            None => break,
        };
    }
    Ok(Came {
        pieces,
        before: Duration::ZERO,
        requests,
        bytes,
    })
}

impl<B: ObjectStore + 'static, S: Store<B>> Bucket for Remote<B, S> {
    fn ask(
        &self,
        table: Uuid,
        shard: &IndexedShard,
        first: Vec<Range<u64>>,
        more: Option<More>,
    ) -> Coming {
        let (store, shard) = (self.store.clone(), shard.clone());
        let pieces = Pieces::of(shard.file.byte_size);
        #[cfg(feature = "sim")]
        if nabedra_rt::sim::world().is_some() {
            return Box::new(move || {
                nabedra_rt::task::block_on_inline(gather(
                    &store, table, &shard, pieces, first, more,
                ))
            });
        }
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        nabedra_rt::task::spawn_on(&self.runtime, async move {
            let came = gather(&store, table, &shard, pieces, first, more).await;
            let _ = sender.send(came);
        });
        Box::new(move || receiver.recv().map_err(|_| unreadable())?)
    }

    fn keep(&self, shard: &IndexedShard, pieces: &Pieces) {
        if let Some(files) = self.store.kept() {
            for (start, bytes) in pieces.parts() {
                files.keep(shard, *start, bytes);
            }
        }
    }
}

/// A bucket of which some files came before the query took a thread, so a small query never keeps a
/// thread waiting.
pub(super) struct Warm {
    rest: Arc<dyn Bucket>,
    files: Mutex<BTreeMap<String, Coming>>,
}

impl Warm {
    /// Fetches the files that there is memory for.
    pub async fn new<B: ObjectStore, S: Store<B>>(
        rest: Arc<dyn Bucket>,
        store: &S,
        pool: &WorkerPool,
        files: Vec<(Uuid, IndexedShard)>,
    ) -> Result<Self, ProtocolError> {
        let each = files.into_iter().filter_map(|(table, shard)| {
            let charge = pool
                .scheduler()
                .charge_memory(0, shard.file.byte_size)
                .ok()?;
            Some(async move {
                let start = nabedra_rt::time::now_std();
                let size = shard.file.byte_size;
                let all = std::iter::once(0..size).collect();
                let mut came = gather(store, table, &shard, Pieces::of(size), all, None).await?;
                came.before = nabedra_rt::time::elapsed(start);
                let coming: Coming = Box::new(move || {
                    // The query has counted the file by now.
                    drop(charge);
                    Ok(came)
                });
                Ok::<_, ProtocolError>((shard.file.object, coming))
            })
        });
        let files = futures_util::future::try_join_all(each).await?;
        Ok(Self {
            rest,
            files: Mutex::new(files.into_iter().collect()),
        })
    }
}

impl Bucket for Warm {
    fn ask(
        &self,
        table: Uuid,
        shard: &IndexedShard,
        first: Vec<Range<u64>>,
        more: Option<More>,
    ) -> Coming {
        let ready = {
            let mut files = self.files.lock().unwrap_or_else(PoisonError::into_inner);
            files.remove(&shard.file.object)
        };
        ready.unwrap_or_else(|| self.rest.ask(table, shard, first, more))
    }

    fn keep(&self, shard: &IndexedShard, pieces: &Pieces) {
        self.rest.keep(shard, pieces);
    }
}

/// The row with a key of a large file, of which only the pages that can have it are read.
pub(crate) async fn one_row<B: ObjectStore, S: Store<B>>(
    store: &S,
    pool: &WorkerPool,
    table: &TableDescriptor,
    shard: &IndexedShard,
    key: Key,
) -> Result<Option<Row>, ProtocolError> {
    let task = pool.resources().task_memory_limit_bytes;
    // Most rows are small, and asking for what the largest ones take would make each wait for memory.
    let little = row_of(
        store,
        pool,
        table,
        shard,
        key.clone(),
        LITTLE_ROW_BYTES.min(task),
    )
    .await;
    match little {
        Err(error) if error.code == ErrorCode::LimitExceeded && task > LITTLE_ROW_BYTES => {
            row_of(store, pool, table, shard, key, ROW_BYTES.min(task)).await
        }
        done => done,
    }
}

async fn row_of<B: ObjectStore, S: Store<B>>(
    store: &S,
    pool: &WorkerPool,
    table: &TableDescriptor,
    shard: &IndexedShard,
    key: Key,
    bytes: u64,
) -> Result<Option<Row>, ProtocolError> {
    let request = pool.request_id();
    let charge = pool.soon(bytes).await?;
    let opened = Arc::new(Mutex::new(None));
    let more = {
        let (table, key, count) = (table.clone(), key.clone(), shard.file.row_count);
        let (opened, limit) = (Arc::clone(&opened), charge.bytes() / 2);
        Box::new(move |pieces: &Pieces| {
            let mut opened = opened.lock().unwrap_or_else(PoisonError::into_inner);
            if opened.is_some() {
                return Ok(Vec::new());
            }
            let size = pieces.length();
            Ok(match ColumnFile::from_end(&table, pieces, count)? {
                Ending::Needs(range) => vec![range],
                Ending::Whole if size > limit => return Err(too_large()),
                Ending::Whole => std::iter::once(0..size).collect(),
                Ending::File(file) => {
                    let every: Vec<_> = (0..table.schema.len()).collect();
                    let wanted = file.requests(&every, &file.rows_near(&table, &key));
                    if wanted.iter().map(|one| one.end - one.start).sum::<u64>() > limit {
                        return Err(too_large());
                    }
                    *opened = Some(*file);
                    wanted
                }
            })
        })
    };
    let size = shard.file.byte_size;
    let first = vec![ending(size)];
    let more: More = more;
    let came = gather(store, table.id, shard, Pieces::of(size), first, Some(more)).await?;
    let opened = opened.lock().unwrap_or_else(PoisonError::into_inner).take();
    let (table, shard, kept) = (table.clone(), shard.clone(), store.kept().cloned());
    let bytes = charge.bytes();
    pool.submit_short(request, charge, bytes, move |_, _| {
        let file = match opened {
            Some(file) => file.with(&came.pieces)?,
            None => {
                let whole = came.pieces.get(0..size).ok_or_else(unreadable)?;
                shard.verify_bytes(&whole).map_err(|_| unreadable())?;
                ColumnFile::open(&table, whole, shard.file.row_count)?
            }
        };
        if let Some(kept) = kept.filter(|_| came.requests != 0) {
            for (start, bytes) in file.pieces().parts() {
                kept.keep(&shard, *start, bytes);
            }
        }
        file.row(&table, &key)
    })
    .await?
    .receive()
    .await
    .map(|(row, _)| row)
}

/// What reading one row of a large file can take: some pages of every column.
const ROW_BYTES: u64 = 256 << 20;
const LITTLE_ROW_BYTES: u64 = 32 << 20;

fn too_large() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::LimitExceeded,
        "the part of the file that has the row takes more memory than one task may use",
        Outcome::NotApplied,
    )
}

/// The files of tables as each pin keeps them.
pub(crate) async fn tables<B: ObjectStore>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    pins: &[ReaderPin],
    plan: &Plan,
) -> Result<Tables, ProtocolError> {
    let found = sources(plan).into_iter().map(|files| async move {
        let outside = Outside::open(files).await?;
        let memory = pool.scheduler().charge_memory(0, outside.memory())?;
        Ok::<_, ProtocolError>((outside_table(outside)?, memory))
    });
    let found = futures_util::future::try_join_all(found).await?;
    let one = |pin: &ReaderPin| {
        let snapshot = pin.snapshot().clone();
        async move {
            let (shards, memory) = shards_of(storage, pool, &snapshot).await?;
            let table = Table {
                descriptor: Arc::new(snapshot.descriptor),
                shards: Arc::new(shards),
                part: None,
                outside: None,
            };
            Ok::<_, ProtocolError>((table.descriptor.id, table, memory))
        }
    };
    let all = futures_util::future::try_join_all(pins.iter().map(one)).await?;
    let mut tables = BTreeMap::new();
    let mut memory = Vec::new();
    for (id, table, charge) in all {
        tables.insert(id, table);
        memory.extend(charge);
    }
    for (table, charge) in found {
        tables.insert(table.descriptor.id, table);
        memory.push(charge);
    }
    Ok(Tables::new(tables, memory))
}

/// The files of other systems that a plan reads, each once.
fn sources(plan: &Plan) -> Vec<&nabedra_protocol::plan::Files> {
    use nabedra_protocol::plan::{Source, Step};
    let mut found = Vec::new();
    let mut open = vec![plan];
    while let Some(plan) = open.pop() {
        if let Source::Files(files) = &plan.from
            && !found.contains(&files)
        {
            found.push(files);
        }
        open.extend(plan.steps.iter().filter_map(|step| match step {
            Step::Join { with, .. } | Step::Union(with) => Some(&**with),
            _ => None,
        }));
    }
    found
}

/// Some files as all the tables of a query.
pub(crate) fn outside_tables(
    pool: &WorkerPool,
    outside: Outside,
) -> Result<(Tables, Arc<Outside>), ProtocolError> {
    let memory = pool.scheduler().charge_memory(0, outside.memory())?;
    let table = outside_table(outside)?;
    let outside = table.outside.clone().expect("it was made of files");
    let tables = BTreeMap::from([(table.descriptor.id, table)]);
    Ok((Tables::new(tables, vec![memory]), outside))
}

/// Files of other systems as a table of a query.
fn outside_table(outside: Outside) -> Result<Table, ProtocolError> {
    Ok(Table {
        descriptor: Arc::new(outside.table()?),
        shards: Arc::default(),
        part: None,
        outside: Some(Arc::new(outside)),
    })
}

/// The files of a table in the order of their keys, with the memory that their list takes.
pub(crate) async fn shards_of<B: ObjectStore>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    snapshot: &TableSnapshot,
) -> Result<(Vec<IndexedShard>, Option<MemoryCharge>), ProtocolError> {
    let mut shards = Vec::new();
    let mut memory = None;
    if snapshot.index.is_empty() {
        return Ok((shards, memory));
    }
    let id = snapshot.descriptor.id;
    let index = open_accounted_index(storage, pool, id, &snapshot.index, true).await?;
    let every = KeyRange {
        lower: None,
        upper: None,
    };
    let mut cursor = index.cursor(&every).map_err(storage_failure)?;
    let window = NonZeroUsize::new(256).expect("not zero");
    loop {
        let page = cursor.next_page(window).await.map_err(storage_failure)?;
        if page.is_empty() {
            return Ok((shards, memory));
        }
        shards.extend(page.into_iter().map(|located| located.into_parts().0));
        let bytes = shards.len() * (size_of::<IndexedShard>() + 256);
        drop(memory.take());
        memory = Some(pool.scheduler().charge_memory(0, bytes as u64)?);
    }
}
