//! The tables of a query in the bucket.
use super::{
    Tables,
    scan::{Bucket, Came, Coming, Table},
};
use crate::{
    engine::{Engine, kept_files::KeptFiles, open_accounted_index, storage_failure},
    protocol::{ErrorCode, Outcome, ProtocolError, TableDescriptor},
    storage::{IndexedShard, KeyRange, ObjectKey, ObjectStore, ReaderPin, Storage, StorageError},
    worker_pool::WorkerPool,
};
use bytes::Bytes;
use std::{
    collections::BTreeMap,
    marker::PhantomData,
    num::NonZeroUsize,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use uuid::Uuid;

/// Something that keeps a connection to the bucket.
pub(crate) trait Store<B: ObjectStore>: Clone + Send + Sync + 'static {
    fn storage(&self) -> &Storage<B>;
    /// Where the files that were read stay, if this server keeps them.
    fn kept(&self) -> Option<&Arc<KeptFiles>> {
        None
    }
}

impl<B: ObjectStore + 'static> Store<B> for Engine<B> {
    fn storage(&self) -> &Storage<B> {
        Engine::storage(self)
    }
    fn kept(&self) -> Option<&Arc<KeptFiles>> {
        self.kept_files()
    }
}

impl<B: ObjectStore + 'static> Store<B> for Arc<Storage<B>> {
    fn storage(&self) -> &Storage<B> {
        self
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

/// A file as it came, before its digest was looked at.
struct Raw {
    bytes: Bytes,
    kept: bool,
    keep: Option<Arc<KeptFiles>>,
}

async fn download<B: ObjectStore, S: Store<B>>(
    store: &S,
    table: Uuid,
    shard: &IndexedShard,
) -> Result<Raw, ProtocolError> {
    let keep = store.kept().cloned();
    if let Some(bytes) = keep.as_ref().and_then(|files| files.get(shard)) {
        return Ok(Raw {
            bytes,
            kept: true,
            keep: None,
        });
    }
    let key = ObjectKey::parse_partition(&shard.file.object, table).map_err(storage_failure)?;
    let object = store
        .storage()
        .read(&key, shard.file.byte_size as usize)
        .await
        .map_err(|error| match error {
            // The index says it is there, so the user's table isn't what is missing.
            StorageError::NotFound => unreadable(),
            other => storage_failure(other),
        })?;
    Ok(Raw {
        bytes: object.bytes.into(),
        kept: false,
        keep,
    })
}

impl Raw {
    /// The file, once it matches its digest.
    fn verified(self, shard: &IndexedShard, before: Duration) -> Result<Came, ProtocolError> {
        let Self { bytes, kept, keep } = self;
        if !kept {
            shard.verify_bytes(&bytes).map_err(|_| unreadable())?;
        }
        if let Some(files) = keep {
            files.keep(shard, &bytes);
        }
        Ok(Came {
            bytes,
            before,
            kept,
        })
    }
}

impl<B: ObjectStore + 'static, S: Store<B>> Bucket for Remote<B, S> {
    fn ask(&self, table: &TableDescriptor, shard: &IndexedShard) -> Coming {
        let (store, table, shard) = (self.store.clone(), table.id, shard.clone());
        #[cfg(feature = "sim")]
        if nabedra_rt::sim::world().is_some() {
            return Box::new(move || {
                nabedra_rt::task::block_on_inline(download(&store, table, &shard))?
                    .verified(&shard, Duration::ZERO)
            });
        }
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        nabedra_rt::task::spawn_on(&self.runtime, async move {
            let bytes = download(&store, table, &shard).await;
            let _ = sender.send(bytes.map(|bytes| (bytes, shard)));
        });
        Box::new(move || {
            let (bytes, shard) = receiver.recv().map_err(|_| unreadable())??;
            bytes.verified(&shard, Duration::ZERO)
        })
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
                let bytes = download(store, table, &shard).await?;
                let before = nabedra_rt::time::elapsed(start);
                let object = shard.file.object.clone();
                let coming: Coming = Box::new(move || {
                    // The query has counted the file by now.
                    drop(charge);
                    bytes.verified(&shard, before)
                });
                Ok::<_, ProtocolError>((object, coming))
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
    fn ask(&self, table: &TableDescriptor, shard: &IndexedShard) -> Coming {
        let mut files = self.files.lock().unwrap_or_else(PoisonError::into_inner);
        let ready = files.remove(&shard.file.object);
        ready.unwrap_or_else(|| self.rest.ask(table, shard))
    }
}

/// The files of tables as each pin keeps them.
pub(crate) async fn tables<B: ObjectStore>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    pins: &[ReaderPin],
) -> Result<Tables, ProtocolError> {
    let one = |pin: &ReaderPin| {
        let snapshot = pin.snapshot().clone();
        async move {
            let table = snapshot.descriptor;
            let id = table.id;
            let mut shards = Vec::new();
            let mut memory = None;
            if !snapshot.index.is_empty() {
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
                        break;
                    }
                    shards.extend(page.into_iter().map(|located| located.into_parts().0));
                    let bytes = shards.len() * (size_of::<IndexedShard>() + 256);
                    drop(memory.take());
                    memory = Some(pool.scheduler().charge_memory(0, bytes as u64)?);
                }
            }
            let table = Table {
                descriptor: Arc::new(table),
                shards: Arc::new(shards),
                part: None,
            };
            Ok::<_, ProtocolError>((id, table, memory))
        }
    };
    let all = futures_util::future::try_join_all(pins.iter().map(one)).await?;
    let mut tables = BTreeMap::new();
    let mut memory = Vec::new();
    for (id, table, charge) in all {
        tables.insert(id, table);
        memory.extend(charge);
    }
    Ok(Tables::new(tables, memory))
}

fn unreadable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "a file of the table can't be read from the bucket",
        Outcome::NotApplied,
    )
}
