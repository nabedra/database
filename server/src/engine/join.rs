//! Joins small files that lie next to each other in a table, some time after a write that leaves some.
//!
//! The rows stay as they are, so this is no change that anybody has asked for: only the head of the table
//! names other files. When the table is written meanwhile, the same files are looked for in the new head.
use super::{
    open_accounted_index,
    plan::{Store, put_file, shards_of},
    storage_failure,
};
use crate::{
    partition_size::PartitionSize,
    protocol::{ErrorCode, Outcome, ProtocolError, TableDescriptor},
    snapshot::{ColumnFile, EncodedPartition, FileWriter},
    storage::{
        IndexedShard, KeyRange, LoadedTableHead, ObjectKey, ObjectStore, Storage, StorageError,
        TableHeadState,
    },
    worker_pool::WorkerPool,
};
use bytes::Bytes;
use std::{collections::BTreeSet, sync::Mutex, time::Duration};
use uuid::Uuid;

/// The writes of this time are looked at together.
const PAUSE: Duration = Duration::from_secs(10);
/// Fewer files aren't worth a new one.
const LEAST_FILES: usize = 8;
const MOST_FILES: usize = 4096;
/// What batches, pages and the rest take besides the files.
const WORKING_BYTES: u64 = 64 << 20;
const ATTEMPTS: u32 = 10;

/// The tables that are waited for or joined now. One is joined at a time.
static WAITING: Mutex<BTreeSet<Uuid>> = Mutex::new(BTreeSet::new());
static ONE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

struct Waiting(Uuid);

impl Drop for Waiting {
    fn drop(&mut self) {
        WAITING.lock().unwrap().remove(&self.0);
    }
}

/// Looks at the files of a table in a while. If the server stops before that, the next write does it.
pub(super) fn later<B: ObjectStore + 'static, S: Store<B>>(
    store: &S,
    pool: &WorkerPool,
    table: Uuid,
    target: PartitionSize,
) {
    if !WAITING.lock().unwrap().insert(table) {
        return;
    }
    let waiting = Waiting(table);
    let (store, pool) = (store.clone(), pool.clone());
    nabedra_rt::task::spawn(async move {
        nabedra_rt::time::sleep(PAUSE).await;
        // Writes from now on wait for the next look.
        drop(waiting);
        let _one = ONE.acquire().await;
        loop {
            match join(store.storage(), &pool, table, target).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    eprintln!(
                        "nabedra-db: the small files of table {table} stay for now ({error})"
                    );
                    break;
                }
            }
        }
    });
}

/// Joins some files. Whether there were any to join.
async fn join<B: ObjectStore>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    id: Uuid,
    target: PartitionSize,
) -> Result<bool, ProtocolError> {
    let head = match storage.load_table_head(id).await {
        Ok(head) if head.state() == TableHeadState::Live => head,
        Ok(_) | Err(StorageError::NotFound) => return Ok(false),
        Err(error) => return Err(storage_failure(error)),
    };
    let task = pool.resources().task_memory_limit_bytes;
    let most = (target.bytes() as u64).min(task.saturating_sub(WORKING_BYTES) / 3);
    let table = head.snapshot().descriptor.clone();
    let old = {
        let (mut shards, _memory) = shards_of(storage, pool, head.snapshot()).await?;
        if !table.is_keyed() {
            // The next rows change where the last file ends.
            shards.pop();
        }
        match run(&shards, most) {
            Some(run) => shards[run].to_vec(),
            None => return Ok(false),
        }
    };
    let bytes: u64 = old.iter().map(|one| one.file.byte_size).sum();
    let memory = 3 * bytes + WORKING_BYTES;
    let request = pool.request_id();
    let charge = pool.scheduler().reserve_memory(request, 0, memory).await?;
    let mut files = Vec::with_capacity(old.len());
    for shard in &old {
        let key = ObjectKey::parse_partition(&shard.file.object, id).map_err(storage_failure)?;
        let object = storage.read(&key, shard.file.byte_size as usize).await;
        let object = match object {
            Ok(object) => object,
            // Another table took the place of this one, and its files are gone.
            Err(StorageError::NotFound) => return Ok(false),
            Err(error) => return Err(storage_failure(error)),
        };
        files.push((shard.clone(), Bytes::from(object.bytes)));
    }
    let own = table.clone();
    let (parts, _charge) = pool
        .submit_buffered(request, 1, vec![charge], memory, move |_, _| {
            joined(&own, files)
        })
        .await?
        .receive()
        .await?;
    if parts.len() >= old.len() {
        return Ok(false);
    }
    let commit = nabedra_rt::ids::uuid_v4();
    let mut new = Vec::with_capacity(parts.len());
    for (ordinal, part) in (0..).zip(parts) {
        new.push(put_file(storage, ObjectKey::partition(id, commit, ordinal), part).await?);
    }
    show(storage, pool, head, &old, &new).await
}

/// The first files next to each other that together make one of a good size. A large one isn't written
/// again for a few small ones, so each row is written a few times at most.
fn run(shards: &[IndexedShard], most: u64) -> Option<std::ops::Range<usize>> {
    let size = |at: usize| shards[at].file.byte_size;
    let mut start = 0;
    while start < shards.len() {
        let (mut end, mut bytes) = (start, 0);
        while end < shards.len()
            && size(end) <= most / 2
            && bytes + size(end) <= most
            && end - start < MOST_FILES
        {
            bytes += size(end);
            end += 1;
        }
        let next = end.max(start + 1);
        while start < end && size(start) > bytes - size(start) {
            bytes -= size(start);
            start += 1;
        }
        if end - start >= LEAST_FILES {
            return Some(start..end);
        }
        start = next;
    }
    None
}

fn joined(
    table: &TableDescriptor,
    files: Vec<(IndexedShard, Bytes)>,
) -> Result<Vec<EncodedPartition>, ProtocolError> {
    let mut parts = Vec::new();
    let mut writer = FileWriter::new(
        table,
        span(files.iter().map(|one| &one.0)),
        usize::MAX,
        |part| {
            parts.push(part);
            Ok(())
        },
    );
    let every: Vec<usize> = (0..table.schema.len()).collect();
    for (shard, bytes) in files {
        shard.verify_bytes(&bytes).map_err(storage_failure)?;
        let file = ColumnFile::open(table, bytes, shard.file.row_count)?;
        let rows = 0..file.rows();
        for batch in file.batches(table, &every, std::slice::from_ref(&rows))? {
            writer.push(&batch?)?;
        }
    }
    writer.finish()?;
    Ok(parts)
}

fn span<'a>(shards: impl DoubleEndedIterator<Item = &'a IndexedShard> + Clone) -> KeyRange {
    KeyRange {
        lower: shards
            .clone()
            .next()
            .and_then(|one| one.file.range.lower.clone()),
        upper: shards
            .clone()
            .next_back()
            .and_then(|one| one.file.range.upper.clone()),
    }
}

/// Puts the new files where the old ones are, if they are all there still.
async fn show<B: ObjectStore>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    mut head: LoadedTableHead,
    old: &[IndexedShard],
    new: &[IndexedShard],
) -> Result<bool, ProtocolError> {
    let id = head.table_id();
    for attempt in 1..=ATTEMPTS {
        let snapshot = head.snapshot();
        let (shards, _memory) = shards_of(storage, pool, snapshot).await?;
        let first = shards.iter().position(|one| *one == old[0]);
        if first.is_none_or(|first| shards.get(first..first + old.len()) != Some(old)) {
            return Ok(false);
        }
        let open = open_accounted_index(storage, pool, id, &snapshot.index, false).await?;
        let before = open.totals().await.map_err(storage_failure)?.row_count;
        let index = open
            .splice(&span(old.iter()), new)
            .await
            .map_err(storage_failure)?;
        let open = open_accounted_index(storage, pool, id, &index, false).await?;
        if open.totals().await.map_err(storage_failure)?.row_count != before {
            return Err(ProtocolError::new(
                ErrorCode::InternalError,
                "joined files have other rows",
                Outcome::NotApplied,
            ));
        }
        match storage.publish_same_rows(&head, index).await {
            Ok(()) => return Ok(true),
            Err(StorageError::Conflict) => {}
            Err(error) => return Err(storage_failure(error)),
        }
        nabedra_rt::time::sleep(crate::storage::cas_retry_delay(attempt)).await;
        head = storage.load_table_head(id).await.map_err(storage_failure)?;
        if head.state() != TableHeadState::Live {
            return Ok(false);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod sim;
