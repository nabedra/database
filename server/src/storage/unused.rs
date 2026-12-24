//! Removes the files of tables that nothing names any more: those of a write that was cut off, those
//! that a change put others in the place of, and those that small files were joined from.
//!
//! A file is looked at once it is old enough that the write that made it is over, whatever became of it.
//! It goes if no head and no reader names it, and still none does a while later, when readers that
//! started before are done. Files have names that are never used again, so none comes back.
use super::{
    KeyRange, ObjectKey, ObjectStore, ObjectVersion, Storage, StorageError, TableHeadState,
    VersionCursor,
    listing::{MAX_LIST_PAGE, TABLES_PREFIX, validate_version_page},
};
use std::{
    collections::{BTreeMap, HashSet},
    num::NonZeroUsize,
};
use uuid::Uuid;

/// How long a file stays at least. No write shows a file that is older than two thirds of it.
pub(crate) const KEPT_MS: u64 = 18 * 3600 * 1000;
/// Between two looks at all files.
const EVERY_MS: u64 = 2 * 3600 * 1000;
/// Between the look that finds a file and the one that removes it.
const AGAIN_MS: u64 = 3600 * 1000;
/// Files that are remembered between them. The next look finds the others.
const MOST_FOUND: usize = 100_000;
const MOST_NAMESPACES: usize = 10_000;

/// How far this is with each database. It is lost with the process, which then starts again.
#[derive(Default)]
pub(crate) struct Unused(BTreeMap<String, State>);

#[derive(Default)]
struct State {
    /// Nothing happens before this time.
    from: u64,
    /// When the youngest file is old enough that was too young, or that a reader still named.
    young: Option<u64>,
    after: Option<VersionCursor>,
    looking: Option<Named>,
    found: Vec<(Uuid, ObjectVersion)>,
    /// All were looked at, so what was found can go.
    again: bool,
}

/// The files that a table and its readers name.
struct Named {
    table: Uuid,
    /// None when it can't be said now.
    files: Option<HashSet<String>>,
    /// Some of them only because of a reader, or it can't be said now.
    passing: bool,
}

impl Unused {
    /// Goes on for one page of files.
    pub(crate) async fn step<B: ObjectStore>(
        &mut self,
        storage: &Storage<B>,
        now: u64,
    ) -> Result<(), StorageError> {
        let namespace = storage.namespace.as_str();
        if !self.0.contains_key(namespace) {
            if self.0.len() >= MOST_NAMESPACES {
                self.0.retain(|_, state| state.from <= now);
            }
            self.0.insert(namespace.to_owned(), State::default());
        }
        let state = self.0.get_mut(namespace).expect("it was added");
        if now < state.from {
            return Ok(());
        }
        if state.again {
            return state.remove(storage, now).await;
        }
        state.look(storage, now).await
    }

    /// It didn't work now. It goes on where it was in an hour, and nobody waits for it.
    pub(crate) fn put_off(&mut self, now: u64) {
        for state in self.0.values_mut() {
            state.from = now.saturating_add(AGAIN_MS);
            state.wait_for(now);
        }
    }
    /// Files were written, or lost their name, until this time.
    pub(crate) fn changed(&mut self, until: u64) {
        for state in self.0.values_mut() {
            state.wait_for(until.saturating_add(KEPT_MS));
        }
    }
    /// When it has something to do again. Never, if no file is left that could go.
    pub(crate) fn next(&self) -> Option<u64> {
        self.0.values().filter_map(State::next).min()
    }
}

impl State {
    fn wait_for(&mut self, time: u64) {
        self.young = self.young.max(Some(time));
    }
    fn next(&self) -> Option<u64> {
        if self.again || self.after.is_some() {
            return Some(self.from);
        }
        self.young.map(|young| young.max(self.from))
    }
    async fn look<B: ObjectStore>(
        &mut self,
        storage: &Storage<B>,
        now: u64,
    ) -> Result<(), StorageError> {
        let namespace = storage.namespace.as_str();
        let prefix = format!("{namespace}{TABLES_PREFIX}");
        if self.after.is_none() {
            self.young = None;
        }
        let page = storage
            .backend
            .list_versions(&prefix, self.after.as_ref(), MAX_LIST_PAGE)
            .await?;
        validate_version_page(&prefix, self.after.as_ref(), MAX_LIST_PAGE, &page)?;
        // A store that doesn't say how old its objects are keeps them.
        for (object, modified) in page.versions.into_iter().zip(page.modified_ms) {
            let Some((table, file)) = file_of(namespace, &object.key) else {
                continue;
            };
            let old = modified.saturating_add(KEPT_MS);
            if now < old {
                self.wait_for(old);
                continue;
            }
            if self.found.len() >= MOST_FOUND {
                continue;
            }
            if self.looking.as_ref().is_none_or(|one| one.table != table) {
                let named = named(storage, table).await?;
                if named.passing {
                    self.wait_for(now);
                }
                self.looking = Some(named);
            }
            let files = self.looking.as_ref().and_then(|one| one.files.as_ref());
            if files.is_some_and(|files| !files.contains(file)) {
                self.found.push((table, object));
            }
        }
        self.after = page.next;
        if self.after.is_none() {
            self.looking = None;
            self.again = !self.found.is_empty();
            self.from = now + if self.again { AGAIN_MS } else { EVERY_MS };
        }
        Ok(())
    }

    /// Removes the files of one table.
    async fn remove<B: ObjectStore>(
        &mut self,
        storage: &Storage<B>,
        now: u64,
    ) -> Result<(), StorageError> {
        let namespace = storage.namespace.as_str();
        if let Some((table, _)) = self.found.last() {
            let table = *table;
            let first = self.found.partition_point(|one| one.0 < table);
            let files = named(storage, table).await?.files;
            let mut gone = self.found.split_off(first);
            gone.retain(|(_, object)| {
                let file = file_of(namespace, &object.key);
                file.zip(files.as_ref())
                    .is_some_and(|((_, file), files)| !files.contains(file))
            });
            let gone: Vec<_> = gone.into_iter().map(|one| one.1).collect();
            for some in gone.chunks(MAX_LIST_PAGE) {
                storage.backend.delete_versions(some).await?;
            }
        }
        if self.found.is_empty() {
            self.again = false;
            self.from = now + EVERY_MS - AGAIN_MS;
            // Some may have stayed after all.
            self.wait_for(now);
        }
        Ok(())
    }
}

/// The table of a file, and its name as the head of the table has it. Nothing for other objects.
fn file_of<'a>(namespace: &str, key: &'a str) -> Option<(Uuid, &'a str)> {
    let file = key.strip_prefix(namespace)?;
    let (table, _) = file.strip_prefix(TABLES_PREFIX)?.split_once('/')?;
    let table = Uuid::parse_str(table).ok()?;
    ObjectKey::parse_partition(file, table).ok()?;
    Some((table, file))
}

/// The files of a table now, and of all who read it as it was.
async fn named<B: ObjectStore>(storage: &Storage<B>, table: Uuid) -> Result<Named, StorageError> {
    let unknown = Named {
        table,
        files: None,
        passing: true,
    };
    let mut files = HashSet::new();
    let head = match storage.load_table_head(table).await {
        Ok(head) => head,
        // The write that would have made it is over.
        Err(StorageError::NotFound) => {
            return Ok(Named {
                files: Some(files),
                passing: false,
                ..unknown
            });
        }
        Err(error) => return Err(error),
    };
    // All its objects are removed elsewhere.
    if head.state() != TableHeadState::Live {
        return Ok(Named {
            passing: false,
            ..unknown
        });
    }
    let mut snapshots = vec![head.snapshot().clone()];
    for pin in head.reader_pins() {
        match storage.load_reader_pin(table, pin).await {
            Ok(pin) => snapshots.push(pin.snapshot().clone()),
            // It was let go, or another took its place.
            Err(StorageError::NotFound) => return Ok(unknown),
            Err(error) => return Err(error),
        }
    }
    snapshots.dedup_by(|a, b| a.index == b.index);
    let passing = snapshots.len() > 1;
    let window = NonZeroUsize::new(256).expect("not zero");
    for snapshot in snapshots {
        if snapshot.index.is_empty() {
            continue;
        }
        let key = snapshot.descriptor.key_type();
        let index = storage
            .open_range_index(table, &snapshot.index, key)
            .await?;
        let mut cursor = index.cursor(&KeyRange {
            lower: None,
            upper: None,
        })?;
        loop {
            let page = cursor.next_page(window).await?;
            if page.is_empty() {
                break;
            }
            files.extend(
                page.into_iter()
                    .map(|one| one.shard.file.object.to_string()),
            );
        }
    }
    Ok(Named {
        files: Some(files),
        passing,
        ..unknown
    })
}
