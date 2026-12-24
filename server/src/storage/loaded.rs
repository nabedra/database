//! Which files were loaded into a table, so that none is loaded twice.
//!
//! Each file is 16 bytes of the SHA-256 of its name and its version. The head of the table names lists of
//! them that never change. A load adds a list and joins it with those that aren't much longer, so a table
//! that is loaded every minute has a few lists, and most loads write only a short one.
use super::{
    LoadedFiles, ObjectHash, ObjectKey, ObjectStore, Storage, StorageError, WriteCondition,
    range_index::{MARK_BYTES, never_again, without_mark},
};
use std::collections::BTreeSet;
use uuid::Uuid;

pub(crate) type FileId = [u8; 16];

const HEADER: &[u8; 8] = b"NDBLOAD2";
/// Lists with more files than this stay as they are.
const LONG_LIST: u64 = 1 << 20;
const MAX_LIST_BYTES: usize =
    HEADER.len() + 2 * LONG_LIST as usize * size_of::<FileId>() + MARK_BYTES;
/// A list is joined with a new one that has at least one file for this many of its own.
const TIMES: u64 = 4;

impl<B: ObjectStore> Storage<B> {
    async fn read_loaded(
        &self,
        table: Uuid,
        list: &LoadedFiles,
    ) -> Result<Vec<FileId>, StorageError> {
        let key = ObjectKey::loaded_files(table, list.list.as_bytes());
        let object = self
            .read(&key, MAX_LIST_BYTES)
            .await
            .map_err(|error| match error {
                StorageError::NotFound | StorageError::LimitExceeded => {
                    StorageError::InvalidCatalog
                }
                other => other,
            })?;
        let (files, rest) = without_mark(&object.bytes)?
            .strip_prefix(HEADER)
            .ok_or(StorageError::InvalidCatalog)?
            .as_chunks::<16>();
        if ObjectHash::digest(&object.bytes) != list.list
            || !rest.is_empty()
            || files.len() as u64 != list.files
        {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(files.to_vec())
    }

    /// Those of some files that the table has.
    pub(crate) async fn loaded_among(
        &self,
        table: Uuid,
        loaded: &[LoadedFiles],
        files: &[FileId],
    ) -> Result<BTreeSet<FileId>, StorageError> {
        let asked: BTreeSet<_> = files.iter().copied().collect();
        let mut found = BTreeSet::new();
        for list in loaded {
            let own = self.read_loaded(table, list).await?;
            found.extend(own.into_iter().filter(|file| asked.contains(file)));
        }
        Ok(found)
    }

    /// The lists of a table with new files.
    pub(crate) async fn add_loaded(
        &self,
        table: Uuid,
        loaded: &[LoadedFiles],
        files: &[FileId],
    ) -> Result<Vec<LoadedFiles>, StorageError> {
        let mut lists = loaded.to_vec();
        let mut files = files.to_vec();
        while let Some(last) = lists.last()
            && last.files <= TIMES * files.len() as u64
            && last.files + (files.len() as u64) <= LONG_LIST
        {
            files.extend(self.read_loaded(table, last).await?);
            lists.pop();
        }
        files.sort_unstable();
        files.dedup();
        let mut bytes = HEADER.to_vec();
        bytes.extend_from_slice(files.as_flattened());
        never_again(&mut bytes);
        let hash = ObjectHash::digest(&bytes);
        let key = ObjectKey::loaded_files(table, hash.as_bytes());
        let size = bytes.len();
        match self.put(&key, bytes, WriteCondition::Create).await {
            Ok(_) => {}
            Err(error @ (StorageError::Conflict | StorageError::Ambiguous)) => {
                // Its name says what it has.
                let there = self.read(&key, size).await.map_err(|_| error)?;
                if ObjectHash::digest(&there.bytes) != hash {
                    return Err(StorageError::InvalidCatalog);
                }
            }
            Err(error) => return Err(error),
        }
        lists.push(LoadedFiles {
            list: hash,
            files: files.len() as u64,
        });
        Ok(lists)
    }
}
