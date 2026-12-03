//! Restart cleanup for the standalone join's local, process-owned scratch.
//! A held kernel lock fences older processes on the same local filesystem.
use crate::protocol::{ErrorCode, Outcome, ProtocolError};
use std::{
    fs::{self, DirBuilder, File, Metadata, OpenOptions, TryLockError},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
use uuid::Uuid;

pub(super) const DIRECTORY: &str = ".nabedra-olap-join-v1";
pub(super) const LOCK: &str = "owner.lock";
const MARKER: &[u8] = b"nabedra standalone olap join scratch v1\n";
const SPOOL_PREFIX: &str = "nabedra-spool-";

pub(super) struct ProcessScratch {
    path: PathBuf,
    _owner: File,
}

impl ProcessScratch {
    pub(super) fn acquire(parent: &Path, max_files: usize) -> Result<Self, ProtocolError> {
        let path = fs::canonicalize(parent)
            .map_err(|_| unusable())?
            .join(DIRECTORY);
        match DirBuilder::new().mode(0o700).create(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(_) => return Err(unusable()),
        }
        let directory = fs::symlink_metadata(&path).map_err(|_| unusable())?;
        if !directory.is_dir() || directory.mode() & 0o077 != 0 {
            return Err(unusable());
        }
        let lock_path = path.join(LOCK);
        let mut options = OpenOptions::new();
        options.read(true).write(true).mode(0o600);
        let mut owner = match options.clone().create_new(true).open(&lock_path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let named = fs::symlink_metadata(&lock_path).map_err(|_| unusable())?;
                private_file(&named, &directory)?;
                let file = options.open(&lock_path).map_err(|_| unusable())?;
                let opened = file.metadata().map_err(|_| unusable())?;
                if (named.dev(), named.ino()) != (opened.dev(), opened.ino()) {
                    return Err(unusable());
                }
                file
            }
            Err(_) => return Err(unusable()),
        };
        private_file(&owner.metadata().map_err(|_| unusable())?, &directory)?;
        match owner.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(ProtocolError::new(
                    ErrorCode::Overloaded,
                    "local join scratch already has an owner",
                    Outcome::NotApplied,
                ));
            }
            Err(TryLockError::Error(_)) => return Err(unusable()),
        }
        let mut marker = Vec::new();
        (&mut owner)
            .take(MARKER.len() as u64 + 1)
            .read_to_end(&mut marker)
            .map_err(|_| unusable())?;
        if marker != MARKER {
            // Recover initialization that stopped midway through writing the
            // marker. No spill can exist until that marker was fully written.
            if !MARKER.starts_with(&marker)
                || fs::read_dir(&path)
                    .map_err(|_| unusable())?
                    .take(2)
                    .any(|entry| {
                        entry.is_err() || entry.is_ok_and(|entry| entry.file_name() != LOCK)
                    })
            {
                return Err(unusable());
            }
            owner
                .write_all(&MARKER[marker.len()..])
                .map_err(|_| unusable())?;
            owner.sync_all().map_err(|_| unusable())?;
        }
        File::open(&path)
            .and_then(|directory| directory.sync_all())
            .map_err(|_| unusable())?;
        let scratch = Self {
            path,
            _owner: owner,
        };
        scratch.recover(&directory, max_files)?;
        Ok(scratch)
    }

    pub(super) fn into_parts(self) -> (PathBuf, File) {
        (self.path, self._owner)
    }

    #[cfg(test)]
    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    fn recover(&self, parent: &Metadata, max_files: usize) -> Result<(), ProtocolError> {
        let mut stale = None;
        for entry in fs::read_dir(&self.path).map_err(|_| unusable())?.take(3) {
            let entry = entry.map_err(|_| unusable())?;
            let name = entry.file_name();
            if name == LOCK {
                continue;
            }
            if stale.is_some()
                || !name
                    .to_str()
                    .and_then(|name| name.strip_prefix(SPOOL_PREFIX))
                    .is_some_and(canonical_id)
            {
                return Err(unusable());
            }
            let metadata = fs::symlink_metadata(entry.path()).map_err(|_| unusable())?;
            if !metadata.is_dir()
                || metadata.mode() & 0o077 != 0
                || (metadata.uid(), metadata.dev()) != (parent.uid(), parent.dev())
            {
                return Err(unusable());
            }
            stale = Some((entry.path(), metadata));
        }

        if let Some((directory, metadata)) = stale {
            let mut files = Vec::new();
            for entry in fs::read_dir(&directory)
                .map_err(|_| unusable())?
                .take(max_files + 1)
            {
                let entry = entry.map_err(|_| unusable())?;
                if files.len() == max_files || !entry.file_name().to_str().is_some_and(canonical_id)
                {
                    return Err(unusable());
                }
                private_file(
                    &fs::symlink_metadata(entry.path()).map_err(|_| unusable())?,
                    &metadata,
                )?;
                files.push(entry.path());
            }
            // Validate every entry before removing anything, and never follow
            // or recursively delete a directory in operator-supplied storage.
            for path in files {
                fs::remove_file(path).map_err(|_| unusable())?;
            }
            fs::remove_dir(directory).map_err(|_| unusable())?;
        }
        Ok(())
    }
}

fn canonical_id(name: &str) -> bool {
    Uuid::parse_str(name).is_ok_and(|id| !id.is_nil() && id.to_string() == name)
}

fn private_file(file: &Metadata, parent: &Metadata) -> Result<(), ProtocolError> {
    if !file.is_file()
        || file.mode() & 0o077 != 0
        || file.nlink() != 1
        || (file.uid(), file.dev()) != (parent.uid(), parent.dev())
    {
        return Err(unusable());
    }
    Ok(())
}

fn unusable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "cannot safely recover local join scratch",
        Outcome::NotApplied,
    )
}
