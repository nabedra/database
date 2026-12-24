//! Where temporary files of queries go.
//!
//! The engine deletes the name of each file as soon as it is open, so the system frees it when the
//! query ends, also when the process is killed. What a living server uses has no name, then, and a server
//! that starts deletes all that it finds there: a kill between those two calls left it. Process numbers
//! don't say who is alive, because in containers every server has the same one.
use crate::protocol::{ErrorCode, Outcome, ProtocolError};
use nabedra_columnar::operators::Disk;
use std::{
    os::unix::{ffi::OsStrExt, fs::DirBuilderExt},
    path::{Path, PathBuf},
    sync::Arc,
};

/// The directory for temporary files. Without it, the system's one.
const DIRECTORY: &str = "NABEDRA_TEMP_DIR";
/// The most bytes one query can have there. Without it, what is free on that disk.
const LIMIT: &str = "NABEDRA_TEMP_BYTES";

pub(crate) struct Temp {
    dir: PathBuf,
    limit: Option<u64>,
}

impl Temp {
    /// Reads the settings and clears what a killed process left.
    pub(crate) fn configured() -> Result<Self, ProtocolError> {
        let wrong = |message: String| {
            ProtocolError::new(ErrorCode::ValidationError, message, Outcome::NotApplied)
        };
        let limit =
            match std::env::var(LIMIT) {
                Ok(text) => Some(text.parse().ok().filter(|limit| *limit > 0).ok_or_else(
                    || {
                        wrong(format!(
                            "{LIMIT} is the number of bytes one query can use, such as 10000000000"
                        ))
                    },
                )?),
                Err(_) => None,
            };
        let parent = std::env::var_os(DIRECTORY).map_or_else(std::env::temp_dir, PathBuf::from);
        // SAFETY: getuid has no arguments, no memory of ours and no errors.
        let user = unsafe { libc::getuid() };
        let dir = parent.join(format!("nabedra-queries-{user}"));
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir)
            .and_then(|()| clear(&dir))
            .map_err(|error| {
                wrong(format!(
                    "{DIRECTORY}: temporary files can't be written to {}: {error}",
                    parent.display()
                ))
            })?;
        Ok(Self { dir, limit })
    }

    /// The bytes one query can have on the disk now.
    pub(super) fn limit(&self) -> u64 {
        // A little stays free, for whatever else writes to that disk.
        let free = free_bytes(&self.dir).map_or(u64::MAX, |free| free / 10 * 9);
        self.limit.unwrap_or(u64::MAX).min(free)
    }

    pub(super) fn disk(&self) -> Result<Arc<Disk>, ProtocolError> {
        Ok(Arc::new(Disk::new(&self.dir, self.limit())))
    }
}

fn clear(dir: &Path) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)?.flatten() {
        // Another server that starts now can have deleted it already, and what can't be deleted only
        // takes room.
        let _ = match entry.file_type() {
            Ok(kind) if kind.is_dir() => std::fs::remove_dir_all(entry.path()),
            _ => std::fs::remove_file(entry.path()),
        };
    }
    Ok(())
}

fn free_bytes(dir: &Path) -> Option<u64> {
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut found = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path ends in a zero byte, and the call fills the struct when it gives 0.
    let found = unsafe {
        if libc::statvfs(path.as_ptr(), found.as_mut_ptr()) != 0 {
            return None;
        }
        found.assume_init()
    };
    Some(found.f_bavail as u64 * found.f_frsize as u64)
}
