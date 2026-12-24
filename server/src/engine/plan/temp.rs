//! Where temporary files of queries go.
//!
//! The engine deletes the name of each file as soon as it is open, so the system frees it when the
//! query ends, also when the process is killed. Only a kill between those two calls leaves an empty
//! file, and the next start deletes it.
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
            .map_err(|error| {
                wrong(format!(
                    "{DIRECTORY}: temporary files can't be written to {}: {error}",
                    parent.display()
                ))
            })?;
        clear(&dir);
        Ok(Self { dir, limit })
    }

    /// The bytes one query can have on the disk now.
    pub(super) fn limit(&self) -> u64 {
        // A little stays free, for whatever else writes to that disk. Copies of files make room.
        let copies = crate::storage::disk_cache::gives_back(&self.dir);
        let free = free_bytes(&self.dir).map_or(u64::MAX, |free| (free + copies) / 10 * 9);
        self.limit.unwrap_or(u64::MAX).min(free)
    }

    pub(super) fn disk(&self) -> Result<Arc<Disk>, ProtocolError> {
        let dir = self.dir.clone();
        let room = move |bytes| crate::storage::disk_cache::make_free(&dir, bytes);
        Ok(Arc::new(
            Disk::new(&self.dir, self.limit()).with_room(Box::new(room)),
        ))
    }
}

fn clear(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let owner = name.to_str().and_then(|name| {
            name.strip_prefix("columnar-")?
                .split('-')
                .next()?
                .parse()
                .ok()
        });
        // Another server of the same user can be running.
        let alive = |process: i32| {
            // SAFETY: signal 0 sends nothing. It only asks whether the process is there.
            process == std::process::id() as i32 || unsafe { libc::kill(process, 0) } == 0
        };
        if owner.is_some_and(|process| !alive(process)) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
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
