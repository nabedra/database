//! Where temporary files of queries go.
//!
//! The engine deletes the name of each file as soon as it is open, so the system frees it when the
//! query ends, also when the process is killed. A kill between those two calls leaves a file. Each
//! server has a folder of its own there and keeps it locked while it lives, and a server that starts
//! deletes whatever no living one holds. The system gives the lock back when a process ends, so it says
//! who is alive also in containers, where every server has the same process number.
use crate::protocol::{ErrorCode, Outcome, ProtocolError};
use nabedra_columnar::operators::Disk;
use std::{
    fs::File,
    os::{
        fd::AsRawFd,
        unix::{ffi::OsStrExt, fs::DirBuilderExt},
    },
    path::{Path, PathBuf},
    sync::Arc,
};

/// The directory for temporary files. Without it, the system's one.
const DIRECTORY: &str = "NABEDRA_TEMP_DIR";
/// The most bytes one query can have there. Without it, what is free on that disk.
const LIMIT: &str = "NABEDRA_TEMP_BYTES";

/// The file that a server holds in its folder.
const LOCK: &str = "lock";

pub(crate) struct Temp {
    dir: PathBuf,
    limit: Option<u64>,
    _lock: File,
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
        let all = parent.join(format!("nabedra-queries-{user}"));
        let (dir, lock) = own_folder(&all).map_err(|error| {
            wrong(format!(
                "{DIRECTORY}: temporary files can't be written to {}: {error}",
                parent.display()
            ))
        })?;
        Ok(Self {
            dir,
            limit,
            _lock: lock,
        })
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

/// Deletes what no living server holds, and makes a folder that this one holds.
fn own_folder(all: &Path) -> std::io::Result<(PathBuf, File)> {
    let mut private = std::fs::DirBuilder::new();
    private.recursive(true).mode(0o700).create(all)?;
    // Servers that start at once do this one after the other, so none deletes a folder that another
    // has made and not locked yet.
    let turn = File::open(all)?;
    lock(&turn, libc::LOCK_EX)?;
    for entry in std::fs::read_dir(all)?.flatten() {
        let path = entry.path();
        let is_folder = entry.file_type().is_ok_and(|kind| kind.is_dir());
        let held = is_folder
            && File::open(path.join(LOCK))
                .is_ok_and(|file| lock(&file, libc::LOCK_EX | libc::LOCK_NB).is_err());
        // Something that can't be deleted takes room, and nothing else goes wrong.
        let _ = match (held, is_folder) {
            (true, _) => Ok(()),
            (false, true) => std::fs::remove_dir_all(path),
            (false, false) => std::fs::remove_file(path),
        };
    }
    let own = all.join(format!("server-{}", nabedra_rt::ids::uuid_v4()));
    private.create(&own)?;
    let held = File::create(own.join(LOCK))?;
    lock(&held, libc::LOCK_EX | libc::LOCK_NB)?;
    Ok((own, held))
}

fn lock(file: &File, how: libc::c_int) -> std::io::Result<()> {
    // SAFETY: the file is open while the call runs, and it touches no memory of ours.
    match unsafe { libc::flock(file.as_raw_fd(), how) } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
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
