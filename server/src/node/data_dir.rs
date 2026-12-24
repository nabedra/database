//! The directory on a machine's own disk for what outlives a process: accepted work, and copies of
//! files of the bucket.
use std::{
    io,
    path::{Path, PathBuf},
};
use uuid::Uuid;

/// Where a machine keeps its data. Without it that is next to the configuration of the machine, and for
/// a worker that is configured by hand in the directory for temporary files.
const DIRECTORY: &str = "NABEDRA_DATA_DIR";
/// Where a machine is, such as the availability zone. Copies of accepted work go to other zones first.
const ZONE: &str = "NABEDRA_ZONE";

/// `config` is the configuration of the machine that this process is.
pub(super) fn open(config: Option<&Path>, cluster: Uuid, node: Uuid) -> io::Result<PathBuf> {
    let root = match (std::env::var_os(DIRECTORY), config) {
        (Some(set), _) if !set.is_empty() => PathBuf::from(set),
        (_, Some(config)) => config.with_extension("data"),
        _ => std::env::temp_dir().join("nabedra-data"),
    };
    // Several machines can have the same directory when somebody tries a cluster on one computer.
    let own = root.join(format!("{cluster}.{node}"));
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(&own)?;
    Ok(own)
}

pub(super) fn zone() -> Option<String> {
    std::env::var(ZONE).ok().filter(|zone| !zone.is_empty())
}
