//! Offline OLAP snapshot export. This module links only in an OLAP executable;
//! importing the shared archive is performed by a separate OLTP executable.
use crate::{
    migration_interchange::{ArchiveHeader, ArchiveSummary, ArchiveWriter, SourceEngine},
    protocol::{ErrorCode, Outcome, ProtocolError},
    storage::{
        KeyRange, LoadedTableNamespace, ObjectKey, ObjectStore, Storage, TableHeadState,
        TableSnapshot,
    },
    worker_pool::WorkerPool,
};
use sha2::{Digest as _, Sha256};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::{
    fs::{File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};
/// Capture the offline namespace and export each referenced shard in order.
/// The source must be kept in its offline write-maintenance window and retained
/// for rollback. A changed snapshot invalidates publication; partial output is
/// never advertised as a completed migration archive.
pub async fn export_offline<B: ObjectStore + Clone + Send + Sync + 'static>(
    storage: Storage<B>,
    pool: &WorkerPool,
    destination: &Path,
) -> Result<ArchiveSummary, ProtocolError> {
    let destination = destination.to_path_buf();
    pool.submit(0, move |_, runtime| {
        let captured = runtime
            .block_on(storage.read(&ObjectKey::catalog(), crate::protocol::MAX_CATALOG_BYTES))
            .map_err(|_| storage_error())?;
        let (namespace, legacy) = match runtime.block_on(storage.load_table_namespace()) {
            Ok(namespace) if !namespace.is_frozen() => (Some(namespace), None),
            Err(crate::storage::StorageError::UnsupportedCatalog) => {
                (None, Some(legacy_tables(&captured.bytes)?))
            }
            _ => return Err(storage_error()),
        };
        let source_snapshot = match &namespace {
            Some(namespace) => {
                runtime.block_on(snapshot_digest(&storage, namespace, &captured.bytes))?
            }
            None => Sha256::digest(&captured.bytes).into(),
        };
        let archive_id = nabedra_rt::ids::uuid_v4();
        let parent = destination
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        if destination.exists() {
            return Err(conflict());
        }
        let temporary = parent.join(format!(".nabedra-export-{archive_id}.partial"));
        let mut cleanup = PartialFile(Some(temporary.clone()));
        let file = OpenOptions::new()
            .create_new(true)
            .mode(0o600)
            .write(true)
            .open(&temporary)
            .map_err(|_| storage_error())?;
        let mut writer = ArchiveWriter::new(
            file,
            ArchiveHeader {
                format_version: 1,
                archive_id,
                source_engine: SourceEngine::Olap,
                source_snapshot,
            },
        )?;
        let mut digest = Sha256::new();
        digest.update(&captured.bytes);
        if let Some(namespace) = &namespace {
            for (name, binding) in namespace.bindings() {
                let snapshot =
                    runtime.block_on(load_snapshot(&storage, namespace, name, binding.table_id))?;
                add_snapshot_digest(&mut digest, &snapshot)?;
                let table = &snapshot.descriptor;
                writer.begin_table(table.clone())?;
                let index = runtime
                    .block_on(storage.open_range_index(
                        table.id,
                        &snapshot.index,
                        table.schema[&table.key],
                    ))
                    .map_err(|_| storage_error())?;
                let all = KeyRange {
                    lower: None,
                    upper: None,
                };
                let mut cursor = index.cursor(&all).map_err(|_| storage_error())?;
                while let Some(located) = runtime
                    .block_on(cursor.next())
                    .map_err(|_| storage_error())?
                {
                    let shard = located.shard;
                    let file = &shard.file;
                    let length = usize::try_from(file.byte_size).map_err(|_| storage_error())?;
                    crate::snapshot::check_memory_shape(
                        table,
                        usize::try_from(file.row_count).map_err(|_| storage_error())?,
                        usize::try_from(file.payload_bytes).map_err(|_| storage_error())?,
                        length,
                    )?;
                    let key = ObjectKey::parse_partition(&file.object, table.id)
                        .map_err(|_| storage_error())?;
                    let object = runtime
                        .block_on(storage.read(&key, length))
                        .map_err(|_| storage_error())?;
                    shard
                        .verify_bytes(&object.bytes)
                        .map_err(|_| storage_error())?;
                    let rows = crate::snapshot::decode_partition(table, object.bytes.into(), file)?;
                    for row in rows {
                        writer.row(row)?;
                    }
                }
                if writer.end_table()?.rows != snapshot.index.row_count {
                    return Err(storage_error());
                }
            }
        } else if let Some(tables) = legacy {
            export_legacy_tables(&storage, runtime, &mut writer, tables)?;
        }
        let exported: [u8; 32] = digest.finalize().into();
        let (mut file, summary) = writer.finish()?;
        file.flush().map_err(|_| storage_error())?;
        file.sync_all().map_err(|_| storage_error())?;
        let current = runtime
            .block_on(storage.read(&ObjectKey::catalog(), crate::protocol::MAX_CATALOG_BYTES))
            .map_err(|_| storage_error())?;
        if current.etag != captured.etag
            || current.bytes != captured.bytes
            || exported != source_snapshot
            || if let Some(namespace) = &namespace {
                runtime.block_on(snapshot_digest(&storage, namespace, &current.bytes))?
                    != source_snapshot
            } else {
                false
            }
        {
            return Err(ProtocolError::new(
                ErrorCode::Conflict,
                "OLAP source changed during offline export",
                Outcome::NotApplied,
            ));
        }
        std::fs::hard_link(&temporary, &destination).map_err(|_| conflict())?;
        File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(|_| storage_error())?;
        std::fs::remove_file(&temporary).map_err(|_| storage_error())?;
        cleanup.0 = None;
        Ok(summary)
    })
    .await?
    .receive()
    .await
}
struct PartialFile(Option<PathBuf>);
impl Drop for PartialFile {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}
fn storage_error() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "offline OLAP export failed",
        Outcome::Unknown,
    )
}
fn conflict() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::Conflict,
        "migration destination already exists or cannot be published",
        Outcome::NotApplied,
    )
}

// A legacy archive reads the manifest already on disk. It shares no startup
// or mutation path with the format-7 namespace.
fn legacy_tables(
    bytes: &[u8],
) -> Result<std::collections::BTreeMap<String, crate::storage::CatalogEntry>, ProtocolError> {
    match crate::storage::Catalog::decode(bytes) {
        Ok(catalog) => Ok(catalog.tables),
        Err(_) => crate::storage::ClusterCatalog::decode(bytes)
            .map(|catalog| catalog.tables)
            .map_err(|_| storage_error()),
    }
}

fn export_legacy_tables<B: ObjectStore>(
    storage: &Storage<B>,
    runtime: &crate::worker_pool::WorkerRuntime,
    writer: &mut ArchiveWriter<File>,
    tables: std::collections::BTreeMap<String, crate::storage::CatalogEntry>,
) -> Result<(), ProtocolError> {
    use crate::storage::TableData;
    for (name, entry) in tables {
        let table = entry.descriptor(&name);
        writer.begin_table(table.clone())?;
        match entry.data {
            TableData::Legacy { snapshot } => {
                let key =
                    ObjectKey::parse_snapshot(&snapshot, table.id).map_err(|_| storage_error())?;
                let object = runtime
                    .block_on(storage.read(&key, crate::snapshot::MAX_ENCODED_SNAPSHOT_BYTES))
                    .map_err(|_| storage_error())?;
                let rows =
                    crate::snapshot::decode(&table, object.bytes.into(), Some(entry.row_count))?;
                crate::engine::validate_partition_rows(&table, &rows, None)?;
                for row in rows {
                    writer.row(row)?;
                }
            }
            TableData::Partitioned { files } => {
                for file in files {
                    let len = usize::try_from(file.byte_size).map_err(|_| storage_error())?;
                    crate::snapshot::check_memory_shape(
                        &table,
                        usize::try_from(file.row_count).map_err(|_| storage_error())?,
                        usize::try_from(file.payload_bytes).map_err(|_| storage_error())?,
                        len,
                    )?;
                    let key = ObjectKey::parse_partition(&file.object, table.id)
                        .map_err(|_| storage_error())?;
                    let object = runtime
                        .block_on(storage.read(&key, len))
                        .map_err(|_| storage_error())?;
                    if object.bytes.len() != len {
                        return Err(storage_error());
                    }
                    let rows =
                        crate::snapshot::decode_partition(&table, object.bytes.into(), &file)?;
                    for row in rows {
                        writer.row(row)?;
                    }
                }
            }
        }
        if writer.end_table()?.rows != entry.row_count {
            return Err(storage_error());
        }
    }
    Ok(())
}

async fn load_snapshot<B: ObjectStore>(
    storage: &Storage<B>,
    namespace: &LoadedTableNamespace,
    name: &str,
    table: uuid::Uuid,
) -> Result<TableSnapshot, ProtocolError> {
    if namespace.resolve(name) != Some(table) {
        return Err(storage_error());
    }
    let head = storage
        .load_table_head(table)
        .await
        .map_err(|_| storage_error())?;
    if head.state() != TableHeadState::Live
        || head.fence() != namespace.fence()
        || head.snapshot().descriptor.name != name
    {
        return Err(storage_error());
    }
    Ok(head.snapshot().clone())
}

fn add_snapshot_digest(digest: &mut Sha256, snapshot: &TableSnapshot) -> Result<(), ProtocolError> {
    let encoded = serde_json::to_vec(snapshot).map_err(|_| storage_error())?;
    digest.update((encoded.len() as u64).to_le_bytes());
    digest.update(encoded);
    Ok(())
}

async fn snapshot_digest<B: ObjectStore>(
    storage: &Storage<B>,
    namespace: &LoadedTableNamespace,
    root: &[u8],
) -> Result<[u8; 32], ProtocolError> {
    let mut digest = Sha256::new();
    digest.update(root);
    for (name, binding) in namespace.bindings() {
        let snapshot = load_snapshot(storage, namespace, name, binding.table_id).await?;
        add_snapshot_digest(&mut digest, &snapshot)?;
    }
    Ok(digest.finalize().into())
}

/// Uses the same retained credential, CA and backend factory as ordinary OLAP
/// startup, but does not initialize, fence or publish any source object.
pub async fn run_configured(
    config: &Path,
    output: &Path,
    confirm: bool,
) -> Result<ArchiveSummary, ProtocolError> {
    if !confirm {
        return Err(ProtocolError::new(
            ErrorCode::ValidationError,
            "offline export requires stopped source writers",
            Outcome::NotApplied,
        ));
    }
    let config = std::fs::canonicalize(config).map_err(|_| storage_error())?;
    let prepared = nabedra_rt::task::spawn_blocking(move || {
        crate::cluster::startup_material::composition::prepare_api(
            &config,
            nabedra_rt::time::now_std() + std::time::Duration::from_secs(30),
        )
    })
    .await
    .map_err(|_| storage_error())?
    .map_err(|_| storage_error())?;
    let ready = prepared
        .connect_async()
        .await
        .map_err(|_| storage_error())?;
    let template = &ready.prepared.input.value.template;
    let namespace = match &template.storage {
        crate::cluster::configuration::Storage::Http(options) => &options.namespace,
        crate::cluster::configuration::Storage::S3(options) => &options.namespace,
    };
    let namespace = crate::storage::Namespace::new(namespace).map_err(|_| storage_error())?;
    let resources = crate::config::WorkerResources {
        max_threads: 1,
        ..template.resources.unwrap_or_default()
    };
    let (pool, workers) =
        WorkerPool::start_with_resources(resources, tokio::runtime::Handle::current())
            .map_err(|_| storage_error())?;
    let storage = Storage::new(ready.backend.client, namespace);
    let result = export_offline(storage, &pool, output).await;
    workers.shutdown().await?;
    result
}
