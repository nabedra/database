//! Compatible observation only. Run bounded synchronous comparison on the finite
//! coordinator executor, before A04 preparation. No ownership or activation.
use super::{
    startup_material::{
        composition::{ApiReady, StartupError},
        identity,
    },
    state::{Control, Provisioning},
    store::LoadedControl,
};
use crate::storage::{CatalogFence, ObjectKey, ObjectStore, Storage, StorageError, WriteCondition};
use nabedra_rt::time::timeout_at;

/// Keeps the exact observed base/token and actual local client/material alive.
/// This value grants no readiness, controller or callback authority.
#[derive(Debug)]
#[allow(dead_code)] // Runtime consumes the retained pair in a later assignment.
pub(crate) struct AttachedConfig {
    loaded: LoadedControl,
    local: ApiReady,
}

/// For C04b1 load/initialize results with an already validated initial candidate.
/// Its bounded codec and body-limit failures cannot be attached. All remaining
/// outcomes fail as unavailable, including ambiguous writes: never infer absence
/// or nonapplication and never resend here. The caller owns deadline/cancellation.
#[allow(dead_code)] // Pending startup caller.
pub(crate) fn control_result(
    result: Result<LoadedControl, StorageError>,
) -> Result<LoadedControl, StartupError> {
    result.map_err(|error| match error {
        StorageError::InvalidCatalog
        | StorageError::UnsupportedCatalog
        | StorageError::LimitExceeded => StartupError::IncompatibleCluster,
        _ => StartupError::StorageUnavailable,
    })
}

/// `expected_name` is supervisor-validated; provisioning is explicitly derived
/// from callback declarations (absent means External), never from this root.
/// Use identically after initial Create, existing observation and race recovery.
#[allow(dead_code)] // Pending startup caller.
pub(crate) fn check_attach(
    loaded: LoadedControl,
    local: ApiReady,
    expected_name: &str,
    expected_provisioning: Provisioning,
) -> Result<AttachedConfig, StartupError> {
    let root = loaded.root();
    let config = &root.config;
    let incompatible = || StartupError::IncompatibleCluster;
    let adapter = match expected_provisioning {
        Provisioning::Managed => Some("meshdb.callbacks.v1"),
        Provisioning::External => None,
    };
    if root.cluster_id != local.prepared.input.value.cluster_id
        || root.name != expected_name
        || config.generation != 2
        || root.provisioning != expected_provisioning
        || config.adapter_contract.as_deref() != adapter
        || config.storage_fingerprint != local.backend.storage.as_str()
        || config.auth_fingerprint != local.authentication.as_str()
        || config.lifecycle_fingerprint != local.lifecycle.as_str()
        || config.worker_semantic_fingerprint != local.backend.worker.as_str()
        || root.template.tls.is_some() != local.prepared.tls.is_some()
        || !local.matches_backend(&root.template)
    {
        return Err(incompatible());
    }
    // The stored exact Template authenticates only itself. Local path spellings
    // are intentionally absent from this comparison and from semantic hashing.
    if root.template.fingerprint().map_err(|_| incompatible())? != config.template_fingerprint
        || identity::lifecycle(&root.timing)
            .map_err(|_| incompatible())?
            .as_str()
            != config.lifecycle_fingerprint
        || identity::worker(
            &root.template,
            &local.backend.storage,
            local.prepared.tls.as_ref(),
        )
        .map_err(|_| incompatible())?
        .as_str()
            != config.worker_semantic_fingerprint
    {
        return Err(incompatible());
    }
    Ok(AttachedConfig { loaded, local })
}

/// Immutable record written first when this server creates a cluster: the
/// cluster ID and the exact catalog fence it proposes. A prefix holding it
/// without both the catalog and the control root is an interrupted first
/// setup. Nothing ever completes one automatically: supervised and native
/// starts refuse it and write nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Bootstrap {
    version: u64,
    cluster_id: uuid::Uuid,
    fence: CatalogFence,
}
const MAX_BOOTSTRAP_BYTES: usize = 4096;

/// Said whenever the server could not prove what the prefix holds.
const UNVERIFIED: &str = "could not verify what this storage prefix holds, so do not delete \
     anything in it. Check that storage is reachable and the credentials allow reads, then \
     retry; if it keeps failing, contact support";

fn optional<T>(result: Result<T, StorageError>) -> Result<Option<T>, StartupError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(StorageError::NotFound) => Ok(None),
        Err(error) => Err(control_result(Err(error)).unwrap_err()),
    }
}
/// One read that only definite answers end: a value, definite absence, or an
/// invalid object. Transient failures retry until `deadline`, then fail as
/// `storage_unavailable` with advice never to delete anything.
async fn settled<T, F, Fut>(
    deadline: tokio::time::Instant,
    mut read: F,
) -> Result<Option<T>, StartupError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, StorageError>>,
{
    loop {
        match optional(read().await) {
            Err(StartupError::StorageUnavailable) => {
                let retry = nabedra_rt::time::now() + std::time::Duration::from_millis(200);
                if retry >= deadline {
                    eprintln!("nabedra-db: {UNVERIFIED}");
                    return Err(StartupError::StorageUnavailable);
                }
                nabedra_rt::time::sleep_until(retry).await;
            }
            result => return result,
        }
    }
}

/// The bootstrap record as read: absent, readable, or present but not readable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Marker {
    Absent,
    Present(Bootstrap),
    Unreadable,
}
async fn load_bootstrap<B: ObjectStore>(
    storage: &Storage<B>,
    deadline: tokio::time::Instant,
) -> Result<Marker, StartupError> {
    let bytes = settled(deadline, || async {
        match storage
            .read(&ObjectKey::bootstrap(), MAX_BOOTSTRAP_BYTES)
            .await
        {
            Ok(object) => Ok(object.bytes),
            Err(StorageError::LimitExceeded) => Ok(Vec::new()),
            Err(error) => Err(error),
        }
    })
    .await?;
    Ok(match bytes {
        None => Marker::Absent,
        Some(bytes) => match serde_json::from_slice::<Bootstrap>(&bytes) {
            Ok(record) if record.version == 1 && record.fence.validate().is_ok() => {
                Marker::Present(record)
            }
            _ => Marker::Unreadable,
        },
    })
}

/// The refusal for an interrupted first setup. It tells the user to delete the
/// prefix only when this check positively read both objects that could hold
/// data and proved there is none: a readable record of this setup, and either
/// definitely no catalog or the empty catalog with the recorded fence. A
/// catalog with another fence or with tables belongs to another server,
/// possibly a live standalone database. Anything unreadable is unverified.
pub(crate) fn interrupted_setup(
    marker: &Marker,
    catalog: Option<&crate::storage::ClusterCatalog>,
) -> &'static str {
    match marker {
        Marker::Present(record)
            if catalog.is_none_or(|c| c.fence == Some(record.fence) && c.tables.is_empty()) =>
        {
            "the first setup of this storage prefix was interrupted before it finished, \
             and the prefix holds no customer data yet. Delete every object under this \
             storage prefix, then run `nabedra database init` again (or use a new, empty \
             prefix)"
        }
        Marker::Present(_) => {
            "the first setup of this storage prefix was interrupted, and another server \
             has since created a database there. Do not delete the prefix. If that \
             database is yours, delete only cluster/bootstrap.json and keep opening it \
             with `nabedra-db serve`; otherwise use a new, empty prefix for the cluster"
        }
        _ => {
            "cluster/bootstrap.json in this storage prefix is not readable, so what the \
             prefix holds could not be verified. Do not delete anything in it; use a new, \
             empty prefix, or contact support"
        }
    }
}

/// For native `serve`: the refusal when the prefix belongs to a supervised
/// cluster, complete or interrupted. Read-only; the control root is checked by
/// existence only. Any read failure is an error, never a verdict.
pub(crate) async fn supervised_prefix<B: ObjectStore>(
    storage: &Storage<B>,
) -> Result<Option<&'static str>, StorageError> {
    match storage.read(&ObjectKey::control(), 0).await {
        Ok(_) | Err(StorageError::LimitExceeded) => {
            return Ok(Some(
                "this storage prefix holds a supervised cluster (cluster/control.json); \
                 `nabedra-db serve` never opens or fences it. Start the cluster with its \
                 config, or use another prefix",
            ));
        }
        Err(StorageError::NotFound) => {}
        Err(error) => return Err(error),
    }
    let marker = match storage
        .read(&ObjectKey::bootstrap(), MAX_BOOTSTRAP_BYTES)
        .await
    {
        Ok(object) => match serde_json::from_slice::<Bootstrap>(&object.bytes) {
            Ok(record) if record.version == 1 && record.fence.validate().is_ok() => {
                Marker::Present(record)
            }
            _ => Marker::Unreadable,
        },
        Err(StorageError::NotFound) => return Ok(None),
        Err(StorageError::LimitExceeded) => Marker::Unreadable,
        Err(error) => return Err(error),
    };
    let catalog = match storage.load_cluster_catalog().await {
        Ok(loaded) => Some(loaded),
        Err(StorageError::NotFound) => None,
        Err(error) => return Err(error),
    };
    Ok(Some(interrupted_setup(
        &marker,
        catalog.as_ref().map(|c| c.catalog()),
    )))
}

/// Startup over a storage prefix, bounded by `deadline`. The roots are read
/// first and nothing is written to an existing prefix:
///
/// - catalog and control root: an established cluster. Attach only after the
///   full identity check (cluster ID, name, credentials, storage, template).
///   The bootstrap record is not read.
/// - control root without a catalog: a lost catalog. Refuse.
/// - bootstrap record (readable or not) without both roots: an interrupted
///   first setup. Refuse.
/// - catalog without a control root or record: a standalone database. Refuse.
///
/// Only an empty prefix is created, by three conditional Creates in one
/// process: the bootstrap record, the catalog with the recorded fence, the
/// control root. A failure between them leaves an interrupted setup that later
/// starts refuse. Transient read failures retry until the deadline and end as
/// `storage_unavailable`, never as a verdict about the prefix.
/// Returns the attachment and whether this call created the cluster.
pub(crate) async fn attach_storage<B: ObjectStore>(
    storage: &Storage<B>,
    initial: &Control,
    fence: CatalogFence,
    deadline: tokio::time::Instant,
    local: ApiReady,
    expected_name: &str,
    expected_provisioning: Provisioning,
) -> Result<(AttachedConfig, bool), StartupError> {
    timeout_at(
        deadline,
        attach_inner(
            storage,
            initial,
            fence,
            deadline,
            local,
            expected_name,
            expected_provisioning,
        ),
    )
    .await
    .unwrap_or_else(|_| {
        eprintln!("nabedra-db: {UNVERIFIED}");
        Err(StartupError::StorageUnavailable)
    })
}
async fn attach_inner<B: ObjectStore>(
    storage: &Storage<B>,
    initial: &Control,
    fence: CatalogFence,
    deadline: tokio::time::Instant,
    local: ApiReady,
    expected_name: &str,
    expected_provisioning: Provisioning,
) -> Result<(AttachedConfig, bool), StartupError> {
    let refused = |message: &str| {
        eprintln!("nabedra-db: {message}");
        StartupError::IncompatibleCluster
    };
    let catalog = settled(deadline, || storage.load_cluster_catalog()).await?;
    if catalog
        .as_ref()
        .is_some_and(|c| c.catalog().owner_cluster.is_some())
    {
        return Err(refused(
            "the storage prefix holds a catalog owned by another cluster",
        ));
    }
    let control = settled(deadline, || storage.load_control(deadline)).await?;
    match (control, catalog) {
        (Some(control), Some(_)) => {
            let attached = check_attach(control, local, expected_name, expected_provisioning)
                .inspect_err(|_| {
                    eprintln!(
                        "nabedra-db: the storage prefix holds a different cluster, or the same \
                         cluster with other credentials; use the config and auth files from \
                         its first launch, unchanged"
                    );
                })?;
            Ok((attached, false))
        }
        // Creation writes the catalog before the control root, so this is a
        // lost catalog, never a setup step: never start an empty database.
        (Some(_), None) => Err(refused(
            "the cluster control root exists but catalog.json is missing; restore the \
             catalog instead of starting an empty database",
        )),
        (None, catalog) => match load_bootstrap(storage, deadline).await? {
            Marker::Absent if catalog.is_some() => Err(refused(
                "the storage prefix holds an existing database without a cluster control \
                 root (a standalone database); open it with `nabedra-db serve`, or use an \
                 empty storage prefix",
            )),
            Marker::Absent => {
                create(
                    storage,
                    initial,
                    fence,
                    deadline,
                    local,
                    expected_name,
                    expected_provisioning,
                )
                .await
            }
            marker => Err(refused(interrupted_setup(
                &marker,
                catalog.as_ref().map(|c| c.catalog()),
            ))),
        },
    }
}
/// First setup of a prefix proven empty: record, catalog, control root.
async fn create<B: ObjectStore>(
    storage: &Storage<B>,
    initial: &Control,
    fence: CatalogFence,
    deadline: tokio::time::Instant,
    local: ApiReady,
    expected_name: &str,
    expected_provisioning: Provisioning,
) -> Result<(AttachedConfig, bool), StartupError> {
    let refused = |message: &str| {
        eprintln!("nabedra-db: {message}");
        StartupError::IncompatibleCluster
    };
    let mine = Bootstrap {
        version: 1,
        cluster_id: initial.cluster_id,
        fence,
    };
    let bytes = serde_json::to_vec(&mine).map_err(|_| StartupError::InvalidConfig)?;
    match storage
        .put(&ObjectKey::bootstrap(), bytes, WriteCondition::Create)
        .await
    {
        Ok(_) => {}
        // A lost reply is settled by a read; only our exact record continues.
        Err(StorageError::Conflict | StorageError::Ambiguous) => {
            if load_bootstrap(storage, deadline).await? != Marker::Present(mine) {
                return Err(refused(
                    "another server started a first setup of this storage prefix at the \
                     same time. Do not delete anything; stop the other setup and use an \
                     empty prefix",
                ));
            }
        }
        Err(error) => return Err(control_result(Err(error)).unwrap_err()),
    }
    let created = match storage
        .initialize_fenced_cluster_catalog(fence, false)
        .await
    {
        Ok(loaded) => Some(loaded),
        Err(StorageError::Conflict) => None,
        Err(error) => return Err(control_result(Err(error)).unwrap_err()),
    };
    if created
        .as_ref()
        .is_none_or(|c| c.catalog().fence != Some(fence))
    {
        // Another server created a catalog first. Advise only from a catalog
        // read in this check; an unreadable or vanished one proves nothing.
        return match settled(deadline, || storage.load_cluster_catalog()).await? {
            Some(current) => Err(refused(interrupted_setup(
                &Marker::Present(mine),
                Some(current.catalog()),
            ))),
            None => {
                eprintln!("nabedra-db: {UNVERIFIED}");
                Err(StartupError::StorageUnavailable)
            }
        };
    }
    let loaded = control_result(storage.initialize_control(initial, deadline).await)?;
    Ok((
        check_attach(loaded, local, expected_name, expected_provisioning)?,
        true,
    ))
}
#[cfg(test)]
pub(super) mod tests;

impl AttachedConfig {
    pub(crate) fn local(&self) -> &ApiReady {
        &self.local
    }
    pub(crate) fn root(&self) -> &super::state::Control {
        self.loaded.root()
    }
    #[allow(dead_code)] // C05 callback reconstruction; runtime caller follows.
    pub(super) fn callback_enrollment(
        &self,
        current: &super::state::Control,
    ) -> Result<&str, StartupError> {
        let retained = self.loaded.root();
        current
            .validate()
            .map_err(|_| StartupError::IncompatibleCluster)?;
        if current.cluster_id != retained.cluster_id
            || current.name != retained.name
            || current.config != retained.config
            || current.provisioning != retained.provisioning
            || current.template != retained.template
            || current.timing != retained.timing
        {
            return Err(StartupError::IncompatibleCluster);
        }
        Ok(&self.local.prepared.auth.enrollment_token)
    }
}
