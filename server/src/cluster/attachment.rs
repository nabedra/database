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

/// Immutable record of one supervised cluster creation. It is created before
/// the catalog and names the cluster and the exact catalog fence it proposes,
/// so an interrupted creation can resume, while a catalog that any other
/// server created (a native database, or a concurrent create winner) cannot
/// match it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Bootstrap {
    version: u64,
    cluster_id: uuid::Uuid,
    fence: CatalogFence,
}
const MAX_BOOTSTRAP_BYTES: usize = 4096;

fn optional<T>(result: Result<T, StorageError>) -> Result<Option<T>, StartupError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(StorageError::NotFound) => Ok(None),
        Err(error) => Err(control_result(Err(error)).unwrap_err()),
    }
}
async fn load_bootstrap<B: ObjectStore>(
    storage: &Storage<B>,
) -> Result<Option<Bootstrap>, StartupError> {
    let Some(object) = optional(
        storage
            .read(&ObjectKey::bootstrap(), MAX_BOOTSTRAP_BYTES)
            .await,
    )?
    else {
        return Ok(None);
    };
    let record: Bootstrap =
        serde_json::from_slice(&object.bytes).map_err(|_| StartupError::IncompatibleCluster)?;
    if record.version != 1 || record.fence.validate().is_err() {
        return Err(StartupError::IncompatibleCluster);
    }
    Ok(Some(record))
}
/// One conditional Create; a conflict or lost reply is settled by one read.
async fn create_bootstrap<B: ObjectStore>(
    storage: &Storage<B>,
    record: Bootstrap,
) -> Result<Bootstrap, StartupError> {
    let bytes = serde_json::to_vec(&record).map_err(|_| StartupError::InvalidConfig)?;
    match storage
        .put(&ObjectKey::bootstrap(), bytes, WriteCondition::Create)
        .await
    {
        Ok(_) => Ok(record),
        Err(StorageError::Conflict | StorageError::Ambiguous) => load_bootstrap(storage)
            .await?
            .ok_or(StartupError::StorageUnavailable),
        Err(error) => Err(control_result(Err(error)).unwrap_err()),
    }
}

/// Startup over a storage prefix, bounded by `deadline`. The roots are read
/// first, and nothing is written until the stored control root matches this
/// identity, or until the prefix provably holds no database:
///
/// 1. `cluster/bootstrap.json` (cluster ID and proposed catalog fence),
/// 2. the catalog with exactly that fence,
/// 3. the control root, then the identity check.
///
/// Each step is one conditional Create. A failure or crash between steps
/// leaves a state that the same identity resumes, and that any other identity
/// is refused on without a write. A catalog without a control root and without
/// a matching bootstrap record is an existing (standalone) database: it is
/// refused, never adopted. A cold start fences only later, after this check.
/// Returns the attachment and whether this cluster is still in its creation.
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
    .unwrap_or(Err(StartupError::StorageUnavailable))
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
    let catalog = optional(storage.load_cluster_catalog().await)?;
    if catalog
        .as_ref()
        .is_some_and(|c| c.catalog().owner_cluster.is_some())
    {
        return Err(refused(
            "the storage prefix holds a catalog owned by another cluster",
        ));
    }
    if let Some(control) = optional(storage.load_control(deadline).await)? {
        let attached = check_attach(control, local, expected_name, expected_provisioning)
            .inspect_err(|_| {
                eprintln!(
                    "nabedra-db: the storage prefix holds a different cluster; use the \
                     config and auth files from its first launch, unchanged"
                );
            })?;
        // Creation writes the catalog before the control root, so a control
        // root without a catalog means the catalog was lost: never recreate it.
        if catalog.is_none() {
            return Err(refused(
                "the cluster control root exists but catalog.json is missing; restore the \
                 catalog instead of starting an empty database",
            ));
        }
        return Ok((attached, false));
    }
    let cluster_id = initial.cluster_id;
    let record = match load_bootstrap(storage).await? {
        Some(record) => record,
        None if catalog.is_some() => {
            return Err(refused(
                "the storage prefix holds an existing database without a cluster control \
                 root (a standalone database); open it with `nabedra-db serve`, or choose \
                 an empty storage prefix",
            ));
        }
        None => {
            create_bootstrap(
                storage,
                Bootstrap {
                    version: 1,
                    cluster_id,
                    fence,
                },
            )
            .await?
        }
    };
    if record.cluster_id != cluster_id {
        return Err(refused(
            "the storage prefix holds an unfinished creation of a different cluster; \
             start it with that cluster's config and auth files to finish it",
        ));
    }
    let created = match catalog {
        Some(catalog) => catalog,
        None => match storage
            .initialize_fenced_cluster_catalog(record.fence, false)
            .await
        {
            Ok(loaded) => loaded,
            Err(StorageError::Conflict) => storage
                .load_cluster_catalog()
                .await
                .map_err(|error| control_result(Err(error)).unwrap_err())?,
            Err(error) => return Err(control_result(Err(error)).unwrap_err()),
        },
    };
    if created.catalog().fence != Some(record.fence) || created.catalog().owner_cluster.is_some() {
        return Err(refused(
            "another server created a database in this storage prefix; it is not adopted",
        ));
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
