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

/// Said when storage could not be read within the startup deadline.
pub(crate) const UNVERIFIED: &str = "could not read this storage prefix, so nothing was \
     changed. Check that storage is reachable and the credentials allow reads, then retry; \
     if it keeps failing, contact support";
/// Said for any prefix whose first setup is not complete. It never advises
/// removing anything: a setup may be in progress or have just completed.
pub(crate) const INCOMPLETE_SETUP: &str = "the first setup of this storage prefix did not \
     complete, or another server is setting it up right now. Nothing was changed. If you \
     are setting up a new database, run `nabedra database init` with a new, empty prefix. \
     If a server is already running on this prefix, use its saved configuration";

fn optional<T>(result: Result<T, StorageError>) -> Result<Option<T>, StartupError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(StorageError::NotFound) => Ok(None),
        Err(error) => Err(control_result(Err(error)).unwrap_err()),
    }
}
/// One read that only definite answers end: a value, definite absence, or an
/// invalid object. Transient failures retry until `deadline`, then fail as
/// `storage_unavailable`, changing nothing and advising nothing about the prefix.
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

/// The bootstrap record as read. A withdrawn record is what a refused setup
/// leaves after it took back its own record: it counts as absent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Marker {
    Absent,
    Withdrawn(String),
    Present(Bootstrap, String),
    Unreadable,
}
/// Written over a setup's own record, conditional on that record's ETag,
/// when the setup refuses after writing it.
const WITHDRAWN: &[u8] = br#"{"version":1,"withdrawn":true}"#;
fn is_withdrawn(bytes: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(bytes)
        .is_ok_and(|v| v == serde_json::json!({"version":1,"withdrawn":true}))
}
async fn load_bootstrap<B: ObjectStore>(
    storage: &Storage<B>,
    deadline: tokio::time::Instant,
) -> Result<Marker, StartupError> {
    let object = settled(deadline, || async {
        match storage
            .read(&ObjectKey::bootstrap(), MAX_BOOTSTRAP_BYTES)
            .await
        {
            Ok(object) => Ok((object.bytes, object.etag)),
            Err(StorageError::LimitExceeded) => Ok((Vec::new(), String::new())),
            Err(error) => Err(error),
        }
    })
    .await?;
    Ok(match object {
        None => Marker::Absent,
        Some((bytes, etag)) if is_withdrawn(&bytes) && !etag.is_empty() => Marker::Withdrawn(etag),
        Some((bytes, etag)) => match serde_json::from_slice::<Bootstrap>(&bytes) {
            Ok(record)
                if record.version == 1 && record.fence.validate().is_ok() && !etag.is_empty() =>
            {
                Marker::Present(record, etag)
            }
            _ => Marker::Unreadable,
        },
    })
}
/// Take back this setup's own record: one conditional write on its exact
/// ETag. If the record changed, it is left alone. A crash before this leaves
/// the record in place (a known, rare case of two setups at once).
async fn withdraw<B: ObjectStore>(storage: &Storage<B>, etag: &str) {
    let _ = storage
        .put(
            &ObjectKey::bootstrap(),
            WITHDRAWN.to_vec(),
            WriteCondition::Match(etag),
        )
        .await;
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
    match storage
        .read(&ObjectKey::bootstrap(), MAX_BOOTSTRAP_BYTES)
        .await
    {
        Ok(object) if is_withdrawn(&object.bytes) => Ok(None),
        Ok(_) | Err(StorageError::LimitExceeded) => Ok(Some(INCOMPLETE_SETUP)),
        Err(StorageError::NotFound) => Ok(None),
        Err(error) => Err(error),
    }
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
    let namespace = settled(deadline, || storage.load_table_namespace()).await?;
    let control = settled(deadline, || storage.load_control(deadline)).await?;
    match (control, namespace) {
        (Some(control), Some(namespace)) => {
            if namespace.owner_cluster() != Some(control.root().cluster_id) {
                return Err(refused("the storage prefix is not owned by this cluster"));
            }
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
            Marker::Absent | Marker::Withdrawn(_) if catalog.is_some() => Err(refused(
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
                    None,
                )
                .await
            }
            Marker::Withdrawn(etag) => {
                create(
                    storage,
                    initial,
                    fence,
                    deadline,
                    local,
                    expected_name,
                    expected_provisioning,
                    Some(etag),
                )
                .await
            }
            Marker::Present(..) | Marker::Unreadable => Err(refused(INCOMPLETE_SETUP)),
        },
    }
}
/// First setup of a prefix proven empty (or holding only a withdrawn record,
/// replaced conditionally on its ETag): record, catalog, control root. A setup
/// that refuses after writing its record withdraws that exact record first.
#[allow(clippy::too_many_arguments)]
async fn create<B: ObjectStore>(
    storage: &Storage<B>,
    initial: &Control,
    fence: CatalogFence,
    deadline: tokio::time::Instant,
    local: ApiReady,
    expected_name: &str,
    expected_provisioning: Provisioning,
    replace: Option<String>,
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
    let condition = match &replace {
        Some(etag) => WriteCondition::Match(etag),
        None => WriteCondition::Create,
    };
    let ours = match storage.put(&ObjectKey::bootstrap(), bytes, condition).await {
        Ok(etag) if !etag.is_empty() => etag,
        // A lost reply is settled by a read; only our exact record continues.
        Ok(_) | Err(StorageError::Conflict | StorageError::Ambiguous) => {
            match load_bootstrap(storage, deadline).await? {
                Marker::Present(record, etag) if record == mine => etag,
                _ => return Err(refused(INCOMPLETE_SETUP)),
            }
        }
        Err(error) => return Err(control_result(Err(error)).unwrap_err()),
    };
    // A server that created a catalog after our first read must not be
    // blocked by our record: recheck, and take the record back if so.
    match settled(deadline, || storage.load_table_namespace()).await {
        Ok(None) => {}
        Ok(Some(_)) => {
            withdraw(storage, &ours).await;
            return Err(refused(INCOMPLETE_SETUP));
        }
        Err(error) => {
            withdraw(storage, &ours).await;
            return Err(error);
        }
    }
    let created = match storage
        .initialize_table_namespace(fence, Some(initial.cluster_id))
        .await
    {
        Ok(loaded) => Some(loaded),
        Err(StorageError::Conflict) => None,
        Err(error) => return Err(control_result(Err(error)).unwrap_err()),
    };
    if created
        .as_ref()
        .is_none_or(|c| c.fence() != fence || c.owner_cluster() != Some(initial.cluster_id) || c.is_frozen())
    {
        // Another server created a catalog first: take back our record, refuse.
        withdraw(storage, &ours).await;
        return Err(refused(INCOMPLETE_SETUP));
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
