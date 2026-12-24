//! Runtime access to sharded OLAP control records.
use crate::{
    node::http::{Result, failure, unavailable},
    protocol::ErrorCode,
    storage::{
        CatalogFence, HistoryBudget, NamespaceSweepCursor, ObjectStore, Storage, StorageError,
        SweepOutcome, TableHeadState, Unused,
    },
};
use std::time::Duration;
use uuid::Uuid;

/// How a change ended, as the bucket remembers it.
#[derive(Clone)]
pub(crate) struct Ended {
    pub request_id: Uuid,
    /// The digest of the request, in hexadecimal.
    pub request_sha256: String,
    pub response_status: u16,
    pub response_body: String,
}

impl Ended {
    fn new(
        binding: &crate::storage::TableRequestBinding,
        response_status: u16,
        response_body: String,
    ) -> Self {
        Self {
            request_id: binding.request_id(),
            request_sha256: binding.body_digest().into(),
            response_status,
            response_body,
        }
    }
}

pub(crate) async fn decision<B: ObjectStore>(
    storage: &Storage<B>,
    request_id: Uuid,
    exact_body: Option<&[u8]>,
) -> Result<Option<Ended>> {
    let binding = match storage.load_table_request(request_id).await {
        Ok(binding) => binding,
        Err(StorageError::NotFound) => return Ok(None),
        Err(_) => return Err(unavailable()),
    };
    if exact_body.is_some_and(|body| !binding.matches_body(body)) {
        return Err(failure(ErrorCode::Conflict));
    }
    replay(storage, &binding).await
}

pub(crate) async fn replay<B: ObjectStore>(
    storage: &Storage<B>,
    binding: &crate::storage::TableRequestBinding,
) -> Result<Option<Ended>> {
    if let Some(refusal) = binding.refusal() {
        return Ok(Some(Ended::new(
            binding,
            refusal.status,
            refusal.body.clone(),
        )));
    }
    let budget = HistoryBudget::new(
        4096,
        64 << 20,
        nabedra_rt::time::now() + Duration::from_secs(30),
    )
    .map_err(|_| unavailable())?;
    let found = storage
        .replay_table_request(binding, budget)
        .await
        .map_err(|_| unavailable())?;
    Ok(found.map(|found| Ended::new(binding, found.response_status, found.response_body)))
}

/// Lets a change that an earlier leader accepted go on under this one, or finds how it ended. The
/// bucket decides: the change is made once, whoever still has a copy of the request.
pub(crate) async fn readmit<B: ObjectStore>(
    storage: &Storage<B>,
    binding: crate::storage::TableRequestBinding,
    fence: CatalogFence,
) -> Result<std::result::Result<crate::storage::TableRequestBinding, Ended>> {
    if binding.admitted_fence() == Some(fence) && binding.refusal().is_none() {
        return Ok(Ok(binding));
    }
    let current = storage
        .load_table_namespace()
        .await
        .map_err(|_| unavailable())?;
    if current.is_frozen() || current.fence() != fence {
        return Err(unavailable());
    }
    // The last write of the earlier leader can have come before the fence.
    if let Some(ended) = replay(storage, &binding).await? {
        return Ok(Err(ended));
    }
    // Everything stopped since then, and whoever asked was told that the change was given up.
    if (binding.admitted_fence()).is_none_or(|admitted| admitted.run_id != fence.run_id) {
        return Err(crate::node::http::operation_error(
            ErrorCode::NotFound,
            "mutation was fenced before publication",
        ));
    }
    let binding = storage
        .readmit_table_request(binding.request_id(), fence)
        .await
        .map_err(|_| unavailable())?;
    Ok(Ok(binding))
}

/// The metadata of a table gets a new generation once a minute, and what the last one left is
/// deleted after that. A pass that began this long after a change has cleaned up after it.
const GENERATION: Duration = Duration::from_secs(65);

/// What still has to be cleaned up. Without it nobody looks.
#[derive(Default)]
pub(crate) struct CleanUp(std::sync::Mutex<Debt>);
#[derive(Default)]
struct Debt {
    /// The last change that may have left something behind, in Unix milliseconds.
    since: Option<u64>,
    /// When a file may be old enough to be removed that nothing names any more. Nothing has to change
    /// until then.
    later: Option<u64>,
    /// When the last pass of each lane began that left nothing to a later one.
    passes: [u64; 2],
}

impl CleanUp {
    /// Something changed that may leave files behind.
    pub(crate) fn owe(&self) {
        self.0.lock().unwrap().since = Some(crate::node::queue_runtime::now_ms());
    }
    pub(crate) fn is_owed(&self) -> bool {
        let debt = self.0.lock().unwrap();
        debt.since.is_some()
            || (debt.later).is_some_and(|later| later <= crate::node::queue_runtime::now_ms())
    }
    /// A pass of this lane that began then is over.
    pub(crate) fn passed(&self, lane: usize, began: u64, cursor: &mut MaintenanceCursor) {
        {
            let mut debt = self.0.lock().unwrap();
            debt.passes[lane] = debt.passes[lane].max(began);
            if let MaintenancePosition::Tables(_, unused) = &mut cursor.position {
                if debt.since.is_some() {
                    unused.changed(began);
                }
                debt.later = unused.next();
            }
        }
        let cleaned = self.cleaned();
        let mut debt = self.0.lock().unwrap();
        debt.since = debt.since.filter(|since| *since >= cleaned);
    }
    /// Everything that changed before this time is clean.
    pub(crate) fn cleaned(&self) -> u64 {
        let [tables, names] = self.0.lock().unwrap().passes;
        tables.min(names.saturating_sub(GENERATION.as_millis() as u64))
    }
    /// Another process cleaned up what changed before this time, and looks at the files later.
    pub(crate) fn settle(&self, cleaned: u64) {
        let mut debt = self.0.lock().unwrap();
        debt.since = debt.since.filter(|since| *since >= cleaned);
        debt.later = debt.later.filter(|later| *later >= cleaned);
    }
}

pub(crate) struct MaintenanceCursor {
    fence: Option<CatalogFence>,
    position: MaintenancePosition,
    /// When the pass that goes on began, in Unix milliseconds.
    began: Option<u64>,
    /// The pass met something that a later one has to finish.
    left: bool,
}

enum MaintenancePosition {
    Tables(Option<Uuid>, Unused),
    Namespace(Option<NamespaceSweepCursor>),
}

impl MaintenanceCursor {
    pub(crate) fn lanes() -> [Self; 2] {
        [
            MaintenancePosition::Tables(None, Unused::default()),
            MaintenancePosition::Namespace(None),
        ]
        .map(|position| Self {
            fence: None,
            position,
            began: None,
            left: false,
        })
    }

    pub(crate) fn reset(&mut self) {
        self.fence = None;
        self.began = None;
        match &mut self.position {
            MaintenancePosition::Tables(after, _) => *after = None,
            MaintenancePosition::Namespace(after) => *after = None,
        }
    }

    pub(crate) fn complete(&self) -> bool {
        match &self.position {
            MaintenancePosition::Tables(after, _) => after.is_none(),
            MaintenancePosition::Namespace(after) => after.is_none(),
        }
    }
}

/// Each lane runs independently. Slow reachability checks leave table
/// maintenance and lease renewal free to progress. Returns when the pass began once it is complete
/// and has left nothing to a later one.
pub(crate) async fn sweep_page<B: ObjectStore>(
    storage: &Storage<B>,
    owner: Option<Uuid>,
    fence: CatalogFence,
    cursor: &mut MaintenanceCursor,
) -> std::result::Result<Option<u64>, StorageError> {
    let ns = storage.load_table_namespace().await?;
    storage.check_clock()?;
    if ns.is_frozen() || ns.fence() != fence || ns.owner_cluster() != owner {
        return Err(StorageError::Conflict);
    }
    if cursor.fence != Some(fence) {
        cursor.reset();
        cursor.fence = Some(fence);
    }
    if cursor.began.is_none() {
        cursor.began = Some(crate::node::queue_runtime::now_ms());
        cursor.left = false;
    }
    match &mut cursor.position {
        MaintenancePosition::Tables(after, unused) => {
            let page = nabedra_rt::time::timeout(
                Duration::from_secs(10),
                sweep_tables(storage, fence, *after, &mut cursor.left),
            )
            .await;
            // The page is tried again, and its tables are looked at again.
            *after = page.map_err(|_| StorageError::Unavailable)??;
            let now = crate::node::queue_runtime::now_ms();
            let step = unused.step(storage, now);
            let step = nabedra_rt::time::timeout(Duration::from_secs(60), step).await;
            // A bucket that never says what it has must not keep a machine leading for ever.
            if let Err(error) = step.unwrap_or(Err(StorageError::Unavailable)) {
                eprintln!(
                    "nabedra-db: files that no table names stay for another hour, because the bucket \
                     could not list or delete them ({error})"
                );
                unused.put_off(now);
            }
        }
        MaintenancePosition::Namespace(after) => {
            // Every store request has its own deadline. A mark may complete
            // enough healthy I/O to exceed the table lane's page timeout.
            // A shutdown or wrong fence drops it before reusing its cursor.
            let mark = storage.sweep_namespace_metadata(fence, after.clone(), 16);
            let fence_changed = async {
                loop {
                    nabedra_rt::time::sleep(Duration::from_secs(2)).await;
                    if let Ok(ns) = storage.load_table_namespace().await
                        && (ns.is_frozen() || ns.fence() != fence || ns.owner_cluster() != owner)
                    {
                        break;
                    }
                }
            };
            *after = tokio::select! {
                result = mark => result?,
                () = fence_changed => return Err(StorageError::Conflict),
            };
        }
    }
    if !cursor.complete() {
        return Ok(None);
    }
    Ok(cursor.began.take().filter(|_| !cursor.left))
}

async fn sweep_tables<B: ObjectStore>(
    storage: &Storage<B>,
    fence: CatalogFence,
    after: Option<Uuid>,
    left: &mut bool,
) -> std::result::Result<Option<Uuid>, StorageError> {
    let controls = storage.list_table_controls(after, 16).await?;
    for table in controls.table_ids {
        let result = async {
            let head = storage.load_table_head(table).await?;
            // Resume early stream releases once admitted reads have settled.
            if head.state() == TableHeadState::Retired {
                storage.finish_table_drop(fence, table).await?;
            }
            let mut done = true;
            for pin in head.reader_pins() {
                done &= storage.resume_reader_pin_release(table, pin).await?;
            }
            if head.state() == TableHeadState::Retired {
                let swept = storage.sweep_retired_table(table, 128).await?;
                done &= swept == SweepOutcome::Empty;
            }
            Ok::<_, StorageError>(done)
        }
        .await;
        *left |= !matches!(result, Ok(true));
        if let Err(error) = result {
            eprintln!("nabedra-db: OLAP maintenance for {table} will retry ({error})");
        }
    }
    Ok(controls.next)
}
