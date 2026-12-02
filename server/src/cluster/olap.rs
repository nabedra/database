//! Runtime access to sharded OLAP control records.
use crate::{
    node::http::{Result, failure, unavailable},
    protocol::ErrorCode,
    storage::{
        CatalogFence, Decision, HistoryBudget, NamespaceSweepCursor, ObjectStore, Storage,
        StorageError, TableHeadState,
    },
};
use std::time::Duration;
use uuid::Uuid;

pub(crate) async fn decision<B: ObjectStore>(
    storage: &Storage<B>,
    request_id: Uuid,
    exact_body: Option<&[u8]>,
) -> Result<Option<Decision>> {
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
) -> Result<Option<Decision>> {
    let budget = HistoryBudget::new(
        4096,
        64 << 20,
        nabedra_rt::time::now() + Duration::from_secs(30),
    )
    .map_err(|_| unavailable())?;
    storage
        .replay_table_request(binding, budget)
        .await
        .map_err(|_| unavailable())
}

#[derive(Default)]
pub(crate) struct MaintenanceCursor {
    fence: Option<CatalogFence>,
    tables: Option<Uuid>,
    metadata: Option<NamespaceSweepCursor>,
}

impl MaintenanceCursor {
    pub(crate) fn complete(&self) -> bool {
        self.tables.is_none() && self.metadata.is_none()
    }
}

/// Schedule one bounded page from each listing on each tick.

pub(crate) async fn sweep_page<B: ObjectStore>(
    storage: &Storage<B>,
    owner: Option<Uuid>,
    fence: CatalogFence,
    cursor: &mut MaintenanceCursor,
    cold_start: bool,
) -> std::result::Result<(), StorageError> {
    let ns = storage.load_table_namespace().await?;
    if ns.is_frozen() || ns.fence() != fence || ns.owner_cluster() != owner {
        return Err(StorageError::Conflict);
    }
    if cursor.fence != Some(fence) {
        *cursor = MaintenanceCursor {
            fence: Some(fence),
            ..MaintenanceCursor::default()
        };
    }
    let MaintenanceCursor {
        tables, metadata, ..
    } = cursor;
    let (tables, ()) = tokio::join!(
        async {
            *tables = sweep_tables(storage, owner, fence, *tables, cold_start).await?;
            Ok::<_, StorageError>(())
        },
        async {
            match storage
                .sweep_namespace_metadata(fence, metadata.clone(), 16)
                .await
            {
                Ok(next) => *metadata = next,
                Err(error) => {
                    eprintln!("nabedra-db: OLAP namespace maintenance will retry ({error})");
                }
            }
        },
    );
    tables
}

async fn sweep_tables<B: ObjectStore>(
    storage: &Storage<B>,
    owner: Option<Uuid>,
    fence: CatalogFence,
    after: Option<Uuid>,
    cold_start: bool,
) -> std::result::Result<Option<Uuid>, StorageError> {
    let controls = storage.list_table_controls(after, 16).await?;
    for table in controls.table_ids {
        let result = async {
            let head = storage.load_table_head(table).await?;
            // Resume early stream releases once admitted reads have settled.
            if head.state() == TableHeadState::Retired {
                storage.finish_table_drop(fence, table).await?;
            }
            for pin in head.reader_pins() {
                if storage.resume_reader_pin_release(table, pin).await? {
                    continue;
                }
                if cold_start {
                    match storage.load_reader_pin(table, pin).await {
                        Ok(active)
                            if active.hard_expires_at().is_none()
                                && active.fence().run_id != fence.run_id =>
                        {
                            // Read the pin before checking authority. If a
                            // newer run had already acquired it, this check
                            // sees that run's namespace and refuses release.
                            let current = storage.load_table_namespace().await?;
                            if current.fence() != fence
                                || current.is_frozen()
                                || current.owner_cluster() != owner
                            {
                                return Err(StorageError::Conflict);
                            }
                            storage.release_reader_pin(table, pin).await?;
                        }
                        Ok(_) | Err(StorageError::NotFound) => {}
                        Err(error) => return Err(error),
                    }
                }
            }
            if head.state() == TableHeadState::Retired {
                storage.sweep_retired_table(table, 128).await?;
            }
            Ok::<_, StorageError>(())
        }
        .await;
        if let Err(error) = result {
            eprintln!("nabedra-db: OLAP maintenance for {table} will retry ({error})");
        }
    }
    Ok(controls.next)
}
