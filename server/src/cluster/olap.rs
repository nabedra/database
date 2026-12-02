//! Runtime access to sharded OLAP control records.
use crate::{
    node::http::{Result, failure, unavailable},
    protocol::{ErrorCode, Operation},
    storage::{
        CatalogFence, Decision, HistoryBudget, HistoryLookup, ObjectStore, Storage, StorageError,
        TableHeadState,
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
    let head = match storage.load_table_head(binding.table_id()).await {
        Ok(head) => head,
        Err(StorageError::NotFound) => return Ok(None),
        Err(_) => return Err(unavailable()),
    };
    let budget = HistoryBudget::new(
        4096,
        64 << 20,
        nabedra_rt::time::now() + Duration::from_secs(30),
    )
    .map_err(|_| unavailable())?;
    let decision = match storage.lookup_table_decision(&head, &binding, budget).await {
        Ok(HistoryLookup::Found(decision)) => decision,
        Ok(HistoryLookup::Absent) => return Ok(None),
        Ok(HistoryLookup::IdentityConflict) => return Err(failure(ErrorCode::Conflict)),
        Err(_) => return Err(unavailable()),
    };
    if decision.response_status == 200 {
        match crate::protocol::parse_request(decision.request_body.as_bytes())?.operation {
            Operation::Create(create) if head.state() == TableHeadState::Live => {
                let namespace = storage.load_table_namespace().await.map_err(|_| unavailable())?;
                if namespace.binding(&create.name).is_some_and(|b| {
                    b.table_id == head.table_id() && !b.visible
                }) {
                    storage.finish_table_create(head.fence(), head.table_id(), &create.name)
                        .await.map_err(|_| unavailable())?;
                }
            }
            Operation::Drop(_) => storage.finish_table_drop(head.fence(), head.table_id())
                .await.map_err(|_| unavailable())?,
            _ => {}
        }
    }
    Ok(Some(decision))
}

/// Schedule a bounded page on each tick. The cursor cycles even after an
/// empty data listing so delayed uploads to a retired generation are seen.
pub(crate) async fn sweep_page<B: ObjectStore>(
    storage: &Storage<B>,
    owner: Option<Uuid>,
    fence: CatalogFence,
    after: Option<Uuid>,
    cold_start: bool,
) -> std::result::Result<Option<Uuid>, StorageError> {
    let ns = storage.load_table_namespace().await?;
    if ns.is_frozen() || ns.fence() != fence || ns.owner_cluster() != owner {
        return Err(StorageError::Conflict);
    }
    let controls = storage.list_table_controls(after, 16).await?;
    for table in controls.table_ids {
        let result = async {
            let head = storage.load_table_head(table).await?;
            // Only a durable marker proves that a pin's owner drained it.
            // A lease timeout or scheduler takeover alone is insufficient.
            if head.state() == TableHeadState::Retired {
                storage.finish_table_drop(fence, table).await?;
            }
            for pin in head.reader_pins() {
                if storage.resume_reader_pin_release(table, pin).await? {
                    continue;
                }
                if cold_start {
                    match storage.load_reader_pin(table, pin).await {
                        Ok(active) if active.fence().run_id != fence.run_id => {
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
        }.await;
        if let Err(error) = result {
            eprintln!("nabedra-db: OLAP maintenance for {table} will retry ({error})");
        }
    }
    Ok(controls.next)
}
