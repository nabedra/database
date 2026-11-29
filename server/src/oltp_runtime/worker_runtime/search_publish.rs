use super::*;
use crate::{
    oltp::mvcc::planner::{
        ResolveFuture,
        search_ddl::{BuildingTable, PublishPort, RangeReadiness, SearchReadiness, publish_tick},
    },
    oltp_replication::{
        authority::control::{
            ControlClient,
            search::{SearchRequest, SearchStatus},
        },
        search_rpc::SearchRead,
    },
};
use std::time::Duration;

pub(super) struct ControlReadiness(pub Arc<ControlClient>);

impl SearchReadiness for ControlReadiness {
    fn readiness(&self, table_id: Uuid) -> ResolveFuture<'_, Vec<RangeReadiness>> {
        Box::pin(async move {
            let response = self
                .0
                .search(SearchRequest::Read(SearchRead::Status { table_id }))
                .await?;
            let status = response.decode_section::<SearchStatus>(0)?;
            Ok(status
                .ranges
                .iter()
                .map(|range| RangeReadiness {
                    group_id: range.group_id,
                    ready: range.ready.clone(),
                    lag_ms: range.lag_ms,
                    ..Default::default()
                })
                .collect())
        })
    }
}

struct Publisher {
    runtime: Arc<WorkerRuntime>,
    authority: Authority,
    tables: Vec<BuildingTable>,
}

impl PublishPort for Publisher {
    fn building(&self) -> ResolveFuture<'_, Vec<BuildingTable>> {
        Box::pin(async { Ok(self.tables.clone()) })
    }

    fn readiness(&self, table_id: Uuid) -> ResolveFuture<'_, Vec<RangeReadiness>> {
        let control = ControlReadiness(self.runtime.services.control_client.clone());
        Box::pin(async move { control.readiness(table_id).await })
    }

    fn publish(&self, table_id: Uuid, column: ColumnId) -> ResolveFuture<'_, ()> {
        Box::pin(
            self.runtime
                .publish_search_column(table_id, column, self.authority),
        )
    }
}

pub(super) async fn run(runtime: Weak<WorkerRuntime>) {
    let mut sweep = automatic_split::Sweep::default();
    loop {
        nabedra_rt::time::sleep(Duration::from_secs(1)).await;
        let Some(runtime) = runtime.upgrade() else {
            break;
        };
        if !runtime.accepting.load(Ordering::Acquire) {
            break;
        }
        // Assignment work belongs to the Control leader, even when it is
        // distinct from the worker that owns Catalog mutation authority.
        let _ = runtime.services.control.search_reconcile_tick().await;
        let Ok(authority) = runtime.index_authority(None).await else {
            continue;
        };
        if let Err(error) = tick(&runtime, authority, &mut sweep).await {
            tracing::debug!(code=?error.code, message=%error.message, "search publication interrupted");
        }
    }
}

async fn tick(
    runtime: &Arc<WorkerRuntime>,
    authority: Authority,
    sweep: &mut automatic_split::Sweep,
) -> Result<(), ProtocolError> {
    let pin = runtime
        .services
        .catalog
        .snapshot(ReadTs::new(u64::MAX).map_err(|_| unknown())?, authority)?;
    let mut tables = BTreeSet::new();
    // Read a bounded slice of the durable inventory on each pass, including
    // after a restart or a change of queue owner.
    for _ in 0..16 {
        match sweep.next(runtime).await {
            Ok(Some(record)) => {
                if let GroupKind::Data { table_id, .. } = record.identity.kind {
                    tables.insert(table_id);
                }
            }
            Ok(None) => break,
            Err(error) => {
                *sweep = automatic_split::Sweep::default();
                return Err(error);
            }
        }
    }
    let mut building = Vec::new();
    for table in tables {
        match runtime.planner.search_building(&pin, table).await {
            Ok(Some(table)) => building.push(table),
            Ok(None) => {}
            Err(error) => tracing::debug!(?error, %table, "search Catalog table unavailable"),
        }
    }
    publish_tick(&Publisher {
        runtime: runtime.clone(),
        authority,
        tables: building,
    })
    .await?;
    Ok(())
}
