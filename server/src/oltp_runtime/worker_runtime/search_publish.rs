use super::*;
use crate::{
    oltp::mvcc::{
        MvccKey,
        catalog::{NameRecord, OwnedRecord, decode_canonical},
        planner::{
            ResolveFuture,
            search_ddl::{
                BuildingTable, PublishPort, RangeReadiness, SearchReadiness, publish_tick,
            },
        },
        store::scan::{ScanDomain, ScanPage, ScanRequest},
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

const TABLES_PER_TICK: u16 = 16;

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
    table: BuildingTable,
}

impl PublishPort for Publisher {
    fn building(&self) -> ResolveFuture<'_, Vec<BuildingTable>> {
        Box::pin(async { Ok(vec![self.table.clone()]) })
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
    let mut after = None;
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
        if let Err(error) = tick(&runtime, authority, &mut after, TABLES_PER_TICK).await {
            tracing::debug!(code=?error.code, message=%error.message, "search publication interrupted");
        }
    }
}

pub(super) async fn tick(
    runtime: &Arc<WorkerRuntime>,
    authority: Authority,
    after: &mut Option<MvccKey>,
    max_items: u16,
) -> Result<(), ProtocolError> {
    let catalog = &runtime.services.catalog;
    let pin = catalog.snapshot(ReadTs::new(u64::MAX).map_err(|_| unknown())?, authority)?;
    // Table names are stable across splits. The next pass resumes by key
    // against the current Catalog, even when the group inventory changed.
    let page = catalog
        .participant()
        .scan_page(ScanRequest {
            domain: ScanDomain::CatalogNames,
            read_ts: pin.read_ts,
            after: after.clone(),
            after_owner: None,
            lower: None,
            upper: None,
            max_items,
            max_bytes: 64 << 10,
        })
        .await?;
    let (records, exhausted) = match page.payload()? {
        ScanPage::Blocked { txn, manifest } => {
            return runtime
                .help_intent(IntentRef {
                    txn: *txn,
                    manifest: *manifest,
                })
                .await;
        }
        ScanPage::Records { records, exhausted } => (records, *exhausted),
    };
    for record in records.iter() {
        // Advance before fetching readiness or fencing. A slow table gets
        // another attempt after the sweep, and later tables get a turn.
        *after = Some(record.key.clone());
        let Some(value) = &record.value else {
            continue;
        };
        let name: OwnedRecord<NameRecord> =
            decode_canonical(catalog.resources(), value.clone()).await?;
        let table = match runtime.planner.search_building(&pin, name.table_id).await {
            Ok(Some(table)) => table,
            Ok(None) => continue,
            Err(error) => {
                tracing::debug!(?error, table=%name.table_id, "search Catalog table unavailable");
                continue;
            }
        };
        if let Err(error) = publish_tick(&Publisher {
            runtime: runtime.clone(),
            authority,
            table,
        })
        .await
        {
            tracing::debug!(code=?error.code, message=%error.message, table=%name.table_id,
                "search publication interrupted");
        }
    }
    if exhausted {
        *after = None;
    }
    Ok(())
}
