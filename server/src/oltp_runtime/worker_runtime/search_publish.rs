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
        store::{
            embed::EmbedCounts,
            scan::{ScanDomain, ScanPage, ScanRequest},
        },
    },
    oltp_replication::{
        authority::control::{
            ControlClient,
            search::{SearchRequest, SearchStatus},
        },
        search_rpc::SearchRead,
    },
};
use std::{future::Future, time::Duration};

const PUBLISH_TICK_TIMEOUT: Duration = Duration::from_secs(30);

const TABLES_PER_TICK: u16 = 16;

pub(in crate::oltp_runtime) struct ControlReadiness(pub SearchCluster);

impl SearchReadiness for ControlReadiness {
    fn readiness(&self, table_id: Uuid) -> ResolveFuture<'_, Vec<RangeReadiness>> {
        Box::pin(readiness(&self.0.control, table_id))
    }

    fn embedding_counts<'a>(
        &'a self,
        group: &'a GroupIdentity,
        routing_epoch: u64,
        columns: &'a [ColumnId],
    ) -> ResolveFuture<'a, BTreeMap<ColumnId, EmbedCounts>> {
        Box::pin(async move {
            let leader = self.0.leader(group, routing_epoch).await?;
            self.0
                .client
                .embed_counts(&leader, routing_epoch, columns)
                .await
        })
    }
}

async fn readiness(
    control: &ControlClient,
    table_id: Uuid,
) -> Result<Vec<RangeReadiness>, ProtocolError> {
    let response = control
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
        })
        .collect())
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
        Box::pin(readiness(&self.runtime.services.control_client, table_id))
    }

    fn publish(&self, table_id: Uuid, column: ColumnId) -> ResolveFuture<'_, ()> {
        Box::pin(
            self.runtime
                .publish_search_column(table_id, column, self.authority),
        )
    }
}

/// Include the cadence in the deadline so shutdown can wait for at most one
/// bounded cycle, even if it starts while the publication task is idle.
async fn run_tick(tick: impl Future<Output = ()>) -> Result<(), nabedra_rt::time::Elapsed> {
    nabedra_rt::time::timeout(PUBLISH_TICK_TIMEOUT, async {
        nabedra_rt::time::sleep(Duration::from_secs(1)).await;
        tick.await;
    })
    .await
}

pub(super) async fn run(runtime: Weak<WorkerRuntime>) {
    let mut after = None;
    while let Some(runtime) = runtime.upgrade() {
        if !runtime.accepting.load(Ordering::Acquire) {
            break;
        }
        let result = run_tick(async {
            if !runtime.accepting.load(Ordering::Acquire) {
                return;
            }
            // The Control leader owns assignment work. A delayed reconciliation
            // cannot take the queue owner's opportunity to publish.
            let reconcile = runtime.services.control.search_reconcile_tick();
            let publish = async {
                let Ok(authority) = runtime.index_authority(None).await else {
                    return;
                };
                if let Err(error) = tick(&runtime, authority, &mut after, TABLES_PER_TICK).await {
                    tracing::debug!(code=?error.code, message=%error.message,
                        "search publication interrupted");
                }
            };
            let _ = tokio::join!(reconcile, publish);
        })
        .await;
        if result.is_err() {
            tracing::debug!("search publication tick timed out");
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, future::pending};

    #[tokio::test(start_paused = true)]
    async fn vs14_a_stalled_publication_tick_releases_its_shutdown_join() {
        let started = Cell::new(false);
        let start = nabedra_rt::time::now();
        let joined = nabedra_rt::time::timeout(
            PUBLISH_TICK_TIMEOUT + Duration::from_secs(1),
            run_tick(async {
                started.set(true);
                pending::<()>().await;
            }),
        )
        .await
        .expect("a stalled tick must release the join within its deadline");
        assert!(started.get());
        assert!(joined.is_err());
        assert_eq!(nabedra_rt::time::elapsed(start), PUBLISH_TICK_TIMEOUT);
    }
}
