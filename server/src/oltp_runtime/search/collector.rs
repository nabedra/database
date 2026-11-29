//! Collects MVCC history on led search ranges at the Timestamp retention cut.
use crate::{
    oltp::{
        mvcc::store::{
            Fault, ParticipantCommand, ParticipantHandle, ParticipantReply,
            search::{COLLECT_ROWS, CollectVersions},
        },
        pool::{ByteClass, WorkerSharedResources},
    },
    oltp_replication::{
        authority::{
            consensus::ConsensusFuture,
            timestamp::{DirectTimestampSource, TimestampService},
        },
        owned::OwnedCommand,
        service_rpc::direct::registered_replicas,
        types::{Authority, GroupKind, ReadTs},
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

const INTERVAL: Duration = Duration::from_secs(30);
const TIMEOUT: Duration = Duration::from_secs(5);

static PAGES: AtomicU64 = AtomicU64::new(0);
static ROWS: AtomicU64 = AtomicU64::new(0);
static VERSIONS: AtomicU64 = AtomicU64::new(0);
static VECTORS: AtomicU64 = AtomicU64::new(0);
static REFUSED: AtomicU64 = AtomicU64::new(0);
static INTERRUPTED: AtomicU64 = AtomicU64::new(0);

pub(crate) fn stats() -> serde_json::Value {
    serde_json::json!({
        "pages": PAGES.load(Relaxed),
        "rows": ROWS.load(Relaxed),
        "versions": VERSIONS.load(Relaxed),
        "vectors": VECTORS.load(Relaxed),
        "refused": REFUSED.load(Relaxed),
        "interrupted": INTERRUPTED.load(Relaxed),
    })
}

pub(super) struct Running(tokio::task::JoinHandle<()>);

impl Running {
    pub(super) async fn stop(mut self) {
        self.0.abort();
        let _ = (&mut self.0).await;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(super) fn spawn(
    shared: &Arc<WorkerSharedResources>,
    timestamps: Arc<dyn DirectTimestampSource>,
    retention: Arc<dyn TimestampService>,
) -> Running {
    let shared = Arc::downgrade(shared);
    Running(nabedra_rt::task::spawn(async move {
        let mut ticks = nabedra_rt::time::interval(INTERVAL);
        ticks.set_missed_tick_behavior(nabedra_rt::time::MissedTickBehavior::Delay);
        ticks.tick().await;
        loop {
            ticks.tick().await;
            let Some(shared) = shared.upgrade() else {
                return;
            };
            let mut cut = None;
            for handle in registered_replicas(&shared) {
                if let Err(error) = visit(
                    &handle,
                    &*timestamps,
                    |authority| retention.advance_floor(authority, None),
                    &mut cut,
                )
                .await
                {
                    INTERRUPTED.fetch_add(1, Relaxed);
                    tracing::debug!(
                        group = %handle.identity().group_id, code = ?error.code,
                        message = %error.message, "search collection interrupted"
                    );
                }
            }
        }
    }))
}

/// Reuse a cut across the worker's led ranges of the same authority. The TSO
/// watermark includes the entire reserved direct window. Cap the cut at an
/// issued timestamp so the floor leaves the unused tail available for writes.
pub(super) async fn visit<'a>(
    handle: &ParticipantHandle,
    timestamps: &dyn DirectTimestampSource,
    advance_floor: impl FnOnce(Authority) -> ConsensusFuture<'a, u64>,
    cut: &mut Option<(Authority, ReadTs)>,
) -> Result<(), ProtocolError> {
    let clock = handle.direct_clock()?;
    let Some(token) = clock.leader_token() else {
        return Ok(());
    };
    let authority = nabedra_rt::time::timeout(TIMEOUT, handle.collection_authority())
        .await
        .map_err(|_| unavailable("version collection config read timed out"))??;
    let Some(authority) = authority else {
        return Ok(());
    };
    let safe_ts = match *cut {
        Some((owner, ts)) if owner == authority => ts,
        _ => {
            let ts = nabedra_rt::time::timeout(TIMEOUT, async {
                let issued = timestamps.allocate_direct(1).await?.first();
                let durable = advance_floor(authority).await?;
                ReadTs::new(durable.min(issued.get()))
                    .map_err(|_| unavailable("no Timestamp retention cut"))
            })
            .await
            .map_err(|_| unavailable("Timestamp retention advance timed out"))??;
            *cut = Some((authority, ts));
            ts
        }
    };
    let log = nabedra_rt::time::timeout(TIMEOUT, handle.collection_log())
        .await
        .map_err(|_| unavailable("version collection log read timed out"))??;
    if clock.leader_token() == Some(token) {
        let safe_ts = log.oldest.map_or(safe_ts, |at| safe_ts.min(at));
        collect_range(handle, authority, safe_ts, log.through, COLLECT_ROWS).await?;
    }
    Ok(())
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Collected {
    pub(super) pages: u64,
    pub(super) rows: u64,
    pub(super) versions: u64,
    pub(super) vectors: u64,
    pub(super) refused: Option<Fault>,
}

/// One sweep. A new leader starts with no continuation, and every page
/// commits its floor and deletes together.
pub(super) async fn collect_range(
    handle: &ParticipantHandle,
    authority: Authority,
    safe_ts: ReadTs,
    through: u64,
    max_rows: u16,
) -> Result<Collected, ProtocolError> {
    let GroupKind::Data { table_id, .. } = handle.identity().kind else {
        return Err(unavailable("version collection requires a Data group"));
    };
    let group = handle.identity().group_id;
    let clock = handle.direct_clock()?;
    let mut stats = Collected::default();
    let Some(token) = clock.leader_token() else {
        return Ok(stats);
    };
    let collect = CollectVersions {
        authority,
        table_id,
        safe_ts,
        through,
        after: None,
        vector_after: None,
        max_rows,
    };
    let mut command = OwnedCommand::new_owned(
        ParticipantCommand::CollectVersions(collect),
        handle.resources(),
        ByteClass::Progress,
    )?;
    loop {
        if clock.leader_token() != Some(token) {
            break;
        }
        let ParticipantCommand::CollectVersions(collect) = command.payload()? else {
            return Err(unavailable("invalid collection continuation"));
        };
        let reply = {
            let _timer = nabedra_resources::perf_stage!("search.gc.apply_page").timer();
            nabedra_rt::time::timeout(TIMEOUT, handle.propose(command.clone()))
                .await
                .map_err(|_| unavailable("version collection proposal timed out"))??
                .reply
        };
        let (rows, versions, vectors, next) = match reply {
            ParticipantReply::VersionsCollected {
                rows,
                versions,
                vectors,
                next,
                vector_after,
            } => {
                let next = next
                    .map(|after| {
                        let next = CollectVersions {
                            after: Some(after),
                            vector_after,
                            ..collect.clone()
                        };
                        OwnedCommand::new_owned(
                            ParticipantCommand::CollectVersions(next),
                            handle.resources(),
                            ByteClass::Progress,
                        )
                    })
                    .transpose()?;
                (rows, versions, vectors, next)
            }
            ParticipantReply::VersionsCollectedWide {
                rows,
                versions,
                vectors,
                digest,
                vector_after,
            } => {
                let mut collect = collect.clone();
                collect.vector_after = vector_after;
                let next = nabedra_rt::time::timeout(
                    TIMEOUT,
                    handle.wide_collection_command(collect, rows, digest),
                )
                .await
                .map_err(|_| unavailable("version collection bookmark read timed out"))??;
                (rows, versions, vectors, next)
            }
            ParticipantReply::Rejected(fault) => {
                REFUSED.fetch_add(1, Relaxed);
                stats.refused = Some(fault);
                break;
            }
            _ => return Err(unavailable("unexpected version collection reply")),
        };
        PAGES.fetch_add(1, Relaxed);
        ROWS.fetch_add(u64::from(rows), Relaxed);
        VERSIONS.fetch_add(versions, Relaxed);
        VECTORS.fetch_add(vectors, Relaxed);
        stats.pages = stats.pages.saturating_add(1);
        stats.rows = stats.rows.saturating_add(u64::from(rows));
        stats.versions = stats.versions.saturating_add(versions);
        stats.vectors = stats.vectors.saturating_add(vectors);
        tracing::trace!(%group, safe_ts = safe_ts.get(), rows, versions, vectors, "search collection page");
        let Some(next) = next else {
            break;
        };
        command = next;
    }
    tracing::debug!(
        %group, safe_ts = safe_ts.get(), pages = stats.pages, rows = stats.rows,
        versions = stats.versions, vectors = stats.vectors, refused = ?stats.refused,
        "search collection sweep"
    );
    Ok(stats)
}

fn unavailable(message: &'static str) -> ProtocolError {
    ProtocolError::new(ErrorCode::StorageUnavailable, message, Outcome::NotApplied)
}
