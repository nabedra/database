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
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

const INTERVAL: Duration = Duration::from_secs(30);
const TIMEOUT: Duration = Duration::from_secs(5);
const LOG_TIMEOUT: Duration = Duration::from_millis(750);
pub(super) const TICK_PAGES: u16 = 16;
const PRESCAN_PAGES: usize = 32;

static PROPOSALS: AtomicU64 = AtomicU64::new(0);
static SKIPPED_RANGES: AtomicU64 = AtomicU64::new(0);
static PAGES: AtomicU64 = AtomicU64::new(0);
static ROWS: AtomicU64 = AtomicU64::new(0);
static VERSIONS: AtomicU64 = AtomicU64::new(0);
static VECTORS: AtomicU64 = AtomicU64::new(0);
static REFUSED: AtomicU64 = AtomicU64::new(0);
static INTERRUPTED: AtomicU64 = AtomicU64::new(0);

pub(crate) fn stats() -> serde_json::Value {
    serde_json::json!({
        "proposals": PROPOSALS.load(Relaxed),
        "skipped_ranges": SKIPPED_RANGES.load(Relaxed),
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
        let mut sweeps = HashMap::new();
        let mut last = None;
        loop {
            ticks.tick().await;
            let Some(shared) = shared.upgrade() else {
                return;
            };
            tick(
                registered_replicas(&shared),
                &*timestamps,
                |authority| retention.advance_floor(authority, None),
                &mut sweeps,
                &mut last,
            )
            .await;
        }
    }))
}

pub(super) async fn tick<'a>(
    mut replicas: Vec<Arc<ParticipantHandle>>,
    timestamps: &dyn DirectTimestampSource,
    advance_floor: impl Fn(Authority) -> ConsensusFuture<'a, u64>,
    sweeps: &mut HashMap<uuid::Uuid, Sweep>,
    last: &mut Option<uuid::Uuid>,
) {
    let mut cut = None;
    let mut remaining = TICK_PAGES;
    replicas.retain(|handle| {
        handle
            .direct_clock()
            .is_ok_and(|clock| clock.leader_token().is_some())
    });
    replicas.sort_unstable_by_key(|handle| handle.identity().group_id);
    sweeps.retain(|id, sweep: &mut Sweep| {
        sweep.next.is_some()
            && replicas
                .binary_search_by_key(id, |handle| handle.identity().group_id)
                .is_ok()
    });
    let next = replicas.partition_point(|handle| Some(handle.identity().group_id) <= *last);
    replicas.rotate_left(next);
    for handle in replicas {
        if remaining == 0 {
            break;
        }
        let group = handle.identity().group_id;
        *last = Some(group);
        if let Err(error) = visit(
            &handle,
            timestamps,
            &advance_floor,
            &mut cut,
            sweeps.entry(group).or_default(),
            &mut remaining,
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

/// Reuse a cut across the worker's led ranges of the same authority. The TSO
/// watermark includes the entire reserved direct window. Cap the cut at an
/// issued timestamp so the floor leaves the unused tail available for writes.
pub(super) async fn visit<'a>(
    handle: &ParticipantHandle,
    timestamps: &dyn DirectTimestampSource,
    advance_floor: impl FnOnce(Authority) -> ConsensusFuture<'a, u64>,
    cut: &mut Option<(Authority, ReadTs)>,
    sweep: &mut Sweep,
    remaining: &mut u16,
) -> Result<(), ProtocolError> {
    let clock = handle.direct_clock()?;
    let Some(token) = clock.leader_token() else {
        return Ok(());
    };
    let authority = nabedra_rt::time::timeout(TIMEOUT, handle.collection_authority())
        .await
        .map_err(|_| unavailable("version collection config read timed out"))??;
    let Some(authority) = authority else {
        *sweep = Sweep::default();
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
    let log = nabedra_rt::time::timeout(LOG_TIMEOUT, handle.collection_log())
        .await
        .map_err(|_| unavailable("version collection log read timed out"))??;
    if clock.leader_token() == Some(token) {
        let safe_ts = log.oldest.map_or(safe_ts, |at| safe_ts.min(at));
        let GroupKind::Data { table_id, .. } = handle.identity().kind else {
            return Err(unavailable("version collection requires a Data group"));
        };
        let command = CollectVersions {
            authority,
            table_id,
            safe_ts,
            through: log.through,
            after: None,
            vector_after: None,
            max_rows: COLLECT_ROWS,
        };
        collect_range(handle, command, sweep, remaining).await?;
    }
    Ok(())
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Collected {
    pub(super) proposals: u64,
    pub(super) skipped: bool,
    pub(super) pages: u64,
    pub(super) rows: u64,
    pub(super) versions: u64,
    pub(super) vectors: u64,
    pub(super) refused: Option<Fault>,
}

#[derive(Default)]
pub(super) struct Sweep {
    next: Option<OwnedCommand<ParticipantCommand>>,
}

/// A slice of one range's sweep. Preserve a bounded, charged continuation at
/// the end of the tick and recheck the range's cut before the next slice.
pub(super) async fn collect_range(
    handle: &ParticipantHandle,
    mut start: CollectVersions,
    sweep: &mut Sweep,
    remaining: &mut u16,
) -> Result<Collected, ProtocolError> {
    let group = handle.identity().group_id;
    let clock = handle.direct_clock()?;
    let mut stats = Collected::default();
    let Some(token) = clock.leader_token() else {
        return Ok(stats);
    };
    if *remaining == 0 {
        return Ok(stats);
    }
    if let Some(saved) = &sweep.next
        && let ParticipantCommand::CollectVersions(saved) = saved.payload()?
        && saved.authority == start.authority
    {
        start.after.clone_from(&saved.after);
        if saved.safe_ts <= start.safe_ts {
            start.safe_ts = saved.safe_ts;
            start.vector_after = saved.vector_after;
        }
    }
    let safe_ts = start.safe_ts;
    sweep.next = Some(OwnedCommand::new_owned(
        ParticipantCommand::CollectVersions(start),
        handle.resources(),
        ByteClass::Data,
    )?);
    for _ in 0..PRESCAN_PAGES {
        if *remaining == 0 || clock.leader_token() != Some(token) {
            break;
        }
        let Some(command) = sweep.next.clone() else {
            break;
        };
        let ParticipantCommand::CollectVersions(collect) = command.payload()? else {
            return Err(unavailable("invalid collection continuation"));
        };
        let probe = nabedra_rt::time::timeout(TIMEOUT, handle.probe_collection(collect.clone()))
            .await
            .map_err(|_| unavailable("version collection prescan timed out"))??;
        if !probe.eligible {
            sweep.next = probe.next;
            if sweep.next.is_none() && stats.proposals == 0 {
                stats.skipped = true;
                SKIPPED_RANGES.fetch_add(1, Relaxed);
            }
            continue;
        }
        if clock.leader_token() != Some(token) {
            break;
        }
        *remaining -= 1;
        stats.proposals += 1;
        PROPOSALS.fetch_add(1, Relaxed);
        let reply = {
            let _timer = nabedra_resources::perf_stage!("search.gc.apply_page").timer();
            nabedra_rt::time::timeout(TIMEOUT, handle.propose(command.clone()))
                .await
                .map_err(|_| unavailable("version collection proposal timed out"))??
                .reply
        };
        let (rows, versions, vectors, next) = match reply {
            ParticipantReply::VersionsCollected {
                lowered_to,
                rows,
                versions,
                vectors,
                next,
                vector_after,
            } => {
                let next = next
                    .map(|after| {
                        let next = CollectVersions {
                            safe_ts: lowered_to.unwrap_or(collect.safe_ts),
                            after: Some(after),
                            vector_after,
                            ..collect.clone()
                        };
                        OwnedCommand::new_owned(
                            ParticipantCommand::CollectVersions(next),
                            handle.resources(),
                            ByteClass::Data,
                        )
                    })
                    .transpose()?;
                (rows, versions, vectors, next)
            }
            ParticipantReply::VersionsCollectedWide {
                lowered_to,
                rows,
                advance,
                versions,
                vectors,
                digest,
                vector_after,
            } => {
                let mut collect = collect.clone();
                collect.safe_ts = lowered_to.unwrap_or(collect.safe_ts);
                collect.vector_after = vector_after;
                let next = nabedra_rt::time::timeout(
                    TIMEOUT,
                    handle.wide_collection_command(collect, advance, digest),
                )
                .await
                .map_err(|_| unavailable("version collection bookmark read timed out"))??;
                (rows, versions, vectors, next)
            }
            ParticipantReply::Rejected(fault) => {
                REFUSED.fetch_add(1, Relaxed);
                stats.refused = Some(fault);
                // Defer this range so it can start again with fresh bounds.
                sweep.next = None;
                return Ok(stats);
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
        sweep.next = next;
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
