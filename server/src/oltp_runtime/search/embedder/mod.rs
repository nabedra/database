//! Owner: K. The `nabedra-db search embedder --config embed.toml` process
//! (leases, batched provider calls, circuit breaker, egress rules) and the
//! operator command `retry-embeddings` (role `Worker`, contract-w2 Q13).

/// `nabedra-db search embedder`.
#[derive(Debug, clap::Args)]
pub struct EmbedderOptions {
    /// The embedder's configuration (`embed.toml`).
    #[arg(long)]
    pub config: std::path::PathBuf,
}

/// `nabedra-db search retry-embeddings`, run on a data worker host.
#[derive(Debug, clap::Args)]
pub struct RetryOptions {
    /// The data worker's bootstrap file (its worker TLS and Control).
    #[arg(long)]
    pub bootstrap: std::path::PathBuf,
    /// The table whose failed embeddings are requeued.
    #[arg(long)]
    pub table: String,
    /// Only this column; all embedded columns when absent.
    #[arg(long)]
    pub column: Option<String>,
}

mod process;
pub(super) mod relay;
pub use process::{retry_command, run_command};

pub(crate) mod provider;

use super::ports::{EmbedLeaderClient, EmbeddingProvider, SearchControl, SearchFuture, VoterAddr};
use crate::{
    oltp::mvcc::{MvccKey, store::compare_keys},
    oltp_replication::{
        search_rpc::{
            EmbedModel, FailRequest, LeaseReply, LeaseRequest, LeasedItem, RequeueReply,
            RequeueRequest, SetReply, SetRequest, VecRef,
        },
        types::{ColumnId, Digest, Text},
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use nabedra_oltp_types::owned::serialized_digest;
use nabedra_rt::time::{self, Duration, Instant};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;
use uuid::Uuid;

const LEASE: Duration = Duration::from_secs(60);
const RPC_DEADLINE: Duration = Duration::from_secs(10);
const PROVIDER_DEADLINE: Duration = Duration::from_secs(30);
const SET_CONCURRENCY: usize = 32;
const MAX_SENT: usize = 1 << 16;

pub(crate) struct Config {
    pub poll: Duration,
    pub parallel_ranges: usize,
    pub parallel_calls_per_model: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            poll: Duration::from_millis(250),
            parallel_ranges: 8,
            parallel_calls_per_model: 4,
        }
    }
}

/// WIRE supplies range discovery from current Catalog routes and Control placement.
pub(crate) trait RangeSource: Send + Sync {
    fn ranges(&self) -> SearchFuture<'_, Vec<Range>>;
}

pub(crate) struct Range {
    pub leader: VoterAddr,
    pub routing_epoch: u64,
    pub columns: Vec<(ColumnId, Text<128>)>,
}

pub(crate) struct Ports {
    pub ranges: Arc<dyn RangeSource>,
    pub control: Arc<dyn SearchControl>,
    pub leaders: Arc<dyn EmbedLeaderClient>,
    pub provider: Arc<dyn EmbeddingProvider>,
    scheduler: Arc<Scheduler>,
}

impl Ports {
    pub(crate) fn new(
        ranges: Arc<dyn RangeSource>,
        control: Arc<dyn SearchControl>,
        leaders: Arc<dyn EmbedLeaderClient>,
        provider: Arc<dyn EmbeddingProvider>,
    ) -> Self {
        Self {
            ranges,
            control,
            leaders,
            provider,
            scheduler: Arc::new(Scheduler::default()),
        }
    }
}

pub(crate) async fn run(config: Config, ports: Ports) -> Result<(), ProtocolError> {
    if config.poll.is_zero()
        || config.poll > Duration::from_secs(60)
        || !(1..=128).contains(&config.parallel_ranges)
        || !(1..=32).contains(&config.parallel_calls_per_model)
    {
        return Err(ProtocolError::new(
            ErrorCode::ValidationError,
            "invalid embedder config",
            Outcome::NotApplied,
        ));
    }
    let mut backoff = config.poll;
    loop {
        if sweep(&config, &ports, &ports.scheduler).await.is_ok() {
            backoff = config.poll;
        } else {
            backoff = (backoff * 2).min(Duration::from_secs(60));
        }
        time::sleep(backoff).await;
    }
}

async fn sweep(config: &Config, ports: &Ports, scheduler: &Scheduler) -> Result<(), ProtocolError> {
    let models = time::timeout(RPC_DEADLINE, ports.control.models())
        .await
        .map_err(|_| unavailable())??;
    let models: BTreeMap<_, _> = models
        .iter()
        .map(|model| (model.name.as_str(), model))
        .collect();
    scheduler
        .models
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|model, pace| pace.in_flight != 0 || models.contains_key(model.as_str()));
    let ranges = time::timeout(RPC_DEADLINE, ports.ranges.ranges())
        .await
        .map_err(|_| unavailable())??;
    let jobs = (0..config.parallel_calls_per_model).flat_map(|lane| {
        let models = &models;
        ranges.iter().flat_map(move |range| {
            range.columns.iter().filter_map(move |(column, name)| {
                let model = models.get(name.as_str()).copied();
                (lane == 0 || model.is_some()).then_some((range, *column, name.as_str(), model))
            })
        })
    });
    stream::iter(jobs)
        .map(|(range, column, name, model)| {
            process_column(
                ports,
                scheduler,
                range,
                column,
                name,
                model,
                config.parallel_calls_per_model,
            )
        })
        .buffer_unordered(config.parallel_ranges)
        .for_each(|()| async {})
        .await;
    Ok(())
}

async fn process_column(
    ports: &Ports,
    scheduler: &Scheduler,
    range: &Range,
    column: ColumnId,
    name: &str,
    model: Option<&EmbedModel>,
    parallel_calls: usize,
) {
    // Reserve a model slot before claiming anything on the leader.
    let (mut slot, max_items) = if let Some(model) = model {
        let max = usize::from(model.max_batch).min(SET_CONCURRENCY);
        if max == 0 || model.max_rps == 0 || !(1..=4096).contains(&model.dim) {
            return;
        }
        let Some(slot) = scheduler
            .reserve(name, parallel_calls, time::now() + PROVIDER_DEADLINE)
            .await
        else {
            return;
        };
        (Some(slot), max)
    } else {
        (None, SET_CONCURRENCY)
    };
    // The leader cannot start its lease before this request starts.
    let expires = time::now() + LEASE;
    let request = LeaseRequest {
        group: range.leader.group.clone(),
        routing_epoch: range.routing_epoch,
        columns: vec![column],
        max_items: max_items as u16,
        lease_ms: LEASE.as_millis() as u32,
    };
    let Ok(Ok(LeaseReply::Items { mut items, .. })) =
        time::timeout(RPC_DEADLINE, ports.leaders.lease(&range.leader, request)).await
    else {
        return;
    };
    if items.len() > max_items {
        return;
    }
    items.retain(|item| item.column == column && item.model.as_str() == name);
    if items.is_empty()
        || items.iter().map(|item| item.text.len()).sum::<usize>() > provider::MAX_TEXT_BYTES
    {
        return;
    }
    let Some(model) = model else {
        let reason = format!("embedding model {name} is missing from the registry");
        let _ = time::timeout_at(
            expires,
            stream::iter(&items)
                .map(|item| fail_row(ports, range, item, &reason, true))
                .buffer_unordered(SET_CONCURRENCY)
                .for_each(|()| async {}),
        )
        .await;
        return;
    };
    let Some(slot) = slot.take() else { return };
    process_batch(ports, scheduler, slot, range, model, &items, expires).await;
}

const REFUSED_INPUT: &str = "embedding provider refused this input";

async fn process_batch(
    ports: &Ports,
    scheduler: &Scheduler,
    mut slot: CallSlot<'_>,
    range: &Range,
    model: &EmbedModel,
    items: &[LeasedItem],
    expires: Instant,
) {
    let deadline = expires - 2 * RPC_DEADLINE;
    let Some(mut started) = slot.start(model.max_rps, deadline).await else {
        return;
    };
    let items = scheduler.new_items(items);
    let mut pending = vec![items.as_slice()];
    let mut ambiguous = Vec::new();
    let mut refused = Vec::new();
    let mut updates = Vec::new();
    while let Some(batch) = pending.pop() {
        if batch.is_empty() {
            break;
        }
        let text: Vec<_> = batch.iter().map(|item| item.text.as_str()).collect();
        let result = time::timeout_at(
            deadline.min(started + PROVIDER_DEADLINE),
            ports.provider.embed(model, &text),
        )
        .await;
        match result {
            Ok(Ok(values)) if valid_vectors(model, batch.len(), &values) => {
                slot.record(started, true);
                updates.extend(batch.iter().copied().zip(values));
            }
            Ok(Err(error))
                if matches!(
                    error.code,
                    ErrorCode::ValidationError | ErrorCode::LimitExceeded
                ) =>
            {
                if let [item] = batch {
                    if error.code == ErrorCode::ValidationError {
                        refused.push(*item);
                    } else {
                        ambiguous.push((*item, started));
                    }
                } else {
                    let (left, right) = batch.split_at(batch.len() / 2);
                    pending.extend([right, left]);
                }
            }
            _ => {
                slot.record(started, false);
                break;
            }
        }
        if !pending.is_empty() {
            let Some(next) = slot.start(model.max_rps, deadline).await else {
                break;
            };
            started = next;
        }
    }
    // A successful sibling distinguishes a generic singleton refusal from a
    // model-wide refusal of the same request.
    if !updates.is_empty() {
        refused.extend(ambiguous.into_iter().map(|(item, _)| item));
    } else if let Some((_, started)) = ambiguous.last() {
        slot.record(*started, false);
    }
    drop(slot);
    let work = stream::iter(
        updates
            .into_iter()
            .map(|(item, vector)| (item, Some(vector)))
            .chain(refused.into_iter().map(|item| (item, None))),
    );
    let _ = time::timeout_at(
        expires,
        work.map(|(item, vector)| async move {
            match vector {
                Some(vector) => set_vector(ports, range, item, vector).await,
                None => fail_row(ports, range, item, REFUSED_INPUT, false).await,
            }
        })
        .buffer_unordered(SET_CONCURRENCY)
        .for_each(|()| async {}),
    )
    .await;
}

async fn set_vector(ports: &Ports, range: &Range, item: &LeasedItem, values: Vec<f32>) {
    let vector: Bytes = values
        .into_iter()
        .flat_map(f32::to_le_bytes)
        .collect::<Vec<_>>()
        .into();
    let request = SetRequest {
        group: range.leader.group.clone(),
        routing_epoch: range.routing_epoch,
        key: item.key.clone(),
        column: item.column,
        source_version: item.source_version,
        value: VecRef {
            offset: 0,
            len: vector.len() as u32,
        },
    };
    if let Ok(Ok(SetReply::InvalidBinding { reason })) = time::timeout(
        RPC_DEADLINE,
        ports.leaders.set(&range.leader, request, vector),
    )
    .await
    {
        fail_row(ports, range, item, reason.as_str(), true).await;
    }
}

async fn fail_row(ports: &Ports, range: &Range, item: &LeasedItem, reason: &str, terminal: bool) {
    let Ok(reason) = Text::try_from(reason) else {
        return;
    };
    let request = FailRequest {
        group: range.leader.group.clone(),
        routing_epoch: range.routing_epoch,
        key: item.key.clone(),
        column: item.column,
        source_version: item.source_version,
        id: item.id,
        attempt: item.attempt,
        generation: item.generation,
        terminal,
        reason,
    };
    let _ = time::timeout(RPC_DEADLINE, ports.leaders.fail(&range.leader, request)).await;
}

pub(super) fn valid_vectors(model: &EmbedModel, count: usize, values: &[Vec<f32>]) -> bool {
    values.len() == count
        && values.iter().all(|vector| {
            vector.len() == model.dim as usize && vector.iter().all(|x| x.is_finite())
        })
}

#[derive(Default)]
struct Scheduler {
    models: Mutex<HashMap<String, Pace>>,
    wake: Notify,
    sent: Mutex<Sent>,
}

#[derive(Default)]
struct Sent {
    keys: HashSet<Digest>,
    expiry: VecDeque<(Instant, Digest)>,
}

impl Scheduler {
    fn new_items<'a>(&self, items: &'a [LeasedItem]) -> Vec<&'a LeasedItem> {
        let mut sent = self.sent.lock().unwrap_or_else(|e| e.into_inner());
        let now = time::now();
        while let Some(&(expires, key)) = sent.expiry.front() {
            if expires > now {
                break;
            }
            sent.expiry.pop_front();
            sent.keys.remove(&key);
        }
        let expires = now + LEASE;
        items
            .iter()
            .filter(|item| {
                let Ok(key) =
                    serialized_digest(&(&item.key, item.column, item.source_version, item.id))
                else {
                    return false;
                };
                if sent.keys.len() == MAX_SENT || !sent.keys.insert(key) {
                    return false;
                }
                sent.expiry.push_back((expires, key));
                true
            })
            .collect()
    }

    async fn reserve<'a>(
        &'a self,
        name: &'a str,
        limit: usize,
        deadline: Instant,
    ) -> Option<CallSlot<'a>> {
        loop {
            let wake = self.wake.notified();
            let until = {
                let mut models = self.models.lock().unwrap_or_else(|e| e.into_inner());
                let now = time::now();
                let pace = models
                    .entry(name.to_owned())
                    .or_insert_with(|| Pace::new(now));
                if now >= deadline || now < pace.reopen {
                    return None;
                }
                if pace.leasing || pace.in_flight >= limit {
                    deadline
                } else if pace.next > now {
                    pace.next.min(deadline)
                } else {
                    pace.leasing = true;
                    pace.in_flight += 1;
                    return Some(CallSlot {
                        scheduler: self,
                        name,
                        leasing: true,
                    });
                }
            };
            let _ = time::timeout_at(until, wake).await;
        }
    }
}

struct Pace {
    next: Instant,
    reopen: Instant,
    failures: u32,
    in_flight: usize,
    leasing: bool,
}

impl Pace {
    fn new(now: Instant) -> Self {
        Self {
            next: now,
            reopen: now,
            failures: 0,
            in_flight: 0,
            leasing: false,
        }
    }
}

struct CallSlot<'a> {
    scheduler: &'a Scheduler,
    name: &'a str,
    leasing: bool,
}

impl CallSlot<'_> {
    async fn start(&mut self, max_rps: u32, deadline: Instant) -> Option<Instant> {
        loop {
            let wake = self.scheduler.wake.notified();
            let until = {
                let mut models = self
                    .scheduler
                    .models
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let pace = models.get_mut(self.name)?;
                let now = time::now();
                if now >= deadline || now < pace.reopen {
                    return None;
                }
                if pace.leasing && !self.leasing {
                    deadline
                } else if pace.next > now {
                    pace.next.min(deadline)
                } else {
                    pace.next =
                        now + Duration::from_nanos(1_000_000_000u64.div_ceil(u64::from(max_rps)));
                    pace.leasing = false;
                    self.leasing = false;
                    self.scheduler.wake.notify_waiters();
                    return Some(now);
                }
            };
            let _ = time::timeout_at(until, wake).await;
        }
    }

    fn record(&self, started: Instant, success: bool) {
        let mut models = self
            .scheduler
            .models
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(pace) = models.get_mut(self.name) {
            if success {
                // A call already running when the breaker opened cannot close it.
                if started >= pace.reopen {
                    pace.failures = 0;
                }
            } else {
                pace.failures = pace.failures.saturating_add(1);
                pace.reopen = time::now() + Duration::from_secs(1 << pace.failures.min(5));
                self.scheduler.wake.notify_waiters();
            }
        }
    }
}

impl Drop for CallSlot<'_> {
    fn drop(&mut self) {
        let mut models = self
            .scheduler
            .models
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(pace) = models.get_mut(self.name) {
            pace.in_flight -= 1;
            if self.leasing {
                pace.leasing = false;
            }
            self.scheduler.wake.notify_waiters();
        }
    }
}

pub(crate) trait RequeueClient: Send + Sync {
    fn requeue<'a>(
        &'a self,
        node: &'a VoterAddr,
        req: RequeueRequest,
    ) -> SearchFuture<'a, RequeueReply>;
}

impl RequeueClient for super::worker::SearchClient {
    fn requeue<'a>(
        &'a self,
        node: &'a VoterAddr,
        req: RequeueRequest,
    ) -> SearchFuture<'a, RequeueReply> {
        Box::pin(super::worker::SearchClient::requeue(self, node, req))
    }
}

/// Operator-only listing, paged after the given key and incarnation.
/// The adapter resolves the table's ranges and reads the current leaders.
pub(crate) trait FailedEmbeddings: Send + Sync {
    fn ranges(&self, table: Uuid) -> SearchFuture<'_, Vec<VoterAddr>>;
    fn failed<'a>(
        &'a self,
        node: &'a VoterAddr,
        after: Option<(MvccKey, ColumnId)>,
    ) -> SearchFuture<'a, FailedPage>;
}

pub(crate) struct FailedPage {
    pub requests: Vec<RequeueRequest>,
    pub next: Option<(MvccKey, ColumnId)>,
}

pub(crate) async fn retry(
    table: Uuid,
    column: Option<ColumnId>,
    source: &dyn FailedEmbeddings,
    client: &dyn RequeueClient,
) -> Result<u64, ProtocolError> {
    let nodes = time::timeout(RPC_DEADLINE, source.ranges(table))
        .await
        .map_err(|_| unavailable())??;
    let mut total = 0u64;
    for node in nodes {
        let mut after = None;
        loop {
            let page = time::timeout(RPC_DEADLINE, source.failed(&node, after.clone()))
                .await
                .map_err(|_| unavailable())??;
            if page.requests.len() > provider::MAX_BATCH
                || after.as_ref().zip(page.next.as_ref()).is_some_and(
                    |((key, column), (next, next_column))| {
                        !compare_keys(key, next)
                            .then(column.cmp(next_column))
                            .is_lt()
                    },
                )
            {
                return Err(unavailable());
            }
            for request in page.requests {
                if request.group != node.group
                    || !matches!(request.key, MvccKey::Row { table_id, .. } if table_id == table)
                {
                    return Err(unavailable());
                }
                if column.is_some_and(|id| id != request.column) {
                    continue;
                }
                let reply = time::timeout(RPC_DEADLINE, client.requeue(&node, request))
                    .await
                    .map_err(|_| {
                        ProtocolError::new(
                            ErrorCode::OutcomeUnknown,
                            "embedding requeue outcome unknown",
                            Outcome::Unknown,
                        )
                    })??;
                match reply {
                    RequeueReply::Requeued { .. } => {
                        total = total.checked_add(1).ok_or_else(unavailable)?
                    }
                    RequeueReply::Unmatched => {}
                    RequeueReply::NotLeader { .. } => return Err(unavailable()),
                }
            }
            let Some(next) = page.next else { break };
            after = Some(next);
        }
    }
    Ok(total)
}

fn unavailable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::SearchUnavailable,
        "embedding service unavailable",
        Outcome::NotApplied,
    )
}

#[cfg(test)]
mod tests;
