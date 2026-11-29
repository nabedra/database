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

pub async fn run_command(_options: EmbedderOptions) -> Result<(), &'static str> {
    Err(super::NOT_BUILT)
}

pub async fn retry_command(_options: RetryOptions) -> Result<(), &'static str> {
    Err(super::NOT_BUILT)
}

pub(crate) mod provider;

use super::ports::{EmbedLeaderClient, EmbeddingProvider, SearchControl, SearchFuture, VoterAddr};
use crate::{
    oltp::mvcc::{MvccKey, store::compare_keys},
    oltp_replication::{
        search_rpc::{
            EmbedModel, FailRequest, LeaseReply, LeaseRequest, LeasedItem, RequeueReply,
            RequeueRequest, SetReply, SetRequest, VecRef,
        },
        types::{ColumnId, Text},
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use nabedra_rt::time::{self, Duration, Instant};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};
use uuid::Uuid;

const LEASE: Duration = Duration::from_secs(60);
const RPC_DEADLINE: Duration = Duration::from_secs(10);
const PROVIDER_DEADLINE: Duration = Duration::from_secs(30);

pub(crate) struct Config {
    pub poll: Duration,
    pub parallel_ranges: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            poll: Duration::from_millis(250),
            parallel_ranges: 8,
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
    pub columns: Vec<ColumnId>,
}

pub(crate) struct Ports {
    pub ranges: Arc<dyn RangeSource>,
    pub control: Arc<dyn SearchControl>,
    pub leaders: Arc<dyn EmbedLeaderClient>,
    pub provider: Arc<dyn EmbeddingProvider>,
}

pub(crate) async fn run(config: Config, ports: Ports) -> Result<(), ProtocolError> {
    if config.poll.is_zero()
        || config.poll > Duration::from_secs(60)
        || !(1..=128).contains(&config.parallel_ranges)
    {
        return Err(ProtocolError::new(
            ErrorCode::ValidationError,
            "invalid embedder config",
            Outcome::NotApplied,
        ));
    }
    let pace = Mutex::new(HashMap::new());
    let mut backoff = config.poll;
    loop {
        if sweep(&config, &ports, &pace).await.is_ok() {
            backoff = config.poll;
        } else {
            backoff = (backoff * 2).min(Duration::from_secs(60));
        }
        time::sleep(backoff).await;
    }
}

async fn sweep(
    config: &Config,
    ports: &Ports,
    pace: &Mutex<HashMap<String, Pace>>,
) -> Result<(), ProtocolError> {
    let models = time::timeout(RPC_DEADLINE, ports.control.models())
        .await
        .map_err(|_| unavailable())??;
    let models: BTreeMap<_, _> = models
        .iter()
        .map(|model| (model.name.as_str(), model))
        .collect();
    pace.lock()
        .unwrap_or_else(|e| e.into_inner())
        .retain(|model, _| models.contains_key(model.as_str()));
    let ranges = time::timeout(RPC_DEADLINE, ports.ranges.ranges())
        .await
        .map_err(|_| unavailable())??;
    let models = &models;
    stream::iter(ranges)
        .map(|range| process_range(ports, pace, models, range))
        .buffer_unordered(config.parallel_ranges)
        .for_each(|()| async {})
        .await;
    Ok(())
}

async fn process_range(
    ports: &Ports,
    pace: &Mutex<HashMap<String, Pace>>,
    models: &BTreeMap<&str, &EmbedModel>,
    range: Range,
) {
    if range.columns.is_empty() {
        return;
    }
    let request = LeaseRequest {
        group: range.leader.group.clone(),
        routing_epoch: range.routing_epoch,
        columns: range.columns.clone(),
        max_items: provider::MAX_BATCH as u16,
        lease_ms: LEASE.as_millis() as u32,
    };
    let Ok(Ok(LeaseReply::Items { items, .. })) =
        time::timeout(RPC_DEADLINE, ports.leaders.lease(&range.leader, request)).await
    else {
        return;
    };
    if items.len() > provider::MAX_BATCH {
        return;
    }
    let mut groups: BTreeMap<&str, Vec<&LeasedItem>> = BTreeMap::new();
    for item in &items {
        if range.columns.contains(&item.column) && item.text.len() <= provider::MAX_TEXT_BYTES {
            groups.entry(item.model.as_str()).or_default().push(item);
        }
    }
    for (name, mut items) in groups {
        let Some(model) = models.get(name).copied() else {
            let reason = format!("embedding model {name} is missing from the registry");
            for item in items {
                fail_row(ports, &range, item, &reason, true).await;
            }
            continue;
        };
        let max = usize::from(model.max_batch).min(provider::MAX_BATCH);
        if max == 0 || model.max_rps == 0 || !(1..=4096).contains(&model.dim) {
            continue;
        }
        while !items.is_empty() {
            let mut bytes = 0;
            let count = items
                .iter()
                .take(max)
                .take_while(|item| {
                    bytes += item.text.len();
                    bytes <= provider::MAX_TEXT_BYTES
                })
                .count();
            let batch: Vec<_> = items.drain(..count).collect();
            if !try_call(pace, model, time::now()) {
                // The lease is advisory. The next lease can retry after the
                // model's backoff, without recording a provider error.
                break;
            }
            process_batch(ports, pace, &range, model, &batch).await;
        }
    }
}

async fn process_batch(
    ports: &Ports,
    pace: &Mutex<HashMap<String, Pace>>,
    range: &Range,
    model: &EmbedModel,
    items: &[&LeasedItem],
) {
    let deadline = time::now() + LEASE - 2 * RPC_DEADLINE;
    let mut pending = vec![items];
    let mut ambiguous = Vec::new();
    let mut accepted = false;
    while let Some(batch) = pending.pop() {
        let text: Vec<_> = batch.iter().map(|item| item.text.as_str()).collect();
        let result = time::timeout(PROVIDER_DEADLINE, ports.provider.embed(model, &text)).await;
        let refusal = match result {
            Ok(Ok(values)) if valid_vectors(model, batch.len(), &values) => {
                record_call(pace, model, time::now(), true);
                accepted = true;
                for (item, values) in batch.iter().zip(values) {
                    set_vector(ports, range, item, values).await;
                }
                None
            }
            Ok(Err(error))
                if matches!(
                    error.code,
                    ErrorCode::ValidationError | ErrorCode::LimitExceeded
                ) =>
            {
                record_call(pace, model, time::now(), true);
                Some(error.code)
            }
            _ => {
                record_call(pace, model, time::now(), false);
                break;
            }
        };
        if let Some(code) = refusal {
            if let [item] = batch {
                if code == ErrorCode::ValidationError {
                    fail_row(ports, range, item, "embedding provider refused this input", false).await;
                } else {
                    ambiguous.push(*item);
                }
            } else {
                let (left, right) = batch.split_at(batch.len() / 2);
                pending.extend([right, left]);
            }
        }
        if !pending.is_empty() {
            let next = pace.lock().unwrap_or_else(|e| e.into_inner())[model.name.as_str()].next;
            if next >= deadline {
                break;
            }
            time::sleep_until(next).await;
            if time::now() >= deadline || !try_call(pace, model, time::now()) {
                break;
            }
        }
    }
    // A generic refusal on a singleton could still be a model-level error.
    // A successful sibling establishes that the same request works for other text.
    if accepted {
        for item in ambiguous {
            fail_row(ports, range, item, "embedding provider refused this input", false).await;
        }
    } else if !ambiguous.is_empty() {
        record_call(pace, model, time::now(), false);
    }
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
    if let Ok(Ok(SetReply::InvalidBinding { reason })) =
        time::timeout(RPC_DEADLINE, ports.leaders.set(&range.leader, request, vector)).await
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

struct Pace {
    next: Instant,
    failures: u32,
    in_flight: bool,
}

fn try_call(pace: &Mutex<HashMap<String, Pace>>, model: &EmbedModel, now: Instant) -> bool {
    let mut pace = pace.lock().unwrap_or_else(|e| e.into_inner());
    let entry = pace.entry(model.name.to_string()).or_insert(Pace {
        next: now,
        failures: 0,
        in_flight: false,
    });
    if entry.in_flight || entry.next > now {
        return false;
    }
    entry.next = now + Duration::from_secs(1) / model.max_rps;
    entry.in_flight = true;
    true
}

fn record_call(
    pace: &Mutex<HashMap<String, Pace>>,
    model: &EmbedModel,
    now: Instant,
    success: bool,
) {
    let mut pace = pace.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(entry) = pace.get_mut(model.name.as_str()) {
        entry.in_flight = false;
        if success {
            entry.failures = 0;
        } else {
            entry.failures = entry.failures.saturating_add(1);
            let seconds = 1 << entry.failures.min(5);
            entry.next = entry.next.max(now + Duration::from_secs(seconds));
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
