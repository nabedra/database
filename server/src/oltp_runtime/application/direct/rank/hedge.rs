//! One worker per shard and one hedge (plan section 4, step 1 and the
//! paragraph after step 5): the replica in the gateway's own zone with the
//! shortest reported queue answers; the other replica gets the same request
//! when the first refuses, fails, or has not answered after 20% of the
//! remaining time or the observed p95, whichever is shorter. Never more than
//! two requests per shard and attempt.
use crate::{oltp_runtime::search::ports::SearchEndpoint, protocol::ProtocolError};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    sync::Mutex,
    time::Duration,
};
use uuid::Uuid;

/// Latencies kept for the p95, and the fewest that make one.
const SAMPLES: usize = 128;
const MIN_SAMPLES: usize = 20;
/// Workers whose last reported queue the gateway keeps.
const MAX_QUEUES: usize = 4096;

#[derive(Default)]
pub(crate) struct Observed {
    latencies: Mutex<VecDeque<Duration>>,
    queues: Mutex<HashMap<Uuid, u32>>,
}
impl Observed {
    pub(crate) fn record(&self, worker: Uuid, latency: Option<Duration>, queue: u32) {
        if let Some(latency) = latency {
            let mut samples = self.latencies.lock().unwrap_or_else(|p| p.into_inner());
            if samples.len() == SAMPLES {
                samples.pop_front();
            }
            samples.push_back(latency);
        }
        let mut queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        if queues.len() >= MAX_QUEUES && !queues.contains_key(&worker) {
            queues.clear();
        }
        queues.insert(worker, queue);
    }
    pub(crate) fn p95(&self) -> Option<Duration> {
        let samples = self.latencies.lock().unwrap_or_else(|p| p.into_inner());
        if samples.len() < MIN_SAMPLES {
            return None;
        }
        let mut sorted: Vec<Duration> = samples.iter().copied().collect();
        sorted.sort_unstable();
        sorted.get(sorted.len() * 95 / 100).copied()
    }
    /// When to send the hedge.
    pub(crate) fn hedge_after(&self, remaining: Duration) -> Duration {
        let lag = remaining / 5;
        self.p95().map_or(lag, |p95| p95.min(lag))
    }
    /// At most two replicas: serving before draining, the own zone first, then
    /// the shortest queue, then the worker id (so every gateway picks alike).
    pub(crate) fn order(&self, zone: &str, replicas: &[(SearchEndpoint, bool)]) -> Vec<SearchEndpoint> {
        let queues = self.queues.lock().unwrap_or_else(|p| p.into_inner());
        let mut order: Vec<&(SearchEndpoint, bool)> = replicas.iter().collect();
        order.sort_by_key(|(e, draining)| {
            (
                *draining,
                e.zone.as_str() != zone,
                queues.get(&e.worker_id).copied().unwrap_or(0),
                e.worker_id,
            )
        });
        order.dedup_by_key(|(e, _)| e.worker_id);
        order.into_iter().take(2).map(|(e, _)| e.clone()).collect()
    }
}

/// What one replica said.
pub(crate) enum Said<T, F> {
    Answer(T),
    Refused(F),
}

/// Asks `order[0]`, then `order[1]` on a refusal, an error or after
/// `hedge_after`; the first answer wins. Every refusal and error, in arrival
/// order, when no replica answers.
pub(crate) async fn ask<'a, T, F, Fut>(
    order: &'a [SearchEndpoint],
    hedge_after: Duration,
    send: impl Fn(&'a SearchEndpoint) -> Fut,
) -> Result<T, Vec<Result<F, ProtocolError>>>
where
    Fut: Future<Output = Result<Said<T, F>, ProtocolError>>,
{
    let mut pending = FuturesUnordered::new();
    let mut failures = Vec::new();
    let Some(first) = order.first() else {
        return Err(failures);
    };
    pending.push(send(first));
    let mut hedge = order.get(1);
    let timer = nabedra_rt::time::sleep(hedge_after);
    tokio::pin!(timer);
    loop {
        tokio::select! {
            biased;
            said = pending.next() => {
                match said {
                    Some(Ok(Said::Answer(answer))) => return Ok(answer),
                    Some(Ok(Said::Refused(refused))) => failures.push(Ok(refused)),
                    Some(Err(error)) => failures.push(Err(error)),
                    None => return Err(failures),
                }
                if let Some(second) = hedge.take() {
                    pending.push(send(second));
                } else if pending.is_empty() {
                    return Err(failures);
                }
            }
            () = &mut timer, if hedge.is_some() => {
                if let Some(second) = hedge.take() {
                    pending.push(send(second));
                }
            }
        }
    }
}
