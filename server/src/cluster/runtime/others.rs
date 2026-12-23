//! What an API knows about the machines of the workers. All of it is advice: before a member is
//! written down as lost, its worker is asked directly, and being wrong costs time and nothing else.
use super::{
    Arc, HttpClient, NodeState, RuntimeStore, Seat, Signer, Storage, WorkerPool, holder_answers,
    http, time,
};
use crate::cluster::{
    leading::{Others, counted_on},
    member::Node,
    state::Control,
};
use axum::body::Body;
use futures_util::{StreamExt, stream};
use nabedra_swim::Liveness;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
    time::Duration,
};
use tokio::time::Instant;
use uuid::Uuid;

/// How long the worker may take to answer before it counts as lost.
const ANSWER: Duration = Duration::from_secs(2);
/// A machine that hears fewer than half of the others may be the one that is cut off, so it leaves
/// it to them for this long. The same for a machine that is not on the list as it is known here.
const DEFER: Duration = Duration::from_secs(5);
/// How often a worker without SWIM is asked whether it answers.
pub(super) const PROBE: Duration = Duration::from_secs(2);
const PROBES_AT_ONCE: usize = 64;
const MISSED: u32 = 3;
/// A worker answers only after it has started, and it is on the root before that.
const MISSED_STARTING: u32 = 15;

pub(super) struct Machines {
    pub(super) seat: Option<Seat>,
    pub(super) client: HttpClient,
    pub(super) signer: Arc<Signer>,
    pub(super) storage: Arc<Storage<RuntimeStore>>,
    pub(super) pool: WorkerPool,
    /// Since when a machine of SWIM does not answer.
    silent: Mutex<BTreeMap<Uuid, Instant>>,
    /// Workers that something else than SWIM makes doubtful.
    doubtful: Mutex<BTreeSet<Uuid>>,
    /// How often in a row a worker did not answer, without SWIM.
    missed: Mutex<BTreeMap<Uuid, u32>>,
}

impl Machines {
    pub(super) fn new(
        seat: Option<Seat>,
        client: HttpClient,
        signer: Arc<Signer>,
        storage: Arc<Storage<RuntimeStore>>,
        pool: WorkerPool,
    ) -> Self {
        Self {
            seat,
            client,
            signer,
            storage,
            pool,
            silent: Mutex::default(),
            doubtful: Mutex::default(),
            missed: Mutex::default(),
        }
    }

    /// Another process wants the place of this member, so the member may be over.
    pub(super) fn doubt(&self, node: Uuid) {
        self.doubtful.lock().unwrap().insert(node);
    }

    /// One round of questions to the workers of a cluster without SWIM. It asks the workers and not
    /// the bucket, so it goes on while the cluster has no work.
    pub(super) async fn probe(&self, root: &Control) {
        let asked: Vec<_> = counted_on(root)
            .map(|node| (node.node_id, node.state, node.endpoint.clone()))
            .collect();
        let answers: Vec<_> = stream::iter(asked)
            .map(|(node, state, endpoint)| async move {
                (node, state, self.alive(endpoint.as_deref()).await)
            })
            .buffer_unordered(PROBES_AT_ONCE)
            .collect()
            .await;
        let mut missed = self.missed.lock().unwrap();
        let mut doubtful = self.doubtful.lock().unwrap();
        missed.retain(|id, _| answers.iter().any(|(node, ..)| node == id));
        doubtful.retain(|id| answers.iter().any(|(node, ..)| node == id));
        for (node, state, alive) in answers {
            if alive {
                missed.remove(&node);
                doubtful.remove(&node);
                continue;
            }
            let count = missed.entry(node).or_default();
            *count += 1;
            let limit = if state == NodeState::Starting {
                MISSED_STARTING
            } else {
                MISSED
            };
            if *count >= limit {
                doubtful.insert(node);
            }
        }
    }

    async fn alive(&self, endpoint: Option<&str>) -> bool {
        let Some(endpoint) = endpoint else {
            return false;
        };
        let Ok(request) = axum::http::Request::builder()
            .uri(format!("{endpoint}/health/live"))
            .body(Body::empty())
        else {
            return false;
        };
        let end = time::now() + ANSWER;
        let Ok(response) = self.client.request(request, end).await else {
            return false;
        };
        let ok = response.status() == 200;
        // The connection goes back to the pool only when the body was read.
        ok && http::read_small(response.into_body(), 4, end).await.is_ok()
    }
}

impl Others for Machines {
    fn looks_dead(&self, node: Uuid) -> bool {
        if self.doubtful.lock().unwrap().contains(&node) {
            return true;
        }
        let Some(seat) = &self.seat else {
            return false;
        };
        let liveness = seat.directory.liveness(node);
        let mut silent = self.silent.lock().unwrap();
        if matches!(liveness, Some(Liveness::Alive | Liveness::Suspect)) {
            silent.remove(&node);
            return false;
        }
        let since = *silent.entry(node).or_insert_with(time::now);
        (liveness.is_some() && seat.directory.hears_half()) || time::elapsed(since) >= DEFER
    }

    async fn answers(&self, root: &Control, node: &Node) -> bool {
        let end = time::now() + ANSWER;
        let answers = holder_answers(
            &self.client,
            &self.signer,
            &self.storage,
            &self.pool,
            root,
            node,
            end,
        )
        .await;
        if answers {
            self.doubtful.lock().unwrap().remove(&node.node_id);
        }
        answers
    }
}
