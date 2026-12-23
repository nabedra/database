//! What an API knows about the machines of the workers. All of it is advice: before a member is
//! written down as lost, its worker is asked directly, and being wrong costs time and nothing else.
use super::{
    Arc, HttpClient, NodeState, RuntimeStore, Seat, Signer, Storage, WorkerPool, holder_answers,
    http, time,
};
use crate::cluster::{
    leading::{Others, Silence, counted_on},
    member::Node,
    state::Control,
};
use axum::body::Body;
use futures_util::{StreamExt, stream};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
    time::Duration,
};
use uuid::Uuid;

/// How long the worker may take to answer before it counts as lost.
const ANSWER: Duration = Duration::from_secs(2);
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
    silence: Silence,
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
            silence: Silence::default(),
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
            .map(|node| (node.clone(), node.state))
            .collect();
        let answers: Vec<_> = stream::iter(asked)
            .map(|(node, state)| async move { (node.node_id, state, self.alive(&node).await) })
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

    /// The answer names the worker, because another server may have its address by now.
    async fn alive(&self, node: &Node) -> bool {
        let (Some(endpoint), Some(incarnation)) = (&node.endpoint, node.incarnation) else {
            return false;
        };
        let Ok(request) = axum::http::Request::builder()
            .uri(format!("{}/health/live", endpoint.trim_end_matches('/')))
            .body(Body::empty())
        else {
            return false;
        };
        let end = time::now() + ANSWER;
        let Ok(response) = self.client.request(request, end).await else {
            return false;
        };
        let ok = response.status() == 200
            && response
                .headers()
                .get(http::INCARNATION)
                .is_some_and(|named| named.as_bytes() == incarnation.to_string().as_bytes());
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
        self.silence
            .doubts(node, liveness, || seat.directory.hears_half())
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
