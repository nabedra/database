//! What a machine tells the API that leads the cluster: that it is about to leave, and that a
//! worker has stopped. The leader writes it down; everybody else refuses.
use super::{
    Api, Arc, NodeState, Ordering, Registration, Request, Response, Result, failure, http, ids,
    invalid, response, time, unavailable,
};
use crate::{
    api::response::{EncodedResponse, encode_error},
    cluster::{machine::door::Peer, membership::departed_candidate},
    protocol::ErrorCode,
};
use axum::extract::{Path, State};
use serde::Deserialize;
use std::time::Duration;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Drain {
    node_id: Uuid,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Gone {
    node_id: Uuid,
    incarnation: Uuid,
}

pub(super) async fn told(
    State(api): State<Arc<Api>>,
    Path(what): Path<String>,
    request: Request,
) -> Response {
    // The door lets only machines of the database in, and says which one it is.
    let Some(peer) = request.extensions().get::<Peer>().copied() else {
        return response(encode_error(None, failure(ErrorCode::Unauthorized)));
    };
    let result = async {
        let length = http::framing(request.headers(), 4 * 1024, false)?.ok_or_else(invalid)?;
        let end = time::now() + Duration::from_secs(5);
        let body = http::read_small(request.into_body(), length, end).await?;
        match what.as_str() {
            "drain" => {
                let told: Drain = serde_json::from_slice(&body).map_err(|_| invalid())?;
                if told.node_id != peer.id {
                    return Err(failure(ErrorCode::Unauthorized));
                }
                api.drain_machine(told.node_id).await
            }
            "gone" => {
                let told: Gone = serde_json::from_slice(&body).map_err(|_| invalid())?;
                api.worker_gone(told.node_id, told.incarnation).await
            }
            _ => Err(invalid()),
        }
    };
    response(match result.await {
        Ok(()) => EncodedResponse {
            status: 200,
            body: b"{}".to_vec(),
        },
        Err(error) => encode_error(None, error),
    })
}

impl Api {
    /// Takes a machine out of the work: no new parts, and another coordinator if it was that.
    async fn drain_machine(&self, node_id: Uuid) -> Result<()> {
        let owner = self.ownership().await?;
        {
            let _serial = self.changes.lock().await;
            let loaded = self.load().await?;
            let root = loaded.root();
            let holds = |n: &&crate::cluster::member::Node| {
                n.state == NodeState::Ready && n.registration == Registration::Verified
            };
            let Some(node) = root.nodes.iter().find(|n| n.node_id == node_id) else {
                return Ok(());
            };
            match node.state {
                NodeState::Lost | NodeState::Stopped | NodeState::Draining => {}
                _ if !root
                    .nodes
                    .iter()
                    .filter(holds)
                    .any(|n| n.node_id != node_id) =>
                {
                    // Nobody else has a copy of the accepted requests.
                    return Err(unavailable());
                }
                NodeState::Ready if root.scheduler.coordinator_node != Some(node_id) => {
                    self.drain_holder(loaded, owner, node_id).await?;
                }
                _ => self.drain_now(loaded, owner, node_id).await?,
            }
        }
        self.ensure_catalog_fence(owner).await.map(|_| ())
    }

    async fn worker_gone(&self, node_id: Uuid, incarnation: Uuid) -> Result<()> {
        let owner = self.ownership().await?;
        {
            let _serial = self.changes.lock().await;
            let loaded = self.load().await?;
            let ready = loaded
                .root()
                .nodes
                .iter()
                .any(|n| n.node_id == node_id && n.state == NodeState::Ready);
            let gone =
                departed_candidate(loaded.root(), owner, node_id, incarnation, ids::uuid_v4())
                    .map_err(|_| unavailable())?;
            let Some(gone) = gone else { return Ok(()) };
            self.publish(loaded, gone).await?;
            self.member_lost.fetch_or(ready, Ordering::AcqRel);
        }
        self.ensure_catalog_fence(owner).await.map(|_| ())
    }
}
