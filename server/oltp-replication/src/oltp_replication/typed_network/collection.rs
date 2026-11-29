//! Collect the local log bounds of every member of a Data range. A follower
//! can still feed changes after the leader has purged its own copy.
use super::*;
use crate::oltp::mvcc::store::{
    ParticipantMachine,
    consensus::ConsensusFuture,
    feed::{CollectionLog, collection_log},
};
use crate::oltp_replication::{authority::config::DataConfig, hosted::RaftConsensus};

type DataRaft = RaftConsensus<DataConfig, ParticipantMachine>;

#[doc(hidden)]
pub fn collection_log_reader(
    raft: Arc<DataRaft>,
    client: WorkerClient,
) -> impl Fn() -> ConsensusFuture<'static, CollectionLog> + Send + Sync {
    move || Box::pin(bounds(raft.clone(), client.clone()))
}

async fn bounds(raft: Arc<DataRaft>, client: WorkerClient) -> Result<CollectionLog, ProtocolError> {
    let store = raft.state.store();
    let metrics = raft.raft.metrics();
    let (local, vote, membership, purged, replication) = {
        let state = metrics.borrow_watched();
        if state.current_leader != Some(state.id) || !state.vote.is_committed() {
            return Err(unavailable());
        }
        (
            state.id,
            state.vote,
            state.membership_config.clone(),
            state.purged,
            state.replication.clone(),
        )
    };
    let nodes = membership.membership();
    if !nodes.nodes().any(|(&id, _)| id == local) {
        return Err(unavailable());
    }
    let members = nodes.nodes().filter(|&(&node, _)| {
        // A member whose match is below the purge point needs a snapshot
        // before it can apply collection. Keep querying unknown matches.
        let matched = replication
            .as_ref()
            .and_then(|progress| progress.get(&node))
            .copied()
            .flatten();
        node == local
            || !matched
                .zip(purged)
                .is_some_and(|(at, purge)| at.index < purge.index)
    });
    let replies = futures_util::future::try_join_all(members.map(|(&node, member)| {
        let client = &client;
        async move {
            if node == local {
                return collection_log(store).await;
            }
            let head = Header {
                from_node: local,
                to_node: node,
                method: Method::CollectionLog,
                payload_bytes: 0,
                leadership_transfer_from: None,
                vote,
                prev_log_id: None,
                leader_commit: None,
                entries: None,
            };
            let (purpose, traffic) = head.route(&store.identity().kind);
            let encoded = store.resources().encode_in(
                traffic.byte_class(),
                &head,
                RAFT_PROGRESS_HEADER_BYTES,
            )?;
            let reply = client
                .request_classified(
                    store.identity(),
                    RequestTarget::from(member.worker_id),
                    purpose,
                    encoded,
                    [None, None, None],
                    16 << 10,
                )
                .await
                .map_err(ProtocolError::from)?;
            serde_json::from_slice(reply.header.as_slice())
                .map_err(|_| invalid("invalid collection log reply"))
        }
    }))
    .await?;
    let state = metrics.borrow_watched();
    if state.vote != vote || state.membership_config != membership {
        return Err(unavailable());
    }
    Ok(CollectionLog {
        through: replies
            .iter()
            .map(|bound| bound.through)
            .min()
            .ok_or_else(unavailable)?,
        oldest: replies.into_iter().filter_map(|bound| bound.oldest).min(),
    })
}
