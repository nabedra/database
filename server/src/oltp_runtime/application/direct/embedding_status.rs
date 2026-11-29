//! The SDK's post-commit read of the keys in one upsert call.
use super::{DirectGateway, Routed};
use crate::{
    oltp::mvcc::MvccKey,
    oltp_replication::{
        search_rpc::embed::{KeyStatus, key_status},
        service_rpc::direct::registered_replicas,
        types::{GroupIdentity, Text},
    },
    oltp_runtime::search::ports::SearchFuture,
    protocol::{EmbeddingStatusPayload, ErrorCode, Outcome, ProtocolError, Request},
    response::encode_success,
};
use nabedra_rt::time;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};
use uuid::Uuid;

/// The gateway's authenticated reader of a remote Data leader.
pub(crate) trait StatusPort: Send + Sync {
    fn read<'a>(
        &'a self,
        group: &'a GroupIdentity,
        routing_epoch: u64,
        key: MvccKey,
        columns: &'a [String],
    ) -> SearchFuture<'a, KeyStatus>;
}

type Gateway = (Uuid, Text<128>);
type Ports = Mutex<Option<HashMap<Gateway, Weak<dyn StatusPort>>>>;
static PORTS: Ports = Mutex::new(None);

/// Installs an adapter when API and Data leaders are in separate processes.
pub(crate) fn install(worker: Uuid, database: Text<128>, port: &Arc<dyn StatusPort>) {
    let mut ports = PORTS.lock().unwrap_or_else(|e| e.into_inner());
    let ports = ports.get_or_insert_with(HashMap::new);
    ports.retain(|_, port| port.strong_count() != 0);
    ports.insert((worker, database), Arc::downgrade(port));
}

#[derive(serde::Serialize)]
struct StatusReply {
    keys: Vec<KeyStatus>,
}

pub(super) async fn route(
    gateway: &DirectGateway,
    request: &Request,
    payload: &EmbeddingStatusPayload,
) -> Result<Routed, ProtocolError> {
    let id = gateway.shared.worker_id();
    let port = id.and_then(|id| {
        PORTS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()?
            .get(&(id, gateway.database.clone()))?
            .upgrade()
    });
    let deadline = time::now() + gateway.deadline;
    let mut keys = Vec::with_capacity(payload.keys.len());
    for primary_key in &payload.keys {
        let route = gateway
            .table(payload.table_id, Some(primary_key), None, deadline)
            .await?
            .ok_or_else(|| {
                ProtocolError::new(ErrorCode::NotFound, "table not found", Outcome::NotApplied)
            })?;
        primary_key.validate(route.key_type)?;
        let row = MvccKey::Row {
            table_id: payload.table_id,
            primary_key: primary_key.clone(),
        };
        let group = route.range.group();
        let routing_epoch = route.range.shard.routing_epoch;
        let status = time::timeout_at(deadline, async {
            if let Some(port) = &port {
                return port.read(group, routing_epoch, row, &payload.columns).await;
            }
            let handle = registered_replicas(&gateway.shared)
                .into_iter()
                .find(|handle| handle.identity() == group)
                .ok_or_else(unavailable)?;
            key_status(&handle, routing_epoch, row, &payload.columns).await
        })
        .await
        .map_err(|_| unavailable())??;
        keys.push(status);
    }
    Ok(Routed::Done(encode_success(
        request.request_id,
        &StatusReply { keys },
        false,
    )))
}

fn unavailable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::SearchUnavailable,
        "embedding status unavailable",
        Outcome::NotApplied,
    )
}
