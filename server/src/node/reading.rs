//! Reads that the machine they came to answers by itself.
//!
//! It reads the catalog, pins, plans and gives parts to the other machines. The coordinator has no
//! part in it, and nothing is accepted: when this machine dies, the client asks another one. The
//! pins alone keep the files for everybody who reads them.
use super::{
    http::{self, Result, unavailable},
    queue_runtime::{pin_at_one_moment, reader_tables, release_pin},
    runtime::Worker,
};
use crate::{
    api::response::{EncodedResponse, encode_error},
    cluster::{
        member::{Node, NodeState, Registration},
        state::Control,
    },
    protocol::{ErrorCode, Operation, Outcome, ProtocolError, parse_request},
    request_queue::{RequestRecord, RequestState},
    storage::{CatalogFence, ReaderPin, StorageError},
};
use nabedra_rt::time;
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, oneshot};
use uuid::Uuid;

/// A read and what it holds, on its way to the code that also runs accepted requests.
pub(super) struct Here {
    pub(super) record: RequestRecord,
    pub(super) pins: Vec<ReaderPin>,
}

/// The worker of a machine, for the API of the same machine.
pub(crate) struct Reader(Weak<Worker>);

/// Tries when there is no room for the read. A read that never fits says so.
const ATTEMPTS_WITHOUT_ROOM: u32 = 3;

/// Whether the machine that gets this operation answers it. An export writes files and can take
/// long, so it is accepted like a write.
pub(crate) fn is_answered_here(operation: &Operation) -> bool {
    !operation.is_mutation() && !matches!(operation, Operation::Export(_))
}

impl Reader {
    pub(super) fn of(worker: &Arc<Worker>) -> Self {
        Self(Arc::downgrade(worker))
    }

    /// `None` when this machine can't answer reads now, so that the coordinator is asked. A read takes as
    /// long as it takes, and one that fails is tried again for `patience`.
    pub(crate) async fn answer(
        &self,
        request: Uuid,
        body: &[u8],
        patience: Duration,
    ) -> Option<EncodedResponse> {
        let (mut full, mut pause) = (0, Duration::from_millis(25));
        let mut end = None;
        loop {
            let error = match self.0.upgrade()?.read_once(body.to_vec()).await {
                Ok(answer) => return answer,
                Err(error) => error,
            };
            full += u32::from(error.code == ErrorCode::Overloaded);
            // Another coordinator can take over at any moment, and then the fence of a pin is old.
            let again = match error.code {
                ErrorCode::StorageUnavailable | ErrorCode::Conflict => {
                    !crate::storage::is_final(&error)
                }
                ErrorCode::Overloaded => full < ATTEMPTS_WITHOUT_ROOM,
                _ => false,
            };
            let end = *end.get_or_insert_with(|| time::now() + patience);
            if !again || time::now() + pause >= end {
                return Some(encode_error(Some(request), error));
            }
            time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(400));
        }
    }
}

impl Worker {
    /// One try. When nobody waits for it any more the query stops, and it gives back what it holds.
    async fn read_once(self: Arc<Self>, body: Vec<u8>) -> Result<Option<EncodedResponse>> {
        let transport = self.operation_transport.clone();
        let transport = transport.acquire_owned().await.map_err(|_| unavailable())?;
        let Ok(running) = self.operations.try_admit() else {
            return Ok(None);
        };
        let (mut answer, answered) = oneshot::channel();
        // It keeps running without its receiver.
        let _ = running.spawn(move || async move {
            let mut pins = Vec::new();
            let read = self.read_pinned(body, transport, &mut pins, answer.closed());
            let read = read.await;
            let _ = answer.send(read);
            for pin in pins {
                release_pin(&self.storage, pin.snapshot().descriptor.id, pin.pin_id()).await;
            }
            Ok(())
        })?;
        answered.await.map_err(|_| unavailable())?
    }

    async fn read_pinned(
        self: &Arc<Self>,
        body: Vec<u8>,
        transport: OwnedSemaphorePermit,
        held: &mut Vec<ReaderPin>,
        left: impl Future<Output = ()>,
    ) -> Result<Option<EncodedResponse>> {
        let root = self.root().await?;
        let own = self.signer.sender();
        let Some(node) = root.nodes.iter().find(|node| {
            Some(node.node_id) == own.node_id()
                && node.incarnation == own.incarnation()
                && node.state == NodeState::Ready
                && node.registration == Registration::Verified
        }) else {
            return Ok(None);
        };
        let fence = self.read_fence(&root).await?;
        let request = parse_request(&body)?;
        // The identity of a change stays its own.
        match self.storage.load_table_request(request.request_id).await {
            Err(StorageError::NotFound) => {}
            Ok(_) => {
                let error = http::operation_error(
                    ErrorCode::Conflict,
                    "request identity has a different body",
                );
                return Ok(Some(encode_error(Some(request.request_id), error)));
            }
            Err(_) => return Err(unavailable()),
        }
        let tables = reader_tables(&request.operation);
        *held = pin_at_one_moment(&self.storage, &tables, |table| {
            self.storage
                .pin_table_reader(table, fence, nabedra_rt::ids::uuid_v4())
        })
        .await?;
        let here = Arc::new(Here {
            record: record(&root, fence, request.request_id, &body),
            pins: held.clone(),
        });
        let asked = self.ask_itself(&root, node, body, here, transport);
        let (status, body) = tokio::select! {
            biased;
            answer = self.storage.while_extending(held, asked) => answer?,
            () = left => return Err(unavailable()),
        };
        if matches!(status, 429 | 503) {
            let error = http::decode_operation_error(request.request_id, status, &body)?;
            return Err(ProtocolError {
                outcome: Outcome::NotApplied,
                ..error
            });
        }
        Ok(Some(EncodedResponse { status, body }))
    }

    async fn read_fence(&self, root: &Control) -> Result<CatalogFence> {
        if let Some(fence) = self.queue.current_fence(root) {
            return Ok(fence);
        }
        let catalog = self.storage.load_table_namespace().await;
        let catalog = catalog.map_err(|_| unavailable())?;
        if catalog.is_frozen()
            || catalog.owner_cluster() != Some(root.cluster_id)
            || catalog.fence().scheduler_term != root.scheduler.scheduler_term
        {
            return Err(unavailable());
        }
        self.queue.observe_fence(catalog.fence());
        Ok(catalog.fence())
    }

    /// Sends an operation through the admission of this machine. `with` says where it comes from.
    pub(super) async fn ask_itself(
        self: &Arc<Self>,
        root: &Control,
        node: &Node,
        body: Vec<u8>,
        with: impl Clone + Send + Sync + 'static,
        transport: OwnedSemaphorePermit,
    ) -> Result<(u16, Vec<u8>)> {
        let ids = super::auth::RequestIds {
            operation: Some(parse_request(&body)?.request_id),
            digest: Some(http::digest(&body)),
            ..Default::default()
        };
        let route = super::auth::Route::Operations;
        let context = self.signer.context(root, node, route, ids, body)?;
        let mut request = self.signer.request(
            node.endpoint.as_ref().ok_or_else(unavailable)?,
            &context,
            axum::body::Body::from(context.initial_bytes().to_vec()),
            false,
        )?;
        request.extensions_mut().insert(with);
        let response = self.clone().dispatch(request, transport).await?;
        let status = response.status().as_u16();
        let body = axum::body::to_bytes(response.into_body(), crate::protocol::MAX_BODY_BYTES);
        Ok((status, body.await.map_err(|_| unavailable())?.to_vec()))
    }
}

fn record(root: &Control, fence: CatalogFence, request: Uuid, body: &[u8]) -> RequestRecord {
    RequestRecord {
        context: None,
        run_id: fence.run_id,
        scheduler_term: fence.scheduler_term,
        membership_revision: root.revision,
        request_id: request,
        digest: http::digest(body),
        // Only tells the reads of this machine apart. Accepted requests count from 1.
        sequence: nabedra_rt::ids::uuid_v4().as_u64_pair().1,
        version: 1,
        body: body.to_vec(),
        accepted: false,
        state: RequestState::Running,
        pinned_catalog: None,
        read_result_reservation: None,
        response_status: None,
        response_body: None,
        completed_at_ms: None,
        result_expired: false,
        replicas: Default::default(),
    }
}
