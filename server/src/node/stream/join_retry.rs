//! Same-process retry for supervised joins that have already drained.
//! Never infer drain from a transport timeout, stale term or lost membership.
use crate::{
    node::{http::Result, queue_runtime::scheduler, runtime::Worker},
    protocol::{ErrorCode, Outcome, ProtocolError},
    scheduling::MemoryCharge,
    storage::{
        StorageError,
        context::{MAX_CONTEXT_BYTES, RequestContext, StorageKey},
        join_pins::{JoinPinAttempt, JoinPinOwner},
    },
};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use uuid::Uuid;

const CAPACITY: usize = 32;

pub(in crate::node) struct JoinRetry {
    slots: Arc<Semaphore>,
    pending: Mutex<VecDeque<Drained>>,
}

pub(super) struct Lease {
    _slot: OwnedSemaphorePermit,
    _charge: MemoryCharge,
    scope: Arc<Mutex<Scope>>,
}

struct Drained {
    lease: Lease,
    owner: JoinPinOwner,
    attempts: Vec<JoinPinAttempt>,
}

enum Scope {
    Fixed,
    Scoped {
        key: StorageKey,
        context: Option<RequestContext>,
    },
}

impl JoinRetry {
    pub(in crate::node) fn new() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(CAPACITY)),
            pending: Mutex::new(VecDeque::new()),
        }
    }

    pub(super) fn reserve(
        &self,
        worker: &Worker,
        context: Option<&RequestContext>,
    ) -> Result<Lease> {
        let scope = if let Some(context) = context {
            let key = context
                .storage_key()
                .map_err(|_| super::wire::unauthorized())?;
            // This request has already acquired its own authorized tenant
            // grant. Refresh in-memory credentials for this exact scope only.
            for record in self.pending.lock().unwrap().iter() {
                if let Scope::Scoped {
                    key: pending,
                    context: old,
                } = &mut *record.lease.scope.lock().unwrap()
                    && *pending == key
                {
                    *old = Some(context.clone());
                }
            }
            Scope::Scoped {
                key,
                context: Some(context.clone()),
            }
        } else {
            Scope::Fixed
        };
        let slot = self.slots.clone().try_acquire_owned().map_err(|_| {
            ProtocolError::new(
                ErrorCode::Overloaded,
                "supervised join cleanup admission is full",
                Outcome::NotApplied,
            )
        })?;
        let charge = worker
            .cpu
            .scheduler()
            .charge_memory(0, (MAX_CONTEXT_BYTES * 3 + 1024) as u64)?;
        Ok(Lease {
            _slot: slot,
            _charge: charge,
            scope: Arc::new(Mutex::new(scope)),
        })
    }

    pub(super) fn defer(&self, lease: Lease, owner: JoinPinOwner, attempts: Vec<JoinPinAttempt>) {
        if !attempts.is_empty() {
            self.pending.lock().unwrap().push_back(Drained {
                lease,
                owner,
                attempts,
            });
        }
    }

    async fn reap(&self, worker: &Worker) -> std::result::Result<(), StorageError> {
        let next = self.pending.lock().unwrap().front().map(|record| {
            (
                record.owner,
                record.attempts.clone(),
                record.lease.scope.clone(),
            )
        });
        let Some((owner, mut attempts, scope)) = next else {
            return Ok(());
        };
        let result = settle(worker, owner, &mut attempts, &scope).await;
        let mut pending = self.pending.lock().unwrap();
        if result.is_err() {
            pending.front_mut().expect("reaper owns the front").attempts = attempts;
            pending.rotate_left(1);
        } else {
            pending.pop_front();
        }
        result
    }
}

async fn settle(
    worker: &Worker,
    owner: JoinPinOwner,
    attempts: &mut Vec<JoinPinAttempt>,
    scope: &Mutex<Scope>,
) -> std::result::Result<(), StorageError> {
    let context = match &mut *scope.lock().unwrap() {
        Scope::Fixed => None,
        Scope::Scoped { context, .. } => {
            if context
                .as_ref()
                .is_some_and(|value| value.validate(super::now_ms() / 1000).is_err())
            {
                // Leave only the stable scope while waiting for a fresh grant.
                *context = None;
            }
            Some(context.as_ref().ok_or(StorageError::Unavailable)?.clone())
        }
    };
    check_owner(worker, owner, context.as_ref()).await?;
    let grant = if let Some(context) = context.as_ref() {
        Some(
            worker
                .open_database(context.clone())
                .await
                .map_err(|_| StorageError::Unavailable)?,
        )
    } else {
        None
    };
    let store = grant
        .as_ref()
        .map_or_else(|| worker.storage.clone(), |grant| grant.storage());
    while let Some(attempt) = attempts.last_mut() {
        store
            .settle_join_pin_attempt(attempt, |actual| {
                let store = &store;
                let context = context.as_ref();
                async move {
                    if actual != owner {
                        return Err(StorageError::Conflict);
                    }
                    let (authority, cluster_id) = check_owner(worker, owner, context).await?;
                    let namespace = store.load_table_namespace().await?;
                    if namespace.is_frozen()
                        || namespace.fence().run_id != authority.run
                        || namespace.fence().scheduler_term != authority.term
                        || namespace.owner_cluster() != Some(cluster_id)
                    {
                        return Err(StorageError::Conflict);
                    }
                    Ok(())
                }
            })
            .await?;
        attempts.pop();
    }
    Ok(())
}

async fn check_owner(
    worker: &Worker,
    owner: JoinPinOwner,
    context: Option<&RequestContext>,
) -> std::result::Result<(super::Authority, Uuid), StorageError> {
    let (authority, root) = worker
        .stream_authority()
        .await
        .map_err(|_| StorageError::Conflict)?;
    let current = scheduler(&root).map_err(|_| StorageError::Conflict)?;
    let signer = worker.signer.sender();
    if signer.incarnation() != Some(owner.incarnation)
        || Some(current.node_id) != signer.node_id()
        || current.incarnation != signer.incarnation()
        || current.session.as_ref().map(|session| session.id) != signer.session_id()
        || authority.run != owner.fence.run_id
        || authority.term < owner.fence.scheduler_term
    {
        return Err(StorageError::Conflict);
    }
    crate::request_queue::admission::validate_context(
        &root.template,
        context,
        super::now_ms() / 1000,
    )
    .map_err(|_| StorageError::Unavailable)?;
    Ok((authority, root.cluster_id))
}
pub(in crate::node) fn start(
    worker: &Arc<Worker>,
    mut stop: watch::Receiver<bool>,
) -> nabedra_rt::task::JoinHandle<()> {
    let worker = worker.clone();
    nabedra_rt::task::spawn(async move {
        while !*stop.borrow() {
            tokio::select! {
                _ = stop.changed() => break,
                _ = nabedra_rt::time::sleep(Duration::from_secs(2)) => {},
            }
            let result = tokio::select! {
                _ = stop.changed() => break,
                result = worker.queue.join_retry.reap(&worker) => result,
            };
            if let Err(error) = result {
                tracing::debug!(?error, "supervised drained join cleanup will retry");
            }
        }
    })
}
