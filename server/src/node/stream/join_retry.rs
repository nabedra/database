//! Sweep drained join intents under the exact local scheduler incarnation.
use crate::{
    node::{http::Result, queue_runtime::scheduler, runtime::Worker},
    protocol::{ErrorCode, Outcome, ProtocolError},
    scheduling::MemoryCharge,
    storage::{
        StorageError,
        context::{MAX_CONTEXT_BYTES, RequestContext, StorageKey},
        join_pins::{JoinPinActivity, JoinPinOperation, JoinPinOwner},
    },
};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use uuid::Uuid;

const SCOPES: usize = 32;

pub(in crate::node) struct JoinRetry {
    activity: JoinPinActivity,
    slots: Arc<Semaphore>,
    pending: Mutex<VecDeque<Drained>>,
    scopes: Mutex<VecDeque<Arc<Mutex<Scope>>>>,
}

pub(super) struct Lease {
    _slot: OwnedSemaphorePermit,
    _charge: MemoryCharge,
    scope: Arc<Mutex<ExactScope>>,
}

struct Drained {
    lease: Lease,
    owner: JoinPinOwner,
    attempts: Vec<Uuid>,
}

enum ExactScope {
    Fixed,
    Scoped {
        key: StorageKey,
        context: Option<RequestContext>,
    },
}

struct Scope {
    key: StorageKey,
    context: RequestContext,
    after: Option<Uuid>,
    _charge: MemoryCharge,
}

impl JoinRetry {
    pub(in crate::node) fn new() -> Self {
        Self {
            activity: JoinPinActivity::new(),
            slots: Arc::new(Semaphore::new(SCOPES)),
            pending: Mutex::new(VecDeque::new()),
            scopes: Mutex::new(VecDeque::new()),
        }
    }

    pub(super) fn reserve(
        &self,
        worker: &Worker,
        context: Option<&RequestContext>,
    ) -> Result<(Lease, JoinPinOperation<'_>)> {
        let operation = self.activity.admit().ok_or_else(|| {
            ProtocolError::new(
                ErrorCode::Overloaded,
                "supervised join cleanup admission is full",
                Outcome::NotApplied,
            )
        })?;
        let scope = if let Some(context) = context {
            let key = context
                .storage_key()
                .map_err(|_| super::wire::unauthorized())?;
            // This request has already acquired its own authorized tenant
            // grant. Refresh in-memory credentials for this exact scope only.
            for record in self.pending.lock().unwrap().iter() {
                if let ExactScope::Scoped {
                    key: pending,
                    context: old,
                } = &mut *record.lease.scope.lock().unwrap()
                    && *pending == key
                {
                    *old = Some(context.clone());
                }
            }
            ExactScope::Scoped {
                key,
                context: Some(context.clone()),
            }
        } else {
            ExactScope::Fixed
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
        Ok((
            Lease {
                _slot: slot,
                _charge: charge,
                scope: Arc::new(Mutex::new(scope)),
            },
            operation,
        ))
    }

    pub(super) fn defer(&self, lease: Lease, owner: JoinPinOwner, attempts: Vec<Uuid>) {
        if !attempts.is_empty() {
            self.pending.lock().unwrap().push_back(Drained {
                lease,
                owner,
                attempts,
            });
        }
    }

    async fn reap_confirmed(&self, worker: &Worker) -> std::result::Result<(), StorageError> {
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

    pub(super) fn remember_scope(&self, worker: &Worker, context: &RequestContext) -> Result<()> {
        if !self.activity.started() {
            return Ok(());
        }
        // The request has already acquired its own authorized tenant grant.
        // Refresh only this scope and retain its pagination position.
        let key = context
            .storage_key()
            .map_err(|_| super::wire::unauthorized())?;
        let mut scopes = self.scopes.lock().unwrap();
        for entry in scopes.iter() {
            let mut scope = entry.lock().unwrap();
            if scope.key == key {
                scope.context = context.clone();
                return Ok(());
            }
        }
        if scopes.len() == SCOPES {
            scopes.pop_front();
        }
        let charge = worker
            .cpu
            .scheduler()
            .charge_memory(0, (MAX_CONTEXT_BYTES * 3 + 1024) as u64)?;
        scopes.push_back(Arc::new(Mutex::new(Scope {
            key,
            context: context.clone(),
            after: None,
            _charge: charge,
        })));
        Ok(())
    }

    async fn reap(
        &self,
        worker: &Worker,
        fixed_after: &mut Option<Uuid>,
    ) -> std::result::Result<(), StorageError> {
        if !self.activity.started() {
            return Ok(());
        }
        let incarnation = worker
            .signer
            .sender()
            .incarnation()
            .ok_or(StorageError::Conflict)?;
        let scoped = !worker.ready.prepared.input.value.template.mode.is_fixed();
        let entry = if scoped {
            let mut scopes = self.scopes.lock().unwrap();
            let now = super::now_ms() / 1000;
            scopes.retain(|entry| entry.lock().unwrap().context.validate(now).is_ok());
            let Some(entry) = scopes.pop_front() else {
                return Ok(());
            };
            scopes.push_back(entry.clone());
            Some(entry)
        } else {
            None
        };
        let (context, after) = entry.as_ref().map_or_else(
            || (None, *fixed_after),
            |entry| {
                let scope = entry.lock().unwrap();
                (Some(scope.context.clone()), scope.after)
            },
        );
        check_owner(worker, None, context.as_ref()).await?;
        let grant = if let Some(context) = &context {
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
        let next = store
            .sweep_live_join_pin_intents(after, &self.activity, incarnation, |owner| {
                let store = &store;
                let context = context.as_ref();
                async move {
                    let (authority, cluster_id) = check_owner(worker, Some(owner), context).await?;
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
        if let Some(entry) = entry {
            entry.lock().unwrap().after = next;
        } else {
            *fixed_after = next;
        }
        Ok(())
    }
}

async fn settle(
    worker: &Worker,
    owner: JoinPinOwner,
    attempts: &mut Vec<Uuid>,
    scope: &Mutex<ExactScope>,
) -> std::result::Result<(), StorageError> {
    let context = match &mut *scope.lock().unwrap() {
        ExactScope::Fixed => None,
        ExactScope::Scoped { context, .. } => {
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
    check_owner(worker, Some(owner), context.as_ref()).await?;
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
    while let Some(&attempt) = attempts.last() {
        store
            .settle_join_pin_intent(attempt, |actual| {
                let store = &store;
                let context = context.as_ref();
                async move {
                    if actual != owner {
                        return Err(StorageError::Conflict);
                    }
                    let (authority, cluster_id) = check_owner(worker, Some(owner), context).await?;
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
    owner: Option<JoinPinOwner>,
    context: Option<&RequestContext>,
) -> std::result::Result<(super::Authority, Uuid), StorageError> {
    let (authority, root) = worker
        .stream_authority()
        .await
        .map_err(|_| StorageError::Conflict)?;
    let current = scheduler(&root).map_err(|_| StorageError::Conflict)?;
    let signer = worker.signer.sender();
    if Some(current.node_id) != signer.node_id()
        || current.incarnation != signer.incarnation()
        || current.session.as_ref().map(|session| session.id) != signer.session_id()
        || owner.is_some_and(|owner| {
            signer.incarnation() != Some(owner.incarnation)
                || authority.run != owner.fence.run_id
                || authority.term < owner.fence.scheduler_term
        })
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
        let mut fixed_after = None;
        while !*stop.borrow() {
            tokio::select! {
                _ = stop.changed() => break,
                _ = nabedra_rt::time::sleep(Duration::from_secs(2)) => {},
            }
            let result = tokio::select! {
                _ = stop.changed() => break,
                result = async {
                    let confirmed = worker.queue.join_retry.reap_confirmed(&worker).await;
                    worker.queue.join_retry.reap(&worker, &mut fixed_after).await?;
                    confirmed
                } => result,
            };
            if let Err(error) = result {
                tracing::debug!(?error, "supervised drained join cleanup will retry");
            }
        }
    })
}
