//! Common-cut capture under an immutable, namespace-scoped cleanup intent.
use super::*;
use crate::storage::listing::{JOIN_PIN_INTENTS_PREFIX, validate_limit, validate_version_page};
use std::{
    collections::HashSet,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const JOIN_PIN_INTENT_FORMAT: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JoinPinOwner {
    pub(crate) request: Uuid,
    pub(crate) incarnation: Uuid,
    pub(crate) fence: CatalogFence,
}

const ACTIVE_OPERATIONS: usize = 32;

pub(crate) struct JoinPinActivity {
    slots: Arc<Semaphore>,
    active: Mutex<HashSet<Uuid>>,
    started: AtomicBool,
}

pub(crate) struct JoinPinOperation<'a> {
    activity: &'a JoinPinActivity,
    slot: Option<OwnedSemaphorePermit>,
    attempts: Mutex<Vec<Uuid>>,
    confirmed: Mutex<Vec<Uuid>>,
}

pub(crate) enum JoinPinEvent {
    Started(Uuid),
    Confirmed(Uuid),
    Unconfirmed,
}

impl JoinPinActivity {
    pub(crate) fn new() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(ACTIVE_OPERATIONS)),
            active: Mutex::new(HashSet::new()),
            started: AtomicBool::new(false),
        }
    }

    pub(crate) fn admit(&self) -> Option<JoinPinOperation<'_>> {
        Some(JoinPinOperation {
            activity: self,
            slot: Some(self.slots.clone().try_acquire_owned().ok()?),
            attempts: Mutex::new(Vec::new()),
            confirmed: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn is_active(&self, attempt: Uuid) -> bool {
        self.active.lock().unwrap().contains(&attempt)
    }

    pub(crate) fn started(&self) -> bool {
        self.started.load(Ordering::Acquire)
    }
}

impl JoinPinOperation<'_> {
    pub(crate) fn record(&self, event: JoinPinEvent) {
        match event {
            JoinPinEvent::Started(attempt) => {
                self.activity.active.lock().unwrap().insert(attempt);
                self.attempts.lock().unwrap().push(attempt);
            }
            JoinPinEvent::Confirmed(attempt) => self.confirmed.lock().unwrap().push(attempt),
            JoinPinEvent::Unconfirmed => self.activity.started.store(true, Ordering::Release),
        }
    }

    /// Call only after all work using this operation's pins has drained.
    pub(crate) fn finish(mut self) -> Vec<Uuid> {
        let mut active = self.activity.active.lock().unwrap();
        for attempt in self.attempts.get_mut().unwrap().drain(..) {
            active.remove(&attempt);
        }
        std::mem::take(self.confirmed.get_mut().unwrap())
    }
}

impl Drop for JoinPinOperation<'_> {
    fn drop(&mut self) {
        if !self.attempts.get_mut().unwrap().is_empty() {
            // A cancelled or unwound owner has not proved drain. Protect its
            // attempts and keep their slot until the process exits.
            self.slot.take().unwrap().forget();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PinTarget {
    table: Uuid,
    pin: Uuid,
}

impl PinTarget {
    fn new(table: Uuid) -> Self {
        Self {
            table,
            pin: nabedra_rt::ids::uuid_v4(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct JoinPinIntent {
    format_version: u32,
    namespace: String,
    attempt: Uuid,
    owner: JoinPinOwner,
    left: PinTarget,
    right: Option<PinTarget>,
}

impl JoinPinIntent {
    fn validate(&self, namespace: &str, attempt: Uuid) -> Result<(), StorageError> {
        if self.format_version != JOIN_PIN_INTENT_FORMAT {
            return Err(StorageError::UnsupportedCatalog);
        }
        self.owner.fence.validate()?;
        if self.namespace != namespace
            || self.attempt != attempt
            || self.attempt.is_nil()
            || self.owner.request.is_nil()
            || self.owner.incarnation.is_nil()
            || self.left.table.is_nil()
            || self.left.pin.is_nil()
            || self.right.is_some_and(|right| {
                right.table.is_nil()
                    || right.pin.is_nil()
                    || right.table == self.left.table
                    || right.pin == self.left.pin
            })
        {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(())
    }
}

/// A common cut in request role order. The durable intent remains until the
/// owner drains all readers and settles it, or recovery proves owner death.
#[derive(Debug)]
pub(crate) struct CapturedJoinPins {
    attempt: Uuid,
    left: ReaderPin,
    right: Option<ReaderPin>,
}

impl CapturedJoinPins {
    pub(crate) fn attempt(&self) -> Uuid {
        self.attempt
    }

    pub(crate) fn left(&self) -> &ReaderPin {
        &self.left
    }

    pub(crate) fn right(&self) -> &ReaderPin {
        self.right.as_ref().unwrap_or(&self.left)
    }
}

#[derive(Debug)]
pub(crate) struct JoinPinIntentPage {
    pub(crate) attempts: Vec<Uuid>,
    /// Exclusive continuation within this storage namespace.
    pub(crate) next: Option<Uuid>,
}

impl LoadedTableHead {
    /// Compare the backend's opaque publication version. The head nonce
    /// prevents ABA even on backends with content-derived ETags.
    fn same_live_publication(&self, other: &Self, expected: CatalogFence) -> bool {
        self.table_id() == other.table_id()
            && self.etag == other.etag
            && self.state() == TableHeadState::Live
            && other.state() == TableHeadState::Live
            && self.fence() == expected
            && other.fence() == expected
    }
}

impl<B: ObjectStore> Storage<B> {
    /// Capture a noncursor hold using a grant scoped to the request namespace.
    /// A paginated cursor needs a separate hard expiry and read activity barrier.
    /// The caller checks the exact request, owner incarnation and catalog fence
    /// before pinning and again before the snapshots can be used for reads.
    pub(crate) async fn capture_join_pins<F, Fut>(
        &self,
        left: Uuid,
        right: Uuid,
        owner: JoinPinOwner,
        authorize: F,
    ) -> Result<CapturedJoinPins, StorageError>
    where
        F: Fn(JoinPinOwner) -> Fut + Send + Sync,
        Fut: Future<Output = Result<(), StorageError>> + Send,
    {
        self.capture_join_pins_recorded(left, right, owner, authorize, |_| {})
            .await
    }

    /// Record intents that may need cleanup after this operation drains.
    pub(crate) async fn capture_join_pins_recorded<F, Fut>(
        &self,
        left: Uuid,
        right: Uuid,
        owner: JoinPinOwner,
        authorize: F,
        on_intent: impl Fn(JoinPinEvent) + Send + Sync,
    ) -> Result<CapturedJoinPins, StorageError>
    where
        F: Fn(JoinPinOwner) -> Fut + Send + Sync,
        Fut: Future<Output = Result<(), StorageError>> + Send,
    {
        for retry in 0..=1 {
            authorize(owner)
                .await
                .inspect_err(|error| join_storage_trace("capture_authority", *error))?;
            // Only admit extant generations. Even when a table is retired
            // during admission its permanent head remains available to settle
            // an absent or ambiguous pin attempt.
            self.require_live_join_head(left, owner.fence)
                .await
                .inspect_err(|error| join_storage_trace("left_preflight", *error))?;
            if left != right {
                self.require_live_join_head(right, owner.fence)
                    .await
                    .inspect_err(|error| join_storage_trace("right_preflight", *error))?;
            }
            let attempt = nabedra_rt::ids::uuid_v4();
            let key = ObjectKey::join_pin_intent(attempt);
            let namespace = self.namespace.as_str();
            self.backend
                .preflight_join_cleanup(
                    &format!("{namespace}{JOIN_PIN_INTENTS_PREFIX}"),
                    &format!("{namespace}{}", key.as_str()),
                )
                .await
                .inspect_err(|error| join_storage_trace("cleanup_preflight", *error))?;
            let intent = JoinPinIntent {
                format_version: JOIN_PIN_INTENT_FORMAT,
                namespace: self.namespace.as_str().into(),
                attempt,
                owner,
                left: PinTarget::new(left),
                right: (left != right).then(|| PinTarget::new(right)),
            };
            intent.validate(self.namespace.as_str(), attempt)?;
            let bytes = bounded(&intent, SMALL_CONTROL_BYTES)?;
            on_intent(JoinPinEvent::Started(attempt));
            self.write_immutable(&key, bytes, SMALL_CONTROL_BYTES)
                .await
                .inspect_err(|error| {
                    if *error != StorageError::NotFound {
                        on_intent(JoinPinEvent::Unconfirmed);
                    }
                    join_storage_trace("confirm_intent", *error);
                })?;
            on_intent(JoinPinEvent::Confirmed(attempt));
            let result = async {
                authorize(owner)
                    .await
                    .inspect_err(|error| join_storage_trace("capture_authority", *error))?;
                let pair = self
                    .admit_join_pins(&intent)
                    .await
                    .inspect_err(|error| join_storage_trace("admit_pair", *error))?;
                authorize(owner)
                    .await
                    .inspect_err(|error| join_storage_trace("capture_authority", *error))?;
                Ok(pair)
            }
            .await;
            match result {
                Ok(pair) => return Ok(pair),
                Err(error) => {
                    // This attempt has not supplied snapshots to a caller.
                    // Ambiguous admissions can still apply at the backend.
                    self.release_join_pin_targets(&intent).await?;
                    self.delete_join_pin_intent(attempt).await?;
                    if retry == 1 || error != StorageError::Conflict {
                        return Err(error);
                    }
                }
            }
        }
        Err(StorageError::Conflict)
    }

    async fn require_live_join_head(
        &self,
        table: Uuid,
        expected: CatalogFence,
    ) -> Result<LoadedTableHead, StorageError> {
        let head = self.load_table_head(table).await?;
        if head.state() != TableHeadState::Live {
            return Err(StorageError::NotFound);
        }
        if head.fence() != expected {
            return Err(StorageError::Conflict);
        }
        Ok(head)
    }

    async fn admit_join_pins(
        &self,
        intent: &JoinPinIntent,
    ) -> Result<CapturedJoinPins, StorageError> {
        let expected = intent.owner.fence;
        let (witness, other, reversed) = match intent.right {
            Some(right) if right.table < intent.left.table => (right, Some(intent.left), true),
            right => (intent.left, right, false),
        };
        let first = self
            .pin_table_reader(witness.table, expected, witness.pin)
            .await?;
        if first.fence() != expected {
            return Err(StorageError::Conflict);
        }
        let Some(other) = other else {
            return Ok(CapturedJoinPins {
                attempt: intent.attempt,
                left: first,
                right: None,
            });
        };
        let before = self.require_live_join_head(witness.table, expected).await?;
        if before.snapshot() != first.snapshot() || !before.head.pins.contains(&witness.pin) {
            return Err(StorageError::Conflict);
        }

        let second = self
            .pin_table_reader(other.table, expected, other.pin)
            .await?;
        let after = self.load_table_head(witness.table).await?;
        if second.fence() != expected || !before.same_live_publication(&after, expected) {
            return Err(StorageError::Conflict);
        }
        let (left, right) = if reversed {
            (second, first)
        } else {
            (first, second)
        };
        Ok(CapturedJoinPins {
            attempt: intent.attempt,
            left,
            right: Some(right),
        })
    }

    /// List one bounded page of intents for fenced recovery. The legacy table
    /// head and queue enumerations do not discover these objects.
    pub(crate) async fn list_join_pin_intents(
        &self,
        after: Option<Uuid>,
        limit: usize,
    ) -> Result<JoinPinIntentPage, StorageError> {
        validate_limit(limit)?;
        if after == Some(Uuid::nil()) {
            return Err(StorageError::InvalidPath);
        }
        let ns = self.namespace.as_str();
        let prefix = format!("{ns}{JOIN_PIN_INTENTS_PREFIX}");
        let after = after.map(|id| format!("{ns}{}", ObjectKey::join_pin_intent(id).as_str()));
        let page = self
            .backend
            .list_keys(&prefix, after.as_deref(), limit)
            .await?;
        if page.keys.len() > limit || page.keys.is_empty() && page.more {
            return Err(StorageError::InvalidCatalog);
        }
        let mut attempts = Vec::with_capacity(page.keys.len());
        let mut previous = after.as_deref();
        for key in &page.keys {
            let attempt = key
                .strip_prefix(&prefix)
                .and_then(|path| path.strip_suffix(".json"))
                .and_then(|id| Uuid::parse_str(id).ok())
                .ok_or(StorageError::InvalidCatalog)?;
            if attempt.is_nil()
                || previous.is_some_and(|prev| prev >= key.as_str())
                || key != &format!("{ns}{}", ObjectKey::join_pin_intent(attempt).as_str())
            {
                return Err(StorageError::InvalidCatalog);
            }
            attempts.push(attempt);
            previous = Some(key);
        }
        let next = if page.more {
            attempts.last().copied()
        } else {
            None
        };
        Ok(JoinPinIntentPage { attempts, next })
    }

    /// Reconcile both intended IDs, including one whose pin CAS timed out.
    /// The caller must positively establish drain or death of this intent's
    /// old owner and verify its current fenced cleanup authority. A timeout,
    /// expired client handle or a failed probe is insufficient.
    pub(crate) async fn settle_join_pin_intent<F, Fut>(
        &self,
        attempt: Uuid,
        authorize_settlement: F,
    ) -> Result<(), StorageError>
    where
        F: Fn(JoinPinOwner) -> Fut + Send + Sync,
        Fut: Future<Output = Result<(), StorageError>> + Send,
    {
        let record = match self
            .read(&ObjectKey::join_pin_intent(attempt), SMALL_CONTROL_BYTES)
            .await
        {
            Ok(record) => record,
            Err(StorageError::NotFound) => return Ok(()),
            Err(error) => {
                join_storage_trace("read_intent_for_settlement", error);
                return Err(error);
            }
        };
        let intent: JoinPinIntent = object(&record.bytes, SMALL_CONTROL_BYTES)?;
        intent.validate(self.namespace.as_str(), attempt)?;
        authorize_settlement(intent.owner).await?;
        self.release_join_pin_targets(&intent).await?;
        authorize_settlement(intent.owner).await?;
        self.delete_join_pin_intent(attempt).await
    }

    pub(crate) async fn sweep_live_join_pin_intents<F, Fut>(
        &self,
        after: Option<Uuid>,
        activity: &JoinPinActivity,
        incarnation: Uuid,
        authorize: F,
    ) -> Result<Option<Uuid>, StorageError>
    where
        F: Fn(JoinPinOwner) -> Fut + Send + Sync,
        Fut: Future<Output = Result<(), StorageError>> + Send,
    {
        let page = self.list_join_pin_intents(after, 16).await?;
        for attempt in page.attempts {
            let result = self
                .settle_join_pin_intent(attempt, |owner| {
                    let authorize = &authorize;
                    async move {
                        if owner.incarnation != incarnation || activity.is_active(attempt) {
                            return Err(StorageError::NotFound);
                        }
                        authorize(owner).await
                    }
                })
                .await;
            if let Err(error) = result
                && error != StorageError::NotFound
            {
                // Continue past a broken record and revisit it after wrap.
                tracing::warn!(?error, "live join pin intent sweep will retry");
            }
        }
        Ok(page.next)
    }

    async fn release_join_pin_targets(&self, intent: &JoinPinIntent) -> Result<(), StorageError> {
        let left = self
            .release_reader_pin(intent.left.table, intent.left.pin)
            .await
            .inspect_err(|error| join_storage_trace("release_left_pin", *error));
        let right = if let Some(target) = intent.right {
            self.release_reader_pin(target.table, target.pin)
                .await
                .inspect_err(|error| join_storage_trace("release_right_pin", *error))
        } else {
            Ok(())
        };
        left.and(right)
    }

    async fn delete_join_pin_intent(&self, attempt: Uuid) -> Result<(), StorageError> {
        let key = format!(
            "{}{}",
            self.namespace.as_str(),
            ObjectKey::join_pin_intent(attempt).as_str()
        );
        // Exactly one immutable Create can succeed for this fresh attempt.
        // Never delete an unexpected version chain or a sibling object.
        let page = self
            .backend
            .list_versions(&key, None, 1)
            .await
            .inspect_err(|error| join_storage_trace("list_intent_version", *error))?;
        validate_version_page(&key, None, 1, &page)?;
        if page.next.is_some() {
            return Err(StorageError::InvalidCatalog);
        }
        if let Some(version) = page.versions.first() {
            if version.key != key {
                return Err(StorageError::InvalidCatalog);
            }
            self.backend
                .delete_version(&key, &version.version_id)
                .await
                .inspect_err(|error| join_storage_trace("delete_intent_version", *error))?;
        }
        Ok(())
    }
}

fn join_storage_trace(stage: &'static str, error: StorageError) {
    if !matches!(error, StorageError::Conflict | StorageError::NotFound) {
        tracing::warn!(stage, ?error, "join pin storage step failed");
    }
}
