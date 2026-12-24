//! A pin joins the table head by CAS, so acquisition and retirement have one
//! order. Durable release markers prevent a delayed retry from reviving a pin.
use super::*;
use crate::storage::listing::{data_prefix, validate_limit, validate_version_page};

mod lease;
pub(crate) use lease::{EXTEND_BELOW_MS, HeldPin, PinLeases, READER_PIN_MS};
mod renewable;
pub(crate) use renewable::{ProtectionEpoch, StreamProtectionOwner};

pub(super) const MAX_READER_PINS: usize = 1024;
const CAS_ATTEMPTS: usize = 8;
const MAX_STREAM_READERS: usize = 96;
// The sweeper can be 2 seconds fast while a reader is 2 seconds slow.
const STREAM_SWEEP_GRACE_MS: u64 = crate::storage::CLOCK_MARGIN_MS;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReaderPin {
    format_version: u32,
    pin_id: Uuid,
    fence: CatalogFence,
    snapshot: TableSnapshot,
    /// When the pin ends, unless its activity names a later time. A pin that a stream renews has
    /// its deadline only there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expires_at: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    renewable_version: Option<u32>,
}

impl ReaderPin {
    pub fn pin_id(&self) -> Uuid {
        self.pin_id
    }
    pub fn fence(&self) -> CatalogFence {
        self.fence
    }
    pub fn snapshot(&self) -> &TableSnapshot {
        &self.snapshot
    }
    pub(crate) fn expires_at(&self) -> Option<u64> {
        self.expires_at
    }

    pub(crate) fn renewable(&self) -> bool {
        self.renewable_version.is_some()
    }

    pub(crate) fn past_stream_sweep_cutoff(&self, now: u64) -> bool {
        self.expires_at.is_some_and(|end| past_end(end, now))
    }

    fn validate(&self, table: Uuid, pin: Uuid) -> Result<(), StorageError> {
        if self.format_version != CONTROL_FORMAT {
            return Err(StorageError::UnsupportedCatalog);
        }
        if self.pin_id != pin || self.pin_id.is_nil() || self.snapshot.descriptor.id != table {
            return Err(StorageError::InvalidCatalog);
        }
        if self.expires_at.is_some() == self.renewable_version.is_some()
            || self.renewable_version.is_some_and(|version| version != 1)
        {
            return Err(StorageError::UnsupportedCatalog);
        }
        self.fence.validate()?;
        self.snapshot.validate()
    }
}

/// Whether no reader can still count on a pin that ended at `end`, whatever its clock says.
fn past_end(end: u64, now: u64) -> bool {
    end.checked_add(STREAM_SWEEP_GRACE_MS)
        .is_some_and(|cutoff| now >= cutoff)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SweepOutcome {
    Pinned,
    PendingNameRelease,
    Deleted(usize),
    Empty,
}

/// Scoped to one database, table generation and stream pin. The revision
/// prevents an empty -> borrowed -> empty cycle from reviving a stale CAS.
#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct StreamPinActivity {
    revision: u64,
    term: u64,
    terminal: bool,
    readers: BTreeSet<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    protection: Option<ProtectionEpoch>,
    /// The end of a query's pin after its extensions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    until: Option<u64>,
}

impl<B: ObjectStore> Storage<B> {
    async fn read_stream_pin_activity(
        &self,
        key: &ObjectKey,
    ) -> Result<(StreamPinActivity, Option<String>), StorageError> {
        match self.read(key, SMALL_CONTROL_BYTES).await {
            Ok(stored) => Ok((
                object(&stored.bytes, SMALL_CONTROL_BYTES)?,
                Some(stored.etag),
            )),
            Err(StorageError::NotFound) => Ok((StreamPinActivity::default(), None)),
            Err(error) => Err(error),
        }
    }

    async fn update_stream_pin(
        &self,
        key: &ObjectKey,
        mut edit: impl FnMut(&mut StreamPinActivity) -> Result<bool, StorageError> + Send,
    ) -> Result<StreamPinActivity, StorageError> {
        for _ in 0..CAS_ATTEMPTS {
            let (mut state, etag) = self.read_stream_pin_activity(key).await?;
            if !edit(&mut state)? {
                return Ok(state);
            }
            state.revision = state
                .revision
                .checked_add(1)
                .ok_or(StorageError::LimitExceeded)?;
            let condition = etag
                .as_deref()
                .map_or(WriteCondition::Create, WriteCondition::Match);
            match self
                .put(key, bounded(&state, SMALL_CONTROL_BYTES)?, condition)
                .await
            {
                Ok(etag) if !etag.is_empty() => return Ok(state),
                Ok(_) | Err(StorageError::Conflict | StorageError::Ambiguous) => {}
                Err(error) => return Err(error),
            }
        }
        Err(StorageError::Ambiguous)
    }

    /// Register before proving or using the pinned data. The terminal CAS
    /// closes admission in every term while preserving already admitted reads.
    pub(crate) async fn begin_stream_pin_read(
        &self,
        table: Uuid,
        pin: Uuid,
        term: u64,
        reader: Uuid,
    ) -> Result<(), StorageError> {
        self.update_stream_pin(&ObjectKey::stream_pin_activity(table, pin), |state| {
            if state.terminal || state.protection.is_some() {
                return Err(StorageError::NotFound);
            }
            if state.term > term {
                return Err(StorageError::Conflict);
            }
            if state.readers.contains(&reader) {
                return Ok(false);
            }
            if state.readers.len() >= MAX_STREAM_READERS {
                return Err(StorageError::LimitExceeded);
            }
            state.term = term;
            state.readers.insert(reader);
            Ok(true)
        })
        .await?;
        Ok(())
    }

    pub(crate) async fn finish_stream_pin_read(
        &self,
        table: Uuid,
        pin: Uuid,
        reader: Uuid,
    ) -> Result<(), StorageError> {
        let state = self
            .update_stream_pin(&ObjectKey::stream_pin_activity(table, pin), |state| {
                let present = state.readers.remove(&reader);
                // Advance even if absent while open. A cancelled acquisition's
                // conditional PUT may still be in flight.
                Ok(present || !state.terminal)
            })
            .await?;
        if state.terminal
            && state.readers.is_empty()
            && let Err(error) = self.release_reader_pin(table, pin).await
        {
            eprintln!("nabedra-db: OLAP stream pin release will need recovery ({error})");
        }
        Ok(())
    }

    /// Persist the last user's release request before discarding its scan.
    /// Maintenance can finish this after a crash, once every read has settled.
    pub(crate) async fn seal_stream_pin(
        &self,
        table: Uuid,
        pin: Uuid,
        term: u64,
    ) -> Result<(), StorageError> {
        let state = self
            .update_stream_pin(&ObjectKey::stream_pin_activity(table, pin), |state| {
                if state.protection.is_some() {
                    return Err(StorageError::Conflict);
                }
                if state.terminal {
                    return Ok(false);
                }
                if state.term > term {
                    return Err(StorageError::Conflict);
                }
                state.term = term;
                state.terminal = true;
                Ok(true)
            })
            .await?;
        if state.readers.is_empty() {
            self.release_reader_pin(table, pin).await?;
        }
        Ok(())
    }

    pub(crate) async fn stream_pin_is_sealed(
        &self,
        table: Uuid,
        pin: Uuid,
    ) -> Result<bool, StorageError> {
        let (state, _) = self
            .read_stream_pin_activity(&ObjectKey::stream_pin_activity(table, pin))
            .await?;
        Ok(state.terminal)
    }

    /// Acquire before accessing either index pages or shards. A retry may recover
    /// an active pin, even after retirement. A losing first attempt can reuse
    /// its ID only while the staged snapshot remains the current snapshot.
    pub async fn pin_table_reader(
        &self,
        table: Uuid,
        expected: CatalogFence,
        pin_id: Uuid,
    ) -> Result<ReaderPin, StorageError> {
        let end = crate::node::queue_runtime::now_ms()
            .checked_add(READER_PIN_MS)
            .ok_or(StorageError::LimitExceeded)?;
        self.admit_reader_pin(table, expected, pin_id, Some(end), None, None)
            .await
    }

    /// Keeps the snapshot of a pin that is held now, for a reader that goes on after it is released.
    pub(crate) async fn pin_stream_of(
        &self,
        held: &ReaderPin,
        expected: CatalogFence,
        hard_expires_at: u64,
    ) -> Result<ReaderPin, StorageError> {
        self.admit_reader_pin(
            held.snapshot.descriptor.id,
            expected,
            nabedra_rt::ids::uuid_v4(),
            Some(hard_expires_at),
            None,
            Some(held),
        )
        .await
    }

    pub(crate) async fn pin_table_stream(
        &self,
        table: Uuid,
        expected: CatalogFence,
        pin_id: Uuid,
        expires_at: u64,
    ) -> Result<ReaderPin, StorageError> {
        self.admit_reader_pin(table, expected, pin_id, Some(expires_at), None, None)
            .await
    }

    async fn admit_reader_pin(
        &self,
        table: Uuid,
        expected: CatalogFence,
        pin_id: Uuid,
        expires_at: Option<u64>,
        renewable_version: Option<u32>,
        held: Option<&ReaderPin>,
    ) -> Result<ReaderPin, StorageError> {
        if pin_id.is_nil() {
            return Err(StorageError::InvalidPath);
        }
        self.check_clock()?;
        let key = ObjectKey::table_pin(table, pin_id);
        let closed = ObjectKey::table_pin_release(table, pin_id);
        let mut made: Option<ReaderPin> = None;
        for attempt in 0..CAS_ATTEMPTS {
            if attempt > 1 {
                nabedra_rt::time::sleep(crate::storage::cas_retry_delay(attempt as u32 - 1)).await;
            }
            let base = self.load_table_head(table).await?;
            // Read the release marker after capturing the ETag. Release also
            // advances the ETag if no active entry exists, fencing delayed PUTs.
            match self.read(&closed, SMALL_CONTROL_BYTES).await {
                Ok(_) => return Err(StorageError::Conflict),
                Err(StorageError::NotFound) => {}
                Err(error) => return Err(error),
            }
            if base.head.pins.contains(&pin_id) {
                let pin = self.read_pin_record(table, pin_id).await?;
                if pin.renewable_version != renewable_version {
                    return Err(StorageError::Conflict);
                }
                return Ok(pin);
            }
            // The files of a held pin stay, also when the table is dropped.
            let snapshot = match held {
                Some(held) if base.head.pins.contains(&held.pin_id) => &held.snapshot,
                Some(_) => return Err(StorageError::NotFound),
                None if base.state() == TableHeadState::Retired => {
                    return Err(StorageError::NotFound);
                }
                None => base.snapshot(),
            };
            if base.fence() != expected {
                return Err(StorageError::Conflict);
            }
            if base.head.pins.len() >= MAX_READER_PINS {
                return Err(StorageError::LimitExceeded);
            }
            // The record of a pin never changes, so when the table does before the pin is in its head,
            // the reader gets the table as it was a moment ago. Its files stay for much longer.
            let pin = match &made {
                Some(pin) => pin.clone(),
                None => {
                    let pin = ReaderPin {
                        format_version: CONTROL_FORMAT,
                        pin_id,
                        fence: expected,
                        snapshot: snapshot.clone(),
                        expires_at,
                        renewable_version,
                    };
                    let bytes = bounded(&pin, MAX_CATALOG_BYTES)?;
                    self.write_immutable(&key, bytes, MAX_CATALOG_BYTES).await?;
                    made.insert(pin).clone()
                }
            };
            if expires_at.is_some_and(|end| crate::node::queue_runtime::now_ms() >= end) {
                return Err(StorageError::Conflict);
            }
            let mut head = base.head;
            head.advance();
            head.pins.insert(pin_id);
            match self
                .write_table_head(&head, WriteCondition::Match(&base.etag))
                .await
            {
                Ok(_) => return Ok(pin),
                Err(StorageError::Conflict | StorageError::Ambiguous) => {}
                Err(error) => return Err(error),
            }
        }
        Err(StorageError::Ambiguous)
    }

    /// Recover the same snapshot with an active protection. The owner must use
    /// an external lifetime barrier so release cannot race its shard reads.
    pub async fn load_reader_pin(
        &self,
        table: Uuid,
        pin_id: Uuid,
    ) -> Result<ReaderPin, StorageError> {
        let base = self.load_table_head(table).await?;
        if !base.head.pins.contains(&pin_id) {
            return Err(StorageError::NotFound);
        }
        match self
            .read(
                &ObjectKey::table_pin_release(table, pin_id),
                SMALL_CONTROL_BYTES,
            )
            .await
        {
            Ok(_) => return Err(StorageError::NotFound),
            Err(StorageError::NotFound) => {}
            Err(error) => return Err(error),
        }
        self.read_pin_record(table, pin_id).await
    }

    async fn read_pin_record(&self, table: Uuid, pin: Uuid) -> Result<ReaderPin, StorageError> {
        let stored = self
            .read(&ObjectKey::table_pin(table, pin), MAX_CATALOG_BYTES)
            .await
            .map_err(referenced)?;
        let record: ReaderPin = object(&stored.bytes, MAX_CATALOG_BYTES)?;
        record.validate(table, pin)?;
        Ok(record)
    }

    /// Call after all reads/handoffs using the pin have drained, or past its end.
    pub async fn release_reader_pin(&self, table: Uuid, pin_id: Uuid) -> Result<(), StorageError> {
        if table.is_nil() || pin_id.is_nil() {
            return Err(StorageError::InvalidPath);
        }
        let key = ObjectKey::table_pin_release(table, pin_id);
        let base = self.load_table_head(table).await?;
        self.write_immutable(&key, b"released".to_vec(), SMALL_CONTROL_BYTES)
            .await?;
        // A retired head rejects every new pin, so an absent entry proves
        // release there. For live heads, fence acquisitions racing this marker.
        let mut base = base;
        for _ in 0..CAS_ATTEMPTS {
            let mut head = base.head;
            let present = head.pins.remove(&pin_id);
            if !present && head.state == TableHeadState::Retired {
                return Ok(());
            }
            head.advance();
            match self
                .write_table_head(&head, WriteCondition::Match(&base.etag))
                .await
            {
                Ok(_) => return Ok(()),
                Err(StorageError::Conflict | StorageError::Ambiguous) => {
                    base = self.load_table_head(table).await?;
                }
                Err(error) => return Err(error),
            }
        }
        Err(StorageError::Ambiguous)
    }

    /// Finish an interrupted release using its durable drain marker. Returns
    /// false when there is no such proof, leaving the pin protected.
    pub async fn resume_reader_pin_release(
        &self,
        table: Uuid,
        pin_id: Uuid,
    ) -> Result<bool, StorageError> {
        let key = ObjectKey::table_pin_release(table, pin_id);
        match self.read(&key, SMALL_CONTROL_BYTES).await {
            Ok(marker) if marker.bytes == b"released" => {
                self.release_reader_pin(table, pin_id).await?;
                Ok(true)
            }
            Ok(_) => Err(StorageError::InvalidCatalog),
            Err(StorageError::NotFound) => {
                let (state, _) = self
                    .read_stream_pin_activity(&ObjectKey::stream_pin_activity(table, pin_id))
                    .await?;
                if !state.terminal || !state.readers.is_empty() {
                    return self
                        .expire_stream_pin_at(table, pin_id, self.clean_up_now_ms())
                        .await;
                }
                self.release_reader_pin(table, pin_id).await?;
                Ok(true)
            }
            Err(error) => Err(error),
        }
    }

    /// Reclaim a pin past its end, also when its owner is gone. Only the time counts: an owner that
    /// looks dead may be frozen in the middle of a read. The head's release marker prevents renewed
    /// admission on live tables, and terminal activity rejects delayed extensions and registrations.
    pub(super) async fn expire_stream_pin_at(
        &self,
        table: Uuid,
        pin_id: Uuid,
        now: u64,
    ) -> Result<bool, StorageError> {
        let pin = self.read_pin_record(table, pin_id).await?;
        if pin.renewable_version.is_some() {
            return self
                .expire_renewable_stream_pin_at(table, pin_id, now)
                .await;
        }
        if !pin.past_stream_sweep_cutoff(now) {
            return Ok(false);
        }
        let state = self
            .update_stream_pin(&ObjectKey::stream_pin_activity(table, pin_id), |state| {
                if state.terminal || state.until.is_some_and(|until| !past_end(until, now)) {
                    return Ok(false);
                }
                state.terminal = true;
                Ok(true)
            })
            .await?;
        if !state.terminal {
            return Ok(false);
        }
        self.release_reader_pin(table, pin_id).await?;
        Ok(true)
    }

    /// Delete one bounded page of physical object versions. Restart from the
    /// beginning each time, so deletion never invalidates a continuation marker.
    /// Even Empty is temporary: keep resweeping permanent retirement records.
    pub async fn sweep_retired_table(
        &self,
        table: Uuid,
        limit: usize,
    ) -> Result<SweepOutcome, StorageError> {
        self.sweep_retired_table_at(table, limit, self.clean_up_now_ms())
            .await
    }

    pub(crate) async fn sweep_retired_table_at(
        &self,
        table: Uuid,
        limit: usize,
        now: u64,
    ) -> Result<SweepOutcome, StorageError> {
        validate_limit(limit)?;
        let mut base = self.load_table_head(table).await?;
        if base.state() != TableHeadState::Retired {
            return Err(StorageError::Conflict);
        }
        if !base.head.pins.is_empty() {
            let mut released = false;
            for pin_id in base.reader_pins() {
                if self.expire_stream_pin_at(table, pin_id, now).await? {
                    released = true;
                }
            }
            if !released {
                return Ok(SweepOutcome::Pinned);
            }
            base = self.load_table_head(table).await?;
            if !base.head.pins.is_empty() {
                return Ok(SweepOutcome::Pinned);
            }
        }
        let ns = self.load_table_namespace().await?;
        if self
            .namespace_binding(&ns, &base.snapshot().descriptor.name)
            .await?
            .is_some_and(|bound| bound.table_id == table)
        {
            return Ok(SweepOutcome::PendingNameRelease);
        }
        let prefix = format!("{}{}", self.namespace.as_str(), data_prefix(table));
        let page = self.backend.list_versions(&prefix, None, limit).await?;
        validate_version_page(&prefix, None, limit, &page)?;
        if page.versions.is_empty() {
            return Ok(SweepOutcome::Empty);
        }
        self.backend.delete_versions(&page.versions).await?;
        Ok(SweepOutcome::Deleted(page.versions.len()))
    }
}
