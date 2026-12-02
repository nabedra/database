//! A pin joins the table head by CAS, so acquisition and retirement have one
//! order. Durable release markers prevent a delayed retry from reviving a pin.
use super::*;
use crate::storage::listing::{data_prefix, validate_limit, validate_version_page};

pub(super) const MAX_READER_PINS: usize = 1024;
const CAS_ATTEMPTS: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReaderPin {
    format_version: u32,
    pin_id: Uuid,
    fence: CatalogFence,
    snapshot: TableSnapshot,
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

    fn validate(&self, table: Uuid, pin: Uuid) -> Result<(), StorageError> {
        if self.format_version != CONTROL_FORMAT {
            return Err(StorageError::UnsupportedCatalog);
        }
        if self.pin_id != pin || self.pin_id.is_nil() || self.snapshot.descriptor.id != table {
            return Err(StorageError::InvalidCatalog);
        }
        self.fence.validate()?;
        self.snapshot.validate()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SweepOutcome {
    Pinned,
    PendingNameRelease,
    Deleted(usize),
    Empty,
}

impl<B: ObjectStore> Storage<B> {
    /// Acquire before accessing either index pages or shards. A retry may recover
    /// an active pin, even after retirement. A losing first attempt can reuse
    /// its ID only while the staged snapshot remains the current snapshot.
    pub async fn pin_table_reader(
        &self,
        table: Uuid,
        expected: CatalogFence,
        pin_id: Uuid,
    ) -> Result<ReaderPin, StorageError> {
        if pin_id.is_nil() {
            return Err(StorageError::InvalidPath);
        }
        let key = ObjectKey::table_pin(table, pin_id);
        let closed = ObjectKey::table_pin_release(table, pin_id);
        for _ in 0..CAS_ATTEMPTS {
            let base = self.load_table_head(table).await?;
            // Read the release marker after capturing the ETag. Release also
            // advances the ETag if no active entry exists, fencing delayed PUTs.
            match self.read(&closed, SMALL_CONTROL_BYTES).await {
                Ok(_) => return Err(StorageError::Conflict),
                Err(StorageError::NotFound) => {}
                Err(error) => return Err(error),
            }
            if base.head.pins.contains(&pin_id) {
                return self.read_pin_record(table, pin_id).await;
            }
            if base.state() == TableHeadState::Retired {
                return Err(StorageError::NotFound);
            }
            if base.fence() != expected {
                return Err(StorageError::Conflict);
            }
            if base.head.pins.len() >= MAX_READER_PINS {
                return Err(StorageError::LimitExceeded);
            }
            let pin = ReaderPin {
                format_version: CONTROL_FORMAT,
                pin_id,
                fence: expected,
                snapshot: base.snapshot().clone(),
            };
            self.write_immutable(&key, bounded(&pin, MAX_CATALOG_BYTES)?, MAX_CATALOG_BYTES)
                .await?;
            let mut head = base.head;
            head.advance()?;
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

    /// Call after all reads/handoffs using the pin have drained. A timeout alone
    /// is insufficient because a worker may still hold or be using the pin.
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
            head.advance()?;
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
            Err(StorageError::NotFound) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Delete one bounded page of physical object versions. Restart from the
    /// beginning each time, so deletion never invalidates a continuation marker.
    /// Even Empty is temporary: keep resweeping permanent retirement records.
    pub async fn sweep_retired_table(
        &self,
        table: Uuid,
        limit: usize,
    ) -> Result<SweepOutcome, StorageError> {
        validate_limit(limit)?;
        let base = self.load_table_head(table).await?;
        if base.state() != TableHeadState::Retired {
            return Err(StorageError::Conflict);
        }
        if !base.head.pins.is_empty() {
            return Ok(SweepOutcome::Pinned);
        }
        let ns = self.load_table_namespace().await?;
        if ns
            .binding(&base.snapshot().descriptor.name)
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
