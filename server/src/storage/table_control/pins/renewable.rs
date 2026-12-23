//! Renewable protection leaves the captured table snapshot immutable. The
//! activity CAS orders epoch changes, reader admission and terminal fencing.
use super::*;
use crate::node::queue_runtime::now_ms;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StreamProtectionOwner {
    pub(crate) run: Uuid,
    pub(crate) term: u64,
    pub(crate) incarnation: Uuid,
    pub(crate) session: Uuid,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProtectionEpoch {
    pub(crate) owner: StreamProtectionOwner,
    pub(crate) generation: u64,
    pub(crate) deadline_ms: u64,
}

impl ProtectionEpoch {
    fn validate(self) -> Result<(), StorageError> {
        if self.owner.run.is_nil()
            || self.owner.term == 0
            || self.owner.incarnation.is_nil()
            || self.owner.session.is_nil()
            || self.generation == 0
            || self
                .deadline_ms
                .checked_add(STREAM_SWEEP_GRACE_MS)
                .is_none()
        {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(())
    }

    fn require_live(self) -> Result<(), StorageError> {
        self.validate()?;
        if now_ms() >= self.deadline_ms {
            return Err(StorageError::Conflict);
        }
        Ok(())
    }
}

impl<B: ObjectStore> Storage<B> {
    pub(crate) async fn current_renewable_stream_pin(
        &self,
        table: Uuid,
        pin: Uuid,
        owner: StreamProtectionOwner,
    ) -> Result<ProtectionEpoch, StorageError> {
        let (state, _) = self
            .read_stream_pin_activity(&ObjectKey::stream_pin_activity(table, pin))
            .await?;
        if state.terminal {
            return Err(StorageError::NotFound);
        }
        let epoch = state.protection.ok_or(StorageError::InvalidCatalog)?;
        if epoch.owner != owner {
            return Err(StorageError::Conflict);
        }
        epoch.require_live()?;
        Ok(epoch)
    }

    /// The caller first records durable cleanup intent and checks its current
    /// signed owner and cursor phase. Legacy pin sweep cannot expire this pin.
    pub(crate) async fn admit_renewable_stream_pin(
        &self,
        table: Uuid,
        pin: Uuid,
        first: ProtectionEpoch,
    ) -> Result<ReaderPin, StorageError> {
        first.require_live()?;
        if first.generation != 1 {
            return Err(StorageError::InvalidCatalog);
        }
        self.update_stream_pin(&ObjectKey::stream_pin_activity(table, pin), |state| {
            first.require_live()?;
            if state.terminal {
                return Err(StorageError::Conflict);
            }
            if state.protection == Some(first) {
                return Ok(false);
            }
            if state.revision != 0 {
                return Err(StorageError::Conflict);
            }
            state.term = first.owner.term;
            state.protection = Some(first);
            Ok(true)
        })
        .await?;
        let captured = self
            .admit_reader_pin(
                table,
                CatalogFence {
                    run_id: first.owner.run,
                    scheduler_term: first.owner.term,
                },
                pin,
                None,
                Some(1),
                None,
            )
            .await?;
        if captured.renewable_version != Some(1)
            || captured.fence().run_id != first.owner.run
            || captured.fence().scheduler_term != first.owner.term
        {
            return Err(StorageError::Conflict);
        }
        self.confirm_renewable_stream_pin(table, pin, first).await?;
        Ok(captured)
    }

    pub(crate) async fn confirm_renewable_stream_pin(
        &self,
        table: Uuid,
        pin: Uuid,
        expected: ProtectionEpoch,
    ) -> Result<(), StorageError> {
        let (state, _) = self
            .read_stream_pin_activity(&ObjectKey::stream_pin_activity(table, pin))
            .await?;
        if state.terminal || state.protection != Some(expected) {
            return Err(StorageError::Conflict);
        }
        expected.require_live()
    }

    /// The same proposal can be retried after an ambiguous reply. An owner
    /// change requires a greater term in the same live run and no reduction
    /// in deadline. Registered readers survive both renewal and adoption.
    pub(crate) async fn advance_renewable_stream_pin(
        &self,
        table: Uuid,
        pin: Uuid,
        expected: ProtectionEpoch,
        next: ProtectionEpoch,
    ) -> Result<(), StorageError> {
        expected.validate()?;
        next.require_live()?;
        let same_owner = expected.owner == next.owner;
        if expected.owner.run != next.owner.run
            || expected.generation.checked_add(1) != Some(next.generation)
            || next.deadline_ms < expected.deadline_ms
            || (same_owner && next.deadline_ms == expected.deadline_ms)
            || (!same_owner && next.owner.term <= expected.owner.term)
        {
            return Err(StorageError::Conflict);
        }
        self.update_stream_pin(&ObjectKey::stream_pin_activity(table, pin), |state| {
            if state.terminal {
                return Err(StorageError::Conflict);
            }
            if state.protection == Some(next) {
                return Ok(false);
            }
            expected.require_live()?;
            if state.protection != Some(expected) {
                return Err(StorageError::Conflict);
            }
            state.term = next.owner.term;
            state.protection = Some(next);
            Ok(true)
        })
        .await?;
        self.confirm_renewable_stream_pin(table, pin, next).await
    }

    pub(crate) async fn begin_renewable_stream_pin_read(
        &self,
        table: Uuid,
        pin: Uuid,
        expected: ProtectionEpoch,
        reader: Uuid,
    ) -> Result<(), StorageError> {
        if reader.is_nil() {
            return Err(StorageError::InvalidCatalog);
        }
        let registered = self
            .update_stream_pin(&ObjectKey::stream_pin_activity(table, pin), |state| {
                expected.require_live()?;
                if state.terminal || state.protection != Some(expected) {
                    return Err(StorageError::Conflict);
                }
                if state.readers.contains(&reader) {
                    return Ok(false);
                }
                if state.readers.len() >= MAX_STREAM_READERS {
                    return Err(StorageError::LimitExceeded);
                }
                state.readers.insert(reader);
                Ok(true)
            })
            .await;
        let result = match registered {
            Ok(_) => {
                self.confirm_renewable_stream_pin(table, pin, expected)
                    .await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            self.finish_stream_pin_read(table, pin, reader).await?;
            return Err(error);
        }
        Ok(())
    }

    /// The caller must fence new demand and adoption on the cursor lifecycle
    /// before it seals protection. No time-based path discards reader tickets.
    pub(crate) async fn seal_renewable_stream_pin(
        &self,
        table: Uuid,
        pin: Uuid,
        expected: ProtectionEpoch,
    ) -> Result<(), StorageError> {
        let state = self
            .update_stream_pin(&ObjectKey::stream_pin_activity(table, pin), |state| {
                if state.protection != Some(expected) {
                    return Err(StorageError::Conflict);
                }
                if state.terminal {
                    return Ok(false);
                }
                state.terminal = true;
                Ok(true)
            })
            .await?;
        if state.readers.is_empty() {
            self.release_reader_pin(table, pin).await?;
        }
        Ok(())
    }

    pub(super) async fn expire_renewable_stream_pin_at(
        &self,
        table: Uuid,
        pin: Uuid,
        now: u64,
    ) -> Result<bool, StorageError> {
        let state = self
            .update_stream_pin(&ObjectKey::stream_pin_activity(table, pin), |state| {
                let epoch = state.protection.ok_or(StorageError::InvalidCatalog)?;
                let settled_cutoff = epoch
                    .deadline_ms
                    .checked_add(STREAM_SWEEP_GRACE_MS)
                    .ok_or(StorageError::InvalidCatalog)?;
                if state.terminal || now < settled_cutoff {
                    return Ok(false);
                }
                state.terminal = true;
                Ok(true)
            })
            .await?;
        if state.terminal && state.readers.is_empty() {
            self.release_reader_pin(table, pin).await?;
            return Ok(true);
        }
        Ok(false)
    }
}
