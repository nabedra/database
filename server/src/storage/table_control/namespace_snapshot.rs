//! Membership cursors pin one immutable names root for a fixed lifetime.
//! A bounded maintenance walk reclaims sealed page generations by reachability.
use super::{LoadedTableNamespace, SMALL_CONTROL_BYTES, namespace_index::NamePageRef};
use crate::{
    protocol::validate_identifier,
    storage::{
        CatalogFence, ObjectHash, ObjectKey, ObjectStore, ObjectVersion, Storage, StorageError,
        VersionCursor,
        decision::{bounded, object},
        listing::{
            NAMESPACE_CURSORS_PREFIX, NAMESPACE_PAGES_PREFIX, NAMESPACE_PINS_PREFIX,
            validate_limit, validate_version_page,
        },
    },
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const SNAPSHOT_FORMAT: u8 = 1;
const SNAPSHOT_LIFETIME_MS: u64 = 15 * 60 * 1000;
// Use the same 2-second-per-node clock skew assumption as table stream pins.
const SWEEP_CLOCK_GRACE_MS: u64 = 4_000;
const STAGE_GENERATION_MS: u64 = 60 * 1000;
const MEMBERSHIP_ENTRIES_BYTES: usize = 32 * 1024;
// A JSON name cannot contain escapes. Allow room for the name and UUID
// field labels, punctuation, and the comma between entries.
const MEMBER_OVERHEAD_BYTES: usize = 80;
const FIRST_PAGE_ATTEMPTS: usize = 8;

pub(super) fn generation_deadline(now: u64) -> u64 {
    now.saturating_add(STAGE_GENERATION_MS)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceMembershipPage {
    pub entries: Vec<(String, Uuid)>,
    pub next: Option<Uuid>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MembershipPin {
    format_version: u8,
    deployment: Uuid,
    names: Option<NamePageRef>,
    expires_at: u64,
}

impl MembershipPin {
    fn validate(&self) -> Result<(), StorageError> {
        if self.format_version != SNAPSHOT_FORMAT
            || self.deployment.is_nil()
            || self.expires_at == 0
        {
            return Err(StorageError::InvalidCatalog);
        }
        if let Some(root) = &self.names {
            root.validate()?;
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MembershipContinuation {
    format_version: u8,
    deployment: Uuid,
    pin: Uuid,
    after: String,
    expires_at: u64,
}

impl MembershipContinuation {
    fn validate(&self) -> Result<(), StorageError> {
        if self.format_version != SNAPSHOT_FORMAT
            || self.deployment.is_nil()
            || self.pin.is_nil()
            || self.expires_at == 0
            || validate_identifier(&self.after).is_err()
        {
            return Err(StorageError::InvalidCatalog);
        }
        Ok(())
    }
}

fn now_ms() -> u64 {
    crate::node::queue_runtime::now_ms()
}

fn ensure_active(expires_at: u64) -> Result<(), StorageError> {
    if now_ms() >= expires_at {
        return Err(StorageError::NotFound);
    }
    Ok(())
}

fn reclaimable(expires_at: u64, now: u64) -> bool {
    now >= expires_at.saturating_add(SWEEP_CLOCK_GRACE_MS)
}

impl<B: ObjectStore> Storage<B> {
    pub async fn namespace_membership_page(
        &self,
        namespace: &LoadedTableNamespace,
        cursor: Option<Uuid>,
        limit: usize,
    ) -> Result<NamespaceMembershipPage, StorageError> {
        validate_limit(limit)?;
        if let Some(cursor) = cursor {
            if cursor.is_nil() {
                return Err(StorageError::NotFound);
            }
            let continuation = self
                .read_membership_cursor(&ObjectKey::namespace_cursor(cursor))
                .await?;
            if continuation.deployment != namespace.root.deployment {
                return Err(StorageError::NotFound);
            }
            ensure_active(continuation.expires_at)?;
            let pin = self
                .read_membership_pin(&ObjectKey::namespace_pin(continuation.pin))
                .await?;
            if pin.deployment != continuation.deployment
                || pin.expires_at != continuation.expires_at
            {
                return Err(StorageError::InvalidCatalog);
            }
            let page = self
                .membership_entries(pin.names.as_ref(), Some(&continuation.after), limit)
                .await;
            ensure_active(pin.expires_at)?;
            let (entries, after) = page.map_err(super::referenced)?;
            return self
                .finish_membership_page(entries, after, continuation.pin, &pin)
                .await;
        }

        let expires_at = now_ms()
            .checked_add(SNAPSHOT_LIFETIME_MS)
            .ok_or(StorageError::LimitExceeded)?;
        let mut captured = namespace.clone();
        for _ in 0..FIRST_PAGE_ATTEMPTS {
            let page = self
                .membership_entries(captured.root.names.as_ref(), None, limit)
                .await;
            let (entries, after) = match page {
                Ok(page) => page,
                Err(StorageError::NotFound) => {
                    let latest = self.load_table_namespace().await?;
                    if latest.root.names == captured.root.names {
                        return Err(StorageError::InvalidCatalog);
                    }
                    latest.check(namespace.fence(), false)?;
                    if latest.root.deployment != namespace.root.deployment {
                        return Err(StorageError::Conflict);
                    }
                    captured = latest;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let Some(after) = after else {
                return Ok(NamespaceMembershipPage {
                    entries,
                    next: None,
                });
            };

            let id = nabedra_rt::ids::uuid_v4();
            let pin = MembershipPin {
                format_version: SNAPSHOT_FORMAT,
                deployment: captured.root.deployment,
                names: captured.root.names.clone(),
                expires_at,
            };
            self.write_immutable(
                &ObjectKey::namespace_pin(id),
                bounded(&pin, SMALL_CONTROL_BYTES)?,
                SMALL_CONTROL_BYTES,
            )
            .await?;
            ensure_active(expires_at)?;
            // An unregistered old root could have been swept during the pin
            // PUT. A pin becomes usable only while its captured root is live.
            let latest = self.load_table_namespace().await?;
            if latest == captured {
                return self
                    .finish_membership_page(entries, Some(after), id, &pin)
                    .await;
            }
            latest.check(namespace.fence(), false)?;
            if latest.root.deployment != namespace.root.deployment {
                return Err(StorageError::Conflict);
            }
            captured = latest;
        }
        Err(StorageError::Conflict)
    }

    async fn membership_entries(
        &self,
        root: Option<&NamePageRef>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<(String, Uuid)>, Option<String>), StorageError> {
        let page = self.scan_namespace_index(root, after, limit).await?;
        let mut entries = Vec::new();
        let mut used = 0;
        let mut previous = after.map(str::to_owned);
        for (name, binding) in page.bindings {
            if binding.visible {
                let member_bytes = name.len() + MEMBER_OVERHEAD_BYTES;
                if used + member_bytes > MEMBERSHIP_ENTRIES_BYTES {
                    return Ok((entries, previous));
                }
                used += member_bytes;
                previous = Some(name.clone());
                entries.push((name, binding.table_id));
            } else {
                previous = Some(name);
            }
        }
        Ok((entries, page.next))
    }

    async fn finish_membership_page(
        &self,
        entries: Vec<(String, Uuid)>,
        after: Option<String>,
        pin_id: Uuid,
        pin: &MembershipPin,
    ) -> Result<NamespaceMembershipPage, StorageError> {
        let next = if let Some(after) = after {
            let id = nabedra_rt::ids::uuid_v4();
            let continuation = MembershipContinuation {
                format_version: SNAPSHOT_FORMAT,
                deployment: pin.deployment,
                pin: pin_id,
                after,
                expires_at: pin.expires_at,
            };
            self.write_immutable(
                &ObjectKey::namespace_cursor(id),
                bounded(&continuation, SMALL_CONTROL_BYTES)?,
                SMALL_CONTROL_BYTES,
            )
            .await?;
            Some(id)
        } else {
            None
        };
        ensure_active(pin.expires_at)?;
        Ok(NamespaceMembershipPage { entries, next })
    }

    async fn read_membership_pin(&self, key: &ObjectKey) -> Result<MembershipPin, StorageError> {
        let value = self.read(key, SMALL_CONTROL_BYTES).await?;
        let pin: MembershipPin = object(&value.bytes, SMALL_CONTROL_BYTES)?;
        pin.validate()?;
        Ok(pin)
    }

    async fn read_membership_cursor(
        &self,
        key: &ObjectKey,
    ) -> Result<MembershipContinuation, StorageError> {
        let value = self.read(key, SMALL_CONTROL_BYTES).await?;
        let cursor: MembershipContinuation = object(&value.bytes, SMALL_CONTROL_BYTES)?;
        cursor.validate()?;
        Ok(cursor)
    }
}

/// A maintenance pass visits bounded object-version pages. It carries an
/// unfinished reachability check across ticks if there are many cursor pins.
#[derive(Debug, Clone)]
pub struct NamespaceSweepCursor(SweepStep);

#[derive(Debug, Clone)]
enum SweepStep {
    Versions(SweepPrefix, Option<VersionCursor>),
    MarkPins {
        deployment: Uuid,
        pending: Vec<PendingPage>,
        after: Option<String>,
        next: Option<VersionCursor>,
    },
}

#[derive(Debug, Clone, Copy)]
enum SweepPrefix {
    Pages,
    Pins,
    Cursors,
}

impl SweepPrefix {
    fn relative(self) -> &'static str {
        match self {
            Self::Pages => NAMESPACE_PAGES_PREFIX,
            Self::Pins => NAMESPACE_PINS_PREFIX,
            Self::Cursors => NAMESPACE_CURSORS_PREFIX,
        }
    }

    fn resume(self, next: Option<VersionCursor>) -> Option<NamespaceSweepCursor> {
        let step = match (self, next) {
            (phase, Some(key)) => SweepStep::Versions(phase, Some(key)),
            (Self::Pages, None) => SweepStep::Versions(Self::Pins, None),
            (Self::Pins, None) => SweepStep::Versions(Self::Cursors, None),
            (Self::Cursors, None) => return None,
        };
        Some(NamespaceSweepCursor(step))
    }
}

#[derive(Debug, Clone)]
struct PendingPage {
    version: ObjectVersion,
    generation: Uuid,
    first: String,
    hash: ObjectHash,
}

impl<B: ObjectStore> Storage<B> {
    pub async fn sweep_namespace_metadata(
        &self,
        fence: CatalogFence,
        cursor: Option<NamespaceSweepCursor>,
        limit: usize,
    ) -> Result<Option<NamespaceSweepCursor>, StorageError> {
        self.sweep_namespace_metadata_at(fence, cursor, limit, now_ms())
            .await
    }

    pub(super) async fn sweep_namespace_metadata_at(
        &self,
        fence: CatalogFence,
        cursor: Option<NamespaceSweepCursor>,
        limit: usize,
        now: u64,
    ) -> Result<Option<NamespaceSweepCursor>, StorageError> {
        validate_limit(limit)?;
        let current = self.load_table_namespace().await?;
        current.check(fence, false)?;
        if now >= current.root.generation_deadline {
            let mut root = current.root;
            root.rotate_generation(now);
            self.replace_table_namespace(root, &current.etag).await?;
        }

        match cursor
            .map(|cursor| cursor.0)
            .unwrap_or(SweepStep::Versions(SweepPrefix::Pages, None))
        {
            SweepStep::Versions(phase, after) => {
                self.sweep_namespace_versions(fence, phase, after.as_ref(), limit, now)
                    .await
            }
            SweepStep::MarkPins {
                deployment,
                pending,
                after,
                next,
            } => {
                self.mark_namespace_pins(deployment, pending, after, next, limit, now)
                    .await
            }
        }
    }

    async fn sweep_namespace_versions(
        &self,
        fence: CatalogFence,
        phase: SweepPrefix,
        after: Option<&VersionCursor>,
        limit: usize,
        now: u64,
    ) -> Result<Option<NamespaceSweepCursor>, StorageError> {
        let prefix = format!("{}{}", self.namespace.as_str(), phase.relative());
        let page = self.backend.list_versions(&prefix, after, limit).await?;
        validate_version_page(&prefix, after, limit, &page)?;
        let next = page.next.map(|mut marker| {
            // The marker version itself might be deleted. Resume at the key
            // boundary and revisit any other versions during the next pass.
            marker.version_id = None;
            marker
        });
        if let Some(next) = &next
            && after.is_some_and(|after| next.key <= after.key)
        {
            return Err(StorageError::InvalidCatalog);
        }

        // Capture the baseline AFTER listing candidates. A writer can stage
        // only in a generation already published in the control root, so
        // each candidate outside this baseline's generation is now sealed.
        let baseline = self.load_table_namespace().await?;
        baseline.check(fence, false)?;
        let deployment = baseline.root.deployment;
        if matches!(phase, SweepPrefix::Pages) {
            let mut pending = Vec::new();
            for version in page.versions {
                let path = self.metadata_relative(&version.key)?;
                let (generation, first, hash) =
                    ObjectKey::namespace_page_parts(path).ok_or(StorageError::InvalidCatalog)?;
                if generation == baseline.root.generation {
                    continue;
                }
                let candidate = PendingPage {
                    first: first.to_owned(),
                    generation,
                    hash,
                    version,
                };
                if !self
                    .namespace_reaches(baseline.root.names.as_ref(), &candidate)
                    .await?
                    && !self
                        .namespace_reaches(baseline.root.create_rejections.as_ref(), &candidate)
                        .await?
                {
                    pending.push(candidate);
                }
            }
            if pending.is_empty() {
                return Ok(phase.resume(next));
            }
            return self
                .mark_namespace_pins(deployment, pending, None, next, limit, now)
                .await;
        }

        let mut deletions = Vec::new();
        for version in page.versions {
            let key = ObjectKey::parse_relative(self.metadata_relative(&version.key)?)
                .map_err(|_| StorageError::InvalidCatalog)?;
            let status = match phase {
                SweepPrefix::Pins => self
                    .read_membership_pin(&key)
                    .await
                    .map(|p| (p.deployment, p.expires_at)),
                SweepPrefix::Cursors => self
                    .read_membership_cursor(&key)
                    .await
                    .map(|c| (c.deployment, c.expires_at)),
                SweepPrefix::Pages => unreachable!(),
            };
            match status {
                Ok((id, expiry)) if id == deployment && !reclaimable(expiry, now) => {}
                Ok(_) | Err(StorageError::NotFound) => deletions.push(version),
                Err(error) => return Err(error),
            }
        }
        self.delete_namespace_versions(&deletions).await?;
        Ok(phase.resume(next))
    }

    async fn mark_namespace_pins(
        &self,
        deployment: Uuid,
        mut pending: Vec<PendingPage>,
        after: Option<String>,
        next: Option<VersionCursor>,
        limit: usize,
        now: u64,
    ) -> Result<Option<NamespaceSweepCursor>, StorageError> {
        let prefix = format!("{}{NAMESPACE_PINS_PREFIX}", self.namespace.as_str());
        let page = self
            .backend
            .list_keys(&prefix, after.as_deref(), limit)
            .await?;
        if page.keys.len() > limit || page.keys.is_empty() && page.more {
            return Err(StorageError::InvalidCatalog);
        }
        let mut last = after.as_deref();
        for key in &page.keys {
            if !key.starts_with(&prefix) || last.is_some_and(|prev| prev >= key.as_str()) {
                return Err(StorageError::InvalidCatalog);
            }
            last = Some(key);
            let key = ObjectKey::parse_relative(self.metadata_relative(key)?)
                .map_err(|_| StorageError::InvalidCatalog)?;
            let pin = match self.read_membership_pin(&key).await {
                Ok(pin) if pin.deployment == deployment && !reclaimable(pin.expires_at, now) => pin,
                Ok(_) | Err(StorageError::NotFound) => continue,
                Err(error) => return Err(error),
            };

            let mut unreached = Vec::new();
            for candidate in pending {
                match self
                    .namespace_index_reaches(
                        pin.names.as_ref(),
                        candidate.generation,
                        &candidate.first,
                        candidate.hash,
                    )
                    .await
                {
                    Ok(true) => {}
                    // A first-page pin written after its captured root stopped
                    // being live can never be used. Such an abandoned pin
                    // may already point to a reclaimed page.
                    Ok(false) | Err(StorageError::NotFound) => unreached.push(candidate),
                    Err(error) => return Err(error),
                }
            }
            pending = unreached;
            if pending.is_empty() {
                return Ok(SweepPrefix::Pages.resume(next));
            }
        }
        if page.more {
            return Ok(Some(NamespaceSweepCursor(SweepStep::MarkPins {
                deployment,
                pending,
                after: last.map(str::to_owned),
                next,
            })));
        }

        // A pin admitted after the baseline can retain only sealed pages
        // inherited from that baseline. A pin for an older root had to be
        // written before its successfully rechecked root stopped being live.
        let deletions = pending
            .into_iter()
            .map(|item| item.version)
            .collect::<Vec<_>>();
        self.delete_namespace_versions(&deletions).await?;
        Ok(SweepPrefix::Pages.resume(next))
    }

    fn metadata_relative<'a>(&self, key: &'a str) -> Result<&'a str, StorageError> {
        key.strip_prefix(self.namespace.as_str())
            .ok_or(StorageError::InvalidCatalog)
    }

    async fn namespace_reaches(
        &self,
        root: Option<&NamePageRef>,
        page: &PendingPage,
    ) -> Result<bool, StorageError> {
        self.namespace_index_reaches(root, page.generation, &page.first, page.hash)
            .await
            .map_err(super::referenced)
    }

    async fn delete_namespace_versions(
        &self,
        versions: &[ObjectVersion],
    ) -> Result<(), StorageError> {
        if versions.is_empty() {
            return Ok(());
        }
        self.backend.delete_versions(versions).await
    }
}
