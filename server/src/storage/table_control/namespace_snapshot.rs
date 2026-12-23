//! Membership cursors pin one immutable names root through successive leases.
//! A bounded maintenance walk reclaims sealed page generations by reachability.
use super::{LoadedTableNamespace, SMALL_CONTROL_BYTES, namespace_index::NamePageRef};
use crate::{
    protocol::validate_identifier,
    storage::{
        CatalogFence, ObjectHash, ObjectKey, ObjectStore, ObjectVersion, Storage, StorageError,
        VersionCursor, WriteCondition,
        decision::{bounded, object},
        listing::{
            NAMESPACE_CURSORS_PREFIX, NAMESPACE_PAGES_PREFIX, NAMESPACE_PINS_PREFIX,
            validate_limit, validate_version_page,
        },
    },
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const SNAPSHOT_FORMAT: u8 = 2;
const SNAPSHOT_LIFETIME_MS: u64 = 15 * 60 * 1000;
// Use the same 2-second-per-node clock skew assumption as table stream pins.
const SWEEP_CLOCK_GRACE_MS: u64 = crate::storage::CLOCK_MARGIN_MS;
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

#[derive(Debug, Clone, Serialize, Deserialize)]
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

fn ensure_active(clock: &dyn Fn() -> u64, expires_at: u64) -> Result<(), StorageError> {
    if clock() >= expires_at {
        return Err(StorageError::NotFound);
    }
    Ok(())
}

fn continuation_expiry(now: u64) -> Result<u64, StorageError> {
    now.checked_add(SNAPSHOT_LIFETIME_MS)
        .ok_or(StorageError::LimitExceeded)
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
        self.namespace_membership_page_with_clock(namespace, cursor, limit, &now_ms)
            .await
    }

    pub(super) async fn namespace_membership_page_with_clock(
        &self,
        namespace: &LoadedTableNamespace,
        cursor: Option<Uuid>,
        limit: usize,
        clock: &(dyn Fn() -> u64 + Sync),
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
            ensure_active(clock, continuation.expires_at)?;
            let key = ObjectKey::namespace_pin(continuation.pin);
            let (pin, etag) = self.read_membership_pin(&key).await?;
            if pin.deployment != continuation.deployment || pin.expires_at < continuation.expires_at
            {
                return Err(StorageError::InvalidCatalog);
            }
            let page = self
                .membership_entries(pin.names.as_ref(), Some(&continuation.after), limit)
                .await;
            ensure_active(clock, continuation.expires_at)?;
            let (entries, after) = page.map_err(super::referenced)?;
            let Some(after) = after else {
                return Ok(NamespaceMembershipPage {
                    entries,
                    next: None,
                });
            };

            let expires_at = continuation_expiry(clock())?;
            self.renew_membership_pin(&key, pin, etag, continuation.expires_at, expires_at, clock)
                .await?;
            let result = self
                .finish_membership_page(
                    entries,
                    after,
                    continuation.pin,
                    continuation.deployment,
                    expires_at,
                    clock,
                )
                .await?;
            ensure_active(clock, continuation.expires_at)?;
            return Ok(result);
        }

        let expires_at = continuation_expiry(clock())?;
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
            ensure_active(clock, expires_at)?;
            // An unregistered old root could have been swept during the pin
            // PUT. A pin becomes usable only while its captured root is live.
            let latest = self.load_table_namespace().await?;
            if latest == captured {
                return self
                    .finish_membership_page(entries, after, id, pin.deployment, expires_at, clock)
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

    async fn renew_membership_pin(
        &self,
        key: &ObjectKey,
        mut pin: MembershipPin,
        mut etag: String,
        previous_expiry: u64,
        expires_at: u64,
        clock: &(dyn Fn() -> u64 + Sync),
    ) -> Result<(), StorageError> {
        for _ in 0..FIRST_PAGE_ATTEMPTS {
            ensure_active(clock, previous_expiry)?;
            if pin.expires_at >= expires_at {
                return Ok(());
            }
            let renewed = MembershipPin {
                expires_at,
                ..pin.clone()
            };
            let result = self
                .put(
                    key,
                    bounded(&renewed, SMALL_CONTROL_BYTES)?,
                    WriteCondition::Match(&etag),
                )
                .await;
            // A delayed or ambiguous CAS never makes an expired continuation
            // usable. A sweeper that could skip the old lease has passed this
            // deadline (including maximum clock skew).
            ensure_active(clock, previous_expiry)?;
            match result {
                Ok(tag) if !tag.is_empty() => return Ok(()),
                Ok(_) | Err(StorageError::Conflict | StorageError::Ambiguous) => {
                    let (current, current_etag) = self.read_membership_pin(key).await?;
                    if current.deployment != pin.deployment
                        || current.names != pin.names
                        || current.expires_at < pin.expires_at
                    {
                        return Err(StorageError::InvalidCatalog);
                    }
                    pin = current;
                    etag = current_etag;
                }
                Err(error) => return Err(error),
            }
        }
        Err(StorageError::Ambiguous)
    }

    async fn finish_membership_page(
        &self,
        entries: Vec<(String, Uuid)>,
        after: String,
        pin: Uuid,
        deployment: Uuid,
        expires_at: u64,
        clock: &(dyn Fn() -> u64 + Sync),
    ) -> Result<NamespaceMembershipPage, StorageError> {
        ensure_active(clock, expires_at)?;
        let id = nabedra_rt::ids::uuid_v4();
        let continuation = MembershipContinuation {
            format_version: SNAPSHOT_FORMAT,
            deployment,
            pin,
            after,
            expires_at,
        };
        self.write_immutable(
            &ObjectKey::namespace_cursor(id),
            bounded(&continuation, SMALL_CONTROL_BYTES)?,
            SMALL_CONTROL_BYTES,
        )
        .await?;
        ensure_active(clock, expires_at)?;
        Ok(NamespaceMembershipPage {
            entries,
            next: Some(id),
        })
    }

    async fn read_membership_pin(
        &self,
        key: &ObjectKey,
    ) -> Result<(MembershipPin, String), StorageError> {
        let value = self.read(key, SMALL_CONTROL_BYTES).await?;
        let pin: MembershipPin = object(&value.bytes, SMALL_CONTROL_BYTES)?;
        pin.validate()?;
        Ok((pin, super::nonempty(value.etag, StorageError::Unavailable)?))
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
/// Resume with storage for the same prefix and deployment.
#[derive(Debug, Clone)]
pub struct NamespaceSweepCursor {
    namespace: String,
    deployment: Uuid,
    step: SweepStep,
}

#[derive(Debug, Clone)]
enum SweepStep {
    Versions(SweepPrefix, Option<VersionCursor>),
    MarkPins {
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

    fn resume(self, next: Option<VersionCursor>) -> Option<SweepStep> {
        Some(match (self, next) {
            (phase, Some(key)) => SweepStep::Versions(phase, Some(key)),
            (Self::Pages, None) => SweepStep::Versions(Self::Pins, None),
            (Self::Pins, None) => SweepStep::Versions(Self::Cursors, None),
            (Self::Cursors, None) => return None,
        })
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
        self.sweep_namespace_metadata_at(fence, cursor, limit, self.clean_up_now_ms())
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
        let deployment = current.root.deployment;
        if cursor.as_ref().is_some_and(|cursor| {
            cursor.namespace != self.namespace.as_str() || cursor.deployment != deployment
        }) {
            return Err(StorageError::Conflict);
        }
        if now >= current.root.generation_deadline {
            let mut root = current.root;
            root.rotate_generation(now);
            match self.replace_table_namespace(root, &current.etag).await {
                Ok(_) | Err(StorageError::Conflict | StorageError::Ambiguous) => {}
                Err(error) => return Err(error),
            }
        }

        let next = match cursor
            .map(|cursor| cursor.step)
            .unwrap_or(SweepStep::Versions(SweepPrefix::Pages, None))
        {
            SweepStep::Versions(phase, after) => {
                self.sweep_namespace_versions(fence, deployment, phase, after.as_ref(), limit, now)
                    .await?
            }
            SweepStep::MarkPins {
                pending,
                after,
                next,
            } => {
                self.mark_namespace_pins(deployment, pending, after, next, limit, now)
                    .await?
            }
        };
        Ok(next.map(|step| NamespaceSweepCursor {
            namespace: self.namespace.as_str().to_owned(),
            deployment,
            step,
        }))
    }

    async fn sweep_namespace_versions(
        &self,
        fence: CatalogFence,
        deployment: Uuid,
        phase: SweepPrefix,
        after: Option<&VersionCursor>,
        limit: usize,
        now: u64,
    ) -> Result<Option<SweepStep>, StorageError> {
        let prefix = format!("{}{}", self.namespace.as_str(), phase.relative());
        let page = self.backend.list_versions(&prefix, after, limit).await?;
        validate_version_page(&prefix, after, limit, &page)?;
        let next = match page.next {
            // The provider's marker version may be deleted during this step.
            // Resume after the last key actually examined, even if a provider
            // reports a marker for the next key. Further versions of that key
            // are revisited on a subsequent pass.
            Some(_) => Some(VersionCursor {
                key: page
                    .versions
                    .last()
                    .ok_or(StorageError::InvalidCatalog)?
                    .key
                    .clone(),
                version_id: None,
            }),
            None => None,
        };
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
        if baseline.root.deployment != deployment {
            return Err(StorageError::Conflict);
        }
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

        if matches!(phase, SweepPrefix::Pins) {
            self.sweep_membership_pin_versions(&page.versions, deployment, now)
                .await?;
        } else {
            let mut deletions = Vec::new();
            for version in page.versions {
                let key = self.metadata_object_key(&version.key)?;
                match self.read_membership_cursor(&key).await {
                    Ok(cursor)
                        if cursor.deployment == deployment
                            && !reclaimable(cursor.expires_at, now) => {}
                    Ok(_) | Err(StorageError::NotFound) => deletions.push(version),
                    Err(error) => return Err(error),
                }
            }
            self.delete_namespace_versions(&deletions).await?;
        }
        Ok(phase.resume(next))
    }

    async fn sweep_membership_pin_versions(
        &self,
        versions: &[ObjectVersion],
        deployment: Uuid,
        now: u64,
    ) -> Result<(), StorageError> {
        let mut deletions = Vec::new();
        for group in versions.chunk_by(|a, b| a.key == b.key) {
            let newest = &group[0];
            if group.len() > 1 {
                // Removing older versions can never expose their ETags to
                // delayed renewal requests.
                deletions.extend_from_slice(&group[1..]);
                continue;
            }

            let key = self.metadata_object_key(&newest.key)?;
            let expired = match self.read_membership_pin(&key).await {
                Ok((pin, _)) => pin.deployment != deployment || reclaimable(pin.expires_at, now),
                Err(StorageError::NotFound) => true,
                Err(error) => return Err(error),
            };
            // A version page may end midway through this key. Verify it by
            // exact key before deleting a latest version, also when the
            // configured sweep limit is one.
            let own = self.backend.list_versions(&newest.key, None, 2).await?;
            validate_version_page(&newest.key, None, 2, &own)?;
            if own.versions.iter().any(|version| version.key != newest.key) {
                return Err(StorageError::InvalidCatalog);
            }
            match own.versions.as_slice() {
                [_, older] => deletions.push(older.clone()),
                [actual] if expired && own.next.is_none() && actual == newest => {
                    deletions.push(newest.clone());
                }
                _ => {}
            }
        }
        self.delete_namespace_versions(&deletions).await
    }

    async fn mark_namespace_pins(
        &self,
        deployment: Uuid,
        mut pending: Vec<PendingPage>,
        after: Option<String>,
        next: Option<VersionCursor>,
        limit: usize,
        now: u64,
    ) -> Result<Option<SweepStep>, StorageError> {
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
            let key = self.metadata_object_key(key)?;
            let pin = match self.read_membership_pin(&key).await {
                Ok((pin, _))
                    if pin.deployment == deployment && !reclaimable(pin.expires_at, now) =>
                {
                    pin
                }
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
            return Ok(Some(SweepStep::MarkPins {
                pending,
                after: last.map(str::to_owned),
                next,
            }));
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

    fn metadata_object_key(&self, key: &str) -> Result<ObjectKey, StorageError> {
        ObjectKey::parse_relative(self.metadata_relative(key)?)
            .map_err(|_| StorageError::InvalidCatalog)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{Download, Namespace, VersionPage};
    use std::sync::Mutex;

    struct VersionedPin {
        key: String,
        body: Vec<u8>,
        versions: Mutex<Vec<String>>,
    }

    impl ObjectStore for VersionedPin {
        async fn get(&self, key: &str) -> Result<Download, StorageError> {
            assert_eq!(key, self.key);
            let versions = self.versions.lock().unwrap();
            let latest = versions.first().ok_or(StorageError::NotFound)?;
            Ok(Download::from_bytes(self.body.clone(), latest.clone()))
        }

        async fn put(
            &self,
            _: &str,
            _: Vec<u8>,
            _: WriteCondition<'_>,
        ) -> Result<String, StorageError> {
            unreachable!("the sweep does not write pin versions")
        }

        async fn list_versions(
            &self,
            prefix: &str,
            after: Option<&VersionCursor>,
            limit: usize,
        ) -> Result<VersionPage, StorageError> {
            assert_eq!(prefix, self.key);
            assert!(after.is_none());
            let versions = self.versions.lock().unwrap();
            Ok(VersionPage {
                modified_ms: Vec::new(),
                versions: versions
                    .iter()
                    .take(limit)
                    .map(|id| ObjectVersion {
                        key: self.key.clone(),
                        version_id: id.clone(),
                    })
                    .collect(),
                next: (versions.len() > limit).then(|| VersionCursor {
                    key: self.key.clone(),
                    version_id: Some(versions[limit - 1].clone()),
                }),
            })
        }

        async fn delete_version(&self, key: &str, version: &str) -> Result<(), StorageError> {
            assert_eq!(key, self.key);
            let mut versions = self.versions.lock().unwrap();
            if versions.first().is_some_and(|latest| latest == version) {
                assert_eq!(
                    versions.len(),
                    1,
                    "deleting latest would expose a stale ETag"
                );
            }
            versions.retain(|candidate| candidate != version);
            Ok(())
        }
    }

    #[tokio::test]
    async fn pin_sweep_removes_noncurrent_versions_before_expired_current_version() {
        let deployment = Uuid::from_u128(1);
        let id = Uuid::from_u128(2);
        let pin = MembershipPin {
            format_version: SNAPSHOT_FORMAT,
            deployment,
            names: None,
            expires_at: 10_000,
        };
        let namespace = Namespace::new("cursor-test/").unwrap();
        let key = format!(
            "{}{}",
            namespace.as_str(),
            ObjectKey::namespace_pin(id).as_str()
        );
        let storage = Storage::new(
            VersionedPin {
                key: key.clone(),
                body: bounded(&pin, SMALL_CONTROL_BYTES).unwrap(),
                versions: Mutex::new(vec!["latest".into(), "middle".into(), "oldest".into()]),
            },
            namespace,
        );
        let latest = ObjectVersion {
            key: key.clone(),
            version_id: "latest".into(),
        };
        let middle = ObjectVersion {
            key,
            version_id: "middle".into(),
        };
        let expiry = pin.expires_at + SWEEP_CLOCK_GRACE_MS;
        storage
            .sweep_membership_pin_versions(&[latest.clone(), middle], deployment, expiry)
            .await
            .unwrap();
        assert_eq!(
            *storage.backend.versions.lock().unwrap(),
            vec!["latest", "oldest"]
        );
        storage
            .sweep_membership_pin_versions(std::slice::from_ref(&latest), deployment, expiry)
            .await
            .unwrap();
        assert_eq!(*storage.backend.versions.lock().unwrap(), vec!["latest"]);
        storage
            .sweep_membership_pin_versions(std::slice::from_ref(&latest), deployment, expiry - 1)
            .await
            .unwrap();
        assert_eq!(*storage.backend.versions.lock().unwrap(), vec!["latest"]);
        storage
            .sweep_membership_pin_versions(&[latest], deployment, expiry)
            .await
            .unwrap();
        assert!(storage.backend.versions.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn sweep_cursor_cannot_delete_a_foreign_namespace_page() {
        use crate::storage::{NamespaceBinding, sim::SimObjectStore};

        let backend = SimObjectStore::new();
        // One backend serves both prefixes and accepts exact deletes for either.
        let source = Storage::new(backend.clone(), Namespace::new("cursor-a/").unwrap());
        let other = Storage::new(backend.clone(), Namespace::new("cursor-z/").unwrap());
        let fence = CatalogFence {
            run_id: Uuid::from_u128(1),
            scheduler_term: 1,
        };
        let namespace = source
            .initialize_table_namespace(fence, None)
            .await
            .unwrap();
        let other_namespace = other.initialize_table_namespace(fence, None).await.unwrap();

        let leaf = source
            .edit_namespace_index(
                None,
                namespace.root.stage(),
                "old",
                Some(NamespaceBinding {
                    table_id: Uuid::from_u128(2),
                    request_id: Uuid::from_u128(3),
                    visible: true,
                }),
            )
            .await
            .unwrap()
            .unwrap();
        let leaf_key = format!(
            "{}{}",
            source.namespace.as_str(),
            ObjectKey::namespace_name_page(leaf.generation, &leaf.first, &leaf.hash).as_str()
        );
        let now = now_ms();
        let mut published = namespace.root;
        published.names = Some(leaf);
        published.rotate_generation(now);
        let published = source
            .replace_table_namespace(published, &namespace.etag)
            .await
            .unwrap();
        let expires_at = continuation_expiry(now).unwrap();
        // The first pin has no matching page. The second protects the old,
        // formerly current leaf, after the first mark step records its cursor.
        for (id, names) in [(4, None), (5, published.root.names.clone())] {
            let pin = MembershipPin {
                format_version: SNAPSHOT_FORMAT,
                deployment: published.root.deployment,
                names,
                expires_at,
            };
            source
                .write_immutable(
                    &ObjectKey::namespace_pin(Uuid::from_u128(id)),
                    bounded(&pin, SMALL_CONTROL_BYTES).unwrap(),
                    SMALL_CONTROL_BYTES,
                )
                .await
                .unwrap();
        }
        let mut released = published.root;
        released.names = None;
        released.rotate_generation(now);
        source
            .replace_table_namespace(released, &published.etag)
            .await
            .unwrap();
        let mark = source
            .sweep_namespace_metadata_at(fence, None, 1, now)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(&mark.step, SweepStep::MarkPins { pending, .. } if pending[0].version.key == leaf_key)
        );

        let wrong_deployment = NamespaceSweepCursor {
            deployment: other_namespace.root.deployment,
            ..mark.clone()
        };
        assert!(matches!(
            other
                .sweep_namespace_metadata_at(fence, Some(mark.clone()), 1, now)
                .await,
            Err(StorageError::Conflict)
        ));
        assert!(matches!(
            other
                .sweep_namespace_metadata_at(fence, Some(wrong_deployment.clone()), 1, now)
                .await,
            Err(StorageError::Conflict)
        ));
        assert!(matches!(
            source
                .sweep_namespace_metadata_at(fence, Some(wrong_deployment), 1, now)
                .await,
            Err(StorageError::Conflict)
        ));
        assert!(backend.object(&leaf_key).is_some());
        source
            .sweep_namespace_metadata_at(fence, Some(mark), 1, now)
            .await
            .unwrap();
        assert!(backend.object(&leaf_key).is_some());
    }
}
