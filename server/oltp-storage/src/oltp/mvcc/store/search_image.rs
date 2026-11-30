//! Range images for search workers (contract-w2 2.3): SearchLatest
//! `StartInstall`/`FinishInstall` (voter side), SearchSnapshot `Forget` (the
//! bound, DB-8) and SearchRoute `InstallChildren`.
//!
//! A cursor holds one pinned engine view of the range. Every page reads the
//! newest committed version of each row at the view's applied position `at`,
//! however the range changes meanwhile, and the worker then tails after `at`.
//! A view keeps the store's old versions, so a voter holds few cursors, each
//! for a bounded time (VEC-G06).
use super::{feed::ChangedRow, search::SearchSchema, *};
use crate::oltp::pool::{ByteClass, GroupRead, PinnedView, ScratchLease};
use nabedra_rt::time::{Duration, Instant};
use std::{collections::BTreeMap, sync::Mutex};

/// The heads of rows: `HEAD ‖ 1 ‖ ...`.
const ROWS: [u8; 2] = [HEAD, 1];
/// Heads one job of the bound's scan visits.
const BOUND_HEADS: usize = 4096;
const READ: TransactionBudget = TransactionBudget {
    scratch_bytes: 32 << 20,
    batch_bytes: 0,
    output_bytes: 0,
};

/// The cursors one voter holds for all workers together.
#[derive(Clone, Copy, Debug)]
pub struct CursorLimits {
    pub max: usize,
    /// Since the last open or page.
    pub idle: Duration,
    /// Since the open.
    pub absolute: Duration,
}
impl Default for CursorLimits {
    fn default() -> Self {
        Self {
            max: 4,
            idle: Duration::from_secs(30),
            absolute: Duration::from_secs(600),
        }
    }
}
/// What `SnapshotOpen` found.
#[derive(Clone, Debug)]
pub enum ImageOpen {
    Opened(Box<ImageHead>),
    /// At the cursor limit.
    Busy,
    StaleRoute {
        routing_epoch: u64,
    },
    Inactive,
    Quarantined,
}
#[derive(Clone, Debug, PartialEq)]
pub struct ImageHead {
    pub cursor: Uuid,
    /// Every row of the image is the newest version at `at`.
    pub at: AppliedPosition,
    /// DB-8: at least every commit timestamp of the range up to `at`,
    /// tombstones and collected versions included.
    pub bound: CommitTs,
    /// `(ts, unix_ms)`.
    pub closed_floor: Option<(CommitTs, u64)>,
    pub schema: SearchSchema,
    pub frozen_at: Option<AppliedPosition>,
    pub idle_ms: u32,
}
/// The newest live version of one row at the cursor's `at`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageRow {
    pub key: MvccKey,
    pub commit_ts: CommitTs,
    pub row: ChangedRow,
}
/// Rows after the requested key in key order; `next` continues them.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImagePage {
    pub rows: Vec<ImageRow>,
    pub next: Option<MvccKey>,
    pub done: bool,
}
impl OwnedPayload for ImagePage {
    fn heap_bytes(&self) -> Result<usize, ProtocolError> {
        let Self { rows, next, .. } = self;
        rows.iter().try_fold(
            rows.capacity() * std::mem::size_of::<ImageRow>()
                + next.as_ref().map_or(0, MvccKey::heap_bytes),
            |n, image| {
                let search = match &image.row.search {
                    Some(search) => search.heap_bytes()?,
                    None => 0,
                };
                n.checked_add(image.key.heap_bytes())
                    .and_then(|n| n.checked_add(image.row.value.heap_bytes().ok()?))
                    .and_then(|n| n.checked_add(search))
                    .ok_or_else(invalid)
            },
        )
    }
    fn attach_fields(&self, owner: Arc<ScratchLease>) -> Result<(), ProtocolError> {
        self.rows().try_for_each(|row| {
            row.value.attach_charge(owner.clone())?;
            row.search
                .as_ref()
                .map_or(Ok(()), |search| search.attach_charge(owner.clone()))
        })
    }
    fn fields_attached(&self) -> bool {
        self.rows().all(|row| {
            row.value.is_charged() && row.search.as_ref().is_none_or(|search| search.is_charged())
        })
    }
}
impl ImagePage {
    fn rows(&self) -> impl Iterator<Item = &ChangedRow> {
        self.rows.iter().map(|image| &image.row)
    }
}

/// The search image cursors of one voter.
#[derive(Clone)]
pub struct ImageCursors {
    registry: Arc<Mutex<Registry>>,
    slots: Arc<tokio::sync::Semaphore>,
    limits: CursorLimits,
}
#[derive(Default)]
struct Registry {
    cursors: BTreeMap<Uuid, Cursor>,
}
struct Cursor {
    group: GroupIdentity,
    view: Arc<PinnedView>,
    opened: Instant,
    used: Instant,
    _slot: tokio::sync::OwnedSemaphorePermit,
}
impl Cursor {
    fn deadline(&self, limits: &CursorLimits) -> Instant {
        (self.opened + limits.absolute).min(self.used + limits.idle)
    }
}
impl Default for ImageCursors {
    fn default() -> Self {
        Self::new(CursorLimits::default())
    }
}
impl ImageCursors {
    pub fn new(limits: CursorLimits) -> Self {
        Self {
            registry: Arc::default(),
            slots: Arc::new(tokio::sync::Semaphore::new(
                limits.max.min(tokio::sync::Semaphore::MAX_PERMITS),
            )),
            limits,
        }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, Registry> {
        lock(&self.registry)
    }
    /// Open cursors, after dropping the expired ones.
    pub fn len(&self) -> usize {
        let mut registry = self.lock();
        sweep(&mut registry, &self.limits);
        registry.cursors.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Cursors held now, without dropping the expired ones.
    #[cfg(test)]
    pub(crate) fn held(&self) -> usize {
        self.lock().cursors.len()
    }
    /// `SnapshotOpen` on a local replica.
    pub async fn open_local(
        &self,
        handle: &ParticipantHandle,
        routing_epoch: u64,
    ) -> Result<ImageOpen, ProtocolError> {
        if handle.remote.is_some() {
            return Err(invalid());
        }
        self.open(handle.local_machine(), routing_epoch).await
    }
    /// Pins a view of the range and reads what the image says about itself.
    pub async fn open(
        &self,
        machine: &ParticipantMachine,
        routing_epoch: u64,
    ) -> Result<ImageOpen, ProtocolError> {
        let store = machine.store();
        if !matches!(store.identity().kind, GroupKind::Data { .. }) {
            return Err(invalid());
        }
        if quarantined(store) {
            return Ok(ImageOpen::Quarantined);
        }
        sweep(&mut self.lock(), &self.limits);
        // An open owns its slot even while describing the view. Cancellation
        // drops the slot with the future.
        let Ok(slot) = self.slots.clone().try_acquire_owned() else {
            return Ok(ImageOpen::Busy);
        };
        let opened = describe(store, routing_epoch).await;
        let (mut head, view) = match opened {
            Ok(Ok(opened)) => opened,
            Ok(Err(refused)) => return Ok(refused),
            Err(_) if quarantined(store) => return Ok(ImageOpen::Quarantined),
            Err(error) => return Err(error),
        };
        let id = nabedra_rt::ids::uuid_v4();
        let now = nabedra_rt::time::now();
        head.cursor = id;
        head.idle_ms = u32::try_from(self.limits.idle.as_millis()).unwrap_or(u32::MAX);
        self.lock().cursors.insert(
            id,
            Cursor {
                group: store.identity().clone(),
                view: Arc::new(view),
                opened: now,
                used: now,
                _slot: slot,
            },
        );
        self.expire_later(id);
        Ok(ImageOpen::Opened(Box::new(head)))
    }
    /// Drops the cursor at its deadline even if no call comes.
    fn expire_later(&self, id: Uuid) {
        let registry = Arc::downgrade(&self.registry);
        let limits = self.limits;
        nabedra_rt::task::spawn(async move {
            loop {
                let deadline = {
                    let Some(registry) = registry.upgrade() else {
                        return;
                    };
                    let registry = lock(&registry);
                    let Some(cursor) = registry.cursors.get(&id) else {
                        return;
                    };
                    cursor.deadline(&limits)
                };
                nabedra_rt::time::sleep_until(deadline).await;
                let Some(registry) = registry.upgrade() else {
                    return;
                };
                let mut registry = lock(&registry);
                if registry
                    .cursors
                    .get(&id)
                    .is_none_or(|cursor| cursor.deadline(&limits) <= nabedra_rt::time::now())
                {
                    registry.cursors.remove(&id);
                    return;
                }
            }
        });
    }
    /// `SnapshotPage`: rows after `after`, at most `max_items` heads visited and
    /// `max_bytes` of rows and vectors. `None`: the cursor timed out, was
    /// closed or never existed, or its range was quarantined; open again.
    pub async fn page(
        &self,
        group: &GroupIdentity,
        cursor: Uuid,
        after: Option<MvccKey>,
        max_items: u16,
        max_bytes: usize,
    ) -> Result<Option<OwnedCommand<ImagePage>>, ProtocolError> {
        if max_items == 0
            || max_items > 1024
            || !(64 << 10..=super::super::MAX_FIXED_COMMAND_BYTES).contains(&max_bytes)
            || after
                .as_ref()
                .is_some_and(|key| !matches!(key, MvccKey::Row { .. }))
        {
            return Err(invalid());
        }
        let Some(view) = self.touch(group, cursor) else {
            return Ok(None);
        };
        if quarantined(view.group()) {
            self.close(group, cursor);
            return Ok(None);
        }
        let owner = Arc::new(
            view.group()
                .resources()
                .reserve_scratch_wait(ByteClass::Data, 2 * max_bytes + (256 << 10), 0)
                .await?,
        );
        let store = view.group().clone();
        let result = view
            .read_owned(READ, owner, move |view, owner| {
                let page = read_rows(view, after, max_items, max_bytes, &owner)?;
                OwnedCommand::new_with_owner(page, owner)
            })
            .await;
        self.touch(group, cursor);
        match result {
            Err(error) if is_damage(&error) => {
                store
                    .pool()
                    .report_value_damage(store.identity().group_id)
                    .await;
                self.close(group, cursor);
                Err(error)
            }
            other => other.map(Some),
        }
    }
    /// `SnapshotClose`. Idempotent.
    pub fn close(&self, group: &GroupIdentity, cursor: Uuid) {
        let mut registry = self.lock();
        if registry
            .cursors
            .get(&cursor)
            .is_some_and(|open| open.group == *group)
        {
            registry.cursors.remove(&cursor);
        }
    }
    /// The cursor's view, its idle time restarted; `None` once it expired.
    fn touch(&self, group: &GroupIdentity, cursor: Uuid) -> Option<Arc<PinnedView>> {
        let mut registry = self.lock();
        sweep(&mut registry, &self.limits);
        let open = registry
            .cursors
            .get_mut(&cursor)
            .filter(|open| open.group == *group)?;
        open.used = nabedra_rt::time::now();
        Some(open.view.clone())
    }
}
fn lock(registry: &Mutex<Registry>) -> std::sync::MutexGuard<'_, Registry> {
    registry.lock().unwrap_or_else(|poison| poison.into_inner())
}
fn sweep(registry: &mut Registry, limits: &CursorLimits) {
    let now = nabedra_rt::time::now();
    registry
        .cursors
        .retain(|_, cursor| cursor.deadline(limits) > now);
}
fn quarantined(store: &GroupStore) -> bool {
    store.pool().is_group_quarantined(store.identity().group_id)
}
fn is_damage(error: &ProtocolError) -> bool {
    error.message == row::damaged_value().message
}

/// The image's own facts, with the pinned view; `Err` for a refusal.
async fn describe(
    store: &GroupStore,
    routing_epoch: u64,
) -> Result<Result<(ImageHead, PinnedView), ImageOpen>, ProtocolError> {
    let view = store.pin_view()?;
    let reader = store.clone();
    let facts = view
        .read(READ, move |view| {
            let config = config_in(view)?;
            if config.routing_epoch != routing_epoch {
                return Ok(Err(ImageOpen::StaleRoute {
                    routing_epoch: config.routing_epoch,
                }));
            }
            let Some(schema) = search::ready(&config).cloned() else {
                return Ok(Err(ImageOpen::Inactive));
            };
            let at = reader
                .applied_position_in(view)?
                .ok_or_else(recovery_unknown)?;
            let closed_floor = match config.closed_floor {
                Some(ts) => Some((ts, feed::floor_unix_ms(view, ts)?)),
                None => None,
            };
            Ok(Ok(ImageHead {
                cursor: Uuid::nil(),
                at,
                bound: CommitTs::new(config.gc_floor.max(1)).map_err(|_| invalid())?,
                closed_floor,
                schema,
                frozen_at: config
                    .split_source
                    .as_ref()
                    .map(|source| source.statement.frozen_at),
                idle_ms: 0,
            }))
        })
        .await?;
    let mut head = match facts {
        Ok(head) => head,
        Err(refused) => return Ok(Err(refused)),
    };
    // DB-8: a collected version is below `gc_floor`; every other one is at
    // or below its row's head, tombstones included.
    let mut after: Option<Vec<u8>> = None;
    loop {
        let from = after.take();
        let (high, next) = view
            .read(READ, move |view| newest_heads(view, from))
            .await?;
        if high > head.bound.get() {
            head.bound = CommitTs::new(high).map_err(|_| invalid())?;
        }
        match next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    Ok(Ok((head, view)))
}
pub(super) fn config_in(view: &mut GroupRead<'_>) -> Result<Config, ProtocolError> {
    let raw = view.pinned(CONFIG)?.ok_or_else(invalid)?;
    if raw.len() > METADATA_BYTES {
        return Err(recovery_unknown());
    }
    serde_json::from_slice(&raw).map_err(|_| recovery_unknown())
}
fn head_of(value: &[u8]) -> Result<Head, ProtocolError> {
    if value.len() > METADATA_BYTES {
        return Err(recovery_unknown());
    }
    serde_json::from_slice(value).map_err(|_| recovery_unknown())
}
/// The newest version timestamp of up to `BOUND_HEADS` row heads after
/// `after`, and where to continue.
fn newest_heads(
    view: &mut GroupRead<'_>,
    mut after: Option<Vec<u8>>,
) -> Result<(u64, Option<Vec<u8>>), ProtocolError> {
    let mut high = 0u64;
    let mut visited = 0;
    loop {
        let progress = view.scan_page(&ROWS, after.as_deref(), 128, |_, value| {
            let head = head_of(value)?;
            high = high.max(head.version.map_or(0, |version| version.get()));
            Ok(())
        })?;
        visited += progress.visited;
        after = progress.last_key.map(|key| key.as_slice().to_vec());
        if progress.exhausted || after.is_none() {
            return Ok((high, None));
        }
        if visited >= BOUND_HEADS {
            return Ok((high, after));
        }
    }
}
/// One page of rows: the newest committed version of each row head after
/// `after`, live ones only.
fn read_rows(
    view: &mut GroupRead<'_>,
    after: Option<MvccKey>,
    max_items: u16,
    max_bytes: usize,
    owner: &Arc<ScratchLease>,
) -> Result<ImagePage, ProtocolError> {
    let config = config_in(view)?;
    if search::ready(&config).is_none() {
        return Err(recovery_unknown());
    }
    let mut cursor = match &after {
        Some(after) => {
            let mut key = vec![0; key_length(after)? + 1];
            key[0] = HEAD;
            encode_key(after, &mut key[1..]);
            Some(key)
        }
        None => None,
    };
    let mut rows: Vec<ImageRow> = Vec::new();
    let mut left = max_bytes;
    let mut visited = 0usize;
    let mut next = after;
    loop {
        let want = (usize::from(max_items) - visited).min(128);
        let mut heads: Vec<(Vec<u8>, CommitTs)> = Vec::new();
        let progress = view.scan_page(&ROWS, cursor.as_deref(), want, |key, value| {
            if let Some(version) = head_of(value)?.version {
                heads.try_reserve(1).map_err(|_| invalid())?;
                heads.push((key.to_vec(), version));
            }
            Ok(())
        })?;
        visited += progress.visited;
        for (key, at) in heads {
            let logical = &key[1..];
            let raw = row::exact(view, logical, at)?.ok_or_else(recovery_unknown)?;
            let version = row::Version::decode(&raw)?;
            let Some(value) = version.value else {
                next = Some(archive::decode_logical(logical)?);
                continue;
            };
            let vectors =
                row::image_cost(view, logical, &version, false)?.ok_or_else(row::damaged_value)?;
            let cost = value
                .get()
                .len()
                .checked_add(vectors)
                .and_then(|n| n.checked_add(key.len() + 1024));
            let Some(rest) = cost.and_then(|cost| left.checked_sub(cost)) else {
                if rows.is_empty() {
                    return Err(failure(
                        ErrorCode::LimitExceeded,
                        "one row exceeds the image page budget",
                    ));
                }
                return Ok(ImagePage {
                    rows,
                    next,
                    done: false,
                });
            };
            left = rest;
            let image = ImageRow {
                key: archive::decode_logical(logical)?,
                commit_ts: at,
                row: ChangedRow {
                    search: row::image(view, &config, logical, &version, false, owner)?,
                    value: crate::oltp::mvcc::CanonicalJson::from_stored_json(
                        value.get().as_bytes(),
                        owner.clone(),
                    )?,
                },
            };
            next = Some(image.key.clone());
            rows.try_reserve(1).map_err(|_| invalid())?;
            rows.push(image);
        }
        cursor = progress.last_key.map(|key| key.as_slice().to_vec());
        let done = progress.exhausted || cursor.is_none();
        if done || visited >= usize::from(max_items) {
            owner.shrink_unused(
                (max_bytes - left)
                    .saturating_add(192 << 10)
                    .min(owner.bytes()),
            )?;
            return Ok(ImagePage {
                rows,
                // A head with only an intent still consumes an item. Resume
                // after the last head visited even when it has no image row.
                next: cursor
                    .as_deref()
                    .map(|key| archive::decode_logical(&key[1..]))
                    .transpose()?,
                done,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oltp::pool::{OltpPool, PoolIdentity, SharedResourceConfig, WorkerSharedResources};
    use nabedra_kv::fs::FaultFs;
    use nabedra_oltp_types::types::Text;
    use nabedra_resources::config::WorkerResources;

    fn shared() -> Arc<WorkerSharedResources> {
        WorkerSharedResources::new(
            0,
            WorkerResources::default(),
            SharedResourceConfig::default(),
        )
        .unwrap()
    }

    #[test]
    fn vs05_c2b_image_page_owns_the_cursor_and_attaches_each_row() {
        let table_id = Uuid::from_u128(1);
        let key = |text: &str| MvccKey::Row {
            table_id,
            primary_key: Key::Utf8(text.into()),
        };
        let mut rows = Vec::with_capacity(3);
        let next = key("successor");
        let key = key("current");
        let value: crate::oltp::mvcc::CanonicalJson = serde_json::from_str(r#"{"id":"current"}"#).unwrap();
        let image = row::RowImage {
            blobs: Default::default(),
            vectors: Vec::new(),
            source: Default::default(),
            records: Vec::new(),
        };
        let expected = rows.capacity() * std::mem::size_of::<ImageRow>()
            + next.heap_bytes()
            + key.heap_bytes()
            + value.heap_bytes().unwrap()
            + image.heap_bytes().unwrap();
        rows.push(ImageRow {
            key,
            commit_ts: CommitTs::new(3).unwrap(),
            row: ChangedRow {
                value,
                search: Some(Box::new(image)),
            },
        });
        let page = ImagePage {
            rows,
            next: Some(next),
            done: false,
        };
        assert_eq!(page.rows().count(), 1);
        assert_eq!(page.heap_bytes().unwrap(), expected);
        assert!(!page.fields_attached());
        let owner = Arc::new(shared().reserve_scratch(ByteClass::Data, 64 << 10).unwrap());
        let page = OwnedCommand::new_with_owner(page, owner).unwrap();
        assert!(page.payload().unwrap().rows[0].row.value.is_charged());
    }

    #[test]
    fn vs05_c2b_image_head_metadata_honours_the_exact_limit() {
        let mut raw = br#"{"version":17,"intent":null}"#.to_vec();
        raw.resize(METADATA_BYTES, b' ');
        assert_eq!(
            head_of(&raw).unwrap().version,
            Some(CommitTs::new(17).unwrap())
        );
        raw.push(b' ');
        assert!(head_of(&raw).is_err());
    }

    #[tokio::test]
    async fn vs09_c2b_image_bound_scan_stops_after_one_bounded_chunk() {
        let cluster_id = Uuid::from_u128(1);
        let group = GroupIdentity {
            cluster_id,
            database: Text::try_from("default").unwrap(),
            group_id: Uuid::from_u128(2),
            kind: GroupKind::Data {
                table_id: Uuid::from_u128(3),
                shard_id: Uuid::from_u128(4),
            },
            group_format_version: 1,
        };
        let fs = Arc::new(FaultFs::new());
        let dir = std::env::temp_dir().join(format!("image-bound-{}", nabedra_rt::ids::uuid_v4()));
        fs.create_dir_all_durable(&dir);
        let pool = OltpPool::open_development_on(
            &dir,
            PoolIdentity {
                engine: "oltp".into(),
                pool_format_version: crate::oltp::pool::POOL_FORMAT_VERSION,
                cluster_id,
                worker_id: Uuid::from_u128(5),
                pool_id: Uuid::from_u128(6),
            },
            shared(),
            fs,
        )
        .unwrap();
        let store = pool.group(group).await.unwrap();
        let at = AppliedPosition {
            index: 1,
            node_id: 1,
            term: 1,
        };
        store
            .transaction(
                ApplyMeta {
                    position: at,
                    command_digest: Digest::from_bytes([0; 32]),
                    membership: None,
                },
                APPLY,
                |tx| {
                    for id in 1..=BOUND_HEADS + 1 {
                        let key = MvccKey::Row {
                            table_id: Uuid::from_u128(3),
                            primary_key: Key::Int64(id as i64),
                        };
                        let key = row::tagged(HEAD, &row::logical_key(&key)?, 0)?;
                        tx.put_serialized(
                            &key,
                            &Head {
                                version: Some(CommitTs::new(id as u64).unwrap()),
                                intent: None,
                            },
                        )?;
                    }
                    Ok(Transition::Commit(tx.copy_output(b"")?))
                },
            )
            .await
            .unwrap();
        let view = store.pin_view().unwrap();
        let (high, next) = view
            .read(READ, |view| newest_heads(view, None))
            .await
            .unwrap();
        assert_eq!(high, BOUND_HEADS as u64);
        let next = next.unwrap();
        assert_eq!(
            archive::decode_logical(&next[1..]).unwrap(),
            MvccKey::Row {
                table_id: Uuid::from_u128(3),
                primary_key: Key::Int64(BOUND_HEADS as i64),
            }
        );
        let (high, next) = view
            .read(READ, move |view| newest_heads(view, Some(next)))
            .await
            .unwrap();
        assert_eq!(high, BOUND_HEADS as u64 + 1);
        assert!(next.is_none());
    }
}
