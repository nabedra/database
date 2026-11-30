//! Per-entry change records (`plans/oltp-vector.md`, section 3, DB-5).
//!
//! Apply writes one record per log entry that changed a row, closed a
//! timestamp or fenced the search columns, in the entry's own batch: what it
//! did, after rejections, replays and resolves. A rejected entry's batch is
//! discarded, so it leaves none. The feed is a function of these records only,
//! never of the current rows: a delete is a change like a write, also of a key
//! the reader never saw, and so is a rewrite of an unchanged row (OD-2).
//!
//! Records belong to one replica, like its log: they live outside the state
//! generation, no snapshot carries them, and the log's purge deletes them with
//! its entries (`GroupTransaction::purge_changes`). Each record names the index
//! of the record before it, and the replicated state names the last one. So a
//! reader sees every gap, whatever purge, snapshot or upgrade caused it.
use super::{row::RowImage, search::SearchSchema, *};
use crate::oltp::{
    mvcc::{CanonicalJson, vector::ColumnId},
    pool::{ByteClass, GroupRead, ScratchLease},
};

/// The index of the last entry with a record, or the one the feed starts after.
const LAST: &[u8] = b"mvcc/changes/v1";
/// The index the record chain of this range starts after (`start`).
const START: &[u8] = b"mvcc/changes/start/v1";
/// Replicated with the rows and carried by full Raft snapshots.
const COLLECTION: &[u8] = b"mvcc/changes/collection/v1";
const FORMAT: u8 = 1;
const HEADER: usize = 1 + 8 + 8 + 8;
const PUT: u8 = 1;
const DELETE: u8 = 2;
const CLOSED: u8 = 3;
/// `epoch u64 ‖ n u16 ‖ serving ‖ n u16 ‖ text`, ids as u16, big endian.
const SCHEMA: u8 = 4;

/// What one entry did, collected while it applies.
pub(super) struct Changes {
    /// Only a range with search columns has a feed.
    on: bool,
    items: Vec<u8>,
    oldest_row: Option<CommitTs>,
}
impl Changes {
    pub(super) fn new(config: &Config) -> Self {
        Self {
            on: config.search.is_some(),
            items: Vec::new(),
            oldest_row: None,
        }
    }
    /// A row version. Index entries follow from rows, so they are not recorded.
    pub(super) fn row(
        &mut self,
        logical: &[u8],
        commit_ts: CommitTs,
        live: bool,
    ) -> Result<(), ProtocolError> {
        if !self.on || logical.first() != Some(&1) {
            return Ok(());
        }
        self.oldest_row = Some(self.oldest_row.map_or(commit_ts, |old| old.min(commit_ts)));
        self.push(if live { PUT } else { DELETE }, commit_ts.get(), logical)
    }
    pub(super) fn closed(&mut self, ts: CommitTs, unix_ms: u64) -> Result<(), ProtocolError> {
        self.push(CLOSED, ts.get(), &unix_ms.to_be_bytes())
    }
    /// The fence's installed and published columns, in log order.
    pub(super) fn schema(&mut self, schema: &SearchSchema) -> Result<(), ProtocolError> {
        let text: Vec<ColumnId> = schema
            .text
            .iter()
            .filter(|column| column.serving)
            .map(|column| column.id)
            .collect();
        let fenced = schema.fenced_columns();
        let mut bytes = Vec::new();
        bytes
            .try_reserve(14 + 2 * (schema.serving.len() + text.len() + fenced.len()))
            .map_err(|_| invalid())?;
        bytes.extend_from_slice(&schema.epoch.to_be_bytes());
        for ids in [&schema.serving, &text, &fenced] {
            let count = u16::try_from(ids.len()).map_err(|_| invalid())?;
            bytes.extend_from_slice(&count.to_be_bytes());
            ids.iter()
                .for_each(|id| bytes.extend_from_slice(&id.to_be_bytes()));
        }
        self.push(SCHEMA, 0, &bytes)
    }
    fn push(&mut self, kind: u8, ts: u64, bytes: &[u8]) -> Result<(), ProtocolError> {
        if !self.on {
            return Ok(());
        }
        let length = u32::try_from(bytes.len()).map_err(|_| invalid())?;
        self.items
            .try_reserve(bytes.len() + 13)
            .map_err(|_| invalid())?;
        self.items.push(kind);
        self.items.extend_from_slice(&ts.to_be_bytes());
        self.items.extend_from_slice(&length.to_be_bytes());
        self.items.extend_from_slice(bytes);
        Ok(())
    }
    pub(super) fn flush(
        self,
        tx: &mut GroupTransaction<'_>,
        position: AppliedPosition,
    ) -> Result<(), ProtocolError> {
        if self.items.is_empty() {
            return Ok(());
        }
        let previous = load::<u64>(tx, LAST)?.ok_or_else(recovery_unknown)?;
        tx.with_scratch_buffer(HEADER + self.items.len(), |tx, record| {
            record[0] = FORMAT;
            record[1..9].copy_from_slice(&position.term.to_be_bytes());
            record[9..17].copy_from_slice(&position.node_id.to_be_bytes());
            record[17..HEADER].copy_from_slice(&previous.to_be_bytes());
            record[HEADER..].copy_from_slice(&self.items);
            tx.put_change(position.index, record)
        })?;
        if let Some(oldest) = self.oldest_row {
            let mut collection = load::<CollectionState>(tx, COLLECTION)?.unwrap_or_default();
            let oldest = collection.pending.map_or(oldest, |(_, at)| at.min(oldest));
            collection.pending = Some((position.index, oldest));
            tx.put_serialized(COLLECTION, &collection)?;
        }
        tx.put_serialized(LAST, &position.index)
    }
}
/// Starts the feed after `position`: rows before it come from a range snapshot.
/// Called when a range gains search columns, and for each page of a split copy.
pub(super) fn start(
    tx: &mut GroupTransaction<'_>,
    position: AppliedPosition,
) -> Result<(), ProtocolError> {
    tx.put_serialized(LAST, &position.index)?;
    tx.put_serialized(START, &position.index)
}

/// One change in log order.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RowChange {
    /// The row version an entry wrote, or `None` for a delete.
    Row {
        key: MvccKey,
        commit_ts: CommitTs,
        row: Option<ChangedRow>,
    },
    Closed {
        ts: CommitTs,
        unix_ms: u64,
    },
    /// A search fence: the published vector and full-text columns and the installed template.
    Schema {
        epoch: u64,
        serving: Vec<ColumnId>,
        text: Vec<ColumnId>,
        fenced: Vec<ColumnId>,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangedRow {
    pub value: CanonicalJson,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search: Option<Box<RowImage>>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntryChanges {
    pub at: AppliedPosition,
    pub changes: Vec<RowChange>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ChangePage {
    /// Every change after the requested index and at or before `through`.
    Changes {
        entries: Vec<EntryChanges>,
        through: AppliedPosition,
    },
    /// A record after the requested index, or a row or vector it names, is gone:
    /// the reader installs a range snapshot at or after `purged_through`.
    Gone {
        applied: AppliedPosition,
        purged_through: u64,
    },
    /// This replica has not applied the requested index yet.
    Behind { applied: AppliedPosition },
    /// The range has no search columns.
    Inactive,
    /// The range's routing epoch is not the reader's.
    StaleRoute { routing_epoch: u64 },
    /// Value damage (L6): nothing is served until repair or reinstall.
    Quarantined,
}
/// Where a tail starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedFrom {
    /// After this log index.
    After(u64),
    /// After the index the range's record chain starts after: a split child.
    Start,
}
/// A page of the search feed, with what a reader needs to place it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TailPage {
    pub page: ChangePage,
    /// The index the range's record chain starts after (`FeedFrom::Start`).
    pub start: u64,
    /// The cut of a split that froze this range.
    pub frozen_at: Option<AppliedPosition>,
}
impl OwnedPayload for ChangePage {
    fn heap_bytes(&self) -> Result<usize, ProtocolError> {
        let Self::Changes { entries, .. } = self else {
            return Ok(0);
        };
        let mut bytes = entries.capacity() * std::mem::size_of::<EntryChanges>();
        for entry in entries {
            bytes += entry.changes.capacity() * std::mem::size_of::<RowChange>();
            for change in &entry.changes {
                let (key, row) = match change {
                    RowChange::Row { key, row, .. } => (key, row),
                    RowChange::Schema {
                        serving,
                        text,
                        fenced,
                        ..
                    } => {
                        bytes += 2 * (serving.capacity() + text.capacity() + fenced.capacity());
                        continue;
                    }
                    RowChange::Closed { .. } => continue,
                };
                bytes = bytes.checked_add(key.heap_bytes()).ok_or_else(invalid)?;
                if let Some(row) = row {
                    bytes = bytes
                        .checked_add(row.value.heap_bytes()?)
                        .and_then(|n| {
                            n.checked_add(match &row.search {
                                Some(search) => search.heap_bytes().ok()?,
                                None => 0,
                            })
                        })
                        .ok_or_else(invalid)?;
                }
            }
        }
        Ok(bytes)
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
impl OwnedPayload for TailPage {
    fn heap_bytes(&self) -> Result<usize, ProtocolError> {
        self.page.heap_bytes()
    }
    fn attach_fields(&self, owner: Arc<ScratchLease>) -> Result<(), ProtocolError> {
        self.page.attach_fields(owner)
    }
    fn fields_attached(&self) -> bool {
        self.page.fields_attached()
    }
}
impl ChangePage {
    fn rows(&self) -> impl Iterator<Item = &ChangedRow> {
        let entries = match self {
            Self::Changes { entries, .. } => &entries[..],
            _ => &[],
        };
        entries
            .iter()
            .flat_map(|entry| &entry.changes)
            .filter_map(|change| match change {
                RowChange::Row { row, .. } => row.as_ref(),
                RowChange::Closed { .. } | RowChange::Schema { .. } => None,
            })
    }
}

impl ParticipantMachine {
    /// The changes after log index `after`, of whole entries, at most `max_bytes`
    /// of rows and vectors. Only applied entries have records, so a reader never
    /// sees an entry that Raft can truncate.
    pub async fn change_page(
        &self,
        after: u64,
        max_entries: u16,
        max_bytes: usize,
    ) -> Result<OwnedCommand<ChangePage>, ProtocolError> {
        self.feed_read(
            None,
            FeedFrom::After(after),
            max_entries,
            max_bytes,
            |page| page.page,
        )
        .await
    }
    /// The search feed's page (SearchLatest `SendPage`): `change_page` that
    /// also checks the reader's routing epoch, refuses a quarantined range and
    /// says where the record chain starts and whether a split froze the range.
    pub async fn tail_page(
        &self,
        routing_epoch: u64,
        from: FeedFrom,
        max_entries: u16,
        max_bytes: usize,
    ) -> Result<OwnedCommand<TailPage>, ProtocolError> {
        let page = self
            .feed_read(Some(routing_epoch), from, max_entries, max_bytes, |page| {
                page
            })
            .await;
        if page.is_err() && self.quarantined() {
            return self.tail_quarantined();
        }
        page
    }
    fn quarantined(&self) -> bool {
        self.store
            .pool()
            .is_group_quarantined(self.store.identity().group_id)
    }
    fn tail_quarantined(&self) -> Result<OwnedCommand<TailPage>, ProtocolError> {
        let page = TailPage {
            page: ChangePage::Quarantined,
            start: 0,
            frozen_at: None,
        };
        OwnedCommand::new_owned(page, self.store.resources(), ByteClass::Data)
    }
    async fn feed_read<D: OwnedPayload>(
        &self,
        routing_epoch: Option<u64>,
        from: FeedFrom,
        max_entries: u16,
        max_bytes: usize,
        map: impl FnOnce(TailPage) -> D + Send + 'static,
    ) -> Result<OwnedCommand<D>, ProtocolError> {
        if max_entries == 0
            || max_entries > 1024
            || !(64 << 10..=super::super::MAX_FIXED_COMMAND_BYTES).contains(&max_bytes)
            || !matches!(self.store.identity().kind, GroupKind::Data { .. })
        {
            return Err(invalid());
        }
        let owner = Arc::new(
            self.store
                .resources()
                .reserve_scratch_wait(ByteClass::Data, 2 * max_bytes + (256 << 10), 0)
                .await?,
        );
        let store = self.store.clone();
        let quarantined = routing_epoch.is_some() && self.quarantined();
        let result = self
            .store
            .read_owned(
                TransactionBudget {
                    scratch_bytes: 32 << 20,
                    batch_bytes: 0,
                    output_bytes: 0,
                },
                owner,
                move |view, owner| {
                    let applied = store
                        .applied_position_in(view)?
                        .ok_or_else(recovery_unknown)?;
                    let read = Read {
                        routing_epoch,
                        from,
                        max_entries,
                        max_bytes,
                    };
                    let page = if quarantined {
                        TailPage {
                            page: ChangePage::Quarantined,
                            start: 0,
                            frozen_at: None,
                        }
                    } else {
                        read_page(view, applied, read, &owner)?
                    };
                    OwnedCommand::new_with_owner(map(page), owner)
                },
            )
            .await;
        self.note_damage(result).await
    }
}

impl ParticipantHandle {
    /// `ParticipantMachine::change_page` on a local replica. Any voter serves
    /// its applied changes, so it takes no barrier.
    pub async fn change_page_local(
        &self,
        after: u64,
        max_entries: u16,
        max_bytes: usize,
    ) -> Result<OwnedCommand<ChangePage>, ProtocolError> {
        if self.remote.is_some() {
            return Err(invalid());
        }
        self.local_machine()
            .change_page(after, max_entries, max_bytes)
            .await
    }
    /// `ParticipantMachine::tail_page` on a local replica, without a barrier.
    pub async fn tail_page_local(
        &self,
        routing_epoch: u64,
        from: FeedFrom,
        max_entries: u16,
        max_bytes: usize,
    ) -> Result<OwnedCommand<TailPage>, ProtocolError> {
        if self.remote.is_some() {
            return Err(invalid());
        }
        self.local_machine()
            .tail_page(routing_epoch, from, max_entries, max_bytes)
            .await
    }
}

struct Read {
    routing_epoch: Option<u64>,
    from: FeedFrom,
    max_entries: u16,
    max_bytes: usize,
}
fn read_page(
    view: &mut GroupRead<'_>,
    applied: AppliedPosition,
    read: Read,
    owner: &Arc<ScratchLease>,
) -> Result<TailPage, ProtocolError> {
    let raw = view.pinned(CONFIG)?.ok_or_else(invalid)?;
    if raw.len() > METADATA_BYTES {
        return Err(recovery_unknown());
    }
    let config: Config = serde_json::from_slice(&raw).map_err(|_| recovery_unknown())?;
    let frozen_at = config
        .split_source
        .as_ref()
        .map(|source| source.statement.frozen_at);
    let mut out = TailPage {
        page: ChangePage::Inactive,
        start: 0,
        frozen_at,
    };
    if read
        .routing_epoch
        .is_some_and(|epoch| epoch != config.routing_epoch)
    {
        out.page = ChangePage::StaleRoute {
            routing_epoch: config.routing_epoch,
        };
        return Ok(out);
    }
    if config.search.is_none() {
        return Ok(out);
    }
    let number = |view: &mut GroupRead<'_>, key| -> Result<u64, ProtocolError> {
        view.pinned(key)?
            .and_then(|raw| serde_json::from_slice(&raw).ok())
            .ok_or_else(recovery_unknown)
    };
    let last = number(view, LAST)?;
    out.start = number(view, START)?;
    let after = match read.from {
        FeedFrom::After(after) => after,
        FeedFrom::Start => out.start,
    };
    if after > applied.index {
        out.page = ChangePage::Behind { applied };
        return Ok(out);
    }
    let gone = |mut out: TailPage, purged_through: u64| {
        out.page = ChangePage::Gone {
            applied,
            purged_through,
        };
        Ok(out)
    };
    let config = &config;
    let mut entries: Vec<EntryChanges> = Vec::new();
    let mut budget = read.max_bytes;
    let mut reached = after;
    while reached < last {
        let Some(next) = reached.checked_add(1) else {
            return Err(recovery_unknown());
        };
        let Some((index, raw)) = view.change_from(next)? else {
            return gone(out, last);
        };
        let entry = Entry::decode(index, &raw)?;
        if index > last {
            return gone(out, last);
        }
        if entry.previous > reached {
            return gone(out, entry.previous);
        }
        // A page ends before an entry that does not fit.
        let Some(changes) = entry.read(view, config, &mut budget, owner)? else {
            return gone(out, index);
        };
        let Some(changes) = changes else {
            if entries.is_empty() {
                return Err(failure(
                    ErrorCode::LimitExceeded,
                    "one log entry's changes exceed the page budget",
                ));
            }
            break;
        };
        entries.push(EntryChanges {
            at: entry.at,
            changes,
        });
        reached = index;
        if entries.len() == usize::from(read.max_entries) {
            break;
        }
    }
    let through = match entries.last() {
        Some(entry) if reached < last => entry.at,
        _ => applied,
    };
    owner.shrink_unused(
        (read.max_bytes - budget)
            .saturating_add(192 << 10)
            .min(owner.bytes()),
    )?;
    out.page = ChangePage::Changes { entries, through };
    Ok(out)
}

struct Entry<'a> {
    at: AppliedPosition,
    previous: u64,
    items: &'a [u8],
}
impl<'a> Entry<'a> {
    fn decode(index: u64, raw: &'a [u8]) -> Result<Self, ProtocolError> {
        let (header, items) = raw
            .split_first_chunk::<HEADER>()
            .filter(|(header, _)| header[0] == FORMAT)
            .ok_or_else(recovery_unknown)?;
        let number =
            |at: usize| u64::from_be_bytes(header[at..at + 8].try_into().expect("fixed header"));
        Ok(Self {
            at: AppliedPosition {
                term: number(1),
                node_id: number(9),
                index,
            },
            previous: number(17),
            items,
        })
    }
    /// The entry's changes: `None` when a row or vector it names is gone, and
    /// `Some(None)` when they do not fit in `budget`.
    #[allow(clippy::type_complexity)]
    fn read(
        &self,
        view: &mut GroupRead<'_>,
        config: &Config,
        budget: &mut usize,
        owner: &Arc<ScratchLease>,
    ) -> Result<Option<Option<Vec<RowChange>>>, ProtocolError> {
        let mut left = *budget;
        let mut changes = Vec::new();
        let mut items = self.items;
        while !items.is_empty() {
            let (head, rest) = items
                .split_first_chunk::<13>()
                .ok_or_else(recovery_unknown)?;
            let raw_ts = u64::from_be_bytes(head[1..9].try_into().expect("fixed item"));
            let ts = || CommitTs::new(raw_ts).map_err(|_| recovery_unknown());
            let length = u32::from_be_bytes(head[9..].try_into().expect("fixed item"));
            let (bytes, rest) = rest
                .split_at_checked(length as usize)
                .ok_or_else(recovery_unknown)?;
            items = rest;
            let Some(cost) = left.checked_sub(bytes.len() + 1024) else {
                return Ok(Some(None));
            };
            left = cost;
            changes.try_reserve(1).map_err(|_| invalid())?;
            changes.push(match head[0] {
                CLOSED => RowChange::Closed {
                    ts: ts()?,
                    unix_ms: u64::from_be_bytes(bytes.try_into().map_err(|_| recovery_unknown())?),
                },
                SCHEMA => decode_schema(bytes)?,
                PUT | DELETE => {
                    let ts = ts()?;
                    let Some(raw) = row::exact(view, bytes, ts)? else {
                        return Ok(None);
                    };
                    let version = row::Version::decode(&raw)?;
                    if version.value.is_some() != (head[0] == PUT) {
                        return Err(recovery_unknown());
                    }
                    let row = match version.value {
                        None => None,
                        Some(value) => {
                            // The reference rule keeps every vector a retained
                            // version names, so a missing one is damage.
                            let cost = row::image_cost(view, bytes, &version, false)?
                                .ok_or_else(row::damaged_value)?;
                            let Some(cost) = value
                                .get()
                                .len()
                                .checked_add(cost)
                                .and_then(|cost| left.checked_sub(cost))
                            else {
                                return Ok(Some(None));
                            };
                            left = cost;
                            Some(ChangedRow {
                                search: row::image(view, config, bytes, &version, false, owner)?,
                                value: CanonicalJson::from_stored_json(
                                    value.get().as_bytes(),
                                    owner.clone(),
                                )?,
                            })
                        }
                    };
                    RowChange::Row {
                        key: archive::decode_logical(bytes)?,
                        commit_ts: ts,
                        row,
                    }
                }
                _ => return Err(recovery_unknown()),
            });
        }
        *budget = left;
        Ok(Some(Some(changes)))
    }
}
/// A replica's retained feed at one applied position. Commit timestamps can
/// arrive out of order across rows, so every retained row change contributes
/// to the lower bound.
#[derive(Clone, Copy, Serialize, Deserialize)]
pub struct CollectionLog {
    pub through: u64,
    pub oldest: Option<CommitTs>,
}

// The usual snapshot cycle retains at most 6,000 entries. Larger scans
// defer this range instead of returning a minimum for an incomplete suffix.
pub(super) const COLLECTION_LOG_RECORDS: usize = 8 << 10;
const COLLECTION_LOG_BYTES: usize = 64 << 20;

pub async fn collection_log(
    store: &crate::oltp::pool::GroupStore,
) -> Result<CollectionLog, ProtocolError> {
    let raw = store
        .read_archive(
            TransactionBudget {
                scratch_bytes: 4 << 10,
                batch_bytes: 0,
                output_bytes: 4 << 10,
            },
            |view, applied| {
                let start = view
                    .pinned(START)?
                    .and_then(|raw| serde_json::from_slice::<u64>(&raw).ok())
                    .ok_or_else(recovery_unknown)?;
                let mut oldest = None;
                view.visit_changes(
                    start.saturating_add(1),
                    applied.index,
                    COLLECTION_LOG_RECORDS,
                    COLLECTION_LOG_BYTES,
                    |index, raw| {
                        let mut items = Entry::decode(index, raw)?.items;
                        while !items.is_empty() {
                            let (head, rest) = items
                                .split_first_chunk::<13>()
                                .ok_or_else(recovery_unknown)?;
                            let length =
                                u32::from_be_bytes(head[9..].try_into().expect("fixed item"));
                            items = rest.get(length as usize..).ok_or_else(recovery_unknown)?;
                            if matches!(head[0], PUT | DELETE) {
                                let at = CommitTs::new(u64::from_be_bytes(
                                    head[1..9].try_into().expect("fixed item"),
                                ))
                                .map_err(|_| recovery_unknown())?;
                                oldest = Some(oldest.map_or(at, |old: CommitTs| old.min(at)));
                            }
                        }
                        Ok(())
                    },
                )?;
                view.encode(&CollectionLog {
                    through: applied.index,
                    oldest,
                })
            },
        )
        .await?;
    serde_json::from_slice(raw.as_slice()).map_err(|_| recovery_unknown())
}

#[derive(Default, Serialize, Deserialize)]
struct CollectionState {
    /// Latest change index and minimum row commit timestamp since collection.
    pending: Option<(u64, CommitTs)>,
    /// Last collection's apply index and effective cut.
    collected: Option<(u64, ReadTs)>,
}

pub(super) fn collection_cut(
    tx: &mut GroupTransaction<'_>,
    position: AppliedPosition,
    through: u64,
    requested: ReadTs,
) -> Result<ReadTs, ProtocolError> {
    let mut state = load::<CollectionState>(tx, COLLECTION)?.unwrap_or_default();
    let mut cut = requested;
    if let Some((last, oldest)) = state.pending.take()
        && last > through
    {
        cut = cut.min(oldest);
    }
    // Another page can reuse the same sampled bounds after the first page
    // reset the pending minimum. Carry forward the cut until a fresh sample
    // covers the last collection.
    if let Some((last, previous)) = state.collected
        && last > through
    {
        cut = cut.min(previous);
    }
    state.collected = Some((position.index, cut));
    tx.put_serialized(COLLECTION, &state)?;
    Ok(cut)
}

/// The wall clock of the `Closed` entry that set floor `ts`, from the newest
/// records, at most 64 back. 0 when they do not hold it (a split child, an
/// installed snapshot): a floor of unknown age reads as an old one.
pub(super) fn floor_unix_ms(view: &mut GroupRead<'_>, ts: CommitTs) -> Result<u64, ProtocolError> {
    let Some(mut index) = view
        .pinned(LAST)?
        .and_then(|raw| serde_json::from_slice::<u64>(&raw).ok())
    else {
        return Ok(0);
    };
    for _ in 0..64 {
        let Some((found, raw)) = view.change_from(index)? else {
            break;
        };
        if found != index {
            break;
        }
        let entry = Entry::decode(index, &raw)?;
        let mut items = entry.items;
        while let Some((head, rest)) = items.split_first_chunk::<13>() {
            let length = u32::from_be_bytes(head[9..].try_into().expect("fixed item"));
            let (bytes, rest) = rest
                .split_at_checked(length as usize)
                .ok_or_else(recovery_unknown)?;
            items = rest;
            if head[0] == CLOSED && head[1..9] == ts.get().to_be_bytes() {
                return Ok(u64::from_be_bytes(
                    bytes.try_into().map_err(|_| recovery_unknown())?,
                ));
            }
        }
        if entry.previous >= index {
            break;
        }
        index = entry.previous;
    }
    Ok(0)
}
fn decode_schema(bytes: &[u8]) -> Result<RowChange, ProtocolError> {
    let (epoch, mut rest) = bytes
        .split_first_chunk::<8>()
        .ok_or_else(recovery_unknown)?;
    let mut ids = || -> Result<Vec<ColumnId>, ProtocolError> {
        let (count, tail) = rest.split_first_chunk::<2>().ok_or_else(recovery_unknown)?;
        let (list, tail) = tail
            .split_at_checked(2 * usize::from(u16::from_be_bytes(*count)))
            .ok_or_else(recovery_unknown)?;
        rest = tail;
        Ok(list
            .chunks_exact(2)
            .map(|id| u16::from_be_bytes([id[0], id[1]]))
            .collect())
    };
    let serving = ids()?;
    let text = ids()?;
    let fenced = ids()?;
    if !rest.is_empty() {
        return Err(recovery_unknown());
    }
    Ok(RowChange::Schema {
        epoch: u64::from_be_bytes(*epoch),
        serving,
        text,
        fenced,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oltp::mvcc::store::search::TextColumn;
    use nabedra_oltp_types::types::Text;

    #[test]
    fn vs02_c2b_feed_ignores_index_changes_and_disabled_rows() {
        let ts = CommitTs::new(9).unwrap();
        for on in [false, true] {
            let mut changes = Changes {
                on,
                items: Vec::new(),
                oldest_row: None,
            };
            changes.row(&[2, 0], ts, true).unwrap();
            assert!(changes.items.is_empty());
            assert!(changes.oldest_row.is_none());
            let mut logical = [3; 1024];
            logical[0] = 1;
            changes.row(&logical, ts, false).unwrap();
            assert_eq!(changes.oldest_row, on.then_some(ts));
            assert_eq!(changes.items.first(), on.then_some(&DELETE));
            if on {
                assert_eq!(changes.items.len(), 13 + logical.len());
                assert!(changes.items.capacity() <= 2 * changes.items.len());
            }
        }
    }

    #[test]
    fn vs02_c2b_feed_charges_page_buffers_and_attaches_each_live_row() {
        let mut entries = Vec::with_capacity(3);
        let mut changes = Vec::with_capacity(5);
        let key = MvccKey::Row {
            table_id: Uuid::from_u128(1),
            primary_key: crate::protocol::Key::Utf8("alpha".into()),
        };
        let value: CanonicalJson = serde_json::from_str(r#"{"v":1}"#).unwrap();
        let search = RowImage {
            blobs: Default::default(),
            vectors: Vec::new(),
            source: Default::default(),
            records: Vec::new(),
        };
        let serving = vec![1, 2];
        let text = vec![3];
        let fenced = vec![1, 2, 3, 4];
        let expected = entries.capacity() * std::mem::size_of::<EntryChanges>()
            + changes.capacity() * std::mem::size_of::<RowChange>()
            + (serving.capacity() + text.capacity() + fenced.capacity())
                * std::mem::size_of::<ColumnId>()
            + key.heap_bytes()
            + value.heap_bytes().unwrap()
            + search.heap_bytes().unwrap();
        changes.push(RowChange::Schema {
            epoch: 1,
            serving,
            text,
            fenced,
        });
        changes.push(RowChange::Row {
            key,
            commit_ts: CommitTs::new(5).unwrap(),
            row: Some(ChangedRow {
                value,
                search: Some(Box::new(search)),
            }),
        });
        let through = AppliedPosition {
            term: 1,
            node_id: 2,
            index: 3,
        };
        entries.push(EntryChanges {
            at: through,
            changes,
        });
        let tail = TailPage {
            page: ChangePage::Changes { entries, through },
            start: 1,
            frozen_at: None,
        };
        assert_eq!(tail.page.rows().count(), 1);
        assert_eq!(tail.page.heap_bytes().unwrap(), expected);
        assert_eq!(tail.heap_bytes().unwrap(), expected);
        assert!(!tail.page.fields_attached());
        assert!(!tail.fields_attached());

        let shared = crate::oltp::pool::WorkerSharedResources::new(
            0,
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let lease = Arc::new(shared.reserve_scratch(ByteClass::Data, 64 << 10).unwrap());
        let owned = OwnedCommand::new_with_owner(tail, lease).unwrap();
        let tail = owned.payload().unwrap();
        assert!(tail.page.fields_attached());
        assert!(tail.fields_attached());
        assert!(tail.page.rows().next().unwrap().value.is_charged());
    }

    /// A `Schema` item names the served vector columns and the published
    /// full-text ones, and decodes back; a cut or padded item is damage.
    #[test]
    fn vs14_a_schema_item_names_the_served_columns() {
        let text = |id, serving| TextColumn {
            id,
            column: Text::try_from("body").unwrap(),
            language: Text::try_from("en").unwrap(),
            serving,
        };
        let schema = SearchSchema {
            epoch: 7,
            columns: Vec::new(),
            high: 9,
            serving: vec![1, 4],
            text: vec![text(5, true), text(6, false), text(9, true)],
            names: Vec::new(),
        };
        let mut changes = Changes {
            on: true,
            items: Vec::new(),
            oldest_row: None,
        };
        changes.schema(&schema).unwrap();
        let (head, bytes) = changes.items.split_first_chunk::<13>().unwrap();
        assert_eq!(head[0], SCHEMA);
        assert_eq!(
            u32::from_be_bytes(head[9..].try_into().unwrap()) as usize,
            bytes.len()
        );
        let RowChange::Schema {
            epoch,
            serving,
            text,
            fenced,
        } = decode_schema(bytes).unwrap()
        else {
            panic!()
        };
        assert_eq!(
            (epoch, serving, text, fenced),
            (7, vec![1, 4], vec![5, 9], vec![5, 6, 9])
        );
        assert!(decode_schema(&bytes[..bytes.len() - 1]).is_err());
        assert!(decode_schema(&[bytes, &[0]].concat()).is_err());
        // A full-text-only fence has more served text columns than served vectors.
        let text_only = SearchSchema {
            serving: Vec::new(),
            ..schema.clone()
        };
        changes.items.clear();
        changes.schema(&text_only).unwrap();
        assert!(matches!(
            decode_schema(&changes.items[13..]).unwrap(),
            RowChange::Schema { serving, text, .. } if serving.is_empty() && text == [5, 9],
        ));

        let mut off = Changes {
            on: false,
            items: Vec::new(),
            oldest_row: None,
        };
        off.schema(&schema).unwrap();
        assert!(off.items.is_empty());
    }
}
