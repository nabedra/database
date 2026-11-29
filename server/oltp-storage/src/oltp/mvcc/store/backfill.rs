//! Range-local progress for the EmbedApply Backfill action.
use super::{feed::Changes, row::Version, search::SearchReply, *};
use crate::oltp::{
    mvcc::vector::{ColumnId, RowSearch},
    pool::GroupRead,
};

const PROGRESS: &[u8] = b"mvcc/embed-backfill/v1/";
pub(in crate::oltp::mvcc::store) const HEADS_PER_PAGE: usize = 16;
const PAGE_BYTES: usize = 512 << 10;
// Leaves room for key-buffer growth, record headers, the collection minimum,
// progress, the applied marker, and the range's direct timestamp.
const APPLY_OVERHEAD: usize = 128 << 10;
// A pre-search row can have a primary key close to the request size limit.
// One rewrite can carry that key in the version, head, embedding record,
// feed and cursor. Shift capacity to the batch while preserving the slot total.
pub(super) const APPLY_BUDGET: TransactionBudget = TransactionBudget {
    scratch_bytes: (16 << 20) + APPLY_OVERHEAD,
    batch_bytes: (48 << 20) + APPLY_OVERHEAD,
    output_bytes: APPLY.output_bytes,
};

/// The installed fence that scheduled a page.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackfillTarget {
    pub authority: Authority,
    pub table_id: Uuid,
    pub schema_epoch: u64,
    pub routing_epoch: u64,
    pub search_epoch: u64,
    pub column: ColumnId,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Backfill {
    pub target: BackfillTarget,
    pub commit_ts: CommitTs,
}

impl BackfillTarget {
    pub fn at(self, commit_ts: CommitTs) -> Backfill {
        Backfill {
            target: self,
            commit_ts,
        }
    }
}

fn progress_key(id: ColumnId) -> Vec<u8> {
    [PROGRESS, &id.to_be_bytes()].concat()
}

pub(super) fn complete(view: &mut GroupRead<'_>, id: ColumnId) -> Result<bool, ProtocolError> {
    Ok(view
        .pinned(&progress_key(id))?
        .is_some_and(|raw| raw.is_empty()))
}

pub(super) fn clear(tx: &mut GroupTransaction<'_>, id: ColumnId) -> Result<(), ProtocolError> {
    tx.delete(&progress_key(id))
}

fn building(schema: &search::SearchSchema) -> impl Iterator<Item = ColumnId> + '_ {
    schema.columns.iter().filter_map(|column| {
        (column.source.is_some() && !schema.serving.contains(&column.id)).then_some(column.id)
    })
}

pub(super) fn unfinished(
    view: &mut GroupRead<'_>,
    schema: &search::SearchSchema,
) -> Result<Vec<ColumnId>, ProtocolError> {
    let mut unfinished = Vec::new();
    for id in building(schema) {
        if !complete(view, id)? {
            unfinished.push(id);
        }
    }
    Ok(unfinished)
}

fn rewrite_fits(schema: &search::SearchSchema, row: &Version<'_>, key: usize, raw: usize) -> bool {
    let retired = row.source.0.keys().filter(|id| schema.column(**id).is_none()).count();
    // Version, head, embedding record, feed and cursor each carry the key.
    let batch = key.saturating_mul(5 + retired).saturating_add(raw);
    batch <= APPLY_BUDGET.batch_bytes - APPLY_OVERHEAD && scratch_fits(key, key, raw)
}

fn scratch_fits(buffer: usize, key: usize, raw: usize) -> bool {
    // The scoped key buffer stays resident while encoding the version or feed.
    buffer.max(key).saturating_add(raw.max(key)) <= APPLY_BUDGET.scratch_bytes - APPLY_OVERHEAD
}

pub(super) fn apply(
    tx: &mut GroupTransaction<'_>,
    group: &GroupIdentity,
    config: Option<&Config>,
    position: AppliedPosition,
    command: &Backfill,
) -> Result<Transition, ProtocolError> {
    let Backfill { target, commit_ts } = *command;
    if !matches!(group.kind, GroupKind::Data { table_id, .. } if table_id == target.table_id) {
        return search::rejected(tx, Fault::InvalidBinding);
    }
    let Some(config) = config else {
        return search::rejected(tx, Fault::NotInitialized);
    };
    let (Some(direct), Some(schema)) = (config.direct_schema, search::ready(config)) else {
        return search::rejected(tx, Fault::DirectInactive);
    };
    if config.authority != target.authority {
        return search::rejected(tx, Fault::StaleAuthority);
    }
    if direct.lifecycle.is_none()
        || direct.epoch != target.schema_epoch
        || config.routing_epoch != target.routing_epoch
        || schema.epoch != target.search_epoch
    {
        return search::rejected(tx, Fault::StaleEpoch);
    }
    if direct::split_in_progress(config) {
        return search::rejected(tx, Fault::SplitInProgress);
    }
    let Some(source) = schema
        .column(target.column)
        .and_then(|column| column.source.as_ref())
    else {
        return search::reply(tx, SearchReply::Obsolete);
    };
    if schema.serving.contains(&target.column) {
        return search::reply(tx, SearchReply::Obsolete);
    }
    if commit_ts.get() <= direct::commit_floor(config) {
        return search::rejected(tx, Fault::Conflict);
    }

    let key = progress_key(target.column);
    let cursor = tx.pinned(&key)?.map(|raw| raw.to_vec());
    if cursor.as_ref().is_some_and(Vec::is_empty) {
        return search::reply(tx, SearchReply::Obsolete);
    }
    let prefix = scan::domain_prefix(&scan::ScanDomain::Rows {
        table_id: target.table_id,
    })?;
    let mut start = cursor.unwrap_or_else(|| prefix.clone());
    let seek_width = start.len();
    let mut changes = Changes::new(config);
    let search = RowSearch {
        backfill: vec![target.column],
        ..RowSearch::default()
    };
    let mut bytes = 0usize;
    let mut progressed = false;
    let mut exhausted = false;
    let mut wide = false;
    let mut rewritten = false;
    for _ in 0..HEADS_PER_PAGE {
        let Some(found) = tx.first_from(&prefix, &start)? else {
            exhausted = true;
            break;
        };
        // The read and rewrite run in the same ordered Raft apply transaction.
        // No queued intent loses its expected head and no old row image is sent
        // in the proposal.
        if found.value().len() > METADATA_BYTES {
            return Err(recovery_unknown());
        }
        let head: Head = serde_json::from_slice(found.value()).map_err(|_| recovery_unknown())?;
        let logical = &found.key()[1..];
        // A wide cursor can itself occupy most of the scoped key buffer.
        // Give it a page of its own, including when the row is already covered.
        if progressed && (wide || logical.len() > PAGE_BYTES) {
            break;
        }
        if head.intent.is_some() {
            if !progressed {
                return search::rejected(tx, Fault::Incomplete);
            }
            break;
        }
        if let Some(at) = head.version {
            let raw = row::stored(tx, logical, at)?;
            let version = Version::decode(&raw)?;
            if let Some(text) = row::backfill_source(tx, logical, &version, target.column, source)? {
                if commit_ts <= at {
                    if !progressed {
                        return search::rejected(tx, Fault::Conflict);
                    }
                    break;
                }
                let cost = raw.len() + logical.len();
                if bytes != 0 && bytes.saturating_add(cost) > PAGE_BYTES {
                    break;
                }
                if rewrite_fits(schema, &version, logical.len(), raw.len()) {
                    if !scratch_fits(seek_width, logical.len(), raw.len()) {
                        // Persist the narrower seek key without passing this row.
                        start = found.key().to_vec();
                        break;
                    }
                    let terminal = row::backfill_failure(
                        tx, schema, logical, &version, target.column, commit_ts, text,
                    )?.map(|reason| (target.column, reason));
                    let next = row::RowWrite {
                        schema,
                        logical,
                        previous: Some(at),
                        commit_ts,
                        named: &[],
                        backfill: &search.backfill,
                    }
                    .plan_from(tx, &version, version.value, terminal)?;
                    row::put_version(tx, logical, commit_ts, &next)?;
                    changes.row(logical, commit_ts, true)?;
                    rewritten = true;
                } else {
                    let record = embed::EmbedRecord::terminal(at, embed::BACKFILL_APPLY_LIMIT_REASON)?;
                    embed::put(tx, logical, target.column, &record)?;
                }
                bytes = bytes.saturating_add(cost);
            }
        }
        wide = logical.len() > PAGE_BYTES || bytes > PAGE_BYTES;
        start.clear();
        start.extend_from_slice(found.key());
        start.push(0);
        progressed = true;
    }
    if rewritten {
        direct::raise_high(tx, commit_ts)?;
        changes.flush(tx, position)?;
    }
    tx.put(&key, if exhausted { &[] } else { &start })?;
    search::reply(
        tx,
        SearchReply::Backfilled {
            complete: exhausted,
        },
    )
}

impl ParticipantHandle {
    /// A local scheduling hint from applied state. Apply rechecks the fence
    /// and reads the current durable cursor, including after a leader change.
    pub async fn backfill_target(&self) -> Result<Option<BackfillTarget>, ProtocolError> {
        let GroupKind::Data { table_id, .. } = self.identity().kind else {
            return Err(invalid());
        };
        if self.remote.is_some() {
            return Err(invalid());
        }
        let raw = self
            .local_machine()
            .store
            .read_metadata(handle::META, move |view| {
                let config = view
                    .pinned(CONFIG)?
                    .map(|raw| {
                        if raw.len() > METADATA_BYTES {
                            return Err(recovery_unknown());
                        }
                        serde_json::from_slice::<Config>(&raw).map_err(|_| recovery_unknown())
                    })
                    .transpose()?;
                let target = (|| -> Result<Option<BackfillTarget>, ProtocolError> {
                    let Some(config) = config else {
                        return Ok(None);
                    };
                    let (Some(direct), Some(schema)) =
                        (config.direct_schema, search::ready(&config))
                    else {
                        return Ok(None);
                    };
                    if direct.lifecycle.is_none() || direct::split_in_progress(&config) {
                        return Ok(None);
                    }
                    for column in building(schema) {
                        if !complete(view, column)? {
                            return Ok(Some(BackfillTarget {
                                authority: config.authority,
                                table_id,
                                schema_epoch: direct.epoch,
                                routing_epoch: config.routing_epoch,
                                search_epoch: schema.epoch,
                                column,
                            }));
                        }
                    }
                    Ok(None)
                })()?;
                view.encode(&target)
            })
            .await?;
        serde_json::from_slice(raw.as_slice()).map_err(|_| recovery_unknown())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vs14_backfill_reserves_room_for_wide_keys_and_apply_metadata() {
        assert_eq!(APPLY_BUDGET.scratch_bytes, (16 << 20) + (128 << 10));
        assert_eq!(APPLY_BUDGET.batch_bytes, (48 << 20) + (128 << 10));
        assert!(scratch_fits(5 << 20, 4 << 20, 11 << 20));
        assert!(!scratch_fits(5 << 20, 4 << 20, (11 << 20) + 1));
        let schema = search::SearchSchema {
            epoch: 2,
            columns: Vec::new(),
            high: 2,
            serving: Vec::new(),
            text: Vec::new(),
            names: Vec::new(),
        };
        let mut row = Version::plain(None);
        row.source.0.insert(1, CommitTs::new(10).unwrap());
        assert!(rewrite_fits(&schema, &row, 8 << 20, 0));
        assert!(!rewrite_fits(&schema, &row, 8 << 20, 1));
        row.source.0.insert(2, CommitTs::new(10).unwrap());
        assert!(rewrite_fits(&schema, &row, 6 << 20, 512));
        assert!(!rewrite_fits(&schema, &row, 7 << 20, 512));
    }
}
