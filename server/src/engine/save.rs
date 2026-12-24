//! `query.save` and `table.load`: rows that go to a table without passing through a client.
//!
//! The rows are written to files that nobody sees, and then one change of the head of the table shows
//! all of them. When the table changed in the meantime, the files are fitted to it again and the query
//! doesn't run a second time. What an attempt leaves when it fails is removed by the maintenance.
use super::{
    MutationResult,
    files::Outside,
    join,
    mutation::Equal,
    open_accounted_index,
    plan::{Asked, Change, Fit, Made, Others, Store, To, outside_tables, put_file, shards_of},
    storage_failure,
};
use crate::{
    api::response::{self, EncodedResponse},
    columns,
    partition_size::PartitionSize,
    protocol::{
        ErrorCode, Key, LoadPayload, Operation, Outcome, PlanText, ProtocolError, Request, Row,
        SaveMode, SavePayload, Schema, SuccessResponse, TableDescriptor, TableFormat,
    },
    snapshot::FileWriter,
    storage::{
        CatalogFence, Decision, HistoryBudget, IndexedShard, KEPT_MS, KeyRange, LoadedFiles,
        LoadedTableHead, ObjectKey, ObjectStore, PreparedTablePublication, PublicationOutcome,
        RangeIndexHead, ReaderPin, Storage, StorageError, TableHeadState, TableRequestBinding,
        TableSnapshot,
    },
    worker_pool::WorkerPool,
};
use nabedra_protocol::{ExactCount, check::Column};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    pin::Pin,
    sync::{Arc, Mutex, Weak, atomic::AtomicU32},
    time::Duration,
};
use tokio::sync::OwnedMutexGuard;
use uuid::Uuid;

/// How often the rows are fitted to a table that others change at the same time.
const ATTEMPTS: u32 = 20;

/// Fails when this server may not change tables any more.
pub(crate) type Guard<'a> =
    &'a (dyn Fn() -> Pin<Box<dyn Future<Output = Result<(), ProtocolError>> + Send + 'a>> + Sync);

/// A request that writes rows, on the server that answers it.
pub(crate) struct Save<'a, S> {
    pub store: S,
    pub pool: &'a WorkerPool,
    pub target: PartitionSize,
    pub fence: CatalogFence,
    pub others: Option<&'a dyn Others>,
    pub guard: Guard<'a>,
}

#[derive(Serialize, Deserialize)]
struct Saved {
    rows: u64,
}

/// What a request asks to write.
#[derive(Clone, Copy)]
pub(crate) enum Work<'a> {
    Save(&'a SavePayload),
    Load(&'a LoadPayload),
}

#[derive(Serialize)]
#[serde(untagged)]
enum Answer {
    Saved(Saved),
    Loaded {
        files: u64,
        rows: u64,
        bad_rows: u64,
    },
}

/// What was made for an earlier attempt of a load.
struct Loading {
    ready: Ready,
    /// The lists of the table when these files weren't in them.
    loaded: Vec<LoadedFiles>,
    files: Vec<[u8; 16]>,
    bad_rows: u64,
}

/// What was made for an earlier attempt.
struct Ready {
    /// The table as it was then.
    table: Arc<TableDescriptor>,
    last_column_id: u64,
    made: Made,
}

fn failed(code: ErrorCode, message: impl Into<String>) -> ProtocolError {
    ProtocolError::new(code, message, Outcome::NotApplied)
}

fn is_there(payload: &SavePayload) -> ProtocolError {
    failed(
        ErrorCode::Conflict,
        format!(
            "table \"{}\" is there already. The modes \"replace\", \"append\" and \"merge\" change it",
            payload.name
        ),
    )
}

fn unknown() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::OutcomeUnknown,
        "request outcome requires reconciliation",
        Outcome::Unknown,
    )
}

/// An answer that is the same whenever it is asked for again.
fn is_final(error: &ProtocolError) -> bool {
    matches!(
        error.code,
        ErrorCode::ValidationError
            | ErrorCode::NotFound
            | ErrorCode::Conflict
            | ErrorCode::LimitExceeded
    )
}

fn budget() -> Result<HistoryBudget, ProtocolError> {
    let deadline = nabedra_rt::time::now() + Duration::from_secs(60);
    HistoryBudget::new(4096, 64 << 20, deadline).map_err(|_| unknown())
}

/// Who does a job now, by the leader that lets it, the table and the job.
type Turns = BTreeMap<(Uuid, u64, String, String), Weak<tokio::sync::Mutex<()>>>;

/// Waits until nobody on this server does the same job. All changes of a database are made on one server, so
/// whoever sends a job that is running gets what it did, and the work isn't done twice.
async fn turn(fence: CatalogFence, table: String, job: String) -> OwnedMutexGuard<()> {
    static TURNS: Mutex<Turns> = Mutex::new(BTreeMap::new());
    let one = {
        let mut turns = TURNS.lock().unwrap_or_else(|error| error.into_inner());
        turns.retain(|_, one| one.strong_count() != 0);
        let place = turns
            .entry((fence.run_id, fence.scheduler_term, table, job))
            .or_default();
        place.upgrade().unwrap_or_else(|| {
            let one = Arc::default();
            *place = Arc::downgrade(&one);
            one
        })
    };
    one.lock_owned().await
}

fn settled(decision: Decision) -> EncodedResponse {
    EncodedResponse {
        status: decision.response_status,
        body: decision.response_body.into_bytes(),
    }
}

impl<S> Save<'_, S> {
    /// Answers `query.save` and `table.load`. The binding says whether the name had a table when it was
    /// asked for.
    pub(crate) async fn save<B: ObjectStore + 'static>(
        &self,
        request: &Request,
        body: &[u8],
        work: Work<'_>,
        binding: &TableRequestBinding,
        pins: &[ReaderPin],
    ) -> Result<EncodedResponse, ProtocolError>
    where
        S: Store<B>,
    {
        let storage = self.store.storage();
        let _turn = match work {
            Work::Save(SavePayload {
                job: Some(job),
                name,
                ..
            }) => Some(turn(self.fence, name.clone(), job.clone()).await),
            Work::Save(_) => None,
            // Two loads into one table would each read the files that the other has read already.
            Work::Load(payload) => {
                Some(turn(self.fence, payload.table_id.to_string(), String::new()).await)
            }
        };
        let to = To {
            target: self.target,
            commit: nabedra_rt::ids::uuid_v4(),
            ordinal: Arc::new(AtomicU32::new(0)),
            folder: None,
        };
        let mut ready = None;
        let mut loading = None;
        // Why nothing can be written. It was so while the request ran, and stays the answer whatever
        // others do until it is noted.
        let mut refused: Option<ProtocolError> = None;
        // The files of a write that takes longer than any should are removed.
        let last = nabedra_rt::time::now() + Duration::from_millis(KEPT_MS / 3 * 2);
        for attempt in 1..=ATTEMPTS {
            if attempt > 1 {
                nabedra_rt::time::sleep(crate::storage::cas_retry_delay(attempt - 1)).await;
            }
            let found = storage.replay_table_request(binding, budget()?).await;
            if let Some(decision) = found.map_err(|_| unknown())? {
                return Ok(settled(decision));
            }
            (self.guard)().await?;
            let base = self.base(binding).await?;
            if let (None, Work::Save(payload)) = (&base, work)
                && let Some(answer) = self.made_meanwhile(request, payload, binding).await?
            {
                return Ok(answer);
            }
            let next = match work {
                _ if refused.is_some() => Err(refused.clone().expect("it is there")),
                Work::Save(payload) => self
                    .next(payload, binding, base.as_ref(), pins, &to, &mut ready)
                    .await
                    .map(|(snapshot, saved)| (snapshot, Answer::Saved(saved))),
                Work::Load(payload) => match &base {
                    Some(base) => {
                        let base = base.snapshot();
                        // Columns that changed since it was asked for could be others now.
                        match binding.check_columns(&request.operation, &base.descriptor) {
                            Ok(()) => self.load(payload, base, &to, &mut loading).await,
                            Err(_) => Err(failed(
                                ErrorCode::Conflict,
                                "the columns of the table changed after the files were asked for",
                            )),
                        }
                    }
                    None => Err(unknown()),
                },
            };
            if nabedra_rt::time::now() > last {
                return Err(failed(
                    ErrorCode::LimitExceeded,
                    "the write took longer than 12 hours",
                ));
            }
            refused = next.as_ref().err().filter(|error| is_final(error)).cloned();
            let next = next.map(|(snapshot, answer)| {
                let encoded = response::encode_success(request.request_id, &answer, false);
                (snapshot, encoded)
            });
            let is_new = base.is_none();
            if let Some(answer) = self.publish(request, body, binding, base, next).await? {
                if let (true, 409, Work::Save(payload)) = (is_new, answer.status, work)
                    && let Some(answer) = self.made_meanwhile(request, payload, binding).await?
                {
                    return Ok(answer);
                }
                join::later(&self.store, self.pool, binding.table_id(), self.target);
                return Ok(answer);
            }
        }
        Err(unknown())
    }

    /// The answer of a save to a name that had no table when it was asked for and has one now.
    async fn made_meanwhile<B: ObjectStore + 'static>(
        &self,
        request: &Request,
        payload: &SavePayload,
        binding: &TableRequestBinding,
    ) -> Result<Option<EncodedResponse>, ProtocolError>
    where
        S: Store<B>,
    {
        let storage = self.store.storage();
        let (table, there) = named_table(storage, &payload.name, self.fence)
            .await
            .map_err(|_| unknown())?;
        // An earlier try of this request can have made it.
        let Some(there) = there.filter(|_| table != binding.table_id()) else {
            return Ok(None);
        };
        let id = request.request_id;
        Ok(Some(match self.finished(&there, payload).await? {
            Some(saved) => response::encode_success(id, &saved, false),
            None if payload.mode == SaveMode::Create => {
                response::encode_error(Some(id), is_there(payload))
            }
            None => {
                let error = failed(
                    ErrorCode::Interrupted,
                    format!(
                        "another program made the table \"{}\" at the same moment. Nothing was changed, so \
                         do it again",
                        payload.name
                    ),
                );
                response::encode_error(Some(id), error)
            }
        }))
    }

    /// What the job of a save did, if it is done.
    async fn finished<B: ObjectStore + 'static>(
        &self,
        table: &LoadedTableHead,
        payload: &SavePayload,
    ) -> Result<Option<Saved>, ProtocolError>
    where
        S: Store<B>,
    {
        let Some(job) = &payload.job else {
            return Ok(None);
        };
        let storage = self.store.storage();
        let found = storage.finished_job(table, job, budget()?).await;
        found
            .map_err(storage_failure)?
            .map(|decision| {
                serde_json::from_str(&decision.response_body)
                    .map(|answer: SuccessResponse<Saved>| answer.data)
                    .map_err(|_| unknown())
            })
            .transpose()
    }

    /// The table as it is, if the request is about one.
    async fn base<B: ObjectStore + 'static>(
        &self,
        binding: &TableRequestBinding,
    ) -> Result<Option<LoadedTableHead>, ProtocolError>
    where
        S: Store<B>,
    {
        if binding.admitted_schema().is_none() {
            return Ok(None);
        }
        let head = self
            .store
            .storage()
            .load_table_head(binding.table_id())
            .await;
        let head = head.map_err(|_| unknown())?;
        if head.state() != TableHeadState::Live {
            return Err(failed(ErrorCode::NotFound, "table not found"));
        }
        if head.fence() != self.fence {
            return Err(unknown());
        }
        Ok(Some(head))
    }

    /// Shows a change, or the reason why there is none. Nothing when the table was changed by others and
    /// everything has to be looked at again.
    async fn publish<B: ObjectStore + 'static>(
        &self,
        request: &Request,
        body: &[u8],
        binding: &TableRequestBinding,
        base: Option<LoadedTableHead>,
        next: Result<(TableSnapshot, EncodedResponse), ProtocolError>,
    ) -> Result<Option<EncodedResponse>, ProtocolError>
    where
        S: Store<B>,
    {
        let storage = self.store.storage();
        let id = request.request_id;
        let (snapshot, encoded) = match (next, &base) {
            (Ok((snapshot, encoded)), _) => (snapshot, encoded),
            (Err(error), Some(base)) if is_final(&error) => (
                base.snapshot().clone(),
                response::encode_error(Some(id), error),
            ),
            (Err(error), None) if is_final(&error) => {
                return Ok(Some(response::encode_error(Some(id), error)));
            }
            (Err(error), _) if error.code == ErrorCode::InternalError => return Err(error),
            // It is tried again with the same identity.
            (Err(error), _) => {
                tracing::warn!(target: "nabedra::olap_save", request_id = %id, code = ?error.code,
                    error = %error.message, "a save starts again");
                return Err(unknown());
            }
        };
        let base_revision = base.as_ref().map_or(0, LoadedTableHead::revision);
        let decision = Decision {
            version: Decision::TABLE_FORMAT,
            id: nabedra_rt::ids::uuid_v4(),
            parent: base.as_ref().and_then(LoadedTableHead::decision_head),
            base_revision,
            revision: base_revision.saturating_add(1),
            request_id: id,
            request_body: String::from_utf8(body.to_vec()).map_err(|_| unknown())?,
            response_status: encoded.status,
            response_body: String::from_utf8(encoded.body).map_err(|_| unknown())?,
        };
        (self.guard)().await?;
        let Some(base) = base else {
            let name = snapshot.descriptor.name.clone();
            let made = storage
                .publish_table_create(self.fence, binding, &name, snapshot, decision)
                .await;
            return match made {
                Ok(Some(decision)) => Ok(Some(settled(decision))),
                Ok(None) | Err(StorageError::Conflict | StorageError::Ambiguous) => Ok(None),
                Err(_) => Err(unknown()),
            };
        };
        let prepared = PreparedTablePublication::prepare(
            base,
            self.fence,
            binding.clone(),
            snapshot,
            decision,
        )
        .map_err(|_| unknown())?;
        match Box::pin(prepared.publish(storage, budget()?))
            .await
            .map_err(|_| unknown())?
        {
            PublicationOutcome::Terminal(decision) => Ok(Some(settled(decision))),
            PublicationOutcome::NeedsRecompute => Ok(None),
            PublicationOutcome::IdentityConflict => Err(failed(
                ErrorCode::Conflict,
                "request identity has a different body",
            )),
            PublicationOutcome::Unknown => Err(unknown()),
        }
    }

    /// The table with the rows of the query.
    async fn next<B: ObjectStore + 'static>(
        &self,
        payload: &SavePayload,
        binding: &TableRequestBinding,
        base: Option<&LoadedTableHead>,
        pins: &[ReaderPin],
        to: &To,
        ready: &mut Option<Ready>,
    ) -> Result<(TableSnapshot, Saved), ProtocolError>
    where
        S: Store<B>,
    {
        let storage = self.store.storage();
        if let Some(base) = base
            && let Some(saved) = self.finished(base, payload).await?
        {
            return Ok((base.snapshot().clone(), saved));
        }
        let base = base.map(LoadedTableHead::snapshot);
        match (base, payload.mode) {
            (Some(_), SaveMode::Create) => return Err(is_there(payload)),
            (None, SaveMode::Merge) => {
                return Err(failed(
                    ErrorCode::NotFound,
                    format!(
                        "there is no table \"{}\" to merge into, and a table that a query makes has no \
                         key. Create it with a key first",
                        payload.name
                    ),
                ));
            }
            (Some(base), SaveMode::Merge) if !base.descriptor.is_keyed() => {
                return Err(failed(
                    ErrorCode::ValidationError,
                    format!(
                        "table \"{}\" has no key, so no row can take the place of another. The mode \
                         \"append\" adds rows",
                        payload.name
                    ),
                ));
            }
            _ => {}
        }
        let asked = || {
            Asked::new(
                self.store.clone(),
                self.pool,
                payload.plan.clone(),
                pins,
                self.others,
            )
        };
        let replace = base.is_none() || payload.mode == SaveMode::Replace;
        let known = ready.take().filter(|known| {
            // The new files know their columns by the numbers these have.
            replace || base.is_some_and(|base| base.descriptor == *known.table)
        });
        let ready = match known {
            Some(known) => ready.insert(known),
            None => {
                let asked = asked().await?;
                let columns = asked.columns()?;
                let (table, last_column_id) = match base {
                    Some(base) if !replace => (base.descriptor.clone(), base.last_column_id),
                    _ => new_table(binding.table_id(), &payload.name, &columns, base)?,
                };
                let table = Arc::new(table);
                let fit = Fit::new(Arc::clone(&table), &columns)?;
                let meets = !replace && table.is_keyed();
                ready.insert(Ready {
                    table,
                    last_column_id,
                    made: asked.store(fit, meets, to.clone()).await?,
                })
            }
        };
        let rows = ready.made.rows();
        let snapshot = if replace {
            let Made::Files { shards, .. } = &ready.made else {
                unreachable!("new tables take the rows as they come")
            };
            let table = (*ready.table).clone();
            let index = storage
                .build_range_index(table.id, table.key_type(), shards)
                .await
                .map_err(storage_failure)?;
            TableSnapshot {
                descriptor: table,
                index,
                last_column_id: base
                    .map_or(0, |base| base.last_column_id)
                    .max(ready.last_column_id),
                loaded: Vec::new(),
            }
        } else {
            let base = base.expect("it is there when it isn't made");
            let equal = match payload.mode {
                SaveMode::Merge => Equal::Replace,
                _ => Equal::Refuse,
            };
            TableSnapshot {
                index: self.add(base, &mut ready.made, equal, to).await?,
                ..base.clone()
            }
        };
        Ok((snapshot, Saved { rows }))
    }

    /// The table with the rows of the files that it doesn't have yet.
    async fn load<B: ObjectStore + 'static>(
        &self,
        payload: &LoadPayload,
        base: &TableSnapshot,
        to: &To,
        loading: &mut Option<Loading>,
    ) -> Result<(TableSnapshot, Answer), ProtocolError>
    where
        S: Store<B>,
    {
        let storage = self.store.storage();
        let table = Arc::new(base.descriptor.clone());
        let known = loading
            .take()
            .filter(|one| *one.ready.table == *table && one.loaded == base.loaded);
        let loading = match known {
            Some(known) => loading.insert(known),
            None => {
                let plan = load_plan(payload, &table)?;
                let nabedra_protocol::plan::Source::Files(spec) = &plan.plan().from else {
                    unreachable!("the plan reads files")
                };
                let outside = Outside::open(spec).await?;
                let ids = outside.identities();
                let there = storage
                    .loaded_among(table.id, &base.loaded, &ids)
                    .await
                    .map_err(storage_failure)?;
                let outside = outside.retain(|file| !there.contains(&file));
                let files = outside.identities();
                if files.is_empty() {
                    let nothing = Answer::Loaded {
                        files: 0,
                        rows: 0,
                        bad_rows: 0,
                    };
                    return Ok((base.clone(), nothing));
                }
                let (tables, outside) = outside_tables(self.pool, outside)?;
                let asked = Asked {
                    store: self.store.clone(),
                    pool: self.pool.clone(),
                    plan,
                    tables,
                    others: self.others,
                };
                let fit = Fit::new(Arc::clone(&table), &asked.columns()?)?;
                let made = asked.store(fit, table.is_keyed(), to.clone()).await?;
                loading.insert(Loading {
                    ready: Ready {
                        table,
                        last_column_id: base.last_column_id,
                        made,
                    },
                    loaded: base.loaded.clone(),
                    files,
                    bad_rows: outside.skipped(),
                })
            }
        };
        let made = &mut loading.ready.made;
        let rows = made.rows();
        let index = self.add(base, made, Equal::Refuse, to).await?;
        let loaded = storage
            .add_loaded(base.descriptor.id, &base.loaded, &loading.files)
            .await
            .map_err(storage_failure)?;
        let snapshot = TableSnapshot {
            index,
            loaded,
            ..base.clone()
        };
        let answer = Answer::Loaded {
            files: loading.files.len() as u64,
            rows,
            bad_rows: loading.bad_rows,
        };
        Ok((snapshot, answer))
    }

    /// The files of a table with new rows.
    async fn add<B: ObjectStore + 'static>(
        &self,
        base: &TableSnapshot,
        made: &mut Made,
        equal: Equal,
        to: &To,
    ) -> Result<RangeIndexHead, ProtocolError>
    where
        S: Store<B>,
    {
        let storage = self.store.storage();
        if made.rows() == 0 {
            return Ok(base.index.clone());
        }
        let sorted = match made {
            Made::Files { shards, .. } => {
                return add_after(storage, self.pool, base, shards.clone()).await;
            }
            Made::Sorted { sorted, .. } => sorted,
        };
        let (shards, _memory) = shards_of(storage, self.pool, base).await?;
        let rows = sorted.take().ok_or_else(unknown)?;
        let (rows, changes) = rows
            .meet(&self.store, self.pool, shards, equal, to.clone())
            .await?;
        *sorted = Some(rows);
        let changes = changes?;
        let id = base.descriptor.id;
        let mut index = base.index.clone();
        // From the last one on, so that the places of the others stay as they are.
        for Change { span, files } in changes.into_iter().rev() {
            let open = open_accounted_index(storage, self.pool, id, &index, false).await?;
            index = open.splice(&span, &files).await.map_err(storage_failure)?;
        }
        Ok(index)
    }
}

/// A query of all the rows of some files, in the columns of a table.
fn load_plan(payload: &LoadPayload, table: &TableDescriptor) -> Result<PlanText, ProtocolError> {
    fn json(value: &(impl Serialize + ?Sized)) -> String {
        serde_json::to_string(value).expect("texts are JSON")
    }
    // In the order of the table, by which the values of a file without names go.
    let columns: Vec<_> = table
        .schema
        .iter()
        .map(|(name, ty)| {
            let typed = ty.clone().with(table.is_nullable(name));
            format!("{}:{}", json(name), json(&typed.to_string()))
        })
        .collect();
    PlanText::parse(&format!(
        r#"{{"version":{},"from":{{"files":{},"format":{},"columns":{{{}}},"bad_rows":{}}},"steps":[]}}"#,
        nabedra_protocol::plan::PLAN_VERSION,
        json(&payload.files),
        json(&payload.format),
        columns.join(","),
        json(&payload.bad_rows),
    ))
}

/// The rows of an insert into a table without a key, as a file after its last row. The maintenance joins
/// such files.
pub(crate) async fn insert_after<B: ObjectStore + 'static, S: Store<B>>(
    store: &S,
    pool: &WorkerPool,
    base: &TableSnapshot,
    operation: &Operation,
    commit: Uuid,
    target: PartitionSize,
) -> Result<(RangeIndexHead, MutationResult), ProtocolError> {
    let storage = store.storage();
    let table = &base.descriptor;
    let rows = |rows: &[Row]| {
        let schema = Arc::new(columns::table_schema(table));
        columns::rows_batch(table, schema, rows)
    };
    let (batch, result) = match operation {
        Operation::Insert(p) => (rows(std::slice::from_ref(&p.row))?, MutationResult::Null),
        Operation::InsertMany(p) => {
            let batch = columns::read_rows_by_column(table, p)?.batch;
            let count = MutationResult::Count(batch.num_rows());
            (batch, count)
        }
        _ => return Err(failed(ErrorCode::ValidationError, "expected an insert")),
    };
    if batch.num_rows() == 0 {
        return Ok((base.index.clone(), result));
    }
    // A request has 8 MiB at most, so its rows take one file.
    let whole = KeyRange {
        lower: None,
        upper: None,
    };
    let mut part = None;
    let mut writer = FileWriter::new(table, whole, usize::MAX, |one| {
        part = Some(one);
        Ok(())
    });
    writer.push(&batch)?;
    writer.finish()?;
    let part = part.ok_or_else(unknown)?;
    let file = put_file(storage, ObjectKey::partition(table.id, commit, 0), part).await?;
    join::later(store, pool, table.id, target);
    Ok((add_after(storage, pool, base, vec![file]).await?, result))
}

/// Files after the last row of a table without a key, whose rows are known by their number.
pub(super) async fn add_after<B: ObjectStore>(
    storage: &Storage<B>,
    pool: &WorkerPool,
    base: &TableSnapshot,
    mut files: Vec<IndexedShard>,
) -> Result<RangeIndexHead, ProtocolError> {
    let table = &base.descriptor;
    let whole = KeyRange {
        lower: None,
        upper: None,
    };
    let open = open_accounted_index(storage, pool, table.id, &base.index, false).await?;
    let rows = open.totals().await.map_err(storage_failure)?.row_count;
    let rows = rows.as_u64().ok_or_else(unknown)?;
    let mut span = whole;
    if rows > 0 {
        let last = open.seek_row(&ExactCount::from(rows - 1)).await;
        let (last, _) = last.map_err(storage_failure)?.ok_or_else(unknown)?;
        let (mut last, _memory) = last.into_parts();
        span = last.file.range.clone();
        let after = |key: Option<Key>| match key {
            Some(Key::Int64(key)) => Some(Key::Int64(key + rows as i64)),
            _ => None,
        };
        for file in &mut files {
            let range = &mut file.file.range;
            range.lower = after(range.lower.take()).or(Some(Key::Int64(rows as i64)));
            range.upper = after(range.upper.take());
        }
        last.file.range.upper = Some(Key::Int64(rows as i64));
        files.insert(0, last);
    }
    open.splice(&span, &files).await.map_err(storage_failure)
}

/// The table that the rows of a query make. One that they replace keeps its key, if they still have it.
fn new_table(
    id: Uuid,
    name: &str,
    columns: &[Column],
    base: Option<&TableSnapshot>,
) -> Result<(TableDescriptor, u64), ProtocolError> {
    for column in columns {
        if crate::protocol::validate_identifier(&column.name).is_err() {
            return Err(failed(
                ErrorCode::ValidationError,
                format!(
                    "\"{}\" can't be the name of a column of a table, which has letters, digits and _, \
                     and at most 64 of them",
                    nabedra_protocol::types::shorten(&column.name)
                ),
            ));
        }
    }
    let mut schema = Schema::default();
    for one in columns {
        if schema.insert(one.name.clone(), one.ty.clone()).is_some() {
            return Err(failed(
                ErrorCode::ValidationError,
                "two columns of the query have the same name",
            ));
        }
    }
    let first = base.map_or(0, |base| base.last_column_id) + 1;
    let key = base
        .map(|base| &base.descriptor)
        .filter(|old| old.is_keyed() && schema.get(&old.key) == Some(&old.schema[&old.key]))
        .map(|old| old.key.clone())
        .unwrap_or_default();
    let nullable = columns.iter().filter(|one| one.nullable && one.name != key);
    let nullable: BTreeSet<_> = nullable.map(|one| one.name.clone()).collect();
    let table = TableDescriptor {
        id,
        name: name.to_owned(),
        key,
        format: TableFormat::Parquet,
        nullable_columns: nullable,
        column_ids: (first..)
            .zip(schema.keys())
            .map(|(id, name)| (name.clone(), id))
            .collect(),
        schema,
    };
    table.validate()?;
    let last = first + columns.len() as u64 - 1;
    Ok((table, last))
}

/// The table of a name, or the ID that a new one gets.
pub(crate) async fn named_table<B: ObjectStore>(
    storage: &Storage<B>,
    name: &str,
    fence: CatalogFence,
) -> Result<(Uuid, Option<LoadedTableHead>), StorageError> {
    match storage.resolve_table_name(name, fence).await {
        Ok(head) => Ok((head.table_id(), Some(head))),
        Err(StorageError::NotFound) => Ok((nabedra_rt::ids::uuid_v4(), None)),
        Err(error) => Err(error),
    }
}
