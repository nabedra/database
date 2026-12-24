//! What a request asks of a plan, for one server and for a cluster alike.
use super::{
    Away, Others, Part, Parts, Place, Query, Reader, Report, Site, Stop, Store, Tables, Temp,
    source::Warm, tables,
};
use crate::{
    protocol::{ErrorCode, MAX_BODY_BYTES, Outcome, PlanText, ProtocolError, ResultFormat},
    storage::{IndexedShard, ObjectStore, ReaderPin},
    worker_pool::WorkerPool,
};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, OnceLock, PoisonError},
    time::Duration,
};
use uuid::Uuid;

/// Rows of one part of a collected result, at most.
pub(crate) const PART_ROWS: usize = 10_000;
/// Bytes of one part, which is also what a stream sends at once.
pub(crate) const PART_BYTES: usize = crate::node::stream::wire::MAX_BATCH_BYTES;
/// Bytes of a part that is one large row. The whole answer has at most 8 MiB.
pub(crate) const ROW_BYTES: usize = MAX_BODY_BYTES - (64 << 10);
/// Queries whose last run `explain` can tell about.
const REPORTS: usize = 64;

/// What a short read has at first, and how long it can take before it goes to the long ones.
const SHORT_GRANT: u64 = 32 << 20;
const SHORT_TIME: Duration = Duration::from_secs(2);

/// What a query has when it starts. It asks for more as it grows, so many can start, and the memory goes
/// to those that use it.
pub(super) fn first_grant(pool: &WorkerPool) -> u64 {
    let resources = pool.resources();
    let task = resources.task_memory_limit_bytes;
    task.min((resources.working_bytes() / 16).max(16 << 20))
}

/// The parts of a collected result.
pub(crate) fn collected(format: ResultFormat) -> Parts {
    Parts {
        format,
        rows: PART_ROWS,
        bytes: PART_BYTES,
        row_bytes: ROW_BYTES,
        exact: false,
        drop_last: false,
    }
}

/// What all the queries of this process share.
struct Shared {
    temp: Arc<Temp>,
    reports: Mutex<VecDeque<([u8; 32], Report)>>,
}

static SHARED: OnceLock<Shared> = OnceLock::new();

fn shared() -> Result<&'static Shared, ProtocolError> {
    if let Some(shared) = SHARED.get() {
        return Ok(shared);
    }
    let made = Shared {
        temp: Arc::new(Temp::configured()?),
        reports: Mutex::default(),
    };
    Ok(SHARED.get_or_init(|| made))
}

/// Called when a server starts: checks the settings for temporary files, and deletes the files that a
/// killed server left.
pub(crate) fn prepare() -> Result<(), ProtocolError> {
    crate::engine::files::prepare()?;
    shared().map(drop)
}

/// Where temporary files go.
pub(super) fn temp() -> Result<&'static Arc<Temp>, ProtocolError> {
    Ok(&shared()?.temp)
}

fn identity(plan: &PlanText) -> [u8; 32] {
    Sha256::digest(plan.json()).into()
}

/// Says to a query that nobody waits for it any more.
struct StopOnDrop(Stop);

impl StopOnDrop {
    /// A reader that goes on after its first part stops when it is dropped, not now.
    fn over<T>(self, done: &Result<T, ProtocolError>) {
        if done.is_ok() {
            std::mem::forget(self);
        }
    }
}

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.now();
    }
}

/// A plan with its tables, on the worker that answers it.
pub(crate) struct Asked<'a, S> {
    pub store: S,
    pub pool: WorkerPool,
    pub plan: PlanText,
    pub tables: Tables,
    pub others: Option<&'a dyn Others>,
}

impl<'a, S> Asked<'a, S> {
    pub(crate) async fn new<B: ObjectStore + 'static>(
        store: S,
        pool: &WorkerPool,
        plan: PlanText,
        pins: &[ReaderPin],
        others: Option<&'a dyn Others>,
    ) -> Result<Self, ProtocolError>
    where
        S: Store<B>,
    {
        let store = store.following(pins);
        let tables = tables(store.storage(), pool, pins, plan.plan()).await?;
        Ok(Self {
            store,
            pool: pool.clone(),
            plan,
            tables,
            others,
        })
    }

    pub(super) async fn gather(&self, query: &Query) -> Result<Away, ProtocolError> {
        let leaves = match self.others {
            Some(_) => query.leaves(),
            None => Vec::new(),
        };
        match self.others {
            Some(others) if !leaves.is_empty() => others.gather(leaves).await,
            _ => Ok(Away::default()),
        }
    }

    /// Runs a read: a short one on threads of its own, where no long one is before it. When it turns out
    /// to be long it starts again among the others.
    async fn run<B: ObjectStore + 'static, T: Send + 'static, W>(
        &self,
        query: &Query,
        place: Option<&Place>,
        away: Away,
        work: impl Fn(Away) -> W,
    ) -> Result<T, ProtocolError>
    where
        S: Store<B>,
        W: FnOnce(&Site) -> Result<T, ProtocolError> + Send + 'static,
    {
        if !away.is_empty() {
            let _turn = self.pool.long_turn().await?;
            return self.job(Vec::new(), work(away)).await;
        }
        let first = query.first_files(place);
        if self.pool.short().is_some() && query.is_short() {
            let done = self.short(first.clone(), work(Away::default()));
            match nabedra_rt::time::timeout(SHORT_TIME, done).await {
                Ok(Err(error))
                    if matches!(error.code, ErrorCode::LimitExceeded | ErrorCode::Overloaded) => {}
                Ok(done) => return done,
                // Nobody waits for it any more, so it stops.
                Err(_) => {}
            }
        }
        let _turn = self.pool.long_turn().await?;
        self.job(first, work(away)).await
    }

    async fn short<B: ObjectStore + 'static, T: Send + 'static>(
        &self,
        first: Vec<(Uuid, IndexedShard)>,
        work: impl FnOnce(&Site) -> Result<T, ProtocolError> + Send + 'static,
    ) -> Result<T, ProtocolError>
    where
        S: Store<B>,
    {
        let request = self.pool.request_id();
        let task = self.pool.resources().task_memory_limit_bytes;
        let charge = self.pool.soon(SHORT_GRANT.min(task)).await?;
        let mut site = Site::new(self.store.clone(), &self.pool, request, charge.bytes())?;
        site.short = true;
        let (site, waiting) = self.warm(site, first).await?;
        let job = self
            .pool
            .submit_short(request, charge, task, move |_, _| work(&site))
            .await?;
        let done = job.receive().await.map(|(done, _)| done);
        waiting.over(&done);
        done
    }

    /// Runs `work` as a job of the pool. When the caller stops waiting, the job stops soon after.
    pub(super) async fn job<B: ObjectStore + 'static, T: Send + 'static>(
        &self,
        first: Vec<(Uuid, IndexedShard)>,
        work: impl FnOnce(&Site) -> Result<T, ProtocolError> + Send + 'static,
    ) -> Result<T, ProtocolError>
    where
        S: Store<B>,
    {
        let request = self.pool.request_id();
        let granted = first_grant(&self.pool);
        let site = Site::new(self.store.clone(), &self.pool, request, granted)?;
        let (site, waiting) = self.warm(site, first).await?;
        let job = self
            .pool
            .submit_request(request, 1, granted, move |_, _| work(&site))
            .await?;
        let done = job.receive().await;
        waiting.over(&done);
        done
    }

    /// The place with its first files, and what stops the query when the caller goes.
    async fn warm<B: ObjectStore + 'static>(
        &self,
        mut site: Site,
        first: Vec<(Uuid, IndexedShard)>,
    ) -> Result<(Site, StopOnDrop), ProtocolError>
    where
        S: Store<B>,
    {
        let warm = Warm::new(site.bucket, &self.store, &self.pool, first).await?;
        site.bucket = Arc::new(warm);
        let waiting = StopOnDrop(site.stop.clone());
        Ok((site, waiting))
    }

    /// The part of the result after `place`, and what reads the ones after it.
    pub(crate) async fn read<B: ObjectStore + 'static>(
        &self,
        place: Place,
        parts: Parts,
    ) -> Result<(Part, Option<Reader>), ProtocolError>
    where
        S: Store<B>,
    {
        match self.read_once(place.clone(), parts).await {
            Err(_) if self.tables.again() => self.read_once(place, parts).await,
            done => done,
        }
    }

    async fn read_once<B: ObjectStore + 'static>(
        &self,
        place: Place,
        parts: Parts,
    ) -> Result<(Part, Option<Reader>), ProtocolError>
    where
        S: Store<B>,
    {
        let query = Arc::new(Query::new(self.plan.plan(), &self.tables)?);
        let identity = identity(&self.plan);
        let away = self.gather(&query).await?;
        self.run(&query, Some(&place), away, |away| {
            let (query, place) = (Arc::clone(&query), place.clone());
            move |site: &Site| {
                let mut reader = Reader::open(&query, site, away, &place, &parts)?;
                let part = reader.part(&parts)?;
                remember(identity, &reader);
                if part.next.end {
                    return Ok((part, None));
                }
                reader.outlive_job()?;
                Ok((part, Some(reader)))
            }
        })
        .await
    }

    pub(crate) async fn count<B: ObjectStore + 'static>(&self) -> Result<u64, ProtocolError>
    where
        S: Store<B>,
    {
        match self.count_once().await {
            Err(_) if self.tables.again() => self.count_once().await,
            done => done,
        }
    }

    async fn count_once<B: ObjectStore + 'static>(&self) -> Result<u64, ProtocolError>
    where
        S: Store<B>,
    {
        let query = Arc::new(Query::count(self.plan.plan(), &self.tables)?);
        if let Some(count) = query.known_count() {
            return Ok(count);
        }
        let away = self.gather(&query).await?;
        self.run(&query, None, away, |away| {
            let query = Arc::clone(&query);
            move |site: &Site| query.start(site, away)?.count()
        })
        .await
    }

    pub(crate) fn explain(&self) -> Result<String, ProtocolError> {
        let query = Query::new(self.plan.plan(), &self.tables)?;
        let mut text = query.explain();
        let identity = identity(&self.plan);
        let reports = shared()?
            .reports
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some((_, report)) = reports.iter().rev().find(|(one, _)| *one == identity) {
            text.push('\n');
            text.push_str(report.text());
        }
        Ok(text)
    }
}

/// The part after the last one of a reader. When the pool has no place for it now, the reader goes to
/// `unused`.
pub(crate) async fn go_on(
    pool: &WorkerPool,
    plan: &PlanText,
    reader: Reader,
    parts: Parts,
    unused: &mut Option<Reader>,
) -> Result<(Part, Option<Reader>), ProtocolError> {
    let identity = identity(plan);
    let bytes = pool
        .resources()
        .task_memory_limit_bytes
        .min(8 * PART_BYTES as u64);
    let (short, stop) = (reader.is_short(), StopOnDrop(reader.stop()));
    let held = Arc::new(Mutex::new(Some(reader)));
    let job = Arc::clone(&held);
    let take = |held: &Mutex<Option<Reader>>| {
        let mut held = held.lock().unwrap_or_else(PoisonError::into_inner);
        held.take()
    };
    let work = move || {
        let mut reader = take(&job).expect("a job runs once");
        let part = reader.part(&parts)?;
        remember(identity, &reader);
        let rest = (!part.next.end).then_some(reader);
        Ok((part, rest))
    };
    let done = async {
        if short {
            let charge = pool.soon(bytes).await?;
            let job = pool.submit_short(pool.request_id(), charge, bytes, move |_, _| work());
            return job.await?.receive().await.map(|(done, _)| done);
        }
        let job = pool.submit_request(pool.request_id(), 1, bytes, move |_, _| work());
        job.await?.receive().await
    };
    let done = done.await;
    match done.is_err() {
        true => *unused = take(&held),
        false => {}
    }
    if done.is_ok() || unused.is_some() {
        std::mem::forget(stop);
    }
    done
}

fn remember(identity: [u8; 32], reader: &Reader) {
    let (Some(report), Ok(shared)) = (reader.report(), shared()) else {
        return;
    };
    let mut reports = shared
        .reports
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    reports.retain(|(one, _)| *one != identity);
    if reports.len() == REPORTS {
        reports.pop_front();
    }
    reports.push_back((identity, report));
}

pub(crate) fn expected_plan() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::ValidationError,
        "a query of an OLAP table is a plan, and the next part of its result is asked for at \
         /v1/operations",
        Outcome::NotApplied,
    )
}
