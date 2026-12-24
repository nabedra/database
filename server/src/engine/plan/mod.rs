//! Runs the queries that the ORMs send.
//!
//! [`Query::new`] turns a checked plan into a tree of steps and makes it cheaper, [`Query::start`] runs
//! it on the CPUs of this worker, and [`Running`] gives its rows. Nothing here knows about requests,
//! queues or other workers: the caller brings the files of each table at one moment, and a [`Site`]
//! with the threads, the memory and the disk to use.
mod away;
mod budget;
mod crew;
mod explain;
mod expression;
mod meter;
mod optimize;
mod outside;
mod pages;
mod pinned;
mod run;
mod save;
mod scan;
mod serve;
mod skip;
mod source;
mod temp;
mod tree;

pub use away::Did;
pub(crate) use away::{Arrived, Away, Done, Leaf, Others, do_piece, read_piece};
pub(crate) use explain::Report;
pub(crate) use pages::{Part, Parts, Place, Reader, with_next};
pub(crate) use pinned::PinnedPlan;
pub(crate) use save::{Change, Fit, Made, To, put_file};
pub(crate) use scan::{Bucket, Stop, Table};
pub(crate) use serve::{Asked, ROW_BYTES, collected, expected_plan, go_on, prepare};
pub(crate) use source::shards_of;
use source::tables;
pub(crate) use source::{Store, one_row, outside_tables};
pub(crate) use temp::Temp;

use crate::{
    protocol::{ErrorCode, Outcome, ProtocolError, TableDescriptor},
    scheduling::MemoryCharge,
    storage::IndexedShard,
    worker_pool::WorkerPool,
};
use arrow_array::RecordBatch;
use away::Given;
use budget::{Budget, Capped, Files, StepSpace};
use crew::Crew;
use meter::Step;
use nabedra_columnar::{
    Error,
    operators::{Disk, Rows, Space},
};
use nabedra_protocol::{
    check::{Column, Schemas, TypedPlan},
    plan::Plan,
};
use optimize::Sizes;
use run::{ByFile, Runner};
use sha2::Digest;
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::AtomicUsize},
    time::{Duration, Instant},
};
use tree::Tree;
use uuid::Uuid;

/// Files and bytes that a small query has at most, all fetched before it takes a thread.
const FIRST_FILES: usize = 8;
const FIRST_BYTES: u64 = 16 << 20;

/// The tables of a query, all as they were at one moment.
#[derive(Clone, Default)]
pub(crate) struct Tables(Arc<BTreeMap<Uuid, Table>>, Arc<Vec<MemoryCharge>>);

impl Tables {
    /// With the memory that the lists of files take.
    pub(crate) fn new(tables: BTreeMap<Uuid, Table>, memory: Vec<MemoryCharge>) -> Self {
        Self(Arc::new(tables), Arc::new(memory))
    }
}

impl Schemas for Tables {
    fn table(&self, id: Uuid) -> Option<&TableDescriptor> {
        self.0.get(&id).map(|table| &*table.descriptor)
    }
}

impl Tables {
    /// Whether a query failed only because a file of another system was divided at a wrong place, so that
    /// it can run again.
    fn again(&self) -> bool {
        let outside = self.0.values().filter_map(|table| table.outside.as_ref());
        outside.fold(false, |again, one| one.again() || again)
    }

    /// Changes when a file of another system does.
    fn outside(&self) -> [u8; 32] {
        let mut digest = sha2::Sha256::new();
        let outside = self.0.values().filter_map(|table| table.outside.as_ref());
        let mut any = false;
        for one in outside {
            any = true;
            digest.update(one.digest);
        }
        if any {
            digest.finalize().into()
        } else {
            [0; 32]
        }
    }

    /// The same, with only the rows from a place of the result on.
    fn after(&self, place: &Place) -> Self {
        let mut tables = (*self.0).clone();
        for table in tables.values_mut() {
            *table = table.one_part(place.shard, place.shards, place.file());
        }
        Self(Arc::new(tables), Arc::clone(&self.1))
    }
}

/// Where a query runs, and what it may use.
pub(crate) struct Site {
    pub pool: WorkerPool,
    /// The request of the worker's scheduler that everything is counted for.
    pub request: u64,
    /// Memory that is granted already to the job that calls.
    pub granted: u64,
    pub temp: Arc<Temp>,
    pub bucket: Arc<dyn Bucket>,
    pub stop: Stop,
}

impl Site {
    /// Called where the bucket can be reached.
    pub(crate) fn new<B: crate::storage::ObjectStore + 'static>(
        store: impl Store<B>,
        pool: &WorkerPool,
        request: u64,
        granted: u64,
    ) -> Result<Self, ProtocolError> {
        Ok(Self {
            pool: pool.clone(),
            request,
            granted,
            temp: Arc::clone(serve::temp()?),
            bucket: Arc::new(source::Remote::new(store)),
            stop: Stop::default(),
        })
    }

    /// What the threads of this worker may use for one query.
    fn budget(&self, crew: &Crew) -> Arc<Budget> {
        let resources = self.pool.resources();
        let task = resources.task_memory_limit_bytes;
        // Each thread may hold what one task may, and one more task can always start beside them.
        Budget::new(
            self.pool.scheduler().clone(),
            0,
            self.granted,
            task.saturating_mul(crew.threads() as u64),
            task.min(resources.working_bytes() / 8),
        )
    }

    fn crew(&self) -> Crew {
        let task = self.pool.resources().task_memory_limit_bytes;
        Crew::new(&self.pool, self.request, task)
    }
}

/// A query ready to run.
pub(crate) struct Query {
    tree: Tree,
    columns: Vec<Column>,
    tables: Tables,
    sizes: Sizes,
}

impl Query {
    pub(crate) fn new(plan: &Plan, tables: &Tables) -> Result<Self, ProtocolError> {
        let typed = checked(plan, tables)?;
        Ok(Self::of(
            tree::grow(&typed),
            typed.result().to_vec(),
            tables,
        ))
    }

    /// How many rows the query has, instead of the rows.
    pub(crate) fn count(plan: &Plan, tables: &Tables) -> Result<Self, ProtocolError> {
        let typed = checked(plan, tables)?;
        let tree = tree::count(tree::grow(&typed));
        let columns = tree.columns.clone();
        Ok(Self::of(tree, columns, tables))
    }

    fn of(tree: Tree, columns: Vec<Column>, tables: &Tables) -> Self {
        let sizes = Sizes {
            rows: tables
                .0
                .iter()
                .map(|(id, table)| (*id, table.rows()))
                .collect(),
            keys: tables
                .0
                .iter()
                .filter_map(|(id, table)| Some((*id, table.key()?)))
                .collect(),
        };
        Self {
            tree: optimize::optimize(tree, &sizes),
            columns,
            tables: tables.clone(),
            sizes,
        }
    }

    pub(crate) fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// The number of rows, when the index of the table has it and nothing needs to be read.
    pub(crate) fn known_count(&self) -> Option<u64> {
        fn rows(tree: &Tree, tables: &Tables) -> Option<u64> {
            match &tree.node {
                tree::Node::Scan { table, all, .. } if all.is_empty() => {
                    let table = &tables.0[table];
                    // The rows of files are known once they are read.
                    table.outside.is_none().then(|| table.rows())
                }
                tree::Node::Project { from, .. } => rows(from, tables),
                tree::Node::Limit {
                    from,
                    rows: limit,
                    skip,
                    per,
                } if per.is_empty() => Some(
                    rows(from, tables)?
                        .saturating_sub(*skip as u64)
                        .min(*limit as u64),
                ),
                _ => None,
            }
        }
        if !explain::is_count(&self.tree) {
            return None;
        }
        rows(self.tree.inputs().pop()?, &self.tables)
    }

    /// What it will read and do.
    pub(crate) fn explain(&self) -> String {
        let (lines, reads) = explain::lines(&self.tree, &self.tables.0, &self.sizes);
        explain::plan(&lines, &reads)
    }

    /// Whether each row of the result comes from one row of a table, in the order of the table.
    pub(crate) fn row_by_row(&self) -> bool {
        self.tree.row_by_row()
    }

    /// The files to have before the query takes a thread: all of them when they are few and small, and
    /// otherwise the first of each table.
    fn first_files(&self, place: Option<&Place>) -> Vec<(Uuid, IndexedShard)> {
        fn walk(
            tree: &Tree,
            tables: &Tables,
            first: &mut Vec<(Uuid, IndexedShard)>,
            rest: &mut Vec<(Uuid, IndexedShard)>,
        ) {
            if let tree::Node::Scan {
                table, read, all, ..
            } = &tree.node
            {
                let files = &tables.0[table];
                let every = files.columns();
                let columns: Vec<_> = read.iter().map(|at| every[*at].clone()).collect();
                let numbers = scan::chosen(files, read, &columns, all);
                // Of a large file only a part is read, which its end says.
                let small =
                    |number: &usize| files.shards[*number].file.byte_size <= scan::WHOLE_BYTES;
                let mut one = numbers
                    .into_iter()
                    .take_while(small)
                    .map(|number| (*table, files.shards[number].clone()));
                first.extend(one.next());
                rest.extend(one.take(FIRST_FILES));
            }
            for from in tree.inputs() {
                walk(from, tables, first, rest);
            }
        }
        let tables = match place {
            Some(place) if self.row_by_row() => self.tables.after(place),
            _ => self.tables.clone(),
        };
        let (mut first, mut rest) = (Vec::new(), Vec::new());
        walk(&self.tree, &tables, &mut first, &mut rest);
        let bytes: u64 = first
            .iter()
            .chain(&rest)
            .map(|(_, one)| one.file.byte_size)
            .sum();
        // A query that looks at rows one by one may end with its first file.
        if !self.row_by_row() && first.len() + rest.len() <= FIRST_FILES && bytes <= FIRST_BYTES {
            first.append(&mut rest);
        }
        first
    }

    /// Runs it. Rows are made as they are asked for, on the calling thread and those that help it, so
    /// the caller is a job of the worker's pool.
    pub(crate) fn start(&self, site: &Site, away: Away) -> Result<Running, ProtocolError> {
        self.run(site, &self.tables, away, false)
    }

    /// The same for a reader that takes its time. A query that looks at rows one by one starts at the
    /// file of `place`. Any other runs to its end and only keeps its rows.
    fn start_at(&self, site: &Site, away: Away, place: &Place) -> Result<Running, ProtocolError> {
        if !self.row_by_row() {
            let mut running = self.run(site, &self.tables, away, false)?;
            running.settle()?;
            return Ok(running);
        }
        self.run(site, &self.tables.after(place), away, true)
    }

    fn run(
        &self,
        site: &Site,
        tables: &Tables,
        away: Away,
        by_file: bool,
    ) -> Result<Running, ProtocolError> {
        let crew = site.crew();
        let budget = site.budget(&crew);
        let disk = site.temp.disk()?;
        let (lines, _) = explain::lines(&self.tree, &tables.0, &self.sizes);
        let texts = lines.into_iter().map(|line| (line.depth, line.text));
        let steps = steps(&self.tree, texts.collect(), &budget, &disk);
        let runner = Runner {
            crew,
            files: Files::new(Arc::clone(&budget)),
            bucket: Arc::clone(&site.bucket),
            tables: Arc::clone(&tables.0),
            stop: site.stop.clone(),
            steps: steps.clone(),
            given: Given::new(away, &steps),
        };
        let started = nabedra_rt::time::now_std();
        let temp = Arc::clone(&site.temp);
        let rows = if by_file {
            runner.rows_by_file(&self.tree).map(Answer::Files)
        } else {
            runner.rows(&self.tree).map(Answer::Rows)
        };
        Ok(Running {
            rows: rows.map_err(|error| told(error, &temp))?,
            stop: site.stop.clone(),
            took: None,
            steps,
            budget,
            disk,
            temp,
            started,
        })
    }
}

/// The steps of a tree, with how deep each one is and what explains it.
fn steps(
    tree: &Tree,
    texts: Vec<(usize, String)>,
    budget: &Arc<Budget>,
    disk: &Arc<Disk>,
) -> Vec<Arc<Step>> {
    numbered(tree)
        .into_iter()
        .zip(texts)
        .map(|(from, (depth, text))| {
            Arc::new(Step {
                depth,
                text,
                from,
                space: StepSpace::new(budget, disk),
                seen: meter::Counts::default(),
            })
        })
        .collect()
}

/// The steps that each step takes its rows from, in the order the runner numbers them.
fn numbered(tree: &Tree) -> Vec<Vec<usize>> {
    fn walk(tree: &Tree, found: &mut Vec<Vec<usize>>) {
        let own = found.len();
        found.push(Vec::new());
        for from in tree.inputs() {
            let next = found.len();
            found[own].push(next);
            walk(from, found);
        }
    }
    let mut found = Vec::new();
    walk(tree, &mut found);
    found
}

fn checked(plan: &Plan, tables: &Tables) -> Result<TypedPlan, ProtocolError> {
    Ok(plan.check(tables)?)
}

/// The rows of a query while it runs. Dropping it stops the query and gives back all it held.
pub(crate) struct Running {
    rows: Answer,
    stop: Stop,
    /// How long it ran, once it only keeps its rows.
    took: Option<Duration>,
    steps: Vec<Arc<Step>>,
    budget: Arc<Budget>,
    disk: Arc<Disk>,
    temp: Arc<Temp>,
    started: Instant,
}

enum Answer {
    Rows(Rows),
    Files(ByFile),
}

/// Rows that wait for a client stay in memory up to this many bytes, and then go to the disk.
const WAITING_BYTES: usize = 16 << 20;

impl Running {
    /// The next rows in order with the file they come from, or nothing after the last ones.
    fn next(&mut self) -> Result<Option<(u64, RecordBatch)>, ProtocolError> {
        match &mut self.rows {
            Answer::Rows(rows) => rows.next().map(|batch| batch.map(|batch| (0, batch))),
            Answer::Files(rows) => rows.next(),
        }
        .transpose()
        .map_err(|error| told(error, &self.temp))
    }

    /// Runs to the end and keeps the rows, so that everything else is given back.
    fn settle(&mut self) -> Result<(), ProtocolError> {
        let Answer::Rows(rows) = &mut self.rows else {
            return Ok(());
        };
        let own = &self.steps[0].space;
        let memory = Arc::new(Capped {
            whole: Arc::clone(&own.memory) as _,
            limit: WAITING_BYTES,
            used: AtomicUsize::new(0),
        });
        let space = StepSpace {
            space: Space::new(memory, Arc::clone(&own.disk)),
            ..own.clone()
        };
        let rows = std::mem::replace(rows, Rows::new(Arc::clone(rows.schema()), None));
        let kept = run::keep(rows, &space, &self.stop).and_then(|kept| kept.read());
        self.rows = Answer::Rows(kept.map_err(|error| told(error, &self.temp))?);
        self.took = Some(nabedra_rt::time::elapsed(self.started));
        Ok(())
    }

    /// The number that a query made by [`Query::count`] gives.
    fn count(&mut self) -> Result<u64, ProtocolError> {
        use arrow_array::{cast::AsArray, types::Int64Type};
        let mut count = 0;
        while let Some((_, batch)) = self.next()? {
            let found = batch
                .columns()
                .first()
                .and_then(|one| one.as_primitive_opt::<Int64Type>());
            let found = found.ok_or_else(|| internal(&"a count is no number"))?;
            count += found.iter().flatten().sum::<i64>() as u64;
        }
        Ok(count)
    }

    fn by_file(&self) -> bool {
        matches!(self.rows, Answer::Files(_))
    }

    fn outlive_job(&self) -> Result<(), ProtocolError> {
        if self.budget.outlive_job() {
            return Ok(());
        }
        Err(ProtocolError::new(
            ErrorCode::Overloaded,
            "the worker has no memory to keep the rest of the result now",
            Outcome::NotApplied,
        ))
    }

    /// What it did so far.
    pub(crate) fn report(&self) -> Report {
        let took = self
            .took
            .unwrap_or_else(|| nabedra_rt::time::elapsed(self.started));
        let away = |step: &Arc<Step>| step.seen.away.load(std::sync::atomic::Ordering::Relaxed);
        let disk = self.disk.written() + self.steps.iter().map(away).sum::<u64>();
        Report::new(&self.steps, took, self.budget.peak(), disk)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stop.now();
    }
}

fn internal(error: &dyn std::fmt::Display) -> ProtocolError {
    eprintln!("nabedra-db: a query failed ({error})");
    ProtocolError::new(
        ErrorCode::InternalError,
        "the query failed inside the server",
        Outcome::NotApplied,
    )
}

/// An error of the engine as the user reads it.
fn told(error: Error, temp: &Temp) -> ProtocolError {
    let wrong =
        |message| ProtocolError::new(ErrorCode::ValidationError, message, Outcome::NotApplied);
    // The query is fine, and a number in the answer passed the limit of its type.
    let too_large =
        |message| ProtocolError::new(ErrorCode::LimitExceeded, message, Outcome::NotApplied);
    match error {
        Error::Source(error) => match error.downcast::<ProtocolError>() {
            Ok(error) => *error,
            Err(error) => internal(&error),
        },
        Error::Resources { needed } => ProtocolError::new(
            ErrorCode::LimitExceeded,
            format!(
                "the query needs at least {} of temporary disk and this worker gives it {}. Read fewer \
                 rows or columns, or give the worker more memory or disk",
                explain::size(needed),
                explain::size(temp.limit()),
            ),
            Outcome::NotApplied,
        ),
        Error::Io(error) => {
            eprintln!("nabedra-db: a temporary file failed ({error})");
            ProtocolError::new(
                ErrorCode::StorageUnavailable,
                "the temporary disk of the worker can't be used",
                Outcome::NotApplied,
            )
        }
        Error::Column { column, error } => match *error {
            Error::Overflow(_) => too_large(format!("column \"{column}\": {error}")),
            Error::DivisionByZero | Error::Invalid { .. } => {
                wrong(format!("column \"{column}\": {error}"))
            }
            other => told(other, temp),
        },
        Error::Overflow(_) => too_large(error.to_string()),
        Error::DivisionByZero | Error::Invalid { .. } | Error::Type(_) => wrong(error.to_string()),
        other => internal(&other),
    }
}
