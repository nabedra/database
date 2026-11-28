//! Owner: W. The `nabedra-db search worker --config search.toml` process (contract-w2 1.1 W):
//! enrollment, assignment polling, one feed client per range (own-AZ voter first, another on
//! `Behind` or lag), snapshot installs (drop then load, Q8), the barrier client with coalescing,
//! `SearchQuery` serving (2.4), close interest while it serves `snapshot` queries, ready reports and
//! heartbeats. Each table's [`TableIndex`] lives on one core of the per-core runtime (`Cores`); every
//! step on it is a task of that core, so a pin and the rankings of a query are one step (L16: the
//! index keeps one shared state).
//!
//! The feed, barrier and Control clients are ports (`search/ports.rs`): E, F and J implement them
//! and tests use the fakes. This process adds one port of its own, [`Directory`], for what Control
//! does not offer yet: enrollment, the voters of a group with their zones (Q19) and the table
//! descriptor (its filter columns).
// `run` builds the process once the RPC clients of E, F and J land; until then only tests do.
#![allow(dead_code)]
mod assign;
mod barrier;
mod config;
mod convert;
mod feed;
mod serve;
#[cfg(test)]
mod tests;

pub(crate) use barrier::Barriers;
pub(crate) use config::Config;

use super::ports::{FeedClient, LeaderClient, SearchControl, SearchFuture, VoterAddr};
use crate::{
    oltp::mvcc::store::KeySpan,
    oltp_replication::{
        search_rpc::Draining,
        types::{ColumnId, GroupIdentity},
    },
    protocol::{ErrorCode, Outcome, ProtocolError, TableDescriptor},
};
use convert::Layout;
use nabedra_vector::{
    runtime::{Class, Cores, Limits},
    types::{Error as IndexError, RangeId},
    worker::{TableIndex, TableSpec, WorkerConfig},
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};
use tokio::sync::{oneshot, watch};
use uuid::Uuid;

/// `nabedra-db search worker`.
#[derive(Debug, clap::Args)]
pub struct WorkerOptions {
    /// The search worker's configuration (`search.toml`).
    #[arg(long)]
    pub config: std::path::PathBuf,
}

pub async fn run(options: WorkerOptions) -> Result<(), &'static str> {
    let text = std::fs::read_to_string(&options.config)
        .map_err(|_| "cannot read the search worker configuration")?;
    let _config = Config::parse(&text)?;
    // E's feed client, F's barrier client and J's Control client are built in parallel tasks:
    // `Worker::start` takes them as ports once they land (contract-w2 section 3, integration).
    Err("the search worker's feed, barrier and Control clients are not wired yet")
}

/// What Control does not offer through `SearchControl` yet (W's addition, for J).
pub(crate) trait Directory: Send + Sync {
    fn enroll<'a>(&'a self, member: assign::Enrollment) -> SearchFuture<'a, ()>;
    /// The voters of a group with their zones.
    fn voters<'a>(&'a self, group: &'a GroupIdentity) -> SearchFuture<'a, Vec<Voter>>;
    fn descriptor<'a>(&'a self, table_id: Uuid) -> SearchFuture<'a, TableDescriptor>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Voter {
    pub addr: VoterAddr,
    pub zone: String,
}

pub(crate) struct Ports {
    pub feed: Arc<dyn FeedClient>,
    pub leader: Arc<dyn LeaderClient>,
    pub control: Arc<dyn SearchControl>,
    pub directory: Arc<dyn Directory>,
}

/// Test switches that put a design bug of the specs back; product builds have none.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Mutants(#[cfg(test)] pub &'static str);

impl Mutants {
    #[cfg(test)]
    pub(crate) fn on(&self, name: &str) -> bool {
        self.0 == name
    }
    #[cfg(not(test))]
    #[inline(always)]
    pub(crate) fn on(&self, _name: &str) -> bool {
        false
    }
}

/// Where a range is in its life on this worker (SearchAssign `Sync`, `Pull`, `Report`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    /// A snapshot is being installed, or has to be.
    Install,
    /// Installed or recovered; it waits for a fresh barrier.
    CatchingUp,
    /// Whole and caught up: it serves.
    Ready,
}

#[derive(Clone, Debug)]
pub(crate) struct RangeInfo {
    pub group: GroupIdentity,
    pub span: KeySpan,
    pub routing_epoch: u64,
    pub voters: Vec<Voter>,
    /// The voter the feed reads now.
    pub voter: usize,
    /// The node a leader hint named.
    pub leader: Option<u64>,
    pub phase: Phase,
    /// The assignment epoch it syncs or serves under.
    pub epoch: u64,
    pub draining: Option<Draining>,
    /// Snapshot queries ask the leaders to close until then (unix ms).
    pub interest_until: u64,
    pub interest_sent: u64,
    pub lag_ms: u32,
    /// The newest position a leader answered for the range: the feed leaves a voter far behind it.
    pub seen: u64,
    /// A re-tagged split child tails from its chain start.
    pub from_start: bool,
    pub stop: Arc<watch::Sender<bool>>,
}

pub(crate) struct TableState {
    pub layout: Layout,
    /// Column names from the Catalog's published columns, for `select` and the incarnation check.
    pub names: BTreeMap<ColumnId, String>,
    pub ranges: BTreeMap<RangeId, RangeInfo>,
    /// The largest epoch whose assignment this worker dropped (kept with its checkpoints).
    pub dropped: u64,
    pub core: usize,
}

/// The state of one core: the tables it owns.
#[derive(Default)]
pub(crate) struct CoreState {
    tables: BTreeMap<Uuid, TableIndex>,
}

pub(crate) struct Worker {
    pub config: Config,
    pub ports: Ports,
    pub process: Uuid,
    pub barriers: Arc<Barriers>,
    pub cores: Cores<CoreState>,
    pub tables: Mutex<BTreeMap<Uuid, TableState>>,
    /// The reply budget of the SearchQuery lane, in bytes (see `serve::respond`).
    pub replies: Arc<tokio::sync::Semaphore>,
    pub mutants: Mutants,
}

fn refused(code: ErrorCode, message: &'static str) -> ProtocolError {
    ProtocolError::new(code, message, Outcome::NotApplied)
}

impl Worker {
    pub(crate) fn start(
        config: Config,
        ports: Ports,
        mutants: Mutants,
    ) -> Result<Arc<Worker>, &'static str> {
        let process = nabedra_rt::ids::uuid_v4();
        let cores = Cores::start(config.cores, Limits::default(), config.pin_cores, |_| {
            CoreState::default()
        })
        .map_err(|_| "cannot start the search worker's cores")?;
        let barriers = Barriers::new(ports.leader.clone(), process, config.barrier_retry, mutants);
        let replies = Arc::new(tokio::sync::Semaphore::new(config.reply_bytes));
        Ok(Arc::new(Worker {
            config,
            ports,
            process,
            barriers,
            cores,
            tables: Mutex::new(BTreeMap::new()),
            replies,
            mutants,
        }))
    }

    pub(crate) fn tables(&self) -> MutexGuard<'_, BTreeMap<Uuid, TableState>> {
        self.tables.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn index_config(&self) -> WorkerConfig {
        WorkerConfig {
            shards: 1,
            retain_ms: self.config.retain_ms,
        }
    }

    /// Runs `f` on the core that owns the table's index. `None`: the table is not there.
    pub(crate) async fn on_core<R: Send + 'static>(
        &self,
        table: Uuid,
        class: Class,
        f: impl FnOnce(&mut TableIndex) -> R + Send + 'static,
    ) -> Result<R, IndexError> {
        let core = self
            .tables()
            .get(&table)
            .map(|t| t.core)
            .ok_or(IndexError::NotHeld(RangeId(0)))?;
        let (tx, rx) = oneshot::channel();
        let job = move |s: &mut CoreState, _: &nabedra_vector::runtime::Ctx<CoreState>| {
            let _ = tx.send(s.tables.get_mut(&table).map(f));
        };
        self.cores
            .submit(core, class, 1, job)
            .map_err(|_| IndexError::Overloaded)?;
        rx.await
            .map_err(|_| IndexError::Internal("a core dropped the task"))?
            .ok_or(IndexError::NotHeld(RangeId(0)))
    }

    /// Opens a table: its index from its checkpoint, or empty. Returns the ranges recovery found
    /// whole enough to catch up.
    pub(crate) async fn open_table(
        &self,
        descriptor: &TableDescriptor,
    ) -> Result<Vec<RangeId>, ProtocolError> {
        let id = descriptor.id;
        let layout = Layout::new(descriptor);
        let core = (id.as_u128() % self.cores.len().max(1) as u128) as usize;
        {
            let mut tables = self.tables();
            if tables.contains_key(&id) {
                return Ok(Vec::new());
            }
            tables.insert(
                id,
                TableState {
                    layout: layout.clone(),
                    names: BTreeMap::new(),
                    ranges: BTreeMap::new(),
                    dropped: 0,
                    core,
                },
            );
        }
        let spec = TableSpec {
            table_id: id.as_u128(),
            filter_columns: layout.filters.clone(),
            partition_by: None,
            columns: Vec::new(),
        };
        let cfg = self.index_config();
        let dir = self
            .config
            .data_dir
            .as_ref()
            .map(|d| (nabedra_rt::fs::real(), d.join(id.to_string())));
        let (tx, rx) = oneshot::channel();
        let job = move |s: &mut CoreState, _: &nabedra_vector::runtime::Ctx<CoreState>| {
            let made = match dir {
                Some(dir) => {
                    TableIndex::recover(spec, cfg, dir).map(|(t, damage)| (t, damage.len()))
                }
                None => TableIndex::new(spec, cfg, None).map(|t| (t, 0)),
            };
            let out = made.map(|(t, _)| {
                let held = t
                    .ranges()
                    .into_iter()
                    .filter(|r| t.status(*r).is_ok_and(|s| s.damage.is_none()))
                    .collect::<Vec<_>>();
                let dropped = t.dropped_epoch();
                s.tables.insert(id, t);
                (held, dropped)
            });
            let _ = tx.send(out);
        };
        self.cores
            .submit(core, Class::Maintenance, 1, job)
            .map_err(|_| refused(ErrorCode::Overloaded, "the worker is overloaded"))?;
        let (held, dropped) = (rx.await)
            .map_err(|_| refused(ErrorCode::InternalError, "a core dropped the task"))?
            .map_err(|_| refused(ErrorCode::InternalError, "the table index cannot open"))?;
        if let Some(t) = self.tables().get_mut(&id) {
            t.dropped = dropped;
        }
        Ok(held)
    }
}
