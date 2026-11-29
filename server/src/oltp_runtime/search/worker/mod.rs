//! Owner: W. The `nabedra-db search worker --config search.toml` process (contract-w2 1.1 W):
//! enrollment, assignment polling, one feed client per range (own-AZ voter first, another on
//! `Behind` or lag), snapshot installs (drop then load, Q8), the barrier client with coalescing,
//! `SearchQuery` serving (2.4), close interest while it serves `snapshot` queries, ready reports and
//! heartbeats. Each table's [`TableIndex`] lives on one core of the per-core runtime (`Cores`); every
//! step on it is a task of that core, so a pin and the rankings of a query are one step (L16: the
//! index keeps one shared state).
//!
//! The feed and barrier clients are E's and F's RPCs over the worker transport ([`rpc`]); the
//! SearchQuery lane is [`endpoint`]. Control is a port (`search/ports.rs`) that J implements and
//! tests fake. This process adds one port of its own, [`Directory`], for what Control does not
//! offer yet: enrollment, the voters of a group with their zones (Q19) and the table descriptor
//! (its filter columns).
// `run` builds the process once J's Control client and directory land; until then only the
// integration tests start it, through `launch`.
#![allow(dead_code)]
mod assign;
mod barrier;
mod config;
mod convert;
mod endpoint;
mod feed;
mod rpc;
mod serve;
#[cfg(test)]
mod tests;

pub(crate) use assign::Enrollment;
pub(crate) use barrier::Barriers;
pub(crate) use config::Config;
pub(crate) use endpoint::QueryEndpoint;
pub(crate) use rpc::SearchClient;

use super::ports::{FeedClient, LeaderClient, SearchControl, SearchFuture, VoterAddr};
use crate::{
    oltp::{
        mvcc::{
            catalog::{CatalogSearchColumn, CatalogSearchKind},
            store::KeySpan,
            vector::VectorKind,
        },
        pool::WorkerSharedResources,
    },
    oltp_replication::{
        multiplex::{Purpose, ResidentGroup, WorkerClient},
        search_rpc::{Draining, RoleCheck, SearchReport},
        types::{ColumnId, GroupIdentity},
    },
    protocol::{ErrorCode, Outcome, ProtocolError, TableDescriptor},
};
use convert::Layout;
use nabedra_resources::memory::ByteArena;
use nabedra_vector::{
    runtime::{Class, Cores, Limits},
    types::{Error as IndexError, RangeId},
    worker::{ColumnSpec, TableIndex, TableSpec, WorkerConfig},
};
use std::{
    any::Any,
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError, Weak, atomic::AtomicU64},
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
    // The feed, barrier and query lanes are wired (`launch`); the process still needs J's
    // Control client, its peer directory for the transport and the worker's TLS enrollment.
    Err("the search worker needs Control's search client (J), which is not built yet")
}

/// What a running search worker holds: the worker and the binding of its query lane.
pub(crate) struct Running {
    pub worker: Arc<Worker>,
    /// The feed and barrier client, with its call counts.
    pub client: Arc<SearchClient>,
    _query: ResidentGroup,
}

impl Running {
    /// Stops the loops, every range's feed and the cores. The query lane stays bound until the
    /// transport closes its registry, and refuses meanwhile.
    pub(crate) fn shutdown(self) {
        self.worker.shutdown();
    }
}

/// Starts a search worker on a worker transport: E's and F's RPCs as the feed and barrier
/// clients, `control` and `directory` for J's parts, and the SearchQuery lane bound under the
/// cluster's Control identity in `query`, the transport's registry reservation of it (Q4).
pub(crate) fn launch(
    config: Config,
    transport: WorkerClient,
    shared: Arc<WorkerSharedResources>,
    query: ResidentGroup,
    roles: Arc<dyn RoleCheck>,
    control: Arc<dyn SearchControl>,
    directory: Arc<dyn Directory>,
) -> Result<Running, &'static str> {
    let client = SearchClient::new(transport, shared.clone(), nabedra_rt::ids::uuid_v4());
    let ports = Ports {
        feed: client.clone(),
        leader: client.clone(),
        control,
        directory,
    };
    let worker = Worker::start(config, ports, shared, Mutants::default())?;
    let identity = query.lease().identity().clone();
    query
        .bind(
            Purpose::SearchQuery,
            QueryEndpoint::new(worker.clone(), identity, roles),
        )
        .map_err(|_| "cannot bind the search query lane")?;
    worker.spawn_loops();
    Ok(Running {
        worker,
        client,
        _query: query,
    })
}

/// What Control does not offer through `SearchControl` yet (W's addition, for J).
pub(crate) trait Directory: Send + Sync {
    fn enroll<'a>(&'a self, member: Enrollment) -> SearchFuture<'a, ()>;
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
    pub shard: u32,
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
    pending_reports: BTreeMap<(u32, u64), Vec<SearchReport>>,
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
    report_id: AtomicU64,
    close_refused_batches: AtomicU64,
    pub barriers: Arc<Barriers>,
    pub cores: Cores<CoreState>,
    pub tables: Mutex<BTreeMap<Uuid, TableState>>,
    pub shared: Arc<WorkerSharedResources>,
    /// The SearchQuery lane's own reply arena, `config.reply_bytes` (see `serve::Worker::reply`).
    pub replies: Arc<ByteArena>,
    /// True once the worker shuts down: its loops end.
    pub stopped: watch::Sender<bool>,
    pub mutants: Mutants,
}

/// The lane's reply arena, charged to the worker's memory like the shared arenas.
fn reply_arena(
    shared: &Arc<WorkerSharedResources>,
    bytes: usize,
) -> Result<Arc<ByteArena>, &'static str> {
    let charge = shared
        .scheduler()
        .charge_memory(shared.scheduler_node_id(), bytes as u64)
        .map_err(|_| "the search worker's reply arena does not fit its memory")?;
    let arena = ByteArena::new(bytes, charge).map_err(|_| "cannot make the reply arena")?;
    let owner: Weak<dyn Any + Send + Sync> = Arc::downgrade(shared) as Weak<WorkerSharedResources>;
    arena.bind_owner(owner);
    Ok(arena)
}

fn refused(code: ErrorCode, message: &'static str) -> ProtocolError {
    ProtocolError::new(code, message, Outcome::NotApplied)
}

impl Worker {
    pub(crate) fn start(
        config: Config,
        ports: Ports,
        shared: Arc<WorkerSharedResources>,
        mutants: Mutants,
    ) -> Result<Arc<Worker>, &'static str> {
        let process = nabedra_rt::ids::uuid_v4();
        let replies = reply_arena(&shared, config.reply_bytes)?;
        let cores = Cores::start(config.cores, Limits::default(), config.pin_cores, |_| {
            CoreState::default()
        })
        .map_err(|_| "cannot start the search worker's cores")?;
        let barriers = Barriers::new(ports.leader.clone(), process, config.barrier_retry, mutants);
        Ok(Arc::new(Worker {
            config,
            ports,
            process,
            report_id: AtomicU64::new(0),
            close_refused_batches: AtomicU64::new(0),
            barriers,
            cores,
            tables: Mutex::new(BTreeMap::new()),
            shared,
            replies,
            stopped: watch::channel(false).0,
            mutants,
        }))
    }

    /// Ends the poll loop and every range's feed, and stops the cores: running core tasks
    /// finish, queued ones are dropped and later calls refused.
    pub(crate) fn shutdown(&self) {
        self.stopped.send_replace(true);
        for t in self.tables().values() {
            for r in t.ranges.values() {
                r.stop.send_replace(true);
            }
        }
        self.cores.stop();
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
    ///
    /// `columns` are the table's search columns as the Catalog names them. A checkpoint brings
    /// back exactly the columns named here whose identity it recorded (VS10); the others start
    /// empty and sync.
    pub(crate) async fn open_table(
        &self,
        descriptor: &TableDescriptor,
        columns: &[CatalogSearchColumn],
    ) -> Result<Vec<RangeId>, ProtocolError> {
        let id = descriptor.id;
        let mut layout = Layout::new(descriptor);
        let mut specs = Vec::new();
        for c in columns {
            let (spec, col) = match &c.kind {
                CatalogSearchKind::Vector(v) => {
                    let (seed, dim) = (convert::column_seed(id, c.id), v.dim as usize);
                    let spec = match v.kind {
                        VectorKind::Dense => ColumnSpec::Dense { id: c.id, dim, seed },
                        VectorKind::Sparse => ColumnSpec::Sparse { id: c.id },
                        VectorKind::Multi => ColumnSpec::Multi { id: c.id, dim, seed },
                    };
                    let col = convert::Column::Vector {
                        kind: v.kind,
                        dim: v.dim,
                    };
                    (spec, col)
                }
                CatalogSearchKind::FullText { column, language } => (
                    ColumnSpec::Text {
                        id: c.id,
                        language: language.as_str().to_owned(),
                    },
                    convert::Column::Text {
                        column: column.as_str().to_owned(),
                        language: language.as_str().to_owned(),
                    },
                ),
            };
            specs.push(spec);
            layout.columns.insert(c.id, col);
        }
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
                    pending_reports: BTreeMap::new(),
                    dropped: 0,
                    core,
                },
            );
        }
        let spec = TableSpec {
            table_id: id.as_u128(),
            filter_columns: layout.filters.clone(),
            partition_by: None,
            columns: specs,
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
