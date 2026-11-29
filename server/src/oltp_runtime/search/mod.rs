//! Vector search processes and leader tasks (`plans/oltp-vector.md`, contract
//! `w3/contract-w2.md`). Owners: this file, `ports.rs` and `testkit.rs` are the
//! skeleton's (S); `worker/**` is W's, `embedder/**`, `embed_leader.rs` and
//! `query_embed.rs` are K's, `closer.rs` is F's, `admin.rs` is J's. Every
//! module is declared here already, so no owner edits this file.
//!
//! The `nabedra-db search ...` commands dispatch through [`run`].
pub mod admin;
mod backfill;
mod closer;
mod collector;
pub(super) mod connection;
pub(crate) use closer::{LeaderPorts, LeaderStatus};
pub(crate) use collector::stats as collection_stats;
pub(crate) mod embed_leader;
pub mod embedder;
pub(crate) mod ports;
pub(crate) mod query_embed;
#[cfg(test)]
pub(crate) mod testkit;
pub mod worker;

use super::{direct::DirectExecutor, worker_runtime::direct_capability::DirectLeaderServices};
use crate::cli::SearchCommand;
use std::sync::Arc;

/// The answer of a search command that its owner has not built yet.
pub(crate) const NOT_BUILT: &str = "this search command is not built yet";

/// Runs one `nabedra-db search` command.
pub async fn run(command: SearchCommand) -> Result<(), &'static str> {
    match command {
        SearchCommand::Worker(options) => worker::run(options).await,
        SearchCommand::Embedder(options) => embedder::run_command(options).await,
        SearchCommand::RetryEmbeddings(options) => embedder::retry_command(options).await,
        SearchCommand::Status(options) => admin::status(options).await,
        SearchCommand::Enroll(options) => admin::enroll(options).await,
        SearchCommand::Assign(options) => admin::assign(options).await,
        SearchCommand::Model(options) => admin::model(options).await,
    }
}

/// Called once a data worker's direct executor is installed (after
/// `data.direct.v1` is active): starts the search tasks of a range leader, the
/// closer (F) and the embedding lease state (K). Each task checks
/// `data.vector.v1` and leadership itself. `ports` carries the clients the
/// barrier and the closer read; `None` leaves both off on this worker. The
/// tasks run while the caller keeps the result, next to the executor.
pub(crate) fn spawn_leader_tasks(
    services: &DirectLeaderServices,
    executor: &Arc<DirectExecutor>,
    ports: Option<LeaderPorts>,
) -> LeaderTasks {
    let collector = ports.as_ref().map(|ports| {
        collector::spawn(
            &services.shared,
            ports.timestamps.clone(),
            ports.retention.clone(),
        )
    });
    let closer = closer::spawn(services, ports);
    embed_leader::spawn(services, executor);
    LeaderTasks {
        _closer: closer,
        _collector: collector,
        backfill: Some(backfill::spawn(&services.shared, executor)),
    }
}

/// The running search leader tasks of one data worker.
pub(crate) struct LeaderTasks {
    _closer: Option<closer::Running>,
    _collector: Option<collector::Running>,
    backfill: Option<backfill::Running>,
}

impl LeaderTasks {
    pub(crate) async fn stop(self) {
        if let Some(backfill) = self.backfill {
            backfill.stop().await;
        }
        if let Some(collector) = self._collector {
            collector.stop().await;
        }
        if let Some(closer) = self._closer {
            closer.stop().await;
        }
    }
}
