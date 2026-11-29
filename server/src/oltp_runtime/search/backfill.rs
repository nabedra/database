//! Paces replication of embedding backfill on the current Data leaders.
use super::DirectExecutor;
use crate::{
    oltp::{
        mvcc::store::{
            ParticipantCommand, ParticipantHandle, ParticipantReply, search::SearchReply,
        },
        pool::{ByteClass, WorkerSharedResources},
    },
    oltp_replication::{
        authority::timestamp::DirectTimestampClient, owned::OwnedCommand,
        service_rpc::direct::registered_replicas,
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use nabedra_rt::time::{self, Duration};
use std::sync::Arc;
use tokio::sync::watch;

const CADENCE: Duration = Duration::from_millis(25);
const IDLE: Duration = Duration::from_secs(1);
const RANGES_PER_TICK: usize = 8;
const STEP_TIMEOUT: Duration = Duration::from_secs(2);

pub(super) struct Running {
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Running {
    pub(super) async fn stop(mut self) {
        self.stop.send_replace(true);
        let _ = (&mut self.task).await;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

pub(super) fn spawn(
    resources: &Arc<WorkerSharedResources>,
    executor: &Arc<DirectExecutor>,
) -> Running {
    let resources = Arc::downgrade(resources);
    let executor = Arc::downgrade(executor);
    let (stop, mut shutdown) = watch::channel(false);
    let task = nabedra_rt::task::spawn(async move {
        let mut after = None;
        let mut delay = CADENCE;
        loop {
            tokio::select! {
                _ = shutdown.changed() => break,
                () = time::sleep(delay) => {}
            }
            let (Some(resources), Some(executor)) = (resources.upgrade(), executor.upgrade())
            else {
                break;
            };
            let Some(timestamps) = executor.embedding_backfill_timestamps() else {
                delay = IDLE;
                continue;
            };
            let mut replicas = registered_replicas(&resources);
            replicas.retain(|handle| {
                let (leader, me) = handle.direct_leadership();
                me.is_some() && leader == me
            });
            replicas.sort_unstable_by_key(|handle| handle.identity().group_id);
            let start = replicas.partition_point(|handle| {
                after.is_some_and(|after| handle.identity().group_id <= after)
            });
            delay = if replicas.len() > RANGES_PER_TICK {
                CADENCE
            } else {
                IDLE
            };
            for handle in replicas
                .iter()
                .skip(start)
                .chain(&replicas[..start])
                .take(RANGES_PER_TICK)
            {
                if *shutdown.borrow() {
                    return;
                }
                after = Some(handle.identity().group_id);
                match step(handle, timestamps).await {
                    Ok(true) => {
                        delay = CADENCE;
                        break;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::debug!(?error.code, group=?after, "embedding backfill interrupted")
                    }
                }
            }
        }
    });
    Running { stop, task }
}

/// Register the timestamp for point-in-time reads. The rewrite leaves latest
/// row values unchanged, so latest reads do not need to wait for its keys.
/// Other writes still compare their expected head at apply.
async fn step(
    handle: &ParticipantHandle,
    timestamps: &DirectTimestampClient,
) -> Result<bool, ProtocolError> {
    let clock = handle.direct_clock()?;
    let Some(token) = clock.leader_token() else {
        return Ok(false);
    };
    let deadline = time::now() + STEP_TIMEOUT;
    let prepare = async {
        let Some(target) = handle.backfill_target().await? else {
            return Ok::<_, ProtocolError>(None);
        };
        let commit_ts = timestamps.commit_ts().await?;
        let command = OwnedCommand::new_owned(
            ParticipantCommand::Backfill(target.at(commit_ts)),
            handle.resources(),
            ByteClass::Data,
        )?;
        Ok(Some((commit_ts, command)))
    };
    let Some((commit_ts, command)) =
        time::timeout_at(deadline, prepare).await.map_err(|_| {
            ProtocolError::new(
                ErrorCode::StorageUnavailable,
                "embedding backfill preparation deadline expired",
                Outcome::NotApplied,
            )
        })??
    else {
        return Ok(false);
    };
    if clock
        .register_pending(token, commit_ts, Vec::new())
        .is_err()
    {
        return Ok(false);
    }
    match time::timeout_at(deadline, handle.propose(command)).await {
        Ok(Ok(applied)) => Ok(matches!(
            applied.reply,
            ParticipantReply::Search(SearchReply::Backfilled { .. })
        )),
        Ok(Err(error)) => {
            if error.outcome == Outcome::NotApplied {
                clock.settle(commit_ts);
            }
            Err(error)
        }
        Err(_) => Err(ProtocolError::new(
            ErrorCode::OutcomeUnknown,
            "embedding backfill proposal deadline expired",
            Outcome::Unknown,
        )),
    }
}
