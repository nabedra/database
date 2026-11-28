//! Owner: F. `Barrier` and `Close` interest on a data worker (contract-w2 2.3,
//! specs `SearchLatest` `LeaderGetsBarrier`/`AnswerBarrier`/`OldLeaderAnswers`/
//! `OldLeaderDrops`/`Reply`, `SearchRoute` `Barrier`).
//!
//! One RPC answers every listed range this worker leads, each through
//! `ParticipantHandle::search_barrier`, in the request's order. The worker's
//! search leader (`SearchLeader`, installed by the closer once the direct
//! executor runs) supplies Status, the Catalog and the close interest;
//! without it the call is refused as unavailable. Section 0 of the reply is
//! the `SearchReplyFrame`; the transport header is a `SearchPrologue` naming
//! its length.
use super::*;
use crate::oltp::{
    mvcc::store::{
        ParticipantHandle,
        search_leader::{Confirm, SearchBarrier, SearchLeader},
    },
    pool::{ByteClass, WorkerSharedResources},
};
use std::time::Duration;

/// RANGES-3 (the lease drift margin) is not reviewed: the barrier confirms
/// leadership with ReadIndex. Flip once the lead forwards the reviewed SHA.
pub(crate) const LEASE_WITH_MARGIN: bool = false;
/// Ranges per barrier or interest call.
pub(crate) const MAX_RANGES: usize = 256;
/// Column incarnations per range.
pub(crate) const MAX_COLUMNS: usize = 64;
const MAX_BODY_BYTES: u32 = 256 << 10;
const MAX_REPLY_BYTES: usize = 64 << 10;
const MAX_DEADLINE: Duration = Duration::from_secs(30);

pub(super) fn plan(
    _endpoint: &SearchRpcEndpoint,
    _session: &AuthenticatedSession,
    prologue: &SearchPrologue,
    default: ReceivePlan,
) -> Result<ReceivePlan, ProtocolError> {
    if prologue.vector_bytes != 0
        || prologue.body_bytes == 0
        || prologue.body_bytes > MAX_BODY_BYTES
    {
        return Err(invalid());
    }
    Ok(default)
}

pub(super) async fn handle(
    endpoint: &SearchRpcEndpoint,
    session: AuthenticatedSession,
    prologue: SearchPrologue,
    sections: ChargedSections,
) -> Result<ChargedReply, ProtocolError> {
    if sections.section(1).is_some() || sections.section(2).is_some() {
        return Err(invalid());
    }
    let body = sections.section(0).ok_or_else(invalid)?;
    let header = SearchHeader::decode(&prologue, body.as_slice())?;
    let leader = SearchLeader::of(session.local().worker_id).ok_or_else(unavailable)?;
    let resources = leader.resources().ok_or_else(unavailable)?;
    let wait = Duration::from_millis(u64::from(header.deadline_ms)).min(MAX_DEADLINE);
    let answer = match header.method {
        SearchMethod::Barrier(request) => SearchAnswer::Barrier(
            barrier(endpoint.group(), &leader, &resources, request, wait).await?,
        ),
        SearchMethod::Close(interest) => {
            SearchAnswer::Close(close(endpoint.group(), &leader, &resources, interest)?)
        }
        _ => return Err(invalid()),
    };
    reply(&resources, prologue.method, header.call, answer)
}

/// Answers each range in order. A range must be a Data group of the
/// endpoint's cluster and database (the role was checked against it) and of
/// the request's table.
pub(crate) async fn barrier(
    home: &GroupIdentity,
    leader: &SearchLeader,
    resources: &Arc<WorkerSharedResources>,
    request: BarrierRequest,
    wait: Duration,
) -> Result<BarrierReply, ProtocolError> {
    check(
        home,
        request.table_id,
        request.ranges.iter().map(|range| &range.group),
    )?;
    if request
        .ranges
        .iter()
        .any(|range| range.columns.is_empty() || range.columns.len() > MAX_COLUMNS)
    {
        return Err(invalid());
    }
    let deadline = nabedra_rt::time::now() + wait;
    let replicas = local(resources);
    let confirm = if LEASE_WITH_MARGIN {
        Confirm::Lease
    } else {
        Confirm::ReadIndex
    };
    let answers = request.ranges.iter().map(|range| {
        let handle = replicas
            .iter()
            .find(|handle| handle.identity() == &range.group);
        async move {
            let Some(handle) = handle else {
                return Ok(BarrierAnswer::NotLeader { hint: None });
            };
            let answer = handle
                .search_barrier(
                    range.routing_epoch,
                    &range.columns,
                    confirm,
                    leader.services(),
                    deadline,
                )
                .await?;
            Ok::<_, ProtocolError>(match answer {
                SearchBarrier::At(position) => BarrierAnswer::At(position),
                SearchBarrier::NotLeader { hint } => BarrierAnswer::NotLeader { hint },
                SearchBarrier::StaleRoute { routing_epoch } => {
                    BarrierAnswer::StaleRoute { routing_epoch }
                }
                SearchBarrier::SchemaChanged { epoch } => BarrierAnswer::SchemaChanged { epoch },
                SearchBarrier::Unavailable => BarrierAnswer::Unavailable,
            })
        }
    });
    let ranges = futures_util::future::join_all(answers)
        .await
        .into_iter()
        .collect::<Result<_, _>>()?;
    Ok(BarrierReply { ranges })
}

/// Records the interest on every listed range this worker leads, and answers
/// the floor its closer last applied there.
pub(crate) fn close(
    home: &GroupIdentity,
    leader: &SearchLeader,
    resources: &Arc<WorkerSharedResources>,
    interest: CloseInterest,
) -> Result<CloseInterestReply, ProtocolError> {
    check(
        home,
        interest.table_id,
        interest.ranges.iter().map(|(group, _)| group),
    )?;
    let now = nabedra_rt::time::unix_ms();
    let replicas = local(resources);
    let floors = interest
        .ranges
        .iter()
        .map(|(group, _)| {
            let leads = replicas.iter().any(|handle| {
                handle.identity() == group
                    && handle
                        .direct_clock()
                        .is_ok_and(|clock| clock.leader_token().is_some())
            });
            if !leads {
                return None;
            }
            leader.interest(group.group_id, interest.until_unix_ms, now);
            leader.floor(group.group_id)
        })
        .collect();
    Ok(CloseInterestReply { floors })
}

fn check<'a>(
    home: &GroupIdentity,
    table_id: Uuid,
    groups: impl ExactSizeIterator<Item = &'a GroupIdentity>,
) -> Result<(), ProtocolError> {
    if groups.len() == 0 || groups.len() > MAX_RANGES {
        return Err(invalid());
    }
    for group in groups {
        if group.cluster_id != home.cluster_id || group.database != home.database {
            return Err(unauthorized());
        }
        if !matches!(group.kind, GroupKind::Data { table_id: table, .. } if table == table_id) {
            return Err(invalid());
        }
    }
    Ok(())
}

fn local(resources: &Arc<WorkerSharedResources>) -> Vec<Arc<ParticipantHandle>> {
    crate::oltp_replication::service_rpc::direct::registered_replicas(resources)
}

fn reply(
    resources: &Arc<WorkerSharedResources>,
    method: MethodName,
    call: CallId,
    answer: SearchAnswer,
) -> Result<ChargedReply, ProtocolError> {
    let body = resources.encode_in(
        ByteClass::Progress,
        &SearchReplyFrame { call, answer },
        MAX_REPLY_BYTES,
    )?;
    let prologue = SearchPrologue {
        version: SEARCH_VERSION,
        method,
        body_bytes: u32::try_from(body.len()).map_err(|_| invalid())?,
        vector_bytes: 0,
    };
    let header = resources.encode_in(ByteClass::Progress, &prologue, MAX_PROLOGUE_BYTES)?;
    Ok(ChargedReply {
        header,
        sections: [Some(body), None, None],
    })
}

fn unavailable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "this worker does not serve search barriers yet",
        Outcome::NotApplied,
    )
}
