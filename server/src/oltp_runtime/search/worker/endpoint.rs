//! The SearchQuery lane (21) of a search worker (contract-w2 2.1, 2.4): `Query`, `Stats`, `Floors`
//! and `Ping`, bound under the cluster's Control identity (Q4). Preflight checks the session, the
//! prologue, the lane and the caller's role before any payload is read; an `Api` caller only for
//! this worker's database. Each reply is charged to the lane's own arena by its encoded size and
//! keeps that charge until the transport has written it or its write deadline ends it, so a slow
//! peer holds only its own reply (`serve::Worker::reply`).
use super::{Worker, serve::query_deadline};
use crate::oltp_replication::{
    multiplex::{
        AuthenticatedSession, ChargedReply, ChargedSections, Endpoint, EndpointFuture, Purpose,
        ReceivePlan, TrafficClass,
    },
    search_rpc::{
        CallerRole, MAX_PROLOGUE_BYTES, MethodName, RoleCheck, SEARCH_VERSION, SearchAnswer,
        SearchHeader, SearchMethod, SearchPrologue,
    },
    types::GroupIdentity,
};
use crate::protocol::{ErrorCode, Outcome, ProtocolError};
use bytes::Bytes;
use std::sync::Arc;

/// Section 0 of a query: its header and body. The probe vectors travel in section 1.
pub(crate) const MAX_QUERY_BODY: u32 = 1 << 20;

fn unauthorized() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::Unauthorized,
        "search caller or lane not authorized",
        Outcome::NotApplied,
    )
}
fn invalid() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::ValidationError,
        "invalid search request",
        Outcome::NotApplied,
    )
}

/// The query endpoint of one search worker.
pub(crate) struct QueryEndpoint {
    worker: Arc<Worker>,
    /// The cluster's Control group: the identity the lane is bound under.
    control: GroupIdentity,
    roles: Arc<dyn RoleCheck>,
}

impl QueryEndpoint {
    pub(crate) fn new(
        worker: Arc<Worker>,
        control: GroupIdentity,
        roles: Arc<dyn RoleCheck>,
    ) -> Arc<Self> {
        Arc::new(Self {
            worker,
            control,
            roles,
        })
    }

    /// The checks every call passes before its payload is read.
    fn admit(
        &self,
        session: &AuthenticatedSession,
        header: &[u8],
    ) -> Result<SearchPrologue, ProtocolError> {
        if session.recovery_only()
            || session.purpose() != Purpose::SearchQuery
            || session.group() != &self.control
        {
            return Err(unauthorized());
        }
        crate::protocol::json_input(header, MAX_PROLOGUE_BYTES).map_err(|_| invalid())?;
        let prologue: SearchPrologue = serde_json::from_slice(header).map_err(|_| invalid())?;
        if prologue.version != SEARCH_VERSION {
            return Err(invalid());
        }
        let permitted = match self.roles.role(&session.remote()) {
            Some(CallerRole::Api(db)) if db.as_str() != self.worker.config.database => false,
            Some(role) => role.permits(&self.control, Purpose::SearchQuery, prologue.method),
            None => false,
        };
        if !permitted || prologue.method == MethodName::QueryEmbed {
            return Err(unauthorized());
        }
        if prologue.body_bytes > MAX_QUERY_BODY
            || (prologue.method != MethodName::Query && prologue.vector_bytes != 0)
        {
            return Err(invalid());
        }
        Ok(prologue)
    }
}

impl Endpoint for QueryEndpoint {
    fn preflight<'a>(
        &'a self,
        session: &'a AuthenticatedSession,
        header: &'a [u8],
    ) -> EndpointFuture<'a, ReceivePlan> {
        Box::pin(async move {
            let prologue = self.admit(session, header)?;
            Ok(ReceivePlan {
                class: TrafficClass::SearchQuery,
                section_lengths: [
                    u64::from(prologue.body_bytes),
                    u64::from(prologue.vector_bytes),
                    0,
                ],
                decode_budget_bytes: (prologue.body_bytes as usize).saturating_mul(4),
            })
        })
    }

    fn handle<'a>(
        &'a self,
        session: AuthenticatedSession,
        header: crate::oltp::pool::ChargedBytes,
        sections: ChargedSections,
    ) -> EndpointFuture<'a, ChargedReply> {
        Box::pin(async move {
            let start = nabedra_rt::time::now();
            let prologue = self.admit(&session, header.as_slice())?;
            let body = sections.section(0).ok_or_else(invalid)?;
            let request = SearchHeader::decode(&prologue, body.as_slice())?;
            let vectors = sections.section(1).map_or(&[][..], |b| b.as_slice());
            if vectors.len() != prologue.vector_bytes as usize {
                return Err(invalid());
            }
            let ms = match &request.method {
                SearchMethod::Query(req) => request.deadline_ms.min(req.budget.deadline_ms),
                _ => request.deadline_ms,
            };
            let deadline = query_deadline(start, ms);
            let worker = &self.worker;
            let call = request.call;
            let (answer, out) = match request.method {
                SearchMethod::Query(req) => {
                    let (reply, out) = worker.query_until(req, vectors, deadline).await?;
                    (SearchAnswer::Query(reply), out)
                }
                SearchMethod::Stats(req) => (SearchAnswer::Stats(worker.stats(req).await?), Bytes::new()),
                SearchMethod::Floors(req) => {
                    (SearchAnswer::Floors(worker.floors(req).await?), Bytes::new())
                }
                SearchMethod::Ping => (SearchAnswer::Ping, Bytes::new()),
                _ => return Err(invalid()),
            };
            drop(sections);
            let reply = worker
                .reply(prologue.method, call, answer, out, deadline)
                .await?;
            Ok(reply.into_charged())
        })
    }
}
