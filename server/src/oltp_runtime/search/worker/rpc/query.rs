use super::*;
use crate::{
    oltp_replication::{
        multiplex::RequestError,
        search_rpc::{
            FloorsReply, FloorsRequest, QueryReply, QueryRequest, StatsReply, StatsRequest,
        },
        types::{GroupIdentity, WorkerIdentity},
    },
    oltp_runtime::search::ports::{SearchEndpoint, WorkerClient},
};

/// Calls search workers through their endpoint on the Control group.
pub(crate) struct SearchQueryClient {
    client: Arc<SearchClient>,
    control: GroupIdentity,
}

impl SearchQueryClient {
    pub(crate) fn new(client: Arc<SearchClient>, control: GroupIdentity) -> Self {
        Self { client, control }
    }

    pub(in crate::oltp_runtime::search) async fn request(
        &self,
        receiver: WorkerIdentity,
        method: SearchMethod,
        vectors: Bytes,
        max_reply_bytes: usize,
    ) -> Result<(SearchAnswer, Bytes), ProtocolError> {
        let name = method.name();
        let client = &self.client;
        round_trip(
            &client.shared,
            client.next_call(),
            method,
            vectors,
            async |purpose, header, sections| {
                let reply = client
                    .transport
                    .request_bounded(
                        &self.control,
                        receiver,
                        purpose,
                        header,
                        sections,
                        PROLOGUE_DECODE_BYTES,
                        max_reply_bytes.min(super::super::MAX_REPLY_BYTES),
                    )
                    .await
                    .map_err(|error| match error {
                        RequestError::Protocol(refusal)
                            if matches!(
                                refusal.code,
                                ErrorCode::ValidationError | ErrorCode::Unauthorized
                            ) =>
                        {
                            stale_receiver()
                        }
                        error => ProtocolError::from(error),
                    })?;
                if reply.remote_identity() != receiver
                    || reply.group() != &self.control
                    || reply.purpose() != purpose
                    || reply.sections[2].is_some()
                {
                    return Err(stale_receiver());
                }
                client.frame(reply, name)
            },
        )
        .await
    }

    fn receiver(worker: &SearchEndpoint) -> Result<WorkerIdentity, ProtocolError> {
        if worker.worker_id != worker.enrollment.worker_id {
            return Err(mismatch());
        }
        Ok(WorkerIdentity::from(&worker.enrollment))
    }
}

fn stale_receiver() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::SearchUnavailable,
        "search receiver enrollment or route changed",
        Outcome::NotApplied,
    )
}

impl WorkerClient for SearchQueryClient {
    fn query<'a>(
        &'a self,
        worker: &'a SearchEndpoint,
        req: QueryRequest,
        vectors: Bytes,
        max_reply_bytes: usize,
    ) -> SearchFuture<'a, (QueryReply, Bytes)> {
        Box::pin(async move {
            match self
                .request(
                    Self::receiver(worker)?,
                    SearchMethod::Query(req),
                    vectors,
                    max_reply_bytes,
                )
                .await?
            {
                (SearchAnswer::Query(reply), vectors) => Ok((reply, vectors)),
                _ => Err(mismatch()),
            }
        })
    }

    fn stats<'a>(
        &'a self,
        worker: &'a SearchEndpoint,
        req: StatsRequest,
    ) -> SearchFuture<'a, StatsReply> {
        Box::pin(async move {
            match self
                .request(
                    Self::receiver(worker)?,
                    SearchMethod::Stats(req),
                    Bytes::new(),
                    super::super::MAX_REPLY_BYTES,
                )
                .await?
            {
                (SearchAnswer::Stats(reply), vectors) if vectors.is_empty() => Ok(reply),
                _ => Err(mismatch()),
            }
        })
    }

    fn floors<'a>(
        &'a self,
        worker: &'a SearchEndpoint,
        req: FloorsRequest,
    ) -> SearchFuture<'a, FloorsReply> {
        Box::pin(async move {
            match self
                .request(
                    Self::receiver(worker)?,
                    SearchMethod::Floors(req),
                    Bytes::new(),
                    super::super::MAX_REPLY_BYTES,
                )
                .await?
            {
                (SearchAnswer::Floors(reply), vectors) if vectors.is_empty() => Ok(reply),
                _ => Err(mismatch()),
            }
        })
    }
}
