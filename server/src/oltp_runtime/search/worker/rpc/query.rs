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
use nabedra_rt::time::{self, Instant};

/// Calls search workers through their endpoint on the Control group.
pub(crate) struct SearchQueryClient {
    client: Arc<SearchClient>,
    control: GroupIdentity,
}

impl SearchQueryClient {
    pub(crate) fn new(client: Arc<SearchClient>, control: GroupIdentity) -> Self {
        Self { client, control }
    }

    pub(in crate::oltp_runtime) async fn request(
        &self,
        receiver: WorkerIdentity,
        method: SearchMethod,
        vectors: Bytes,
        max_reply_bytes: usize,
    ) -> Result<(SearchAnswer, Bytes), ProtocolError> {
        let request = request_header(self.client.next_call(), method);
        self.send(receiver, request, vectors, max_reply_bytes).await
    }

    pub(in crate::oltp_runtime) async fn request_until(
        &self,
        receiver: WorkerIdentity,
        method: SearchMethod,
        vectors: Bytes,
        max_reply_bytes: usize,
        deadline: Instant,
    ) -> Result<(SearchAnswer, Bytes), ProtocolError> {
        let mut request = request_header(self.client.next_call(), method);
        request.deadline_ms = remaining_ms(deadline).ok_or_else(deadline_elapsed)?;
        time::timeout_at(deadline, self.send(receiver, request, vectors, max_reply_bytes))
            .await
            .map_err(|_| deadline_elapsed())?
    }

    async fn send(
        &self,
        receiver: WorkerIdentity,
        request: SearchHeader,
        vectors: Bytes,
        max_reply_bytes: usize,
    ) -> Result<(SearchAnswer, Bytes), ProtocolError> {
        let name = request.method.name();
        let client = &self.client;
        round_trip(
            &client.shared,
            request,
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
                            if refusal.code == ErrorCode::Unauthorized
                                || (refusal.code == ErrorCode::ValidationError
                                    && name != MethodName::QueryEmbed) =>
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

fn remaining_ms(deadline: Instant) -> Option<u32> {
    let remaining = deadline.saturating_duration_since(time::now()).as_millis();
    (remaining != 0).then(|| u32::try_from(remaining).unwrap_or(u32::MAX))
}

fn deadline_elapsed() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::SearchUnavailable,
        "query embedding deadline elapsed",
        Outcome::NotApplied,
    )
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn vs12_query_embed_uses_the_time_left_on_the_query() {
    use time::Duration;
    let deadline = time::now() + Duration::from_millis(2000);
    time::sleep(Duration::from_millis(1750)).await;
    assert_eq!(remaining_ms(deadline), Some(250));
    time::sleep(Duration::from_millis(250)).await;
    assert_eq!(remaining_ms(deadline), None);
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
