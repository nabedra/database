//! Shared client of the SearchFeed and SearchEmbed lanes. A call carries a
//! prologue, a SearchHeader in section 0 and any vector bytes in section 1.
//! Its reply must match the worker, group, lane, method and CallId.
use super::super::{
    embedder::FailedPage,
    ports::{EmbedLeaderClient, FeedClient, LeaderClient, SearchFuture, VoterAddr},
};
use crate::{
    oltp::{
        mvcc::MvccKey,
        pool::{ByteClass, ChargedBytes, WorkerSharedResources},
    },
    oltp_replication::{
        multiplex::{Purpose, ReceivedReply, RequestTarget, WorkerClient},
        search_rpc::{
            BarrierReply, BarrierRequest, CallId, CloseInterest, CloseInterestReply,
            EmbedCountsRequest, EmbedRangeRequest, FailReply, FailRequest, FailedPageRequest,
            LeaseReply, LeaseRequest, MAX_LEADER_RANGES, MAX_PROLOGUE_BYTES, MethodName,
            RequeueReply, RequeueRequest, SEARCH_VERSION, SearchAnswer, SearchHeader, SearchMethod,
            SearchPrologue, SearchReplyFrame, SetReply, SetRequest, SnapshotClose, SnapshotOpen,
            SnapshotOpenReply, SnapshotPageReply, SnapshotPageRequest, TailReply, TailRequest,
            embed::EmbedCounts,
        },
        types::ColumnId,
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use bytes::Bytes;
use nabedra_resources::memory::ScratchLease;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use uuid::Uuid;

mod query;
pub(crate) use query::SearchQueryClient;

/// Section 0 of a SearchFeed request: the header and a small body.
const MAX_REQUEST_BYTES: usize = 16 << 10;
/// An embedding call can name a key that fills most of a search row.
const MAX_EMBED_REQUEST_BYTES: usize = 2 << 20;
const MAX_EMBED_VECTOR_BYTES: usize = (crate::protocol::MAX_VECTOR_DIM as usize) * 4;
/// What every call tells the voter it waits; the transport's own deadline ends it.
const DEADLINE_MS: u32 = 10_000;
/// The decode budget of a reply prologue (`json_decode_budget` of a few fields: 2 per byte, 256
/// per token, 4 KiB); the frame gets its own budget from its bytes.
const PROLOGUE_DECODE_BYTES: usize = 16 << 10;

fn invalid(message: &'static str) -> ProtocolError {
    ProtocolError::new(ErrorCode::ValidationError, message, Outcome::NotApplied)
}

fn request_header(call: CallId, method: SearchMethod) -> SearchHeader {
    SearchHeader {
        version: SEARCH_VERSION,
        call,
        deadline_ms: DEADLINE_MS,
        method,
    }
}

pub(super) struct RequestBatch<'a, T> {
    pub ranges: &'a [T],
    pub fits: bool,
}

pub(super) fn request_batches<T: Serialize>(
    ranges: &[T],
    empty: SearchMethod,
    split_refused: bool,
) -> Vec<RequestBatch<'_, T>> {
    // The empty header includes both array brackets. The real JSON for each
    // range and the separating commas account for every remaining byte.
    // Reserve the widest encoded CallId so any retry can use this batch.
    let call = CallId {
        process: Uuid::nil(),
        seq: u64::MAX,
    };
    let measure =
        |header: &SearchHeader| serde_json::to_vec(header).map_or(usize::MAX, |b| b.len());
    let base = measure(&request_header(call, empty));
    let max_ranges = if split_refused {
        MAX_LEADER_RANGES.min(ranges.len().div_ceil(2))
    } else {
        MAX_LEADER_RANGES
    };
    let mut batches = Vec::new();
    let mut first = 0;
    let mut bytes = base;
    for (index, range) in ranges.iter().enumerate() {
        let range_bytes = serde_json::to_vec(range).map_or(usize::MAX, |b| b.len());
        if index - first == max_ranges
            || index > first
                && bytes.saturating_add(1).saturating_add(range_bytes) > MAX_REQUEST_BYTES
        {
            batches.push(RequestBatch {
                ranges: &ranges[first..index],
                fits: bytes <= MAX_REQUEST_BYTES,
            });
            first = index;
            bytes = base;
        }
        bytes = bytes
            .saturating_add(usize::from(index > first))
            .saturating_add(range_bytes);
    }
    if first < ranges.len() {
        batches.push(RequestBatch {
            ranges: &ranges[first..],
            fits: bytes <= MAX_REQUEST_BYTES,
        });
    }
    batches
}

pub(super) fn range_too_large() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::LimitExceeded,
        "search range exceeds the request bound",
        Outcome::NotApplied,
    )
}

pub(super) fn record_batch_refusal(
    counter: &AtomicU64,
    method: MethodName,
    node: &VoterAddr,
    table: Uuid,
    ranges: usize,
    error: &ProtocolError,
) {
    let refused_total = counter.fetch_add(1, Ordering::Relaxed) + 1;
    tracing::warn!(
        ?method, worker = %node.worker.worker_id, %table, ranges, refused_total,
        code = ?error.code, message = %error.message, "search leader batch refused"
    );
}

/// The feed consumes a page and its section together, even for a page with no vector bytes.
struct FeedSection {
    vectors: Option<ChargedBytes>,
    _frame: Arc<ScratchLease>,
}

impl AsRef<[u8]> for FeedSection {
    fn as_ref(&self) -> &[u8] {
        self.vectors
            .as_ref()
            .map_or(&[][..], ChargedBytes::as_slice)
    }
}

/// The feed, barrier and embedding RPC client.
pub(crate) struct SearchClient {
    transport: WorkerClient,
    shared: Arc<WorkerSharedResources>,
    process: Uuid,
    seq: AtomicU64,
    /// Calls sent, per method (`MethodName::ALL` order), for stats and tests.
    sent: [AtomicU64; MethodName::ALL.len()],
}

impl SearchClient {
    pub(crate) fn new(
        transport: WorkerClient,
        shared: Arc<WorkerSharedResources>,
        process: Uuid,
    ) -> Arc<Self> {
        Arc::new(Self {
            transport,
            shared,
            process,
            seq: AtomicU64::new(0),
            sent: std::array::from_fn(|_| AtomicU64::new(0)),
        })
    }

    pub(crate) fn resources(&self) -> &Arc<WorkerSharedResources> {
        &self.shared
    }

    /// Calls of `method` sent so far.
    pub(crate) fn sent(&self, method: MethodName) -> u64 {
        MethodName::ALL
            .iter()
            .position(|m| *m == method)
            .map_or(0, |i| self.sent[i].load(Ordering::Relaxed))
    }

    fn next_call(&self) -> CallId {
        CallId {
            process: self.process,
            seq: self.seq.fetch_add(1, Ordering::Relaxed) + 1,
        }
    }

    /// One call to `voter`: the answer and the reply's vector section.
    async fn call(
        &self,
        voter: &VoterAddr,
        call: CallId,
        method: SearchMethod,
        vector: Bytes,
    ) -> Result<(SearchAnswer, Bytes), ProtocolError> {
        let name = method.name();
        if let Some(i) = MethodName::ALL.iter().position(|m| *m == name) {
            self.sent[i].fetch_add(1, Ordering::Relaxed);
        }
        round_trip(
            &self.shared,
            request_header(call, method),
            vector,
            async |purpose, header, sections| {
                let target = voter.worker.worker_id;
                let reply = self
                    .transport
                    .request_classified(
                        &voter.group,
                        RequestTarget::WorkerId(target),
                        purpose,
                        header,
                        sections,
                        PROLOGUE_DECODE_BYTES,
                    )
                    .await
                    .map_err(ProtocolError::from)?;
                if reply.remote_identity().worker_id != target
                    || reply.group() != &voter.group
                    || reply.purpose() != purpose
                    || reply.sections[2].is_some()
                {
                    return Err(unmatched_reply(
                        name,
                        "a search reply from another lane or worker",
                    ));
                }
                self.frame(reply, name)
                    .map_err(|error| unsettled_reply(name, error))
            },
        )
        .await
    }

    /// Checks the reply's prologue against its sections and decodes the frame.
    fn frame(
        &self,
        reply: ReceivedReply,
        name: MethodName,
    ) -> Result<(SearchReplyFrame, Bytes), ProtocolError> {
        let prologue = *reply.decode_header::<SearchPrologue>()?;
        let body = reply.sections[0].as_ref().map_or(0, |b| b.len());
        let vectors = reply.sections[1].as_ref().map_or(0, |b| b.len());
        if prologue.version != SEARCH_VERSION
            || prologue.method != name
            || prologue.body_bytes as usize != body
            || prologue.vector_bytes as usize != vectors
        {
            return Err(invalid("a search reply that does not match its prologue"));
        }
        let frame_bytes = reply.sections[0]
            .clone()
            .ok_or_else(|| invalid("a search reply without a frame"))?;
        let budget = nabedra_resources::decode_budget::json_decode_budget(frame_bytes.as_slice())?;
        let reply = reply.reserve_decode(&self.shared, budget)?;
        let frame: SearchReplyFrame = serde_json::from_slice(frame_bytes.as_slice())
            .map_err(|_| invalid("invalid search reply frame"))?;
        let section = Bytes::from_owner(FeedSection {
            vectors: reply.sections[1].clone(),
            _frame: reply.scratch_lease(),
        });
        Ok((frame, section))
    }

    pub(crate) async fn routes(
        &self,
        voter: &VoterAddr,
        request: crate::oltp_replication::search_rpc::RoutesRequest,
    ) -> Result<crate::oltp_replication::search_rpc::RoutesReply, ProtocolError> {
        match self.ask(voter, SearchMethod::Routes(request)).await? {
            (SearchAnswer::Routes(routes), vectors) if vectors.is_empty() => Ok(routes),
            _ => Err(mismatch()),
        }
    }

    async fn ask(
        &self,
        voter: &VoterAddr,
        method: SearchMethod,
    ) -> Result<(SearchAnswer, Bytes), ProtocolError> {
        self.call(voter, self.next_call(), method, Bytes::new())
            .await
    }

    pub(crate) async fn requeue(
        &self,
        voter: &VoterAddr,
        req: RequeueRequest,
    ) -> Result<RequeueReply, ProtocolError> {
        match self.ask(voter, SearchMethod::Requeue(req)).await? {
            (SearchAnswer::Requeue(reply), _) => Ok(reply),
            _ => Err(unsettled_reply(MethodName::Requeue, mismatch())),
        }
    }

    pub(in crate::oltp_runtime::search) async fn locate_embed_leader(
        &self,
        voter: &VoterAddr,
        routing_epoch: u64,
    ) -> Result<Option<u64>, ProtocolError> {
        let request = EmbedRangeRequest {
            group: voter.group.clone(),
            routing_epoch,
        };
        match self.ask(voter, SearchMethod::LocateEmbedLeader(request)).await? {
            (SearchAnswer::LocateEmbedLeader(term), _) => Ok(term),
            _ => Err(mismatch()),
        }
    }

    pub(crate) async fn embed_leader(
        &self,
        voter: &VoterAddr,
        routing_epoch: u64,
    ) -> Result<bool, ProtocolError> {
        let request = EmbedRangeRequest {
            group: voter.group.clone(),
            routing_epoch,
        };
        match self.ask(voter, SearchMethod::EmbedLeader(request)).await? {
            (SearchAnswer::EmbedLeader(is_leader), _) => Ok(is_leader),
            _ => Err(mismatch()),
        }
    }

    pub(crate) async fn embed_counts(
        &self,
        voter: &VoterAddr,
        routing_epoch: u64,
        columns: &[ColumnId],
    ) -> Result<BTreeMap<ColumnId, EmbedCounts>, ProtocolError> {
        let request = EmbedCountsRequest {
            range: EmbedRangeRequest {
                group: voter.group.clone(),
                routing_epoch,
            },
            columns: columns.to_vec(),
        };
        match self.ask(voter, SearchMethod::EmbedCounts(request)).await? {
            (SearchAnswer::EmbedCounts(counts), _) => Ok(counts),
            _ => Err(mismatch()),
        }
    }

    pub(crate) async fn failed_page(
        &self,
        voter: &VoterAddr,
        routing_epoch: u64,
        after: Option<(MvccKey, ColumnId)>,
    ) -> Result<FailedPage, ProtocolError> {
        let request = FailedPageRequest {
            range: EmbedRangeRequest {
                group: voter.group.clone(),
                routing_epoch,
            },
            after,
        };
        let (SearchAnswer::FailedPage(page), _) =
            self.ask(voter, SearchMethod::FailedPage(request)).await?
        else {
            return Err(mismatch());
        };
        let next = page.next.resolve(&page.requests)?;
        Ok(FailedPage {
            requests: page.requests,
            next,
        })
    }
}

type RequestSections = [Option<ChargedBytes>; 3];

async fn round_trip(
    shared: &WorkerSharedResources,
    request: SearchHeader,
    vector: Bytes,
    send: impl AsyncFnOnce(
        Purpose,
        ChargedBytes,
        RequestSections,
    ) -> Result<(SearchReplyFrame, Bytes), ProtocolError>,
) -> Result<(SearchAnswer, Bytes), ProtocolError> {
    let call = request.call;
    let name = request.method.name();
    let purpose = name.purpose();
    let (body_limit, vector_limit) = match purpose {
        Purpose::SearchEmbed => (MAX_EMBED_REQUEST_BYTES, MAX_EMBED_VECTOR_BYTES),
        Purpose::SearchQuery => (super::endpoint::MAX_QUERY_BODY as usize, super::MAX_REPLY_BYTES),
        _ => (MAX_REQUEST_BYTES, 0),
    };
    if vector.len() > vector_limit {
        return Err(match purpose {
            Purpose::SearchEmbed => invalid("embedding vector is too large"),
            _ => range_too_large(),
        });
    }
    let vector_bytes = u32::try_from(vector.len()).map_err(|_| invalid("request too large"))?;
    let vector = if vector.is_empty() {
        None
    } else {
        Some(shared.copy_bytes_in(ByteClass::Data, &vector)?)
    };
    let body = shared.encode_in(ByteClass::Data, &request, body_limit)?;
    let prologue = shared.encode_in(
        ByteClass::Progress,
        &SearchPrologue {
            version: SEARCH_VERSION,
            method: name,
            body_bytes: u32::try_from(body.len()).map_err(|_| invalid("request too large"))?,
            vector_bytes,
        },
        MAX_PROLOGUE_BYTES,
    )?;
    let (frame, section) = send(purpose, prologue, [Some(body), vector, None]).await?;
    if frame.call != call {
        return Err(unmatched_reply(name, "a search reply to another call"));
    }
    if purpose == Purpose::SearchEmbed && !section.is_empty() {
        return Err(unmatched_reply(
            name,
            "unexpected vector bytes in a search embedding reply",
        ));
    }
    Ok((frame.answer, section))
}

fn unmatched_reply(method: MethodName, message: &'static str) -> ProtocolError {
    unsettled_reply(method, invalid(message))
}

fn unsettled_reply(method: MethodName, mut error: ProtocolError) -> ProtocolError {
    if matches!(
        method,
        MethodName::EmbedSet | MethodName::EmbedFail | MethodName::Requeue
    ) {
        // A malformed or miscorrelated reply says nothing about the submitted write.
        error.outcome = Outcome::Unknown;
    }
    error
}
fn mismatch() -> ProtocolError {
    invalid("a search reply of another method")
}

impl FeedClient for SearchClient {
    fn tail<'a>(
        &'a self,
        voter: &'a VoterAddr,
        req: TailRequest,
    ) -> SearchFuture<'a, (TailReply, Bytes)> {
        Box::pin(async move {
            match self.ask(voter, SearchMethod::Tail(req)).await? {
                (SearchAnswer::Tail(reply), section) => Ok((reply, section)),
                _ => Err(mismatch()),
            }
        })
    }
    fn snapshot_open<'a>(
        &'a self,
        voter: &'a VoterAddr,
        req: SnapshotOpen,
    ) -> SearchFuture<'a, SnapshotOpenReply> {
        Box::pin(async move {
            match self.ask(voter, SearchMethod::SnapshotOpen(req)).await? {
                (SearchAnswer::SnapshotOpen(reply), _) => Ok(reply),
                _ => Err(mismatch()),
            }
        })
    }
    fn snapshot_page<'a>(
        &'a self,
        voter: &'a VoterAddr,
        req: SnapshotPageRequest,
    ) -> SearchFuture<'a, (SnapshotPageReply, Bytes)> {
        Box::pin(async move {
            match self.ask(voter, SearchMethod::SnapshotPage(req)).await? {
                (SearchAnswer::SnapshotPage(reply), section) => Ok((reply, section)),
                _ => Err(mismatch()),
            }
        })
    }
    fn snapshot_close<'a>(
        &'a self,
        voter: &'a VoterAddr,
        req: SnapshotClose,
    ) -> SearchFuture<'a, ()> {
        Box::pin(async move {
            match self.ask(voter, SearchMethod::SnapshotClose(req)).await? {
                (SearchAnswer::SnapshotClose, _) => Ok(()),
                _ => Err(mismatch()),
            }
        })
    }
}

impl LeaderClient for SearchClient {
    /// The barrier keeps the caller's `CallId`: the barrier client correlates the reply by it.
    fn barrier<'a>(
        &'a self,
        node: &'a VoterAddr,
        call: CallId,
        req: BarrierRequest,
    ) -> SearchFuture<'a, BarrierReply> {
        Box::pin(async move {
            match self
                .call(node, call, SearchMethod::Barrier(req), Bytes::new())
                .await?
            {
                (SearchAnswer::Barrier(reply), _) => Ok(reply),
                _ => Err(mismatch()),
            }
        })
    }
    fn close_interest<'a>(
        &'a self,
        node: &'a VoterAddr,
        req: CloseInterest,
    ) -> SearchFuture<'a, CloseInterestReply> {
        Box::pin(async move {
            match self.ask(node, SearchMethod::Close(req)).await? {
                (SearchAnswer::Close(reply), _) => Ok(reply),
                _ => Err(mismatch()),
            }
        })
    }
}

impl EmbedLeaderClient for SearchClient {
    fn lease<'a>(
        &'a self,
        voter: &'a VoterAddr,
        req: LeaseRequest,
    ) -> SearchFuture<'a, LeaseReply> {
        Box::pin(async move {
            match self.ask(voter, SearchMethod::EmbedLease(req)).await? {
                (SearchAnswer::EmbedLease(reply), _) => Ok(reply),
                _ => Err(mismatch()),
            }
        })
    }

    fn set<'a>(
        &'a self,
        voter: &'a VoterAddr,
        req: SetRequest,
        vector: Bytes,
    ) -> SearchFuture<'a, SetReply> {
        Box::pin(async move {
            match self
                .call(voter, self.next_call(), SearchMethod::EmbedSet(req), vector)
                .await?
            {
                (SearchAnswer::EmbedSet(reply), _) => Ok(reply),
                _ => Err(unsettled_reply(MethodName::EmbedSet, mismatch())),
            }
        })
    }

    fn fail<'a>(&'a self, voter: &'a VoterAddr, req: FailRequest) -> SearchFuture<'a, FailReply> {
        Box::pin(async move {
            match self.ask(voter, SearchMethod::EmbedFail(req)).await? {
                (SearchAnswer::EmbedFail(reply), _) => Ok(reply),
                _ => Err(unsettled_reply(MethodName::EmbedFail, mismatch())),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        oltp::mvcc::MvccKey,
        oltp_replication::{
            search_rpc::VecRef,
            types::{CommitTs, GroupIdentity, GroupKind, Text},
        },
        protocol::Key,
    };

    const CALL: CallId = CallId {
        process: Uuid::from_u128(1),
        seq: 2,
    };

    fn range() -> GroupIdentity {
        GroupIdentity {
            cluster_id: Uuid::from_u128(1),
            database: Text::new("db".into()).unwrap(),
            group_id: Uuid::from_u128(2),
            kind: GroupKind::Data {
                table_id: Uuid::from_u128(3),
                shard_id: Uuid::from_u128(4),
            },
            group_format_version: 1,
        }
    }

    fn lease() -> SearchMethod {
        SearchMethod::EmbedLease(LeaseRequest {
            group: range(),
            routing_epoch: 7,
            columns: vec![1],
            max_items: 2,
            lease_ms: 10_000,
        })
    }

    fn set() -> SearchMethod {
        SearchMethod::EmbedSet(set_request(Key::Int64(1), 4))
    }

    fn set_request(primary_key: Key, bytes: u32) -> SetRequest {
        SetRequest {
            group: range(),
            routing_epoch: 7,
            key: MvccKey::Row {
                table_id: Uuid::from_u128(3),
                primary_key,
            },
            column: 1,
            source_version: CommitTs::new(1).unwrap(),
            value: VecRef {
                offset: 0,
                len: bytes,
            },
        }
    }

    #[tokio::test]
    async fn vs12_embed_transport_rejects_a_late_reply_to_another_call() {
        let shared = super::super::tests::shared();
        for call in [
            CallId { seq: 1, ..CALL },
            CallId {
                process: Uuid::nil(),
                ..CALL
            },
            CALL,
        ] {
            let answer = SearchAnswer::EmbedLease(LeaseReply::Inactive);
            let result = round_trip(
                &shared,
                request_header(CALL, lease()),
                Bytes::new(),
                async |purpose, header, sections| {
                    assert_eq!(purpose, Purpose::SearchEmbed);
                    let prologue = serde_json::from_slice(header.as_slice()).unwrap();
                    let body = sections[0].as_ref().unwrap();
                    let outgoing = SearchHeader::decode(&prologue, body.as_slice()).unwrap();
                    assert_eq!(outgoing.call, CALL);
                    assert_eq!(outgoing.method, lease());
                    assert!(sections[1..].iter().all(Option::is_none));
                    let frame = SearchReplyFrame {
                        call,
                        answer: answer.clone(),
                    };
                    // The transport echoes the method and comes from the requested lane, but
                    // this frame can be an old request's reply from either sequence or process.
                    let bytes = serde_json::to_vec(&frame).unwrap();
                    Ok((serde_json::from_slice(&bytes).unwrap(), Bytes::new()))
                },
            )
            .await;
            if call == CALL {
                assert_eq!(result.unwrap(), (answer, Bytes::new()));
            } else {
                let error = result.unwrap_err();
                assert_eq!(error.code, ErrorCode::ValidationError);
                assert_eq!(error.message, "a search reply to another call");
            }
        }
    }

    #[tokio::test]
    async fn vs12_embed_transport_preserves_an_uncertain_set_outcome() {
        let shared = super::super::tests::shared();
        let vector = Bytes::copy_from_slice(&1_f32.to_le_bytes());
        let result = round_trip(
            &shared,
            request_header(CALL, set()),
            vector.clone(),
            async |purpose, header, sections| {
                assert_eq!(purpose, Purpose::SearchEmbed);
                let prologue: SearchPrologue = serde_json::from_slice(header.as_slice()).unwrap();
                assert_eq!(prologue.vector_bytes, 4);
                assert_eq!(sections[1].as_ref().unwrap().as_slice(), vector.as_ref());
                assert!(sections[2].is_none());
                Ok((
                    SearchReplyFrame {
                        call: CallId { seq: 1, ..CALL },
                        answer: SearchAnswer::EmbedSet(SetReply::AlreadySet),
                    },
                    Bytes::new(),
                ))
            },
        )
        .await;
        assert_eq!(result.unwrap_err().outcome, Outcome::Unknown);
    }

    #[tokio::test]
    async fn vs17_embed_transport_refuses_unexpected_vectors_in_a_reply() {
        let shared = super::super::tests::shared();
        let result = round_trip(&shared, request_header(CALL, lease()), Bytes::new(), async |_, _, _| {
            Ok((
                SearchReplyFrame {
                    call: CALL,
                    answer: SearchAnswer::EmbedLease(LeaseReply::Inactive),
                },
                Bytes::from_static(&[0; 4]),
            ))
        })
        .await;
        assert_eq!(
            result.unwrap_err().message,
            "unexpected vector bytes in a search embedding reply"
        );
    }

    #[tokio::test]
    async fn vs17_embed_transport_bounds_the_set_vector_before_sending() {
        let shared = super::super::tests::shared();
        let oversized = Bytes::from(vec![0; MAX_EMBED_VECTOR_BYTES + 4]);
        let result = round_trip(&shared, request_header(CALL, set()), oversized, async |_, _, _| {
            panic!("oversized vector reached the transport")
        })
        .await;
        assert_eq!(result.unwrap_err().code, ErrorCode::ValidationError);
    }
    #[tokio::test]
    async fn vs17_embed_transport_carries_large_keys_and_the_maximum_vector() {
        let shared = super::super::tests::shared();
        let method = SearchMethod::EmbedSet(set_request(
            Key::Utf8("x".repeat(crate::protocol::MAX_ROW_BYTES - 100)),
            u32::try_from(MAX_EMBED_VECTOR_BYTES).unwrap(),
        ));
        let vector = Bytes::from(vec![0; MAX_EMBED_VECTOR_BYTES]);
        let answer = SearchAnswer::EmbedSet(SetReply::AlreadySet);
        let reply = round_trip(
            &shared,
            request_header(CALL, method.clone()),
            vector,
            async |purpose, header, sections| {
                assert_eq!(purpose, Purpose::SearchEmbed);
                let prologue: SearchPrologue = serde_json::from_slice(header.as_slice()).unwrap();
                let body = sections[0].as_ref().unwrap();
                let outgoing = SearchHeader::decode(&prologue, body.as_slice()).unwrap();
                assert_eq!(outgoing.method, method);
                assert_eq!(sections[1].as_ref().unwrap().len(), MAX_EMBED_VECTOR_BYTES);
                Ok((
                    SearchReplyFrame {
                        call: CALL,
                        answer: answer.clone(),
                    },
                    Bytes::new(),
                ))
            },
        )
        .await
        .unwrap();
        assert_eq!(reply, (answer, Bytes::new()));
    }

    #[tokio::test]
    async fn vs17_embed_transport_bounds_the_request_frame_before_sending() {
        let shared = super::super::tests::shared();
        let method = SearchMethod::EmbedSet(set_request(
            Key::Utf8("x".repeat(MAX_EMBED_REQUEST_BYTES)),
            4,
        ));
        let result = round_trip(
            &shared,
            request_header(CALL, method),
            Bytes::from_static(&[0; 4]),
            async |_, _, _| panic!("oversized request frame reached the transport"),
        )
        .await;
        assert!(result.is_err());
    }
}
