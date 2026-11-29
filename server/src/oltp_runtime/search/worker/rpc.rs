//! The search worker's client of the SearchFeed lane (contract-w2 2.2, 2.3): `Tail` and
//! `SnapshotOpen/Page/Close` to any voter (E's handlers), `Barrier` and `Close` interest to a leader
//! (F's handlers), over the worker transport. One call is the prologue in the transport header,
//! the `SearchHeader` in section 0 and no vectors; the reply must be the prologue of the same
//! method, the `SearchReplyFrame` of the same `CallId` in section 0 and its vector bytes in
//! section 1, from the voter's own worker on the asked group's SearchFeed lane. Anything else is
//! a `ValidationError`, so the feed leaves that voter.
use super::super::ports::{FeedClient, LeaderClient, SearchFuture, VoterAddr};
use crate::{
    oltp::pool::{ByteClass, ChargedBytes, WorkerSharedResources},
    oltp_replication::{
        multiplex::{Purpose, ReceivedReply, RequestTarget, WorkerClient},
        search_rpc::{
            BarrierReply, BarrierRequest, CallId, CloseInterest, CloseInterestReply,
            MAX_LEADER_RANGES, MAX_PROLOGUE_BYTES, MethodName, SEARCH_VERSION, SearchAnswer,
            SearchHeader, SearchMethod, SearchPrologue, SearchReplyFrame, SnapshotClose,
            SnapshotOpen, SnapshotOpenReply, SnapshotPageReply, SnapshotPageRequest, TailReply,
            TailRequest,
        },
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use bytes::Bytes;
use nabedra_resources::memory::ScratchLease;
use serde::Serialize;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use uuid::Uuid;

/// Section 0 of a request: the header and a small body (E's handlers refuse more).
const MAX_REQUEST_BYTES: usize = 16 << 10;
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
        self.vectors.as_ref().map_or(&[][..], ChargedBytes::as_slice)
    }
}

/// E's and F's RPC client, as the worker's [`FeedClient`] and [`LeaderClient`].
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
    ) -> Result<(SearchAnswer, Bytes), ProtocolError> {
        let name = method.name();
        if let Some(i) = MethodName::ALL.iter().position(|m| *m == name) {
            self.sent[i].fetch_add(1, Ordering::Relaxed);
        }
        let header = request_header(call, method);
        let body = self
            .shared
            .encode_in(ByteClass::Data, &header, MAX_REQUEST_BYTES)?;
        let prologue = SearchPrologue {
            version: SEARCH_VERSION,
            method: name,
            body_bytes: u32::try_from(body.len()).map_err(|_| invalid("request too large"))?,
            vector_bytes: 0,
        };
        let prologue = self
            .shared
            .encode_in(ByteClass::Progress, &prologue, MAX_PROLOGUE_BYTES)?;
        let target = voter.worker.worker_id;
        let reply = self
            .transport
            .request_classified(
                &voter.group,
                RequestTarget::WorkerId(target),
                Purpose::SearchFeed,
                prologue,
                [Some(body), None, None],
                PROLOGUE_DECODE_BYTES,
            )
            .await
            .map_err(ProtocolError::from)?;
        if reply.remote_identity().worker_id != target
            || reply.group() != &voter.group
            || reply.purpose() != Purpose::SearchFeed
            || reply.sections[2].is_some()
        {
            return Err(invalid("a search reply from another lane or worker"));
        }
        self.frame(reply, name, call)
    }

    /// Checks the reply's prologue against its sections and the frame against the call.
    fn frame(
        &self,
        reply: ReceivedReply,
        name: MethodName,
        call: CallId,
    ) -> Result<(SearchAnswer, Bytes), ProtocolError> {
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
        if frame.call != call {
            return Err(invalid("a search reply to another call"));
        }
        let section = Bytes::from_owner(FeedSection {
            vectors: reply.sections[1].clone(),
            _frame: reply.scratch_lease(),
        });
        Ok((frame.answer, section))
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
        self.call(voter, self.next_call(), method).await
    }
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
            match self.call(node, call, SearchMethod::Barrier(req)).await? {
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
