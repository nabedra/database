//! Public stream objects and the signed worker response frame.
use crate::protocol::{ErrorCode, Outcome, PlanText, ProtocolError, ResultFormat};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const MAX_REQUEST_BYTES: usize = 128 * 1024;
pub const MAX_BATCH_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const BATCH_FRAME_PREFIX_BYTES: usize = 1 + std::mem::size_of::<u64>();
pub const MAX_BATCH_ROWS: usize = crate::protocol::MAX_BATCH_ROWS;
pub const MAX_PREFETCH: u8 = 2;
pub(super) const MAX_SHARDS: u32 = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Format {
    Rows,
    Arrow,
}
impl Format {
    pub(crate) fn content_type(self) -> &'static str {
        match self {
            Self::Rows => "application/json",
            Self::Arrow => "application/vnd.apache.arrow.stream",
        }
    }
}
impl From<Format> for ResultFormat {
    fn from(format: Format) -> Self {
        match format {
            Format::Rows => Self::Json,
            Format::Arrow => Self::Arrow,
        }
    }
}
impl From<ResultFormat> for Format {
    fn from(format: ResultFormat) -> Self {
        match format {
            ResultFormat::Json => Self::Rows,
            ResultFormat::Arrow => Self::Arrow,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Open {
    pub request_id: Uuid,
    pub expected_run_id: Uuid,
    pub plan: PlanText,
    pub batch_rows: usize,
    pub prefetch_batches: u8,
    pub format: Format,
    pub drop_last: bool,
    #[serde(deserialize_with = "required_snapshot_id")]
    pub snapshot_id: Option<String>,
    pub shard: u32,
}

fn required_snapshot_id<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Option::deserialize(deserializer)
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OpenSnapshot {
    pub request_id: Uuid,
    pub expected_run_id: Uuid,
    pub plan: PlanText,
    pub shards: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "operation",
    content = "payload",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub(crate) enum Request {
    Capabilities,
    Open(Open),
    OpenSnapshot(OpenSnapshot),
    Batch {
        run_id: Uuid,
        stream_id: Uuid,
        sequence: u64,
    },
    Close {
        run_id: Uuid,
        stream_id: Uuid,
    },
    CloseSnapshot {
        run_id: Uuid,
        snapshot_id: String,
    },
}
impl Request {
    /// What asks for the part after this one of a collected result.
    pub(crate) fn after(&self) -> Option<String> {
        match self {
            Self::Batch {
                run_id,
                stream_id,
                sequence,
            } => Some(next_token(*run_id, *stream_id, sequence.checked_add(1)?)),
            _ => None,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Capabilities {
    pub version: u8,
    pub run_id: Uuid,
    pub max_batch_rows: usize,
    pub max_batch_bytes: usize,
    pub max_prefetch_batches: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Opened {
    pub stream_id: Uuid,
    pub run_id: Uuid,
    pub prefetch_batches: u8,
    pub expires_at: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SnapshotOpened {
    pub snapshot_id: String,
    pub run_id: Uuid,
    pub expires_at: u64,
}

#[derive(Debug)]
pub(crate) struct Batch {
    pub bytes: Bytes,
    pub format: Format,
    pub release: Option<Uuid>,
    pub expires_at: u64,
    /// No batch comes after this one.
    pub last: bool,
}

#[derive(Debug)]
pub(crate) enum Reply {
    Capabilities(Capabilities),
    Opened(Opened),
    SnapshotOpened(SnapshotOpened),
    Batch(Batch),
    Eof,
    Closed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub(crate) enum Error {
    Protocol(ProtocolError),
    Stream(StreamError),
}
impl Error {
    pub(crate) fn status_code(&self) -> u16 {
        match self {
            Self::Protocol(error) => error.status_code(),
            Self::Stream(_) => 410,
        }
    }

    pub(crate) fn expired() -> Self {
        Self::Stream(StreamError {
            code: StreamCode::StreamExpired,
            message: "stream lease expired or unavailable".into(),
            outcome: Outcome::NotApplied,
        })
    }
    pub(super) fn abandoned() -> Self {
        Self::Stream(StreamError {
            code: StreamCode::StreamAbandoned,
            message: "the stream belongs to an abandoned worker run".into(),
            outcome: Outcome::NotApplied,
        })
    }
}
impl From<ProtocolError> for Error {
    fn from(error: ProtocolError) -> Self {
        Self::Protocol(error)
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Protocol(error) => error.fmt(out),
            Self::Stream(error) => out.write_str(&error.message),
        }
    }
}
impl std::error::Error for Error {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StreamError {
    pub code: StreamCode,
    pub message: String,
    pub outcome: Outcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StreamCode {
    StreamExpired,
    StreamAbandoned,
}

pub(super) fn fail(code: ErrorCode, message: &'static str) -> ProtocolError {
    ProtocolError::new(code, message, Outcome::NotApplied)
}

pub(super) fn conflict() -> ProtocolError {
    fail(
        ErrorCode::Conflict,
        "stream identity or batch sequence conflicts",
    )
}

pub(super) fn overloaded() -> ProtocolError {
    fail(
        ErrorCode::Overloaded,
        "stream capacity is temporarily unavailable",
    )
}

pub(super) fn unauthorized() -> ProtocolError {
    fail(ErrorCode::Unauthorized, "unauthorized")
}

pub(super) fn unavailable() -> ProtocolError {
    fail(
        ErrorCode::StorageUnavailable,
        "stream authority or storage is unavailable",
    )
}

pub(super) fn invalid() -> ProtocolError {
    fail(ErrorCode::ValidationError, "invalid stream request")
}

/// What asks for a part of a collected result: the stream that keeps the rest, and which part.
pub(crate) fn next_token(run: Uuid, stream: Uuid, sequence: u64) -> String {
    format!("{run}.{stream}.{sequence}")
}

pub(crate) fn parse_next(token: &str) -> Result<Request, ProtocolError> {
    let wrong = || {
        fail(
            ErrorCode::ValidationError,
            "this next isn't one that a result gave",
        )
    };
    let mut parts = token.split('.');
    let (Some(run), Some(stream), Some(sequence), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(wrong());
    };
    let request = Request::Batch {
        run_id: Uuid::parse_str(run).map_err(|_| wrong())?,
        stream_id: Uuid::parse_str(stream).map_err(|_| wrong())?,
        sequence: sequence.parse().map_err(|_| wrong())?,
    };
    Ok(request)
}

pub(super) fn snapshot_id(run: Uuid, id: Uuid) -> String {
    format!("{run}.{id}")
}

pub(super) fn parse_snapshot_id(s: &str) -> Result<(Uuid, Uuid), ProtocolError> {
    if s.len() != 73 {
        return Err(invalid());
    }
    let (run, id) = s.split_once('.').ok_or_else(invalid)?;
    let run = Uuid::parse_str(run).map_err(|_| invalid())?;
    let id = Uuid::parse_str(id).map_err(|_| invalid())?;
    if run.is_nil() || id.is_nil() || snapshot_id(run, id) != s {
        return Err(invalid());
    }
    Ok((run, id))
}
