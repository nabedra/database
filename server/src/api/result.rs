//! The parts of a collected result at the edge of the API, for one server and for a cluster alike.
//!
//! The first part is the answer of a request, which the queue keeps as JSON. The others come from the
//! stream that keeps the rest, and don't go through the queue.
use super::{
    response::{EncodedResponse, encode_error},
    stream::Backend,
};
use crate::{
    engine::plan::with_next,
    node::stream::wire,
    protocol::{self, ErrorCode, Operation, Outcome, ProtocolError, ResultFormat},
    storage::context::RequestContext,
};
use axum::{
    body::Body,
    http::{HeaderName, HeaderValue, StatusCode, header},
    response::Response,
};
use base64::{Engine as _, prelude::BASE64_STANDARD};
use serde::{Deserialize, Serialize};
use std::{borrow::Cow, future::Future};
use uuid::Uuid;

const NEXT: HeaderName = HeaderName::from_static("x-nabedra-next");

pub(crate) struct Answer {
    pub status: u16,
    pub body: Vec<u8>,
    /// Which request the Arrow in the body answers, and what asks for its next part.
    arrow: Option<(Uuid, Option<String>)>,
}

impl From<EncodedResponse> for Answer {
    fn from(encoded: EncodedResponse) -> Self {
        Self {
            status: encoded.status,
            body: encoded.body,
            arrow: None,
        }
    }
}

impl Answer {
    pub(crate) fn respond(self) -> Response {
        let kind = match self.arrow {
            Some(_) => wire::Format::Arrow.content_type(),
            None => "application/json",
        };
        let mut response = Response::new(Body::from(self.body));
        *response.status_mut() =
            StatusCode::from_u16(self.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let headers = response.headers_mut();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(kind));
        if let Some((_, Some(next))) = self.arrow
            && let Ok(next) = HeaderValue::from_str(&next)
        {
            headers.insert(NEXT, next);
        }
        response
    }

    /// The body as JSON whatever it is, for a response whose head is sent already.
    pub(super) fn into_json(self) -> Vec<u8> {
        match self.arrow {
            Some((id, next)) => {
                first_part(id, ResultFormat::Arrow, self.body, next.as_deref()).body
            }
            None => self.body,
        }
    }
}

/// A part in Arrow, as the queue keeps it.
#[derive(Serialize, Deserialize)]
struct ArrowPart<'a> {
    #[serde(borrow)]
    arrow: Cow<'a, str>,
    next: Option<String>,
}

/// The answer of a request for the first part of a result.
pub(crate) fn first_part(
    id: Uuid,
    format: ResultFormat,
    part: Vec<u8>,
    next: Option<&str>,
) -> EncodedResponse {
    match format {
        ResultFormat::Json => enclose(id, &with_next(part, next)),
        ResultFormat::Arrow => super::response::encode_success(
            id,
            &ArrowPart {
                arrow: BASE64_STANDARD.encode(part).into(),
                next: next.map(str::to_owned),
            },
            false,
        ),
    }
}

/// `data` is JSON already.
fn enclose(id: Uuid, data: &[u8]) -> EncodedResponse {
    let mut body = format!(r#"{{"request_id":"{id}","data":"#).into_bytes();
    body.extend_from_slice(data);
    body.push(b'}');
    EncodedResponse { status: 200, body }
}

/// Answers a request of `/v1/operations`. `submit` is for everything but the parts after the first.
pub(crate) async fn answer<B: Backend, F>(
    backend: &B,
    body: Vec<u8>,
    context: Option<RequestContext>,
    submit: impl FnOnce(Vec<u8>, Option<RequestContext>) -> F,
) -> Result<Answer, ProtocolError>
where
    F: Future<Output = Result<EncodedResponse, ProtocolError>>,
{
    let request = protocol::parse_request(&body)?;
    let id = request.request_id;
    match request.operation {
        Operation::Next(payload) => {
            drop(body);
            Ok(match next_part(backend, id, &payload.next, context).await {
                Ok(answer) => answer,
                Err(error) => encode_error(Some(id), error).into(),
            })
        }
        Operation::Collect(payload) if payload.format == ResultFormat::Arrow => {
            let encoded = submit(body, context).await?;
            if encoded.status == 200 {
                as_arrow(&encoded.body)
            } else {
                Ok(encoded.into())
            }
        }
        _ => Ok(submit(body, context).await?.into()),
    }
}

fn as_arrow(body: &[u8]) -> Result<Answer, ProtocolError> {
    #[derive(Deserialize)]
    struct Success<'a> {
        request_id: Uuid,
        #[serde(borrow)]
        data: ArrowPart<'a>,
    }
    let read = || {
        let Success {
            request_id,
            data: part,
        } = serde_json::from_slice(body).ok()?;
        let body = BASE64_STANDARD.decode(part.arrow.as_bytes()).ok()?;
        Some(Answer {
            status: 200,
            body,
            arrow: Some((request_id, part.next)),
        })
    };
    read().ok_or_else(|| {
        ProtocolError::new(
            ErrorCode::InternalError,
            "the result could not be read back",
            Outcome::NotApplied,
        )
    })
}

async fn next_part<B: Backend>(
    backend: &B,
    id: Uuid,
    token: &str,
    context: Option<RequestContext>,
) -> Result<Answer, ProtocolError> {
    let asked = wire::parse_next(token)?;
    let after = asked.after();
    let reply = backend
        .call(asked, context)
        .await
        .map_err(|error| match error {
            wire::Error::Protocol(error) => error,
            wire::Error::Stream(_) => gone(),
        })?;
    // A part is only asked for when there is one.
    let wire::Reply::Batch(mut batch) = reply else {
        return Err(gone());
    };
    let next = after.filter(|_| !batch.last);
    let bytes = batch.bytes.to_vec();
    if let Some(token) = batch.release.take() {
        backend.release(token).await;
    }
    Ok(match batch.format {
        wire::Format::Rows => enclose(id, &with_next(bytes, next.as_deref())).into(),
        wire::Format::Arrow => Answer {
            status: 200,
            body: bytes,
            arrow: Some((id, next)),
        },
    })
}

fn gone() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::NotFound,
        "the rest of this result isn't kept any more: nobody asked for it for 2 minutes, or 30 minutes \
         passed since its query. Run the query again, or read it with stream()",
        Outcome::NotApplied,
    )
}
