//! Answers that take long, for one server and for a cluster alike.
//!
//! What stands between a program and a server closes a connection on which nothing travels, mostly after 30
//! to 60 seconds, and a program that hears nothing can't tell slow work from a server that is gone. So an
//! answer that isn't there soon begins with spaces, which JSON allows in front of it. Its status is then 200
//! whatever comes, and its body says whether it is an error.
use super::result::Answer;
use axum::{
    body::{Body, Bytes},
    http::{HeaderName, HeaderValue, header},
    response::Response,
};
use std::{convert::Infallible, future::Future, time::Duration};

/// How long a connection is silent at most. A program that waits less than this for a sign can miss one.
const SAYS: Duration = Duration::from_secs(5);

/// Responds with what `work` gives. `client` goes with the response, so it is dropped when nobody waits
/// for it any more.
pub(crate) async fn respond(
    work: impl Future<Output = Answer> + Send + 'static,
    client: impl Send + 'static,
) -> Response {
    let mut work = Box::pin(work);
    if let Ok(answer) = nabedra_rt::time::timeout(SAYS, &mut work).await {
        return answer.respond();
    }
    let rest = futures_util::stream::unfold(Some((work, client, true)), |state| async {
        let (mut work, client, first) = state?;
        let sign = Bytes::from_static(b" ");
        if first {
            return Some((Ok::<_, Infallible>(sign), Some((work, client, false))));
        }
        Some(match nabedra_rt::time::timeout(SAYS, &mut work).await {
            Ok(answer) => (Ok(answer.into_json().into()), None),
            Err(_) => (Ok(sign), Some((work, client, false))),
        })
    });
    let mut response = Response::new(Body::from_stream(rest));
    let headers = response.headers_mut();
    let json = HeaderValue::from_static("application/json");
    headers.insert(header::CONTENT_TYPE, json);
    // nginx keeps small parts of an answer back unless it is told not to.
    let through = HeaderName::from_static("x-accel-buffering");
    headers.insert(through, HeaderValue::from_static("no"));
    response
}
