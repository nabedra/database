//! Signed, bounded queue control traffic uses its own cryptographic domain.
use super::{
    auth,
    http::{self, HttpClient, Result, Signer, invalid, unavailable},
};
use crate::{
    cluster::{member::Node, state::Control},
    protocol::ErrorCode,
};
use axum::{
    body::Body,
    http::{HeaderMap, Request, Response},
};
use bytes::Bytes;
use ring::signature::{ED25519, UnparsedPublicKey};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};
use uuid::Uuid;

pub(super) const PATH: &str = "/internal/v1/queue";
pub(super) const MAX_BYTES: usize = 128 * 1024 * 1024;
const CLAIM_TTL_MS: u64 = 30_000;
/// One clock too early and one too late, each by what a clock may be wrong.
const MAX_CLOCK_SKEW_MS: u64 = crate::storage::CLOCK_MARGIN_MS;
/// Signed queue and stream message format. Version 2 (fx-sched, 2026-11-27)
/// binds join copy resets to their control-root base, drops the unfenced
/// `join` command and pages snapshots by bytes. Version 3 joins several
/// machines at once and copies only the records a joiner lacks. A peer of
/// another version is refused, never misread.
pub(crate) const PROTOCOL_VERSION: u8 = 3;
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Claims {
    version: u8,
    command: String,
    class: String,
    cluster: Uuid,
    scheduler_term: u64,
    membership_revision: u64,
    receiver: Uuid,
    receiver_incarnation: Uuid,
    receiver_session: Uuid,
    sender_node: Option<Uuid>,
    sender_process: Uuid,
    sender_incarnation: Option<Uuid>,
    sender_session: Option<Uuid>,
    public_key: String,
    nonce: Uuid,
    response: bool,
    expires_at_ms: u64,
    digest: String,
}
fn unhex<const N: usize>(s: &str) -> Result<[u8; N]> {
    if s.len() != N * 2
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid());
    }
    let mut out = [0; N];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).map_err(|_| invalid())?;
    }
    Ok(out)
}
pub(crate) fn command_class(command: &str) -> Result<&'static str> {
    Ok(match command {
        "submit" => "ingress",
        "lookup" => "receipt",
        "install" => "replica",
        "snapshot" | "bootstrap" => "bootstrap",
        "stats" | "occupancy" | "seal" | "unseal" | "fenced_join" | "stream_release" => "progress",
        "stream_request" | "stream_keep" => "ingress",
        "stream_install" => "replica",
        "stream_reset" | "stream_page" => "bootstrap",
        _ => return Err(invalid()),
    })
}
fn wire_command(bytes: &[u8]) -> Result<&'static str> {
    for command in [
        "submit",
        "lookup",
        "install",
        "snapshot",
        "bootstrap",
        "stats",
        "occupancy",
        "seal",
        "unseal",
        "fenced_join",
        "stream_request",
        "stream_install",
        "stream_keep",
        "stream_reset",
        "stream_page",
        "stream_release",
    ] {
        let prefix = format!("{{\"command\":\"{command}\"");
        if bytes.starts_with(prefix.as_bytes()) {
            return Ok(command);
        }
    }
    Err(invalid())
}
fn claims(
    signer: &Signer,
    root: &Control,
    receiver: &Node,
    nonce: Uuid,
    response: bool,
    bytes: &[u8],
) -> Result<Claims> {
    let sender = signer.sender();
    Ok(Claims {
        version: PROTOCOL_VERSION,
        command: wire_command(bytes)?.into(),
        class: command_class(wire_command(bytes)?)?.into(),
        cluster: root.cluster_id,
        scheduler_term: root.scheduler.scheduler_term,
        membership_revision: root.revision,
        receiver: receiver.node_id,
        receiver_incarnation: receiver.incarnation.ok_or_else(unavailable)?,
        receiver_session: receiver.session.as_ref().ok_or_else(unavailable)?.id,
        sender_node: sender.node_id(),
        sender_process: sender.process_id(),
        sender_incarnation: sender.incarnation(),
        sender_session: sender.session_id(),
        public_key: http::hex(&signer.public_key()),
        nonce,
        response,
        expires_at_ms: crate::storage::common_now_ms().saturating_add(CLAIM_TTL_MS),
        digest: http::digest(bytes),
    })
}
fn signed(signer: &Signer, claims: &Claims) -> Result<(String, String)> {
    let bytes = serde_json::to_vec(claims).map_err(|_| invalid())?;
    Ok((http::hex(&bytes), http::hex(&signer.sign_queue(&bytes)?)))
}
fn verify(
    headers: &HeaderMap,
    root: &Control,
    local: &auth::Sender,
    pinned: &[u8; 32],
    stream: bool,
) -> Result<Claims> {
    let raw = http::one(headers, "x-nabedra-queue-auth")?;
    if raw.len() > 8192 || raw.len() % 2 != 0 {
        return Err(invalid());
    }
    let mut bytes = Vec::with_capacity(raw.len() / 2);
    for index in (0..raw.len()).step_by(2) {
        bytes.push(u8::from_str_radix(&raw[index..index + 2], 16).map_err(|_| invalid())?);
    }
    let c: Claims = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    if http::one(headers, "x-nabedra-queue-command")? != c.command
        || http::one(headers, "x-nabedra-queue-class")? != c.class
        || (command_class(&c.command)? != c.class
            && !(c.command == "install" && c.class == "bootstrap"))
    {
        return Err(invalid());
    }
    if c.version != PROTOCOL_VERSION
        || c.cluster != root.cluster_id
        || (stream && !c.command.starts_with("stream_"))
        || c.response
    {
        return Err(invalid());
    }
    let key = unhex::<32>(&c.public_key)?;
    let signature = unhex::<64>(http::one(headers, "x-nabedra-queue-signature")?)?;
    let mut input = b"nabedra.queue-control.v1\0".to_vec();
    input.extend_from_slice(&bytes);
    UnparsedPublicKey::new(&ED25519, key)
        .verify(&input, &signature)
        .map_err(|_| http::failure(ErrorCode::Unauthorized))?;
    if let Some(node) = c.sender_node {
        let sender = auth::Sender::worker(
            node,
            c.sender_incarnation.ok_or_else(invalid)?,
            c.sender_session.ok_or_else(invalid)?,
            c.public_key.clone(),
        )
        .map_err(|_| invalid())?;
        if sender.process_id() != c.sender_process {
            return Err(invalid());
        }
        auth::checked_worker(root, &sender).map_err(|_| http::failure(ErrorCode::Unauthorized))?;
    } else if c.sender_incarnation.is_some() || c.sender_session.is_some() || &key != pinned {
        return Err(http::failure(ErrorCode::Unauthorized));
    }
    // The sender is who it says, but it read the control root at another moment, or it means the
    // process that ran here before this one. It reads the root again and finds the right one.
    let stale_stream =
        stream && c.scheduler_term > 0 && c.scheduler_term < root.scheduler.scheduler_term;
    if (c.scheduler_term != root.scheduler.scheduler_term && !stale_stream)
        || c.membership_revision > root.revision
        || Some(c.receiver) != local.node_id()
        || Some(c.receiver_incarnation) != local.incarnation()
        || Some(c.receiver_session) != local.session_id()
        || (!stale_stream && auth::checked_worker(root, local).is_err())
    {
        return Err(unavailable());
    }
    Ok(c)
}
pub(super) fn preauthenticate(
    headers: &HeaderMap,
    root: &Control,
    local: &auth::Sender,
    pinned: &[u8; 32],
    seen: &mut ReplayCache,
) -> Result<(Uuid, Option<Uuid>, String, String, String)> {
    let c = verify(headers, root, local, pinned, false)?;
    admit_nonce(&c, seen, crate::storage::common_now_ms())?;
    Ok((c.nonce, c.sender_node, c.digest, c.command, c.class))
}

pub(super) struct StreamAuthentication {
    pub nonce: Uuid,
    pub sender: Option<Uuid>,
    pub digest: String,
    pub command: String,
    pub class: String,
    pub stale_term: bool,
}

pub(super) fn preauthenticate_stream(
    headers: &HeaderMap,
    root: &Control,
    local: &auth::Sender,
    pinned: &[u8; 32],
    seen: &mut ReplayCache,
) -> Result<StreamAuthentication> {
    let c = verify(headers, root, local, pinned, true)?;
    admit_nonce(&c, seen, crate::storage::common_now_ms())?;
    Ok(StreamAuthentication {
        nonce: c.nonce,
        sender: c.sender_node,
        digest: c.digest,
        command: c.command,
        class: c.class,
        stale_term: c.scheduler_term != root.scheduler.scheduler_term,
    })
}

/// Live nonces one receiver remembers for at most the 30 s TTL plus
/// both 4 s skew allowances on its wall clock. At the cap the receiver
/// answers `overloaded`. 65,536 nonces bound the cache to about 5 MiB and
/// support about 1,900 signed queue and stream messages per second per
/// receiver at the longest replay window (SCHED-8).
pub(crate) const MAX_LIVE_NONCES: usize = 65_536;

/// Replay protection for signed queue and stream messages. Expired nonces
/// leave in expiry order, so admitting one costs O(log n) instead of a scan
/// of every remembered nonce under the receiver's lock.
#[derive(Default)]
pub(crate) struct ReplayCache {
    by_nonce: BTreeMap<Uuid, u64>,
    by_expiry: std::collections::BTreeSet<(u64, Uuid)>,
    /// Until when nonces were forgotten. A clock that is set back does not make them new again.
    forgotten_ms: u64,
}

impl ReplayCache {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.by_nonce.len()
    }

    fn admit(&mut self, nonce: Uuid, expires_at_ms: u64, now_ms: u64) -> Result<()> {
        while let Some(&(expiry, old)) = self.by_expiry.first() {
            if expiry >= now_ms {
                break;
            }
            self.by_expiry.pop_first();
            self.by_nonce.remove(&old);
            self.forgotten_ms = expiry;
        }
        if expires_at_ms <= self.forgotten_ms {
            return Err(invalid());
        }
        if self.by_nonce.contains_key(&nonce) {
            return Err(http::failure(ErrorCode::Conflict));
        }
        if self.by_nonce.len() >= MAX_LIVE_NONCES {
            return Err(http::failure(ErrorCode::Overloaded));
        }
        self.by_nonce.insert(nonce, expires_at_ms);
        self.by_expiry.insert((expires_at_ms, nonce));
        Ok(())
    }
}

fn admit_nonce(c: &Claims, seen: &mut ReplayCache, now: u64) -> Result<()> {
    let valid_through = c.expires_at_ms.saturating_add(MAX_CLOCK_SKEW_MS);
    let latest_expiry = now.saturating_add(CLAIM_TTL_MS + MAX_CLOCK_SKEW_MS);
    if valid_through < now || c.expires_at_ms > latest_expiry {
        return Err(invalid());
    }
    // Reject replays through the same inclusive boundary as claim admission.
    seen.admit(c.nonce, valid_through, now)
}

#[cfg(test)]
mod replay_cache_tests {
    use super::*;

    fn request_claims(body: &[u8], expires_at_ms: u64) -> Claims {
        let root = super::super::queue_runtime::fixture_root(1);
        let signer = Signer::api(root.cluster_id, Uuid::from_u128(2), &"A".repeat(43)).unwrap();
        let mut claims = claims(
            &signer,
            &root,
            &root.nodes[0],
            Uuid::from_u128(7),
            false,
            body,
        )
        .unwrap();
        claims.expires_at_ms = expires_at_ms;
        claims
    }

    #[test]
    fn u02_signed_queue_and_stream_requests_accept_bounded_clock_skew() {
        let receiver_now = 1_000_000u64;
        for body in [
            br#"{"command":"submit"}"#.as_slice(),
            br#"{"command":"stream_request"}"#,
        ] {
            for skew_ms in [-4_000, -5, 5, 4_000, 4_001] {
                let expiry = (receiver_now + 30_000).checked_add_signed(skew_ms).unwrap();
                let claim = request_claims(body, expiry);
                let result = admit_nonce(&claim, &mut ReplayCache::new(), receiver_now);
                if skew_ms <= 4_000 {
                    assert!(
                        result.is_ok(),
                        "{} rejected skew {skew_ms} ms",
                        claim.command
                    );
                } else {
                    assert_eq!(result.unwrap_err().code, ErrorCode::ValidationError);
                }
            }
        }
    }

    #[test]
    fn u02_skew_grace_retains_used_nonce_until_its_last_acceptable_tick() {
        let receiver_now = 1_000_000;
        // Sender is four seconds slow. A message arriving after 30 seconds
        // of transit reaches its expiry plus the clock tolerance.
        let claim = request_claims(br#"{"command":"submit"}"#, receiver_now + 26_000);
        let last_tick = receiver_now + 30_000;
        let mut seen = ReplayCache::new();
        admit_nonce(&claim, &mut seen, receiver_now).unwrap();
        assert_eq!(
            admit_nonce(&claim, &mut seen, last_tick).unwrap_err().code,
            ErrorCode::Conflict
        );
        assert!(admit_nonce(&claim, &mut ReplayCache::new(), last_tick).is_ok());
        assert_eq!(
            admit_nonce(&claim, &mut seen, last_tick + 1)
                .unwrap_err()
                .code,
            ErrorCode::ValidationError
        );
        let mut next = claim;
        next.nonce = Uuid::from_u128(8);
        next.expires_at_ms = last_tick + 30_000;
        admit_nonce(&next, &mut seen, last_tick + 1).unwrap();
        assert_eq!(seen.len(), 1);
    }

    #[test]
    fn u02_sustained_300_installs_per_second_not_rejected() {
        // 300 messages per second for 60 s, each valid for the full 30 s
        // window: about 9,000 live nonces, above the old cap of 8,192.
        let mut cache = ReplayCache::new();
        let mut peak = 0;
        for tick in 0..60_000u64 {
            for n in 0..(if tick % 10 == 0 { 3 } else { 0 }) {
                let nonce = Uuid::from_u128(u128::from(tick) << 8 | n);
                cache.admit(nonce, tick + 30_000, tick).unwrap();
            }
            peak = peak.max(cache.len());
        }
        assert!(peak > 8_192, "the load exceeds the old cap: {peak}");
        assert!(peak <= 9_100);
    }

    #[test]
    fn u02_replay_is_refused_and_expired_nonces_leave() {
        let mut cache = ReplayCache::new();
        let nonce = Uuid::from_u128(7);
        cache.admit(nonce, 100, 0).unwrap();
        assert_eq!(
            cache.admit(nonce, 100, 50).unwrap_err().code,
            ErrorCode::Conflict
        );
        cache.admit(Uuid::from_u128(8), 200, 101).unwrap();
        assert_eq!(cache.len(), 1, "the expired nonce left in expiry order");
        let mut full = ReplayCache::new();
        for n in 0..MAX_LIVE_NONCES as u128 {
            full.admit(Uuid::from_u128(n + 10), 1_000, 0).unwrap();
        }
        assert_eq!(
            full.admit(Uuid::from_u128(1), 1_000, 0).unwrap_err().code,
            ErrorCode::Overloaded
        );
        full.admit(Uuid::from_u128(1), 2_000, 1_001).unwrap();
    }
}
// API replies target the API's ephemeral process, so response authenticity is
// checked against the exact worker and request nonce instead of a member receiver.
pub(crate) async fn exchange(
    client: &HttpClient,
    signer: &Signer,
    root: &Control,
    node: &Node,
    body: Vec<u8>,
) -> Result<Vec<u8>> {
    exchange_bounded(client, signer, root, node, body, MAX_BYTES).await
}
pub(super) async fn exchange_bounded(
    client: &HttpClient,
    signer: &Signer,
    root: &Control,
    node: &Node,
    body: Vec<u8>,
    response_cap: usize,
) -> Result<Vec<u8>> {
    exchange_class(client, signer, root, node, body, response_cap, None).await
}
pub(super) async fn exchange_class(
    client: &HttpClient,
    signer: &Signer,
    root: &Control,
    node: &Node,
    body: Vec<u8>,
    response_cap: usize,
    class: Option<&str>,
) -> Result<Vec<u8>> {
    let (bytes, ()) = exchange_accounted(
        client,
        signer,
        root,
        node,
        body,
        response_cap,
        class,
        |_| Ok(()),
    )
    .await?;
    Ok(bytes)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn exchange_accounted<T>(
    client: &HttpClient,
    signer: &Signer,
    root: &Control,
    node: &Node,
    body: Vec<u8>,
    response_cap: usize,
    class: Option<&str>,
    reserve_reply: impl FnOnce(usize) -> Result<T>,
) -> Result<(Vec<u8>, T)> {
    if body.len() > MAX_BYTES {
        return Err(http::failure(ErrorCode::LimitExceeded));
    }
    let nonce = nabedra_rt::ids::uuid_v4();
    let mut c = claims(signer, root, node, nonce, false, &body)?;
    if let Some(class) = class {
        c.class = class.into();
    }
    if command_class(&c.command)? != c.class && !(c.command == "install" && c.class == "bootstrap")
    {
        return Err(invalid());
    }
    let (a, s) = signed(signer, &c)?;
    let request = Request::builder()
        .method("POST")
        .uri(format!(
            "{}{}",
            node.endpoint
                .as_ref()
                .ok_or_else(unavailable)?
                .trim_end_matches('/'),
            if c.command.starts_with("stream_") {
                super::stream::PATH
            } else {
                PATH
            }
        ))
        .header("connection", "close")
        .header("content-type", "application/json")
        .header("content-length", body.len())
        .header("x-nabedra-queue-command", c.command.as_str())
        .header("x-nabedra-queue-class", c.class.as_str())
        .header("x-nabedra-queue-auth", a)
        .header("x-nabedra-queue-signature", s)
        .body(Body::from(body))
        .map_err(|_| invalid())?;
    let end = nabedra_rt::time::now() + Duration::from_secs(30);
    let response = client.request(request, end).await?;
    if response.status() != 200 {
        // Do not turn a denial or malformed peer request into a retryable
        // observation failure. Unsigned errors carry no success authority.
        let code = match response.status().as_u16() {
            401 | 403 => ErrorCode::Unauthorized,
            404 => ErrorCode::NotFound,
            409 => ErrorCode::Conflict,
            410 => return Err(super::coordinator::interrupted()),
            413 => ErrorCode::LimitExceeded,
            429 => ErrorCode::Overloaded,
            500 => ErrorCode::InternalError,
            502 | 503 | 504 => ErrorCode::StorageUnavailable,
            _ => ErrorCode::ValidationError,
        };
        return Err(http::failure(code));
    }
    let headers = response.headers().clone();
    let len = http::framing(&headers, response_cap.min(MAX_BYTES), false)?.ok_or_else(invalid)?;
    let reservation = reserve_reply(len)?;
    let bytes = http::read_small(response.into_body(), len, end).await?;
    let raw = http::one(&headers, "x-nabedra-queue-auth")?;
    if raw.len() > 8192 || raw.len() % 2 != 0 {
        return Err(invalid());
    }
    let decoded = (0..raw.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&raw[i..i + 2], 16).map_err(|_| invalid()))
        .collect::<Result<Vec<_>>>()?;
    let expected_command = c.command;
    let expected_class = c.class;
    let c: Claims = serde_json::from_slice(&decoded).map_err(|_| invalid())?;
    let session = node.session.as_ref().ok_or_else(unavailable)?;
    if c.command != expected_command || c.class != expected_class {
        return Err(invalid());
    }
    if c.version != PROTOCOL_VERSION
        || c.cluster != root.cluster_id
        || c.membership_revision > root.revision
        || !c.response
        || c.nonce != nonce
        || c.sender_node != Some(node.node_id)
        || c.sender_incarnation != node.incarnation
        || c.sender_session != Some(session.id)
        || c.digest != http::digest(&bytes)
    {
        return Err(invalid());
    }
    let local = signer.sender();
    if c.receiver != local.node_id().unwrap_or(local.process_id())
        || c.receiver_incarnation != local.incarnation().unwrap_or(local.process_id())
        || c.receiver_session != local.session_id().unwrap_or(local.process_id())
        || c.sender_process != node.incarnation.ok_or_else(unavailable)?
    {
        return Err(invalid());
    }
    let key = unhex::<32>(&c.public_key)?;
    let signature = unhex::<64>(http::one(&headers, "x-nabedra-queue-signature")?)?;
    let sender = auth::Sender::worker(
        node.node_id,
        node.incarnation.ok_or_else(unavailable)?,
        session.id,
        c.public_key,
    )
    .map_err(|_| invalid())?;
    auth::checked_worker(root, &sender).map_err(|_| invalid())?;
    let mut input = b"nabedra.queue-control.v1\0".to_vec();
    input.extend_from_slice(&decoded);
    UnparsedPublicKey::new(&ED25519, key)
        .verify(&input, &signature)
        .map_err(|_| invalid())?;
    if c.scheduler_term != root.scheduler.scheduler_term {
        // The term changed between the request and its answer.
        return Err(unavailable());
    }
    Ok((bytes, reservation))
}
/// Echo receiver identity for API replies without exposing a reusable credential.
pub(super) fn reply(
    signer: &Signer,
    root: &Control,
    headers: &HeaderMap,
    nonce: Uuid,
    bytes: Vec<u8>,
) -> Result<Response<Body>> {
    let len = bytes.len();
    let digest = http::digest(&bytes);
    signed_reply(
        signer,
        root,
        headers,
        nonce,
        len,
        digest,
        "application/json",
        Body::from(bytes),
    )
}

pub(super) fn stream_reply(
    signer: &Signer,
    root: &Control,
    headers: &HeaderMap,
    nonce: Uuid,
    prefix: Bytes,
    bytes: Bytes,
) -> Result<Response<Body>> {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(&prefix);
    digest.update(&bytes);
    let len = bytes.len().checked_add(prefix.len()).ok_or_else(invalid)?;
    let body = http_body_util::StreamBody::new(futures_util::stream::iter([
        Ok::<_, std::convert::Infallible>(hyper::body::Frame::data(prefix)),
        Ok(hyper::body::Frame::data(bytes)),
    ]));
    signed_reply(
        signer,
        root,
        headers,
        nonce,
        len,
        http::hex(&digest.finalize()),
        "application/octet-stream",
        Body::new(body),
    )
}

#[allow(clippy::too_many_arguments)]
fn signed_reply(
    signer: &Signer,
    root: &Control,
    headers: &HeaderMap,
    nonce: Uuid,
    len: usize,
    digest: String,
    media_type: &'static str,
    body: Body,
) -> Result<Response<Body>> {
    let raw = http::one(headers, "x-nabedra-queue-auth")?;
    let decoded = (0..raw.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&raw[i..i + 2], 16).map_err(|_| invalid()))
        .collect::<Result<Vec<_>>>()?;
    let request: Claims = serde_json::from_slice(&decoded).map_err(|_| invalid())?;
    let sender = signer.sender();
    let c = Claims {
        version: PROTOCOL_VERSION,
        command: request.command,
        class: request.class,
        cluster: root.cluster_id,
        scheduler_term: root.scheduler.scheduler_term,
        membership_revision: request.membership_revision,
        receiver: request.sender_node.unwrap_or(request.sender_process),
        receiver_incarnation: request.sender_incarnation.unwrap_or(request.sender_process),
        receiver_session: request.sender_session.unwrap_or(request.sender_process),
        sender_node: sender.node_id(),
        sender_process: sender.process_id(),
        sender_incarnation: sender.incarnation(),
        sender_session: sender.session_id(),
        public_key: http::hex(&signer.public_key()),
        nonce,
        response: true,
        expires_at_ms: crate::storage::common_now_ms().saturating_add(CLAIM_TTL_MS),
        digest,
    };
    let (a, s) = signed(signer, &c)?;
    Response::builder()
        .status(200)
        .header("content-type", media_type)
        .header("content-length", len)
        .header("x-nabedra-queue-auth", a)
        .header("x-nabedra-queue-signature", s)
        .body(body)
        .map_err(|_| invalid())
}

/// Count without allocating a wire buffer; reserve the exact encoded output next.
pub(super) fn encoded_len(value: &impl Serialize, cap: usize) -> Result<usize> {
    struct Counter {
        len: usize,
        cap: usize,
    }
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.len = self
                .len
                .checked_add(bytes.len())
                .filter(|len| *len <= self.cap)
                .ok_or_else(|| std::io::Error::other("queue wire limit"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter { len: 0, cap };
    serde_json::to_writer(&mut counter, value)
        .map_err(|_| http::failure(ErrorCode::LimitExceeded))?;
    Ok(counter.len)
}
pub(super) fn encode_exact(value: &impl Serialize, len: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(len)
        .map_err(|_| http::failure(ErrorCode::LimitExceeded))?;
    serde_json::to_writer(&mut bytes, value).map_err(|_| invalid())?;
    if bytes.len() != len {
        return Err(invalid());
    }
    Ok(bytes)
}

#[cfg(test)]
mod allocation_tests {
    use super::*;
    #[test]
    fn u02_exact_wire_charge_counts_empty_and_non_ascii_payloads_before_allocation() {
        for value in [
            serde_json::json!({}),
            serde_json::json!({"data":[0,255,17],"text":"é\nquoted\""}),
        ] {
            let bytes = serde_json::to_vec(&value).unwrap();
            assert_eq!(encoded_len(&value, bytes.len()).unwrap(), bytes.len());
            assert_eq!(encode_exact(&value, bytes.len()).unwrap(), bytes);
            assert_eq!(
                encoded_len(&value, bytes.len() - 1).unwrap_err().code,
                ErrorCode::LimitExceeded
            );
        }
    }
    #[test]
    fn c07_tiny_install_and_lookup_share_control_memory_concurrently() {
        use crate::{config::WorkerResources, scheduling::ResourceScheduler};
        let scheduler = ResourceScheduler::new(vec![(
            0,
            WorkerResources {
                max_threads: 2,
                memory_limit_bytes: 256 << 20,
                task_memory_limit_bytes: 255 << 20,
                control_memory_reserve_bytes: 1 << 20,
            },
        )])
        .unwrap();
        let actor = scheduler.charge_memory(0, 16 << 20).unwrap();
        let install = serde_json::json!({"command":"install","body":vec![255u8;1024]});
        let install_bytes = encoded_len(&install, MAX_BYTES).unwrap();
        let lookup =
            serde_json::json!({"kind":"receipt","state":"succeeded","result":{"name":"items"}});
        let lookup_bytes = encoded_len(&lookup, MAX_BYTES).unwrap();
        let entered = std::sync::Barrier::new(3);
        let release = std::sync::Barrier::new(3);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let _charge = scheduler
                    .charge_memory(0, (2 * install_bytes + 2 * 1024 + 128 * 1024) as u64)
                    .unwrap();
                entered.wait();
                release.wait();
            });
            scope.spawn(|| {
                let _charge = scheduler
                    .charge_memory(0, (64 * 1024 + lookup_bytes + 4096) as u64)
                    .unwrap();
                entered.wait();
                release.wait();
            });
            entered.wait();
            let (_, threads, bytes) = scheduler.usage()[0];
            assert_eq!(threads, 0);
            assert!(bytes > 16 << 20 && bytes < 17 << 20);
            release.wait();
        });
        assert_eq!(scheduler.usage()[0].2, 16 << 20);
        drop(actor);
        assert_eq!(scheduler.usage()[0].2, 0);
    }
}

#[cfg(test)]
mod observation_http_tests {
    use super::*;
    use axum::Router;
    use serde_json::json;
    #[tokio::test]
    async fn u02_observation_http_errors_preserve_denial_and_malformed_classification() {
        for (status, expected) in [
            (400, ErrorCode::ValidationError),
            (401, ErrorCode::Unauthorized),
            (403, ErrorCode::Unauthorized),
            (404, ErrorCode::NotFound),
            (409, ErrorCode::Conflict),
            (410, ErrorCode::Interrupted),
            (413, ErrorCode::LimitExceeded),
            (429, ErrorCode::Overloaded),
            (500, ErrorCode::InternalError),
            (502, ErrorCode::StorageUnavailable),
            (503, ErrorCode::StorageUnavailable),
            (504, ErrorCode::StorageUnavailable),
            (200, ErrorCode::ValidationError),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let id = |n| Uuid::from_u128(n);
            let template = json!({"api_urls":["http://127.0.0.1:1"],"listen":"127.0.0.1:0","storage":{"driver":"http","options":{"base_url":"http://127.0.0.1:1","namespace":"fixture/","token_file":"/synthetic","ca_file":null}},"tls":null,"operation_slots":1,"partition_slots":1,"queue_size":4,"partition_size":"4 KiB"});
            let typed: crate::cluster::configuration::Template =
                serde_json::from_value(template.clone()).unwrap();
            let root:Control=serde_json::from_value(json!({"version":2,"cluster_id":id(1),"name":"Fixture","config":{"generation":2,"storage_fingerprint":"a".repeat(64),"auth_fingerprint":"b".repeat(64),"template_fingerprint":typed.fingerprint().unwrap(),"lifecycle_fingerprint":"c".repeat(64),"worker_semantic_fingerprint":"d".repeat(64),"adapter_contract":null},"provisioning":"external","template":template,"timing":crate::cluster::configuration::Timing::default(),"revision":1,"change_id":id(20),"policy":{"revision":1,"mode":"fixed","desired":1,"min_nodes":1,"max_nodes":1},"controller":{"owner_id":null,"epoch":0,"lease_state":"released","lease_until_ms":null},"scheduler":{"coordinator_node":id(3),"scheduler_term":1,"cooldown_until_ms":0,"backoff_until_ms":0,"failures":0,"low_since_ms":null},"admin_seq":0,"admin_head":null,"nodes":[{"node_id":id(3),"launch_id":null,"resource_id":format!("external:{}",id(3)),"ownership":"external","state":"ready","incarnation":id(4),"retired_incarnations":[],"endpoint":endpoint,"operation_slots":1,"partition_slots":1,"queue_size":4,"registration":"verified","session":{"id":id(5),"verifier":"a".repeat(64)},"drain":null}],"intents":[]})).unwrap();
            let app = Router::new().fallback(move || async move {
                Response::builder()
                    .status(status)
                    .header("content-length", "2")
                    .body(Body::from("{}"))
                    .unwrap()
            });
            let server =
                nabedra_rt::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let client = HttpClient::new(None).unwrap();
            let signer = Signer::api(id(1), id(2), &"A".repeat(43)).unwrap();
            let error = exchange(
                &client,
                &signer,
                &root,
                &root.nodes[0],
                br#"{"command":"stats"}"#.to_vec(),
            )
            .await
            .unwrap_err();
            server.abort();
            let _ = server.await;
            assert_eq!(error.code, expected, "HTTP {status}");
        }
    }
}
