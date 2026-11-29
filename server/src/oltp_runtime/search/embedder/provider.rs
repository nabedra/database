//! OpenAI-compatible embedding egress. Resolve once, authorize every address,
//! and dial those addresses with the original host as the HTTP and TLS name.

use super::super::ports::{EmbedCall, EmbeddingProvider, SearchFuture};
use crate::{
    oltp_replication::search_rpc::EmbedModel,
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::{Request, StatusCode, Uri, client::conn::http1, header};
use hyper_util::rt::TokioIo;
use nabedra_rt::{
    net::{AnyConnector, Connector, Stream, Target, lookup_host},
    task, time,
};
use rustls::{RootCertStore, pki_types::ServerName};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::Read,
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio_rustls::TlsConnector;

pub(crate) const MAX_BATCH: usize = 128;
/// Sum of the UTF-8 bytes in a batch, before JSON escaping (at most 6×).
pub(crate) const MAX_TEXT_BYTES: usize = 2 << 20;
const MAX_CREDENTIAL_BYTES: usize = 4096;
const MAX_DNS_ADDRESSES: usize = 64;
const MAX_HTTP_HEADERS: usize = 32 << 10;
const MAX_ERROR_BYTES: usize = 8 << 10;

#[derive(Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CredentialRef {
    Env(String),
    File(PathBuf),
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CredentialConfig {
    pub source: CredentialRef,
    /// Exact hostnames or IP literals. Ports and wildcards are excluded.
    pub allow_hosts: Vec<String>,
}

pub(crate) struct ProviderConfig {
    pub timeout: Duration,
    pub private_ips: Vec<IpAddr>,
    pub credentials: BTreeMap<String, CredentialConfig>,
}

impl Default for ProviderConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(10),
            private_ips: Vec::new(),
            credentials: BTreeMap::new(),
        }
    }
}

type Resolve = for<'a> fn(&'a str, u16) -> SearchFuture<'a, Vec<SocketAddr>>;

pub(crate) struct HttpProvider {
    config: ProviderConfig,
    tls: TlsConnector,
    resolve: Resolve,
}

impl HttpProvider {
    pub(crate) fn new(config: ProviderConfig, roots: RootCertStore) -> Result<Self, ProtocolError> {
        if config.timeout.is_zero() || config.timeout >= Duration::from_secs(60) {
            return Err(unavailable("invalid embedding provider deadline"));
        }
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| unavailable("embedding provider TLS configuration is invalid"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
        Ok(Self {
            config,
            tls: TlsConnector::from(Arc::new(tls)),
            resolve,
        })
    }

    async fn attempt(
        &self,
        model: &EmbedModel,
        texts: &[&str],
        query: bool,
    ) -> Result<Vec<Vec<f32>>, ProtocolError> {
        let (items, dimension) = input_size(model, texts)?;
        let url = model.endpoint.as_str();
        if url.contains(['?', '#']) {
            return Err(invalid_endpoint());
        }
        let uri = url.parse().map_err(|_| invalid_endpoint())?;
        let endpoint = Endpoint::parse(model, &uri)?;
        let credential = self
            .config
            .credentials
            .get(model.credential_ref.as_str())
            .ok_or_else(credentials_unavailable)?;
        if !credential
            .allow_hosts
            .iter()
            .any(|host| host.eq_ignore_ascii_case(endpoint.host))
        {
            return Err(unavailable(
                "embedding credential is not allowed for this host",
            ));
        }
        let addresses = (self.resolve)(endpoint.host, endpoint.port).await?;
        if addresses.is_empty()
            || addresses.len() > MAX_DNS_ADDRESSES
            || addresses.iter().any(|address| {
                let ip = address.ip().to_canonical();
                !public_ip(ip) && !self.config.private_ips.contains(&ip)
            })
        {
            return Err(unavailable(
                "embedding provider resolved to a disallowed address",
            ));
        }
        if !endpoint.https && addresses.iter().any(|address| !private_ip(address.ip())) {
            return Err(unavailable(
                "embedding provider requires HTTPS for non-private addresses",
            ));
        }
        let token = match &credential.source {
            CredentialRef::Env(name) => {
                let secret = std::env::var(name).map_err(|_| credentials_unavailable())?;
                authorization(secret.as_bytes())?
            }
            CredentialRef::File(path) => {
                let path = path.clone();
                task::spawn_blocking(move || file_authorization(&path))
                    .await
                    .map_err(|_| credentials_unavailable())??
            }
        };
        let request = endpoint.request(model.model.as_str(), texts, token)?;
        let stream = AnyConnector
            .connect(Target::Addrs(&addresses))
            .await
            .map_err(|_| unavailable("embedding provider connection failed"))?
            .plain();
        // 32 bytes per JSON float plus framing. Inputs capped by input_size
        // keep this calculation and the total response below 17 MiB.
        let max_reply = 4096 + items * (128 + dimension * 32);
        let body = if endpoint.https {
            let server_name =
                ServerName::try_from(endpoint.host.to_owned()).map_err(|_| invalid_endpoint())?;
            let stream = self
                .tls
                .connect(server_name, stream)
                .await
                .map_err(|_| unavailable("embedding provider TLS failed"))?;
            exchange(stream, request, max_reply, query).await?
        } else {
            exchange(stream, request, max_reply, query).await?
        };
        decode_reply(&body, items, dimension)
    }
}

impl EmbeddingProvider for HttpProvider {
    fn embed<'a>(
        &'a self,
        model: &'a EmbedModel,
        texts: &'a [&'a str],
        call: EmbedCall,
    ) -> SearchFuture<'a, Vec<Vec<f32>>> {
        Box::pin(async move {
            let provider_deadline = time::now() + self.config.timeout;
            let deadline = match call {
                EmbedCall::Rows => provider_deadline,
                EmbedCall::Query { deadline } => provider_deadline.min(deadline),
            };
            time::timeout_at(
                deadline,
                self.attempt(model, texts, matches!(call, EmbedCall::Query { .. })),
            )
                .await
                .map_err(|_| unavailable("embedding provider deadline exceeded"))?
        })
    }
}

struct Endpoint<'a> {
    https: bool,
    host: &'a str,
    authority: &'a str,
    port: u16,
    path: &'a str,
}

impl<'a> Endpoint<'a> {
    fn parse(model: &EmbedModel, uri: &'a Uri) -> Result<Self, ProtocolError> {
        let https = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            _ => return Err(invalid_endpoint()),
        };
        let authority = uri.authority().ok_or_else(invalid_endpoint)?.as_str();
        if authority.contains('@') {
            return Err(invalid_endpoint());
        }
        let host = uri.host().ok_or_else(invalid_endpoint)?;
        let host = host
            .strip_prefix('[')
            .and_then(|ip| ip.strip_suffix(']'))
            .unwrap_or(host);
        if host.is_empty()
            || !model
                .allow_hosts
                .iter()
                .any(|allowed| allowed.as_str().eq_ignore_ascii_case(host))
        {
            return Err(unavailable("embedding provider host is not allowed"));
        }
        let port = uri.port_u16().unwrap_or(if https { 443 } else { 80 });
        if port == 0 || uri.port().is_some() && uri.port_u16().is_none() {
            return Err(invalid_endpoint());
        }
        Ok(Self {
            https,
            host,
            authority,
            port,
            path: match uri.path() {
                "/" | "/v1" | "/v1/" => "/v1/embeddings",
                path => path,
            },
        })
    }

    fn request(
        &self,
        model: &str,
        input: &[&str],
        token: header::HeaderValue,
    ) -> Result<Request<Full<Bytes>>, ProtocolError> {
        #[derive(Serialize)]
        struct Body<'a> {
            model: &'a str,
            input: &'a [&'a str],
        }
        let body = serde_json::to_vec(&Body { model, input })
            .map_err(|_| unavailable("embedding request could not be encoded"))?;
        Request::post(self.path)
            .header(header::HOST, self.authority)
            .header(header::AUTHORIZATION, token)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONNECTION, "close")
            .body(Full::new(Bytes::from(body)))
            .map_err(|_| invalid_endpoint())
    }
}

fn input_size(model: &EmbedModel, texts: &[&str]) -> Result<(usize, usize), ProtocolError> {
    let dimension = model.dim as usize;
    let items = texts.len();
    if items == 0
        || items > MAX_BATCH.min(usize::from(model.max_batch))
        || !(1..=4096).contains(&dimension)
        || texts
            .iter()
            .try_fold(0usize, |bytes, text| bytes.checked_add(text.len()))
            .is_none_or(|bytes| bytes > MAX_TEXT_BYTES)
    {
        return Err(unavailable("embedding input exceeds its bound"));
    }
    Ok((items, dimension))
}

async fn exchange(
    stream: impl Stream,
    request: Request<Full<Bytes>>,
    max_reply: usize,
    query: bool,
) -> Result<Bytes, ProtocolError> {
    let (mut sender, connection) = http1::Builder::new()
        .max_buf_size(MAX_HTTP_HEADERS)
        .handshake(TokioIo::new(stream))
        .await
        .map_err(|_| unavailable("embedding provider HTTP handshake failed"))?;
    let reply = async {
        let reply = sender
            .send_request(request)
            .await
            .map_err(|_| unavailable("embedding provider request failed"))?;
        match reply.status() {
            status if status.is_success() => {}
            status if status.is_redirection() => {
                return Err(unavailable("embedding provider redirected the request"));
            }
            StatusCode::TOO_MANY_REQUESTS => {
                return Err(unavailable("embedding provider rate limited the request"));
            }
            status if query
                && status.is_client_error()
                && !matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) =>
            {
                return Err(ProtocolError::new(
                    ErrorCode::ValidationError,
                    "embedding provider refused the query text",
                    Outcome::NotApplied,
                ));
            }
            StatusCode::BAD_REQUEST
            | StatusCode::UNPROCESSABLE_ENTITY
            | StatusCode::PAYLOAD_TOO_LARGE => {
                let body = Limited::new(reply.into_body(), MAX_ERROR_BYTES)
                    .collect()
                    .await;
                let code = if body.is_ok_and(|body| input_refused(&body.to_bytes())) {
                    ErrorCode::ValidationError
                } else {
                    ErrorCode::LimitExceeded
                };
                return Err(ProtocolError::new(
                    code,
                    "embedding provider refused the request",
                    Outcome::NotApplied,
                ));
            }
            _ => return Err(unavailable("embedding provider returned an error")),
        }
        Limited::new(reply.into_body(), max_reply)
            .collect()
            .await
            .map(|body| body.to_bytes())
            .map_err(|error| {
                if error.is::<LengthLimitError>() {
                    unavailable("embedding provider reply exceeds its byte limit")
                } else {
                    unavailable("embedding provider reply failed")
                }
            })
    };
    // Drive the connection within the call so timeout drops the socket.
    tokio::pin!(reply);
    tokio::select! {
        result = &mut reply => result,
        _ = connection => reply.await,
    }
}

fn input_refused(body: &[u8]) -> bool {
    #[derive(Deserialize)]
    struct Reply<'a> {
        #[serde(borrow)]
        error: Refusal<'a>,
    }
    #[derive(Deserialize)]
    struct Refusal<'a> {
        param: Option<&'a str>,
        code: Option<&'a str>,
    }
    serde_json::from_slice::<Reply<'_>>(body).is_ok_and(|reply| {
        reply.error.param == Some("input")
            || matches!(
                reply.error.code,
                Some("context_length_exceeded" | "input_too_long")
            )
    })
}

fn decode_reply(
    body: &[u8],
    items: usize,
    dimension: usize,
) -> Result<Vec<Vec<f32>>, ProtocolError> {
    #[derive(Deserialize)]
    struct Entry {
        index: usize,
        embedding: Vec<f32>,
    }

    #[derive(Deserialize)]
    struct Reply {
        data: Vec<Entry>,
    }

    let invalid = || unavailable("embedding provider returned invalid vectors");
    let reply: Reply = serde_json::from_slice(body).map_err(|_| invalid())?;
    if reply.data.len() != items {
        return Err(invalid());
    }
    let mut vectors = vec![Vec::new(); items];
    for item in reply.data {
        let slot = vectors.get_mut(item.index).ok_or_else(invalid)?;
        if !slot.is_empty()
            || item.embedding.len() != dimension
            || item.embedding.iter().any(|entry| !entry.is_finite())
        {
            return Err(invalid());
        }
        *slot = item.embedding;
    }
    Ok(vectors)
}

fn resolve(host: &str, port: u16) -> SearchFuture<'_, Vec<SocketAddr>> {
    Box::pin(async move {
        lookup_host(host, port)
            .await
            .map_err(|_| unavailable("embedding provider DNS lookup failed"))
    })
}

fn private_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => ip.is_private() || ip.is_loopback(),
        IpAddr::V6(ip) => ip.is_unique_local() || ip.is_loopback(),
    }
}

fn public_ip(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !matches!(
                (a, b, c),
                (0 | 10 | 127 | 224..=255, _, _)
                    | (100, 64..=127, _)
                    | (169, 254, _)
                    | (172, 16..=31, _)
                    | (192, 0, 0 | 2)
                    | (192, 168, _)
                    | (198, 18 | 19, _)
                    | (198, 51, 100)
                    | (203, 0, 113)
            )
        }
        IpAddr::V6(ip) => {
            let [a, b, ..] = ip.segments();
            matches!(a, 0x2000..=0x3fff)
                && a != 0x2002 // 6to4 can encode a private IPv4 address.
                && a != 0x3fff // Documentation.
                && !(a == 0x2001 && (b < 0x0200 || b == 0x0db8))
        }
    }
}

fn file_authorization(path: &Path) -> Result<header::HeaderValue, ProtocolError> {
    #[cfg(unix)]
    let file = nabedra_rt::fs::os::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path);
    #[cfg(not(unix))]
    let file = std::fs::File::open(path);
    let file = file.map_err(|_| credentials_unavailable())?;
    if !file
        .metadata()
        .map_err(|_| credentials_unavailable())?
        .is_file()
    {
        return Err(credentials_unavailable());
    }
    let mut secret = Vec::new();
    file.take((MAX_CREDENTIAL_BYTES + 1) as u64)
        .read_to_end(&mut secret)
        .map_err(|_| credentials_unavailable())?;
    authorization(&secret)
}

fn authorization(secret: &[u8]) -> Result<header::HeaderValue, ProtocolError> {
    if secret.len() > MAX_CREDENTIAL_BYTES {
        return Err(credentials_unavailable());
    }
    let secret = secret.trim_ascii_end();
    if secret.is_empty() || secret.iter().any(|c| !c.is_ascii_graphic()) {
        return Err(credentials_unavailable());
    }
    let mut bearer = b"Bearer ".to_vec();
    bearer.extend_from_slice(secret);
    let mut value =
        header::HeaderValue::from_bytes(&bearer).map_err(|_| credentials_unavailable())?;
    value.set_sensitive(true);
    Ok(value)
}

fn invalid_endpoint() -> ProtocolError {
    unavailable("invalid embedding provider endpoint")
}

fn credentials_unavailable() -> ProtocolError {
    unavailable("embedding provider credentials are unavailable")
}

fn unavailable(message: &'static str) -> ProtocolError {
    ProtocolError::new(ErrorCode::SearchUnavailable, message, Outcome::NotApplied)
}

#[cfg(test)]
pub(crate) mod tests;
