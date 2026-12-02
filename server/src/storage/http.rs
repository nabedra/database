//! Authenticated conditional-object HTTP transport. No redirects or PUT retries.

use super::{
    Download, KeyPage, Namespace, ObjectAccessError, ObjectKey, ObjectStore, StorageError,
    VersionCursor, VersionPage, WriteCondition,
    listing::{
        check_cursor, check_delete_version, check_list_prefix, validate_limit,
        validate_version_page,
    },
};
use crate::network::connector;
use bytes::Bytes;
use futures_util::TryStreamExt;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Request, Uri,
    header::{self, HeaderMap, HeaderValue},
};
use hyper_rustls::HttpsConnector;
use hyper_util::{client::legacy::Client, rt::TokioExecutor};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, ReadBuf},
    time::Sleep,
};
use tokio_util::io::StreamReader;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_OBJECT: usize = 80 * 1024 * 1024;

/// Construct with `new(base_url, namespace, bearer_token, optional_ca_pem)`.
/// Construction performs only local validation. Connect timeout is 5s and the
/// complete request deadline is 30s, including streaming GET consumption.
/// TLS uses the supplied CA bundle or a conventional system PEM bundle. No
/// proxy, credential, or certificate environment variables are consulted.
/// Neither this type nor its errors expose the token or transport diagnostics.
#[derive(Clone)]
pub struct HttpStore {
    client: Client<HttpsConnector<connector::HttpConnector>, Full<Bytes>>,
    base: String,
    namespace: Namespace,
    authorization: HeaderValue,
    #[cfg(test)]
    startup_ca_argument: Option<Vec<u8>>,
    /// Test-only: each queued value is sent once, on the next request, as
    /// `X-Nabedra-Test-Fault`. Only `local_store.py --test-faults` honours it.
    #[cfg(test)]
    test_faults: std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<String>>>,
}

fn component_path(path: &str) -> bool {
    !path.is_empty()
        && path.split('/').all(|s| {
            !s.is_empty()
                && s != "."
                && s != ".."
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b))
        })
}
// String tokens use a reversible Latin-1 mapping for RFC obs-text bytes.
fn tag_bytes(tag: &str) -> Option<Vec<u8>> {
    let bytes: Vec<u8> = tag
        .chars()
        .map(u8::try_from)
        .collect::<Result<_, _>>()
        .ok()?;
    ((2..=1024).contains(&bytes.len())
        && bytes[0] == b'"'
        && bytes[bytes.len() - 1] == b'"'
        && bytes[1..bytes.len() - 1]
            .iter()
            .all(|b| *b == 0x21 || *b >= 0x23 && *b != 0x7f))
    .then_some(bytes)
}
fn etag(headers: &HeaderMap) -> Option<String> {
    let mut values = headers.get_all(header::ETAG).iter();
    let tag: String = values
        .next()?
        .as_bytes()
        .iter()
        .map(|b| char::from(*b))
        .collect();
    (values.next().is_none() && tag_bytes(&tag).is_some()).then_some(tag)
}
impl HttpStore {
    pub fn new(
        base_url: &str,
        namespace: Namespace,
        bearer_token: &str,
        ca_pem: Option<&[u8]>,
    ) -> Result<Self, StorageError> {
        let invalid = StorageError::Configuration;
        let uri: Uri = base_url.parse().map_err(|_| invalid)?;
        let authority = uri.authority().ok_or(invalid)?;
        if !matches!(uri.scheme_str(), Some("http" | "https"))
            || authority.as_str().contains('@')
            || uri.host().is_none()
            || base_url.contains(['?', '#', '\\', '%'])
            || !base_url.bytes().all(|b| (33..=126).contains(&b))
        {
            return Err(invalid);
        }
        // Uri::port() conflates an absent port with an invalid explicit port.
        // host() retains IPv6 brackets, so only the suffix may specify a port.
        let host = authority.host();
        if host.is_empty() {
            return Err(invalid);
        }
        let suffix = authority.as_str().strip_prefix(host).ok_or(invalid)?;
        if !suffix.is_empty() {
            let port = suffix.strip_prefix(':').ok_or(invalid)?;
            if port.is_empty()
                || !port.bytes().all(|b| b.is_ascii_digit())
                || port.parse::<u16>().is_err()
            {
                return Err(invalid);
            }
        }
        let path = uri
            .path()
            .strip_prefix('/')
            .ok_or(invalid)?
            .strip_suffix('/')
            .unwrap_or(uri.path().strip_prefix('/').ok_or(invalid)?);
        if (path.is_empty() && uri.path() != "/") || (!path.is_empty() && !component_path(path)) {
            return Err(invalid);
        }
        let ns = namespace.as_str().strip_suffix('/').ok_or(invalid)?;
        if !component_path(ns)
            || namespace.as_str().len() + "catalog.json".len() > 4096
            || bearer_token.is_empty()
            || !bearer_token.bytes().all(|b| (33..=126).contains(&b))
        {
            return Err(invalid);
        }
        let mut authorization =
            HeaderValue::from_str(&format!("Bearer {bearer_token}")).map_err(|_| invalid)?;
        authorization.set_sensitive(true);
        let mut roots = rustls::RootCertStore::empty();
        let system_pem;
        let pem = if let Some(pem) = ca_pem {
            Some(pem)
        } else if uri.scheme_str() == Some("https") {
            system_pem = [
                "/etc/ssl/cert.pem",
                "/etc/ssl/certs/ca-certificates.crt",
                "/etc/pki/tls/certs/ca-bundle.crt",
            ]
            .iter()
            .find_map(|path| std::fs::read(path).ok())
            .ok_or(invalid)?;
            Some(system_pem.as_slice())
        } else {
            None
        };
        if let Some(pem) = pem {
            let mut count = 0;
            for cert in CertificateDer::pem_slice_iter(pem) {
                roots.add(cert.map_err(|_| invalid)?).map_err(|_| invalid)?;
                count += 1;
            }
            if count == 0 {
                return Err(invalid);
            }
        }
        let tls = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .map_err(|_| invalid)?
        .with_root_certificates(roots)
        .with_no_client_auth();
        let http = connector::new(CONNECT_TIMEOUT);
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls)
            .https_or_http()
            .enable_http1()
            .wrap_connector(http);
        let client = Client::builder(TokioExecutor::new())
            .retry_canceled_requests(false)
            .pool_max_idle_per_host(0)
            .build(connector);
        Ok(Self {
            client,
            base: base_url.trim_end_matches('/').into(),
            namespace,
            authorization,
            #[cfg(test)]
            startup_ca_argument: ca_pem.map(<[u8]>::to_vec),
            #[cfg(test)]
            test_faults: Default::default(),
        })
    }
    fn key(&self, key: &str) -> Result<ObjectKey, StorageError> {
        if key.len() > 4096 || !component_path(key) {
            return Err(StorageError::InvalidPath);
        }
        ObjectKey::parse_relative(
            key.strip_prefix(self.namespace.as_str())
                .ok_or(StorageError::InvalidPath)?,
        )
    }
    /// Test-only: send `fault` as `X-Nabedra-Test-Fault` on the next request.
    #[cfg(test)]
    pub(crate) fn push_test_fault(&self, fault: &str) {
        self.test_faults.lock().unwrap().push_back(fault.into());
    }
    fn request(
        &self,
        method: &str,
        key: &str,
        bytes: Vec<u8>,
    ) -> Result<Request<Full<Bytes>>, StorageError> {
        self.request_at(method, &format!("/v1/objects/{key}"), bytes)
    }
    fn request_at(
        &self,
        method: &str,
        path: &str,
        bytes: Vec<u8>,
    ) -> Result<Request<Full<Bytes>>, StorageError> {
        let builder = Request::builder();
        #[cfg(test)]
        let builder = match self.test_faults.lock().unwrap().pop_front() {
            Some(fault) => builder.header("X-Nabedra-Test-Fault", fault),
            None => builder,
        };
        builder
            .method(method)
            .uri(format!("{}{path}", self.base))
            .header(header::AUTHORIZATION, self.authorization.clone())
            .header(header::CONTENT_LENGTH, bytes.len())
            .header(header::CONNECTION, "close")
            .body(Full::new(Bytes::from(bytes)))
            .map_err(|_| StorageError::Configuration)
    }
    async fn get_with_access_error(&self, key: &str) -> Result<Download, ObjectAccessError> {
        self.key(key)?;
        let request = self.request("GET", key, vec![])?;
        let deadline = nabedra_rt::time::now() + REQUEST_TIMEOUT;
        let response = nabedra_rt::time::timeout_at(deadline, self.client.request(request))
            .await
            .map_err(|_| StorageError::Unavailable)?
            .map_err(|_| StorageError::Unavailable)?;
        match response.status().as_u16() {
            401 | 403 => return Err(ObjectAccessError::Denied),
            404 => return Err(StorageError::NotFound.into()),
            200 => (),
            _ => return Err(StorageError::Unavailable.into()),
        }
        let etag = etag(response.headers()).ok_or(StorageError::Unavailable)?;
        let stream = response
            .into_body()
            .into_data_stream()
            .map_err(|_| io::Error::other("Storage read failed"));
        Ok(Download::new(
            DeadlineReader {
                inner: Box::pin(StreamReader::new(stream)),
                deadline: Box::pin(nabedra_rt::time::sleep_until(deadline)),
            },
            etag,
        ))
    }

    async fn maintenance(
        &self,
        operation: Maintenance<'_>,
        expected_status: u16,
    ) -> Result<Bytes, StorageError> {
        // A whole page of 4 KiB ASCII keys, opaque IDs and JSON escapes.
        const MAX_RESPONSE: usize = 32 * 1024 * 1024;
        let bytes = serde_json::to_vec(&operation).map_err(|_| StorageError::Configuration)?;
        let mut request = self.request_at("POST", "/v1/maintenance", bytes)?;
        request.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        nabedra_rt::time::timeout(REQUEST_TIMEOUT, async {
            let response = self
                .client
                .request(request)
                .await
                .map_err(|_| StorageError::Unavailable)?;
            if response.status().as_u16() != expected_status {
                return Err(StorageError::Unavailable);
            }
            Limited::new(response.into_body(), MAX_RESPONSE)
                .collect()
                .await
                .map(|body| body.to_bytes())
                .map_err(|_| StorageError::Unavailable)
        })
        .await
        .map_err(|_| StorageError::Unavailable)?
    }
}
/// The authenticated origin applies its own namespace grant to each operation.
/// Results use KeyPage or VersionPage JSON. Deleting the exact version (including
/// repeated deletes of an absent version) returns 204 with no body.
#[derive(serde::Serialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
enum Maintenance<'a> {
    ListKeys {
        prefix: &'a str,
        after: Option<&'a str>,
        limit: usize,
    },
    ListVersions {
        prefix: &'a str,
        cursor: Option<&'a VersionCursor>,
        limit: usize,
    },
    DeleteVersion {
        key: &'a str,
        version_id: &'a str,
    },
}
impl ObjectStore for HttpStore {
    async fn get(&self, key: &str) -> Result<Download, StorageError> {
        self.get_with_access_error(key)
            .await
            .map_err(ObjectAccessError::into_storage_error)
    }
    async fn authorize_get(&self, key: &str) -> Result<(), ObjectAccessError> {
        self.get_with_access_error(key).await.map(drop)
    }
    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        let relative = self.key(key)?;
        if !relative.permits_match() && matches!(condition, WriteCondition::Match(_)) {
            return Err(StorageError::InvalidPath);
        }
        if bytes.len() > MAX_OBJECT {
            return Err(StorageError::LimitExceeded);
        }
        let (name, value) = match condition {
            WriteCondition::Create => (header::IF_NONE_MATCH, vec![b'*']),
            WriteCondition::Match(tag) => (
                header::IF_MATCH,
                tag_bytes(tag).ok_or(StorageError::Configuration)?,
            ),
        };
        let mut request = self.request("PUT", key, bytes)?;
        request.headers_mut().insert(
            name,
            HeaderValue::from_bytes(&value).map_err(|_| StorageError::Configuration)?,
        );
        let response = nabedra_rt::time::timeout(REQUEST_TIMEOUT, self.client.request(request))
            .await
            .map_err(|_| StorageError::Ambiguous)?
            .map_err(|_| StorageError::Ambiguous)?;
        match response.status().as_u16() {
            412 => Err(StorageError::Conflict),
            400 | 401 | 403 | 411 | 413 | 414 | 417 => Err(StorageError::Unavailable),
            204 => {
                // The helper sends exactly Content-Length: 0. Accept absent CL
                // too, as HTTP defines 204 as bodyless. Never accept TE or a
                // positive/duplicate CL even though Hyper suppresses 204 bodies.
                let headers = response.headers();
                let lengths: Vec<_> = headers.get_all(header::CONTENT_LENGTH).iter().collect();
                if headers.contains_key(header::TRANSFER_ENCODING)
                    || lengths.len() > 1
                    || lengths
                        .first()
                        .is_some_and(|value| value.as_bytes() != b"0")
                {
                    return Err(StorageError::Ambiguous);
                }
                etag(headers).ok_or(StorageError::Ambiguous)
            }
            _ => Err(StorageError::Ambiguous),
        }
    }

    async fn list_keys(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<KeyPage, StorageError> {
        check_list_prefix(&self.namespace, prefix, false)?;
        validate_limit(limit)?;
        if let Some(key) = after {
            self.key(key)?;
            if !key.starts_with(prefix) {
                return Err(StorageError::InvalidPath);
            }
        }
        let bytes = self
            .maintenance(
                Maintenance::ListKeys {
                    prefix,
                    after,
                    limit,
                },
                200,
            )
            .await?;
        let page: KeyPage =
            serde_json::from_slice(&bytes).map_err(|_| StorageError::InvalidCatalog)?;
        if page.keys.len() > limit || page.keys.is_empty() && page.more {
            return Err(StorageError::InvalidCatalog);
        }
        let mut previous = after;
        for key in &page.keys {
            if !key.starts_with(prefix) || previous.is_some_and(|prev| prev >= key.as_str()) {
                return Err(StorageError::InvalidCatalog);
            }
            previous = Some(key);
        }
        Ok(page)
    }

    async fn list_versions(
        &self,
        prefix: &str,
        cursor: Option<&VersionCursor>,
        limit: usize,
    ) -> Result<VersionPage, StorageError> {
        check_list_prefix(&self.namespace, prefix, true)?;
        validate_limit(limit)?;
        check_cursor(prefix, cursor)?;
        let bytes = self
            .maintenance(
                Maintenance::ListVersions {
                    prefix,
                    cursor,
                    limit,
                },
                200,
            )
            .await?;
        let page = serde_json::from_slice(&bytes).map_err(|_| StorageError::InvalidCatalog)?;
        validate_version_page(prefix, cursor, limit, &page)?;
        Ok(page)
    }

    async fn delete_version(&self, key: &str, version_id: &str) -> Result<(), StorageError> {
        check_delete_version(&self.namespace, key, version_id)?;
        self.maintenance(Maintenance::DeleteVersion { key, version_id }, 204)
            .await?;
        Ok(())
    }
}
struct DeadlineReader<R> {
    inner: Pin<Box<R>>,
    deadline: Pin<Box<Sleep>>,
}
impl<R: AsyncRead> AsyncRead for DeadlineReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "Storage read timed out",
            )));
        }
        self.inner.as_mut().poll_read(cx, buf)
    }
}

#[cfg(test)]
pub(crate) mod startup_tests;

#[cfg(test)]
mod maintenance_tests {
    use super::*;
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    #[tokio::test]
    async fn maintenance_uses_scoped_pagination_and_exact_version_deletes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let namespace = Namespace::new("db").unwrap();
        let prefix = format!("db/tables/{}/", uuid::Uuid::from_u128(1));
        let key = format!("{prefix}file");
        let store = HttpStore::new(&base, namespace, "test-token", None).unwrap();

        let server_prefix = prefix.clone();
        let server_key = key.clone();
        let origin = tokio::spawn(async move {
            let request_response = [
                (
                    json!({"operation":"list_versions","prefix":server_prefix,"cursor":null,"limit":1}),
                    Some(json!({
                        "versions":[{"key":server_key,"version_id":"opaque-version"}],
                        "next":{"key":server_key,"version_id":"opaque-version"}
                    })),
                ),
                (
                    json!({"operation":"list_versions","prefix":server_prefix,"cursor":{"key":server_key,"version_id":"opaque-version"},"limit":1}),
                    Some(
                        json!({"versions":[{"key":server_key,"version_id":"delete-marker"}],"next":null}),
                    ),
                ),
                (
                    json!({"operation":"delete_version","key":server_key,"version_id":"delete-marker"}),
                    None,
                ),
            ];
            for (expected, reply) in request_response {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                assert_eq!(line, "POST /v1/maintenance HTTP/1.1\r\n");
                let mut length: usize = 0;
                let mut bearer = false;
                loop {
                    line.clear();
                    assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                    bearer |= line.eq_ignore_ascii_case("authorization: Bearer test-token\r\n");
                }
                assert!(bearer);
                let mut body = vec![0; length];
                stream.read_exact(&mut body).await.unwrap();
                assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), expected);
                let response = match reply {
                    Some(reply) => {
                        let body = reply.to_string();
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    }
                    None => "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n".to_owned(),
                };
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });

        let first = store.list_versions(&prefix, None, 1).await.unwrap();
        assert_eq!(first.versions[0].version_id, "opaque-version");
        let second = store
            .list_versions(&prefix, first.next.as_ref(), 1)
            .await
            .unwrap();
        assert_eq!(second.versions[0].version_id, "delete-marker");
        assert_eq!(second.next, None);
        assert_eq!(
            store.delete_version("db/catalog.json", "null").await,
            Err(StorageError::InvalidPath)
        );
        store
            .delete_version(&key, &second.versions[0].version_id)
            .await
            .unwrap();
        origin.await.unwrap();
    }
}
