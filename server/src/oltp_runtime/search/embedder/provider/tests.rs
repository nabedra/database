use super::*;
use crate::oltp_replication::types::Text;
use hyper::{Response, StatusCode, body::Incoming, server::conn::http1, service::service_fn};
use nabedra_rt::{net::AnyListener, task, time};
use serde_json::{Value, json};
use std::{convert::Infallible, net::Ipv4Addr};
use tokio::sync::oneshot;

pub(crate) struct FakeProvider {
    addr: SocketAddr,
    observed: oneshot::Receiver<(String, String, String, Value)>,
    task: tokio::task::JoinHandle<()>,
    pub(crate) credential: PathBuf,
}

impl FakeProvider {
    async fn start(status: StatusCode, reply: String, delay: impl Into<Option<Duration>>) -> Self {
        Self::serve(move |_| (status, reply.clone()), delay.into()).await
    }

    pub(crate) async fn serve(
        reply: impl Fn(&Value) -> (StatusCode, String) + Send + Sync + 'static,
        delay: Option<Duration>,
    ) -> Self {
        let listener = AnyListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let credential = std::env::temp_dir().join(format!(
            "nabedra-fake-provider-{}",
            nabedra_rt::ids::uuid_v4()
        ));
        std::fs::write(&credential, "fake-key\n").unwrap();
        let (send, observed) = oneshot::channel();
        let send = std::sync::Mutex::new(Some(send));
        let task = task::spawn(async move {
            loop {
                let (conn, _) = listener.accept().await.unwrap();
                let service = service_fn(|req: Request<Incoming>| {
                    let send = send.lock().unwrap().take();
                    let reply = &reply;
                    async move {
                        let method = req.method().to_string();
                        let path = req.uri().path().to_string();
                        let host = req.headers()[header::HOST].to_str().unwrap().to_owned();
                        assert_eq!(req.headers()[header::AUTHORIZATION], "Bearer fake-key");
                        let bytes = req.collect().await.unwrap().to_bytes();
                        let body = serde_json::from_slice(&bytes).unwrap();
                        let (status, reply) = reply(&body);
                        if let Some(send) = send {
                            let _ = send.send((method, path, host, body));
                        }
                        match delay {
                            Some(delay) => time::sleep(delay).await,
                            None => std::future::pending::<()>().await,
                        }
                        let response = Response::builder()
                            .status(status)
                            .header(header::LOCATION, "http://127.0.0.1:9/other")
                            .body(Full::new(Bytes::from(reply)))
                            .unwrap();
                        Ok::<_, Infallible>(response)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(conn.plain()), service)
                    .await;
            }
        });
        Self {
            addr,
            observed,
            task,
            credential,
        }
    }

    pub(crate) fn model(&self) -> EmbedModel {
        EmbedModel {
            name: Text::try_from("docs").unwrap(),
            endpoint: Text::new(format!("http://{}", self.addr)).unwrap(),
            model: Text::try_from("example").unwrap(),
            dim: 2,
            credential_ref: Text::try_from("test").unwrap(),
            max_batch: 2,
            max_rps: 100,
            allow_hosts: vec![Text::try_from("127.0.0.1").unwrap()],
        }
    }

    fn config(&self) -> ProviderConfig {
        ProviderConfig {
            timeout: Duration::from_secs(2),
            private_ips: vec![self.addr.ip()],
            credentials: [(
                "test".into(),
                CredentialConfig {
                    source: CredentialRef::File(self.credential.clone()),
                    allow_hosts: vec![self.addr.ip().to_string()],
                },
            )]
            .into(),
        }
    }
}

impl Drop for FakeProvider {
    fn drop(&mut self) {
        self.task.abort();
        let _ = std::fs::remove_file(&self.credential);
    }
}

fn valid_reply() -> String {
    json!({
        "object": "list",
        "data": [
            {"object": "embedding", "embedding": [2.0, 4.0], "index": 1},
            {"object": "embedding", "embedding": [1.0, 3.0], "index": 0}
        ]
    })
    .to_string()
}

#[tokio::test]
async fn vs12_provider_answers_batch_in_input_order() {
    let mut fake = FakeProvider::start(StatusCode::OK, valid_reply(), Duration::ZERO).await;
    let provider = HttpProvider::new(fake.config(), RootCertStore::empty()).unwrap();
    let result = provider
        .embed(&fake.model(), &["one", "two"], EmbedCall::Rows)
        .await
        .unwrap();
    assert_eq!(result, [vec![1.0, 3.0], vec![2.0, 4.0]]);
    let (method, path, host, body) = (&mut fake.observed).await.unwrap();
    assert_eq!(method, "POST");
    assert_eq!(path, "/v1/embeddings");
    assert_eq!(host, fake.addr.to_string());
    assert_eq!(body, json!({"model": "example", "input": ["one", "two"]}));
}

#[tokio::test]
async fn vs13_provider_failures_never_expose_provider_content() {
    for (status, expected) in [
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "embedding provider returned an error",
        ),
        (
            StatusCode::TOO_MANY_REQUESTS,
            "embedding provider rate limited the request",
        ),
        (
            StatusCode::TEMPORARY_REDIRECT,
            "embedding provider redirected the request",
        ),
    ] {
        let mut fake = FakeProvider::start(status, "sensitive body".into(), Duration::ZERO).await;
        let provider = HttpProvider::new(fake.config(), RootCertStore::empty()).unwrap();
        let error = provider.embed(&fake.model(), &["one"], EmbedCall::Rows).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::SearchUnavailable);
        assert_eq!(error.message, expected);
        (&mut fake.observed).await.unwrap();
    }
}

#[tokio::test]
async fn vs12_a_provider_4xx_refuses_only_the_query_text_except_provider_auth_and_throttling() {
    for (status, code) in [
        (400, ErrorCode::ValidationError),
        (404, ErrorCode::ValidationError),
        (408, ErrorCode::ValidationError),
        (413, ErrorCode::ValidationError),
        (422, ErrorCode::ValidationError),
        (499, ErrorCode::ValidationError),
        (401, ErrorCode::SearchUnavailable),
        (403, ErrorCode::SearchUnavailable),
        (429, ErrorCode::SearchUnavailable),
        (500, ErrorCode::SearchUnavailable),
    ] {
        let status = StatusCode::from_u16(status).unwrap();
        let mut fake = FakeProvider::start(status, "sensitive body".into(), Duration::ZERO).await;
        let provider = HttpProvider::new(fake.config(), RootCertStore::empty()).unwrap();
        let deadline = time::now() + Duration::from_secs(5);
        let error = provider
            .embed(&fake.model(), &["question"], EmbedCall::Query { deadline })
            .await
            .unwrap_err();
        assert_eq!(error.code, code, "{status}");
        assert!(!error.message.contains("sensitive body"));
        (&mut fake.observed).await.unwrap();
    }
}

#[tokio::test]
async fn vs13_provider_times_out_on_late_and_missing_answers() {
    for delay in [Some(Duration::from_millis(250)), None] {
        let fake = FakeProvider::start(StatusCode::OK, valid_reply(), delay).await;
        let mut config = fake.config();
        config.timeout = Duration::from_millis(25);
        let provider = HttpProvider::new(config, RootCertStore::empty()).unwrap();
        let error = time::timeout(
            Duration::from_secs(1),
            provider.embed(&fake.model(), &["one", "two"], EmbedCall::Rows),
        )
        .await
        .expect("the provider must enforce its deadline")
        .unwrap_err();
        assert_eq!(error.message, "embedding provider deadline exceeded");
    }
}

#[tokio::test]
async fn vs17_provider_refuses_oversize_reply() {
    let fake = FakeProvider::start(
        StatusCode::OK,
        format!("{}{}", " ".repeat(8192), valid_reply()),
        Duration::ZERO,
    )
    .await;
    let provider = HttpProvider::new(fake.config(), RootCertStore::empty()).unwrap();
    let error = provider
        .embed(&fake.model(), &["one", "two"], EmbedCall::Rows)
        .await
        .unwrap_err();
    assert_eq!(
        error.message,
        "embedding provider reply exceeds its byte limit"
    );
}

#[test]
fn vs17_provider_refuses_malformed_and_duplicate_vectors() {
    for body in [
        r#"{"data":[{"index":0,"embedding":[1]}]}"#,
        r#"{"data":[{"index":0,"embedding":[1,NaN]}]}"#,
        r#"{"data":[{"index":0,"embedding":[1,1e100]}]}"#,
        r#"{"data":[{"index":2,"embedding":[1,2]}]}"#,
    ] {
        assert!(decode_reply(body.as_bytes(), 1, 2).is_err(), "{body}");
    }
    let twice = br#"{"data":[{"index":0,"embedding":[1,2]},{"index":0,"embedding":[3,4]}]}"#;
    assert!(decode_reply(twice, 2, 2).is_err());
    let missing = br#"{"data":[{"index":0,"embedding":[1,2]}]}"#;
    assert!(decode_reply(missing, 2, 2).is_err());
}

#[tokio::test]
async fn vs17_provider_checks_every_dns_answer_and_dials_the_checked_address() {
    fn resolve_test(host: &str, port: u16) -> SearchFuture<'_, Vec<SocketAddr>> {
        Box::pin(async move {
            assert_eq!(host, "trusted.invalid");
            Ok(vec![SocketAddr::from((Ipv4Addr::LOCALHOST, port))])
        })
    }
    fn resolve_mixed(host: &str, port: u16) -> SearchFuture<'_, Vec<SocketAddr>> {
        Box::pin(async move {
            let mut addresses = resolve_test(host, port).await.unwrap();
            addresses.push(SocketAddr::from(([169, 254, 169, 254], port)));
            Ok(addresses)
        })
    }
    fn resolve_excess(_: &str, port: u16) -> SearchFuture<'_, Vec<SocketAddr>> {
        Box::pin(async move {
            Ok(vec![
                SocketAddr::from((Ipv4Addr::LOCALHOST, port));
                MAX_DNS_ADDRESSES + 1
            ])
        })
    }
    let mut fake = FakeProvider::start(StatusCode::OK, valid_reply(), Duration::ZERO).await;
    let mut model = fake.model();
    model.endpoint = Text::new(format!("http://trusted.invalid:{}", fake.addr.port())).unwrap();
    let mut config = fake.config();
    config.credentials.get_mut("test").unwrap().allow_hosts = vec!["TRUSTED.invalid".into()];
    let mut provider = HttpProvider::new(config, RootCertStore::empty()).unwrap();
    provider.resolve = resolve_test;
    let error = provider.embed(&model, &["one", "two"], EmbedCall::Rows).await.unwrap_err();
    assert_eq!(error.message, "embedding provider host is not allowed");
    model.allow_hosts = vec![Text::try_from("trusted.invalid").unwrap()];
    for resolve in [resolve_mixed as Resolve, resolve_excess] {
        provider.resolve = resolve;
        let error = provider.embed(&model, &["one", "two"], EmbedCall::Rows).await.unwrap_err();
        assert_eq!(
            error.message,
            "embedding provider resolved to a disallowed address"
        );
    }
    provider.resolve = resolve_test;
    assert!(provider.embed(&model, &["one", "two"], EmbedCall::Rows).await.is_ok());
    let (_, _, host, _) = (&mut fake.observed).await.unwrap();
    assert_eq!(host, format!("trusted.invalid:{}", fake.addr.port()));
}

#[test]
fn vs17_provider_refuses_nonpublic_address_ranges() {
    for ip in [
        "0.0.0.0",
        "10.0.0.1",
        "100.64.0.1",
        "127.0.0.1",
        "169.254.169.254",
        "172.16.1.2",
        "192.168.1.2",
        "224.0.0.1",
        "::",
        "::1",
        "::ffff:127.0.0.1",
        "fc00::1",
        "fe80::1",
        "ff00::1",
        "64:ff9b::127.0.0.1",
        "2002:7f00:1::",
    ] {
        assert!(!public_ip(ip.parse().unwrap()), "{ip}");
    }
    for ip in ["1.1.1.1", "2606:4700::1111", "::ffff:1.1.1.1"] {
        assert!(public_ip(ip.parse().unwrap()), "{ip}");
    }
}

#[tokio::test]
async fn vs17_provider_local_key_rejects_a_control_allowed_host() {
    fn resolve_redirected(_: &str, port: u16) -> SearchFuture<'_, Vec<SocketAddr>> {
        Box::pin(async move { Ok(vec![SocketAddr::from((Ipv4Addr::LOCALHOST, port))]) })
    }

    let mut fake = FakeProvider::start(StatusCode::OK, valid_reply(), Duration::ZERO).await;
    let mut model = fake.model();
    model.endpoint = Text::new(format!("http://redirected.invalid:{}", fake.addr.port())).unwrap();
    model.allow_hosts = vec![Text::try_from("redirected.invalid").unwrap()];
    let mut config = fake.config();
    config.credentials.insert(
        "other-key".into(),
        CredentialConfig {
            source: CredentialRef::File(fake.credential.clone()),
            allow_hosts: vec!["redirected.invalid".into()],
        },
    );
    let mut provider = HttpProvider::new(config, RootCertStore::empty()).unwrap();
    provider.resolve = resolve_redirected;
    let error = provider.embed(&model, &["a", "b"], EmbedCall::Rows).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
    assert_eq!(
        error.message,
        "embedding credential is not allowed for this host"
    );
    assert!(matches!(
        fake.observed.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn vs17_provider_requires_https_for_public_dns_answers() {
    fn resolve_public(_: &str, port: u16) -> SearchFuture<'_, Vec<SocketAddr>> {
        Box::pin(async move {
            Ok(vec![
                SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
                SocketAddr::from(([1, 1, 1, 1], port)),
                SocketAddr::from((
                    "::ffff:1.1.1.1".parse::<std::net::Ipv6Addr>().unwrap(),
                    port,
                )),
            ])
        })
    }

    let mut fake = FakeProvider::start(StatusCode::OK, valid_reply(), Duration::ZERO).await;
    let mut config = fake.config();
    // Even an explicitly listed public IP still needs TLS. Use a missing key
    // so a failed guard can never dial the public DNS answers in this test.
    config.private_ips.push("1.1.1.1".parse().unwrap());
    config.credentials.get_mut("test").unwrap().source =
        CredentialRef::File(fake.credential.with_extension("missing"));
    let mut provider = HttpProvider::new(config, RootCertStore::empty()).unwrap();
    provider.resolve = resolve_public;
    let mut model = fake.model();
    let error = provider.embed(&model, &["a"], EmbedCall::Rows).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
    assert_eq!(
        error.message,
        "embedding provider requires HTTPS for non-private addresses"
    );

    model.endpoint = Text::new(format!("https://{}", fake.addr)).unwrap();
    let error = provider.embed(&model, &["a"], EmbedCall::Rows).await.unwrap_err();
    assert_eq!(
        error.message,
        "embedding provider credentials are unavailable"
    );
    assert!(matches!(
        fake.observed.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn vs17_provider_bounds_text_and_requires_local_credentials() {
    let fake = FakeProvider::start(StatusCode::OK, valid_reply(), Duration::ZERO).await;
    let provider = HttpProvider::new(fake.config(), RootCertStore::empty()).unwrap();
    let mut model = fake.model();
    let oversize = "x".repeat(MAX_TEXT_BYTES + 1);
    for input in [&[][..], &["a", "b", "c"][..], &[oversize.as_str()][..]] {
        assert_eq!(
            provider.embed(&model, input, EmbedCall::Rows).await.unwrap_err().message,
            "embedding input exceeds its bound"
        );
    }
    for dim in [0, 4097] {
        model.dim = dim;
        assert_eq!(
            provider.embed(&model, &["a"], EmbedCall::Rows).await.unwrap_err().message,
            "embedding input exceeds its bound"
        );
    }
    model.dim = 2;
    model.max_batch = 2048;
    assert_eq!(
        provider
            .embed(&model, &["a"; MAX_BATCH + 1], EmbedCall::Rows)
            .await
            .unwrap_err()
            .message,
        "embedding input exceeds its bound"
    );
    model.credential_ref = Text::try_from("file:/etc/passwd").unwrap();
    assert_eq!(
        provider.embed(&model, &["a"], EmbedCall::Rows).await.unwrap_err().message,
        "embedding provider credentials are unavailable"
    );
}

#[tokio::test]
async fn vs17_provider_rejects_endpoints_with_extra_authority_or_uri_data() {
    let fake = FakeProvider::start(StatusCode::OK, valid_reply(), Duration::ZERO).await;
    let provider = HttpProvider::new(fake.config(), RootCertStore::empty()).unwrap();
    let mut model = fake.model();
    for url in [
        format!("http://secret@{}/v1/embeddings", fake.addr),
        format!("http://{}/v1/embeddings?token=secret", fake.addr),
        format!("http://{}/v1/embeddings#secret", fake.addr),
        "http://127.0.0.1:0/v1/embeddings".into(),
        "ftp://127.0.0.1/v1/embeddings".into(),
    ] {
        model.endpoint = Text::new(url).unwrap();
        assert_eq!(
            provider.embed(&model, &["a"], EmbedCall::Rows).await.unwrap_err().message,
            "invalid embedding provider endpoint"
        );
    }
}

#[test]
fn vs17_provider_limits_credentials_and_marks_headers_sensitive() {
    assert!(authorization(b"bearer-123\n").unwrap().is_sensitive());
    for token in [
        b"".as_slice(),
        b"a\r\nb",
        b" \n",
        &[b'x'; MAX_CREDENTIAL_BYTES + 1],
    ] {
        assert!(authorization(token).is_err());
    }
    assert!(file_authorization(&std::env::temp_dir()).is_err());
}

#[test]
fn vs17_provider_requires_a_deadline_shorter_than_the_maximum_lease() {
    for timeout in [Duration::ZERO, Duration::from_secs(60)] {
        let config = ProviderConfig {
            timeout,
            ..ProviderConfig::default()
        };
        assert!(HttpProvider::new(config, RootCertStore::empty()).is_err());
    }
}
