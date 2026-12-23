//! OLAP S3 adapter. Provider setup and SDK types stay behind the `s3` feature.
use super::{
    Clock, Download, KeyPage, Namespace, ObjectAccessError, ObjectKey, ObjectStore, ObjectVersion,
    Sent, Storage, StorageError, VersionCursor, VersionPage, WriteCondition,
    listing::{
        check_cursor, check_delete_version, check_list_prefix, validate_limit,
        validate_version_page,
    },
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::{
    Client,
    config::{
        ConfigBag, Intercept, RuntimeComponents,
        interceptors::{
            BeforeDeserializationInterceptorContextRef, BeforeTransmitInterceptorContextRef,
        },
        retry::RetryConfig,
    },
    primitives::ByteStream,
};
use aws_smithy_types::config_bag::{Storable, StoreReplace};
use aws_types::service_config::ServiceConfigKey;

#[derive(Clone)]
struct Addressing {
    endpoint: Option<String>,
    path_style: bool,
}
impl Addressing {
    fn load(config: &aws_config::SdkConfig) -> Result<Self, StorageError> {
        let key = ServiceConfigKey::builder()
            .service_id("S3")
            .env("AWS_ENDPOINT_URL")
            .profile("endpoint_url")
            .build()
            .expect("S3 endpoint configuration key");
        let endpoint = config
            .service_config()
            .and_then(|service| service.load_config(key))
            .or_else(|| config.endpoint_url().map(str::to_owned));
        let path_style = match std::env::var("NABEDRA_S3_FORCE_PATH_STYLE").as_deref() {
            Err(std::env::VarError::NotPresent) | Ok("false") => false,
            Ok("true") => true,
            _ => return Err(StorageError::Configuration),
        };
        Ok(Self {
            endpoint,
            path_style,
        })
    }

    /// The first S3 client of the process fixes the addressing for all later
    /// clients. A running process never moves to another store after a profile
    /// edit, and serverless request clients reuse the startup addressing without
    /// reading AWS profile files per request.
    async fn process<F, Fut>(load: F) -> Result<Self, StorageError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Self, StorageError>>,
    {
        static PROCESS: tokio::sync::OnceCell<Addressing> = tokio::sync::OnceCell::const_new();
        PROCESS.get_or_try_init(load).await.cloned()
    }

    fn configure(&self, builder: &mut aws_sdk_s3::config::Builder) {
        builder.set_endpoint_url(self.endpoint.clone());
        builder.set_force_path_style(Some(self.path_style));
    }
}

/// Compares the clock of this machine with the date of each answer.
#[derive(Debug)]
struct Dates;
impl Storable for Sent {
    type Storer = StoreReplace<Self>;
}
type Done = Result<(), Box<dyn std::error::Error + Send + Sync>>;
impl Intercept for Dates {
    fn name(&self) -> &'static str {
        "Dates"
    }
    fn read_before_transmit(
        &self,
        _: &BeforeTransmitInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        config: &mut ConfigBag,
    ) -> Done {
        config.interceptor_state().store_put(Clock::sent());
        Ok(())
    }
    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        config: &mut ConfigBag,
    ) -> Done {
        if let Some(sent) = config.load::<Sent>() {
            Clock::of_process().answered(*sent, context.response().headers().get("date"));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct S3Store {
    namespace: Namespace,
    bucket: String,
    worker_owned: bool,
    addressing: Addressing,
    reads: Client,
    writes: Client,
    #[cfg(test)]
    snapshot: Option<aws_sdk_s3::config::Credentials>,
    reservation: Option<std::sync::Arc<dyn Send + Sync>>,
}
/// Where this server keeps its database.
static OWN_PLACE: std::sync::OnceLock<(String, String)> = std::sync::OnceLock::new();

/// The bucket and the prefix of the database, once the server opened them.
pub(crate) fn own_place() -> Option<(&'static str, &'static str)> {
    OWN_PLACE
        .get()
        .map(|(bucket, prefix)| (&**bucket, &**prefix))
}

/// A client with the identity and the region that the server itself has.
pub(super) async fn own_client() -> Result<Client, StorageError> {
    Ok(client(None).await?.0)
}

async fn client(region: Option<&str>) -> Result<(Client, Addressing), StorageError> {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .http_client(crate::aws_http::https_client());
    if let Some(region) = region {
        if !super::context::valid_region(region) {
            return Err(StorageError::Configuration);
        }
        loader = loader.region(aws_sdk_s3::config::Region::new(region.to_owned()));
    }
    let config = loader.load().await;
    if config.region().is_none() {
        return Err(StorageError::Configuration);
    }
    let mut builder = aws_sdk_s3::config::Builder::from(&config)
        .timeout_config(
            aws_sdk_s3::config::timeout::TimeoutConfig::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .read_timeout(std::time::Duration::from_secs(30))
                .operation_timeout(std::time::Duration::from_secs(30))
                .build(),
        )
        .retry_config(RetryConfig::disabled())
        .interceptor(Dates);
    let addressing = Addressing::process(|| async { Addressing::load(&config) }).await?;
    addressing.configure(&mut builder);
    Ok((Client::from_conf(builder.build()), addressing))
}

impl S3Store {
    /// Uses the standard server-side credential and region provider chains.
    /// The caller supplies configuration explicitly; this never reads .env files.
    pub async fn connect(bucket: &str, namespace: Namespace) -> Result<Self, StorageError> {
        Self::connect_region(bucket, namespace, None).await
    }
    pub async fn connect_region(
        bucket: &str,
        namespace: Namespace,
        region: Option<&str>,
    ) -> Result<Self, StorageError> {
        // General purpose bucket names only; reject ARNs, URLs and access points.
        if !(3..=63).contains(&bucket.len())
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.')
            || !bucket.as_bytes()[0].is_ascii_alphanumeric()
            || !bucket.as_bytes()[bucket.len() - 1].is_ascii_alphanumeric()
            || bucket.contains("..")
            || bucket.parse::<std::net::Ipv4Addr>().is_ok()
        {
            return Err(StorageError::Configuration);
        }
        let (writes, addressing) = client(region).await?;
        let _ = OWN_PLACE.set((bucket.into(), namespace.as_str().into()));
        Ok(Self {
            #[cfg(test)]
            snapshot: None,
            reservation: None,
            namespace,
            bucket: bucket.into(),
            worker_owned: true,
            addressing,
            reads: writes.clone(),
            writes,
        })
    }
}
impl S3Store {
    pub async fn from_context(
        context: &super::context::RequestContext,
    ) -> Result<Self, StorageError> {
        let now = nabedra_rt::time::wall_now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| StorageError::Configuration)?
            .as_secs();
        context.validate(now)?;
        let c = context.credentials();
        let credentials = aws_sdk_s3::config::Credentials::new(
            &c.access_key_id,
            &c.secret_access_key,
            c.session_token.clone(),
            None,
            "nabedra-gateway-snapshot",
        );
        // Load only operator addressing settings. The request context supplies
        // the identity and region and has no endpoint field.
        let region = aws_sdk_s3::config::Region::new(context.region().to_owned());
        let addressing = Addressing::process(|| async {
            let loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
                .http_client(crate::aws_http::https_client())
                .region(region.clone())
                .no_credentials();
            // Keep the one-time SDK loader out of the request grant future.
            let config = Box::pin(loader.load()).await;
            Addressing::load(&config)
        })
        .await?;
        let mut builder = aws_sdk_s3::config::Builder::new()
            .behavior_version_latest()
            .http_client(crate::aws_http::https_client())
            .region(region)
            .credentials_provider(credentials.clone())
            .timeout_config(
                aws_sdk_s3::config::timeout::TimeoutConfig::builder()
                    .connect_timeout(std::time::Duration::from_secs(5))
                    .read_timeout(std::time::Duration::from_secs(30))
                    .operation_timeout(std::time::Duration::from_secs(30))
                    .build(),
            )
            .retry_config(RetryConfig::disabled())
            .interceptor(Dates);
        addressing.configure(&mut builder);
        let writes = Client::from_conf(builder.build());
        Ok(Self {
            #[cfg(test)]
            snapshot: Some(credentials),
            reservation: None,
            namespace: context.namespace()?,
            bucket: context.bucket().into(),
            worker_owned: false,
            addressing,
            reads: writes.clone(),
            writes,
        })
    }
    pub(crate) fn retain_reservation(&mut self, reservation: std::sync::Arc<dyn Send + Sync>) {
        self.reservation = Some(reservation);
    }
    pub(crate) fn is_worker_owned(&self) -> bool {
        self.worker_owned
    }
    pub fn region(&self) -> &str {
        self.writes
            .config()
            .region()
            .expect("validated region")
            .as_ref()
    }
    pub(crate) fn endpoint_override(&self) -> Option<&str> {
        self.addressing.endpoint.as_deref()
    }
    pub(crate) fn force_path_style(&self) -> bool {
        self.addressing.path_style
    }
    fn check_key(&self, key: &str) -> Result<(), StorageError> {
        let relative = key
            .strip_prefix(self.namespace.as_str())
            .ok_or(StorageError::InvalidPath)?;
        ObjectKey::parse_relative(relative).map(|_| ())
    }
    async fn get_with_access_error(
        &self,
        key: &str,
        range: Option<std::ops::Range<u64>>,
    ) -> Result<Download, ObjectAccessError> {
        self.check_key(key)?;
        let range = range.map(|range| format!("bytes={}-{}", range.start, range.end - 1));
        // OLAP-9: SDK retries are off; a throttled or failed GET is retried a
        // bounded number of times with full jitter. GET is idempotent.
        let response = super::common::retry_reads(
            || async {
                self.reads
                    .get_object()
                    .bucket(&self.bucket)
                    .key(key)
                    .set_range(range.clone())
                    .send()
                    .await
                    .map_err(|error| {
                        let status = error.raw_response().map(|r| r.status().as_u16());
                        (
                            access_error(status, error.as_service_error().and_then(|e| e.code())),
                            transient(status),
                        )
                    })
            },
            |(_, transient)| *transient,
        )
        .await
        .map_err(|(error, _)| error)?;
        let etag = response
            .e_tag
            .filter(|s| !s.is_empty())
            .ok_or(StorageError::Unavailable)?;
        Ok(Download::new(
            DeadlineReader {
                reader: response.body.into_async_read(),
                deadline: Box::pin(nabedra_rt::time::sleep(std::time::Duration::from_secs(30))),
            },
            etag,
        ))
    }
}
/// A failed request with no response (connect, dispatch or timeout) or a 5xx,
/// including 503 SlowDown, may succeed when an idempotent read is repeated.
fn transient(status: Option<u16>) -> bool {
    matches!(status, None | Some(500..=599))
}
fn access_error(status: Option<u16>, code: Option<&str>) -> ObjectAccessError {
    match status {
        Some(401 | 403) => ObjectAccessError::Denied,
        Some(404) if code != Some("NoSuchBucket") => StorageError::NotFound.into(),
        _ => StorageError::Unavailable.into(),
    }
}
impl ObjectStore for S3Store {
    fn clock(&self) -> Option<&Clock> {
        Some(Clock::of_process())
    }
    async fn get(&self, key: &str) -> Result<Download, StorageError> {
        self.get_with_access_error(key, None)
            .await
            .map_err(ObjectAccessError::into_storage_error)
    }
    async fn get_range(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Download, StorageError> {
        if range.is_empty() {
            return Err(StorageError::InvalidPath);
        }
        self.get_with_access_error(key, Some(range))
            .await
            .map_err(ObjectAccessError::into_storage_error)
    }
    /// HeadObject needs the same s3:GetObject permission and transfers no body
    /// (OLAP-5: the old probe opened a full GET per object).
    async fn authorize_get(&self, key: &str) -> Result<(), ObjectAccessError> {
        self.check_key(key)?;
        super::common::retry_reads(
            || async {
                self.reads
                    .head_object()
                    .bucket(&self.bucket)
                    .key(key)
                    .send()
                    .await
                    .map(drop)
                    .map_err(|error| {
                        let status = error.raw_response().map(|r| r.status().as_u16());
                        (access_error(status, None), transient(status))
                    })
            },
            |(_, transient)| *transient,
        )
        .await
        .map_err(|(error, _)| error)
    }
    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        self.check_key(key)?;
        if !ObjectKey::parse_relative(
            key.strip_prefix(self.namespace.as_str())
                .ok_or(StorageError::InvalidPath)?,
        )?
        .permits_match()
            && matches!(condition, WriteCondition::Match(_))
        {
            return Err(StorageError::InvalidPath);
        }
        let size = bytes.len() as u64;
        let builder = self
            .writes
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(ByteStream::from(bytes));
        let builder = match condition {
            WriteCondition::Create => builder.if_none_match("*"),
            WriteCondition::Match(etag) => builder.if_match(etag),
        };
        // A slow line gets the time that a large file takes at 1 MB each second.
        let time = std::time::Duration::from_secs(30 + size / 1_000_000);
        let timeout = aws_sdk_s3::config::timeout::TimeoutConfig::builder()
            .read_timeout(time)
            .operation_timeout(time)
            .build();
        let own = aws_sdk_s3::config::Config::builder().timeout_config(timeout);
        let sent = builder.customize().config_override(own).send();
        let response = sent.await.map_err(|error| {
            match error.raw_response().map(|r| r.status().as_u16()) {
                Some(409 | 412) => StorageError::Conflict,
                Some(400..=499) => StorageError::Unavailable,
                _ => StorageError::Ambiguous,
            }
        })?;
        response
            .e_tag
            .filter(|s| !s.is_empty())
            .ok_or(StorageError::Ambiguous)
    }

    async fn list_keys(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<KeyPage, StorageError> {
        check_list_prefix(&self.namespace, prefix, false)?;
        validate_limit(limit)?;
        if after.is_some_and(|key| !key.starts_with(prefix)) {
            return Err(StorageError::InvalidPath);
        }
        let response = self
            .reads
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(prefix)
            .set_start_after(after.map(str::to_owned))
            .max_keys(limit as i32)
            .send()
            .await
            .map_err(|_| StorageError::Unavailable)?;
        Ok(KeyPage {
            keys: response
                .contents()
                .iter()
                .map(|object| {
                    object
                        .key()
                        .map(str::to_owned)
                        .ok_or(StorageError::InvalidCatalog)
                })
                .collect::<Result<_, _>>()?,
            more: response
                .is_truncated()
                .ok_or(StorageError::InvalidCatalog)?,
        })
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
        let response = self
            .reads
            .list_object_versions()
            .bucket(&self.bucket)
            .prefix(prefix)
            .max_keys(limit as i32)
            .set_key_marker(cursor.map(|cursor| cursor.key.clone()))
            .set_version_id_marker(cursor.and_then(|cursor| cursor.version_id.clone()))
            .send()
            .await
            .map_err(|_| StorageError::Unavailable)?;
        let version = |key: Option<&str>,
                       id: Option<&str>,
                       latest: Option<bool>,
                       modified: Option<&aws_sdk_s3::primitives::DateTime>| {
            Ok((
                ObjectVersion {
                    key: key.ok_or(StorageError::InvalidCatalog)?.to_owned(),
                    version_id: id.ok_or(StorageError::InvalidCatalog)?.to_owned(),
                },
                latest.ok_or(StorageError::InvalidCatalog)?,
                modified
                    .and_then(|time| u64::try_from(time.to_millis().ok()?).ok())
                    .ok_or(StorageError::InvalidCatalog)?,
            ))
        };
        let mut versions = response
            .versions()
            .iter()
            .map(|entry| {
                version(
                    entry.key(),
                    entry.version_id(),
                    entry.is_latest(),
                    entry.last_modified(),
                )
            })
            .chain(response.delete_markers().iter().map(|entry| {
                version(
                    entry.key(),
                    entry.version_id(),
                    entry.is_latest(),
                    entry.last_modified(),
                )
            }))
            .collect::<Result<Vec<_>, StorageError>>()?;
        // The SDK exposes delete markers in a separate array. Recombine
        // them with versions, placing the provider's current version first.
        versions.sort_by(|(a, a_current, _), (b, b_current, _)| {
            a.key.cmp(&b.key).then_with(|| b_current.cmp(a_current))
        });
        let (versions, modified_ms) = versions
            .into_iter()
            .map(|(item, _, modified)| (item, modified))
            .unzip();
        let next = if response
            .is_truncated()
            .ok_or(StorageError::InvalidCatalog)?
        {
            Some(VersionCursor {
                key: response
                    .next_key_marker()
                    .ok_or(StorageError::InvalidCatalog)?
                    .to_owned(),
                version_id: response.next_version_id_marker().map(str::to_owned),
            })
        } else {
            None
        };
        let page = VersionPage {
            versions,
            modified_ms,
            next,
        };
        validate_version_page(prefix, cursor, limit, &page)?;
        Ok(page)
    }

    async fn delete_version(&self, key: &str, version_id: &str) -> Result<(), StorageError> {
        check_delete_version(&self.namespace, key, version_id)?;
        match self
            .writes
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .version_id(version_id)
            .send()
            .await
        {
            Ok(_) => Ok(()),
            Err(error) if error.code() == Some("NoSuchVersion") => Ok(()),
            Err(_) => Err(StorageError::Unavailable),
        }
    }

    async fn delete_versions(&self, versions: &[ObjectVersion]) -> Result<(), StorageError> {
        use aws_sdk_s3::types::{Delete, ObjectIdentifier};

        validate_limit(versions.len())?;
        let mut objects = Vec::with_capacity(versions.len());
        for version in versions {
            check_delete_version(&self.namespace, &version.key, &version.version_id)?;
            let object = ObjectIdentifier::builder()
                .key(&version.key)
                .version_id(&version.version_id)
                .build()
                .map_err(|_| StorageError::InvalidPath)?;
            objects.push(object);
        }
        let delete = Delete::builder()
            .set_objects(Some(objects))
            .quiet(true)
            .build()
            .map_err(|_| StorageError::Configuration)?;
        let response = self
            .writes
            .delete_objects()
            .bucket(&self.bucket)
            .delete(delete)
            .send()
            .await
            .map_err(|_| StorageError::Unavailable)?;
        // S3 can report item failures in a successful HTTP response.
        if response
            .errors()
            .iter()
            .any(|error| error.code() != Some("NoSuchVersion"))
        {
            return Err(StorageError::Unavailable);
        }
        Ok(())
    }
}

impl Storage<S3Store> {
    /// Validate the namespace before loading the standard AWS provider chains.
    pub async fn connect(bucket: &str, namespace: Namespace) -> Result<Self, StorageError> {
        let backend = S3Store::connect(bucket, namespace.clone()).await?;
        Ok(Self::new(backend, namespace))
    }
}

#[cfg(test)]
impl S3Store {
    /// Contract-suite helper: an unconditional DELETE of a namespaced key.
    pub(crate) async fn test_delete(&self, key: &str) -> Result<(), StorageError> {
        self.check_key(key)?;
        self.writes
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map(drop)
            .map_err(|_| StorageError::Unavailable)
    }
    /// Contract-suite helper: one LIST page (at most 1,000 keys) under `prefix`.
    pub(crate) async fn test_list(&self, prefix: &str) -> Result<Vec<String>, StorageError> {
        if !prefix.starts_with(self.namespace.as_str()) {
            return Err(StorageError::InvalidPath);
        }
        let response = self
            .reads
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(prefix)
            .send()
            .await
            .map_err(|_| StorageError::Unavailable)?;
        let mut keys: Vec<String> = response
            .contents()
            .iter()
            .filter_map(|o| o.key().map(str::to_owned))
            .collect();
        keys.sort();
        Ok(keys)
    }
    pub(crate) async fn test_credentials(&self) -> aws_sdk_s3::config::Credentials {
        self.snapshot
            .as_ref()
            .expect("explicit customer snapshot")
            .clone()
    }
}

struct DeadlineReader<R> {
    reader: R,
    deadline: std::pin::Pin<Box<tokio::time::Sleep>>,
}
impl<R: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for DeadlineReader<R> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use std::future::Future;
        if self.deadline.as_mut().poll(cx).is_ready() {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "storage deadline",
            )));
        }
        std::pin::Pin::new(&mut self.reader).poll_read(cx, buf)
    }
}

#[cfg(test)]
mod addressing_tests {
    use super::*;
    const NAME: &str =
        "storage::s3::addressing_tests::serverless_clients_keep_the_process_endpoint";

    // The child runs this test alone, so the process addressing starts empty.
    #[tokio::test]
    async fn serverless_clients_keep_the_process_endpoint() {
        if let Some(profile) = std::env::var_os("NABEDRA_TEST_S3_ADDRESSING_CHILD") {
            let context: super::super::context::RequestContext =
                serde_json::from_value(serde_json::json!({
                    "version": 1, "bucket": "fixture-bucket", "region": "us-east-1",
                    "prefix": "fixture/", "credentials": {"access_key_id": "fixture-key",
                    "secret_access_key": "fixture-secret", "session_token": null,
                    "expires_at": null}
                }))
                .unwrap();
            let first = S3Store::from_context(&context).await.unwrap();
            assert_eq!(first.endpoint_override(), Some("http://localhost:9000"));
            std::fs::write(
                &profile,
                "[profile fixture]\nendpoint_url = http://localhost:9001\n",
            )
            .unwrap();
            let second = S3Store::from_context(&context).await.unwrap();
            assert_eq!(second.endpoint_override(), Some("http://localhost:9000"));
            return;
        }
        let profile = std::env::temp_dir().join(format!(
            "nabedra-s3-addressing-{}.ini",
            nabedra_rt::ids::uuid_v4()
        ));
        std::fs::write(
            &profile,
            "[profile fixture]\nendpoint_url = http://localhost:9000\n",
        )
        .unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NAME, "--nocapture"])
            .env_clear()
            .env("NABEDRA_TEST_S3_ADDRESSING_CHILD", &profile)
            .env("AWS_CONFIG_FILE", &profile)
            .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
            .env("AWS_PROFILE", "fixture")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .output()
            .unwrap();
        std::fs::remove_file(&profile).unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout} {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[cfg(test)]
mod live_context_probe {
    use super::*;
    /// Private opt-in probe. Launcher supplies a newly allocated prefix and
    /// explicit credentials only in child memory/environment, never a file.
    #[tokio::test]
    #[ignore = "requires explicitly authorized fresh live S3 fixture"]
    async fn explicit_context_first_use() {
        assert_eq!(
            std::env::var("NABEDRA_LIVE_CONTEXT_PROBE").ok().as_deref(),
            Some("1")
        );
        let context: super::super::context::RequestContext = serde_json::from_value(serde_json::json!({
            "version":1,"bucket":std::env::var("NABEDRA_S3_BUCKET").unwrap(),
            "region":std::env::var("AWS_REGION").or_else(|_|std::env::var("AWS_DEFAULT_REGION")).unwrap(),
            "prefix":std::env::var("NABEDRA_S3_PREFIX").unwrap(),
            "credentials":{"access_key_id":std::env::var("AWS_ACCESS_KEY_ID").unwrap(),
            "secret_access_key":std::env::var("AWS_SECRET_ACCESS_KEY").unwrap(),
            "session_token":std::env::var("AWS_SESSION_TOKEN").ok(),"expires_at":null}
        })).unwrap();
        eprintln!("live-context-probe phase=construct");
        let client = S3Store::from_context(&context).await.unwrap();
        eprintln!("live-context-probe phase=absent-get");
        let response = client
            .reads
            .get_object()
            .bucket(context.bucket())
            .key(format!(
                "{}catalog.json",
                context.namespace().unwrap().as_str()
            ))
            .send()
            .await;
        let error = match response {
            Err(error) => error,
            Ok(_) => panic!("fresh probe target already exists"),
        };
        let kind = match error.as_service_error().and_then(|e| e.code()) {
            Some("NoSuchKey") => "NoSuchKey",
            Some("AccessDenied") => "AccessDenied",
            Some("InvalidAccessKeyId") => "InvalidAccessKeyId",
            Some("SignatureDoesNotMatch") => "SignatureDoesNotMatch",
            Some("ExpiredToken") => "ExpiredToken",
            Some(_) => "OtherServiceError",
            None => {
                use aws_sdk_s3::error::SdkError;
                match &error {
                    SdkError::ConstructionFailure(_) => "ConstructionFailure",
                    SdkError::TimeoutError(_) => "TimeoutError",
                    SdkError::DispatchFailure(_) => "DispatchFailure",
                    SdkError::ResponseError(_) => "ResponseError",
                    _ => "OtherSdkError",
                }
            }
        };
        eprintln!("live-context-probe absent-get-kind={kind}");
        assert_eq!(kind, "NoSuchKey");
        let storage = Storage::new(client, context.namespace().unwrap());
        let owner = nabedra_rt::ids::uuid_v4();
        let fence = super::super::CatalogFence {
            run_id: nabedra_rt::ids::uuid_v4(),
            scheduler_term: 1,
        };
        eprintln!("live-context-probe phase=owned-init");
        let loaded = storage
            .initialize_owned_cluster_catalog(owner, fence, false)
            .await
            .unwrap();
        assert_eq!(loaded.catalog().owner_cluster, Some(owner));
        assert!(loaded.catalog().tables.is_empty());
        eprintln!("live-context-probe phase=read-list");
        let loaded = storage.load_cluster_catalog().await.unwrap();
        assert_eq!(loaded.catalog().fence, Some(fence));
        assert!(loaded.catalog().tables.is_empty());
        eprintln!("live-context-probe phase=catalog-compare-and-swap");
        let takeover = super::super::CatalogFence {
            scheduler_term: 2,
            ..fence
        };
        storage
            .fence_cluster_catalog(&loaded, takeover, super::super::FenceTransition::Takeover)
            .await
            .unwrap();
        let stale = super::super::CatalogFence {
            scheduler_term: 3,
            ..fence
        };
        assert!(matches!(
            storage
                .fence_cluster_catalog(&loaded, stale, super::super::FenceTransition::Takeover)
                .await,
            Err(StorageError::Conflict)
        ));
        let current = storage.load_cluster_catalog().await.unwrap();
        assert_eq!(current.catalog().fence, Some(takeover));
        assert_eq!(current.catalog().owner_cluster, Some(owner));
        eprintln!("live-context-probe phase=complete");
    }
}
