//! Synchronous startup validation. AWS resolution and TLS parsing belong to bootstrap.
use crate::{partition_size::PartitionSize, storage::Namespace};
#[cfg(test)]
use nabedra_resources::config::DIRECT_QUEUED_LIFETIME_ALLOWANCE_MS;
pub use nabedra_resources::config::{
    ConfigError, ExecutionConfig, MAX_RESULT_RETENTION_MS, QueueLifetime, QueueReplication,
    WorkerResources,
};
pub(crate) use nabedra_resources::config::{DIRECT_MARKER_RETENTION_MS, direct_oltp_default};
use std::{
    env::{self, VarError},
    fmt,
    fs::File,
    net::{IpAddr, Ipv4Addr},
    path::{Path, PathBuf},
};

/// Launch-time demand-idle reservation for newly negotiated OLAP streams.
#[cfg(feature = "olap")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OlapStreamIdle(std::num::NonZeroU64);

#[cfg(feature = "olap")]
impl Default for OlapStreamIdle {
    fn default() -> Self {
        Self(std::num::NonZeroU64::new(3_600_000).expect("one hour is nonzero"))
    }
}

#[cfg(feature = "olap")]
impl OlapStreamIdle {
    pub(crate) fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|name| env::var(name))
    }

    pub(crate) fn from_lookup(
        lookup: impl FnOnce(&str) -> Result<String, VarError>,
    ) -> Result<Self, ConfigError> {
        const INVALID: ConfigError = ConfigError::new(
            "NABEDRA_OLAP_STREAM_IDLE_MS must be a positive 64-bit millisecond duration",
        );
        let value = match lookup("NABEDRA_OLAP_STREAM_IDLE_MS") {
            Ok(value) => value,
            Err(VarError::NotPresent) => return Ok(Self::default()),
            Err(VarError::NotUnicode(_)) => return Err(INVALID),
        };
        if !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(INVALID);
        }
        value.parse().map(Self).map_err(|_| INVALID)
    }

    pub(crate) fn as_millis(self) -> u64 {
        self.0.get()
    }
}
/// Plain inputs for the future CLI parser.
#[derive(Debug, Clone, clap::Args)]
pub struct ServeOptions {
    /// Fence a previous stopped local run and abandon its pending memory queue.
    #[arg(long, default_value_t = false)]
    pub cold_start: bool,
    /// JSON execution limits; when supplied these override legacy queue and partition flags.
    #[arg(long)]
    pub execution_config: Option<PathBuf>,
    /// JSON worker limits; when supplied max_threads overrides --workers.
    #[arg(long)]
    pub resources_config: Option<PathBuf>,
    /// IP address to bind.
    #[arg(long, default_value_t = ServeOptions::default().host)]
    pub host: IpAddr,
    /// Port to bind.
    #[arg(long, default_value_t = ServeOptions::default().port)]
    pub port: u16,
    /// Worker count. Config requires at least one worker.
    #[arg(long, default_value_t = ServeOptions::default().workers)]
    pub workers: usize,
    /// Target encoded partition size, with unit B, KB, MB, KiB or MiB (at most 160 MiB).
    #[arg(long, visible_alias = "partition_size", default_value_t = PartitionSize::default())]
    pub partition_size: PartitionSize,
    /// Maximum queued requests, including zero.
    #[arg(long, default_value_t = ServeOptions::default().queue_size)]
    pub queue_size: usize,
    /// TLS certificate path. Config requires a readable certificate and key pair.
    #[arg(long)]
    pub tls_cert: Option<PathBuf>,
    /// TLS private key path.
    #[arg(long)]
    pub tls_key: Option<PathBuf>,
}

impl Default for ServeOptions {
    fn default() -> Self {
        Self {
            cold_start: false,
            execution_config: None,
            resources_config: None,
            host: Ipv4Addr::LOCALHOST.into(),
            port: 8000,
            workers: 4,
            partition_size: PartitionSize::default(),
            queue_size: 64,
            tls_cert: None,
            tls_key: None,
        }
    }
}

/// Validated startup values. Accessors keep the validation invariant intact.
pub struct Config {
    options: ServeOptions,
    bucket: String,
    namespace: Namespace,
    token: String,
    admission_limit: usize,
    execution: ExecutionConfig,
    resources: WorkerResources,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("options", &self.options)
            .field("bucket", &self.bucket)
            .field("namespace", &self.namespace)
            .field("token", &"[REDACTED]")
            .field("admission_limit", &self.admission_limit)
            .finish()
    }
}

impl Config {
    pub fn from_env(options: ServeOptions) -> Result<Self, ConfigError> {
        Self::from_lookup(options, |name| env::var(name))
    }

    /// Reads only Nabedra Database settings. AWS credentials and region stay with Storage::connect.
    /// Missing prefix uses the default; an empty or non-Unicode prefix is invalid.
    pub fn from_lookup(
        mut options: ServeOptions,
        mut lookup: impl FnMut(&str) -> Result<String, VarError>,
    ) -> Result<Self, ConfigError> {
        let supplied_resources: Option<WorkerResources> = options
            .resources_config
            .as_deref()
            .map(read_resource_config)
            .transpose()?;
        if let Some(resources) = supplied_resources {
            resources.validate()?;
            options.workers = resources.max_threads as usize;
        }
        let supplied_execution: Option<ExecutionConfig> = options
            .execution_config
            .as_deref()
            .map(read_resource_config)
            .transpose()?;
        if let Some(execution) = &supplied_execution {
            execution.validate()?;
            options.partition_size = execution.partition_size;
        }
        if options.workers == 0 || options.workers > 256 {
            return Err(ConfigError::new("workers must be at least 1"));
        }
        let admission_limit = options
            .workers
            .checked_add(options.queue_size)
            .filter(|&limit| limit <= tokio::sync::Semaphore::MAX_PERMITS)
            .ok_or(ConfigError::new(
                "workers plus queue size exceeds the supported limit",
            ))?;
        let resources = supplied_resources.unwrap_or(WorkerResources {
            max_threads: options.workers as u64,
            #[cfg(feature = "olap")]
            memory_limit_bytes: 3 << 30,
            #[cfg(feature = "olap")]
            task_memory_limit_bytes: 1 << 30,
            ..Default::default()
        });
        let execution = supplied_execution.unwrap_or(ExecutionConfig {
            max_pending_requests: admission_limit as u64,
            partition_size: options.partition_size,
            ..Default::default()
        });
        let admission_limit = usize::try_from(execution.max_pending_requests)
            .map_err(|_| ConfigError::new("invalid admission limit"))?;
        resources.validate_execution(&execution)?;
        let bucket = required(
            &mut lookup,
            "NABEDRA_S3_BUCKET",
            "NABEDRA_S3_BUCKET is required and must be nonempty",
        )?;
        let token = required(
            &mut lookup,
            "NABEDRA_TOKEN",
            "NABEDRA_TOKEN is required and must be nonempty",
        )?;
        let prefix = match lookup("NABEDRA_S3_PREFIX") {
            Ok(prefix) => prefix,
            Err(VarError::NotPresent) => "nabedra-v0/".into(),
            Err(_) => return Err(ConfigError::new("NABEDRA_S3_PREFIX is invalid")),
        };
        let namespace = Namespace::new(&prefix)
            .map_err(|_| ConfigError::new("NABEDRA_S3_PREFIX is invalid"))?;
        match (&options.tls_cert, &options.tls_key) {
            (None, None) => {}
            (Some(cert), Some(key)) => {
                readable_file(
                    cert,
                    ConfigError::new("TLS certificate must be a readable regular file"),
                )?;
                readable_file(
                    key,
                    ConfigError::new("TLS key must be a readable regular file"),
                )?;
            }
            _ => {
                return Err(ConfigError::new(
                    "TLS certificate and key must be supplied together",
                ));
            }
        }
        Ok(Self {
            options,
            bucket,
            namespace,
            token,
            admission_limit,
            execution,
            resources,
        })
    }

    pub fn execution(&self) -> ExecutionConfig {
        self.execution.clone()
    }
    pub fn resources(&self) -> WorkerResources {
        self.resources
    }
    pub fn options(&self) -> &ServeOptions {
        &self.options
    }
    pub fn bucket(&self) -> &str {
        &self.bucket
    }
    pub fn namespace(&self) -> &Namespace {
        &self.namespace
    }
    /// Intentional access for HTTP authentication state. Never log this value.
    pub fn token(&self) -> &str {
        &self.token
    }
    pub fn admission_limit(&self) -> usize {
        self.admission_limit
    }
}

#[cfg(feature = "olap")]
pub(crate) const STANDALONE_EXECUTION_WORKING_BYTES: u64 =
    (2 * crate::protocol::MAX_DECODED_PAYLOAD_BYTES
        + 4 * crate::protocol::MAX_CATALOG_BYTES
        + 3 * crate::protocol::MAX_BODY_BYTES) as u64;

#[cfg(feature = "olap")]
pub(crate) struct StandaloneQueueBudget {
    pub queue_bytes: u64,
    pub execution_headroom: u64,
    pub startup_headroom: u64,
}

#[cfg(feature = "olap")]
impl StandaloneQueueBudget {
    pub fn new(
        config: &ExecutionConfig,
        resources: WorkerResources,
    ) -> Result<Self, crate::protocol::ProtocolError> {
        use crate::protocol::{ErrorCode, Outcome, ProtocolError};
        let invalid =
            |message| ProtocolError::new(ErrorCode::ValidationError, message, Outcome::NotApplied);
        config
            .validate()
            .map_err(|_| invalid("invalid execution configuration"))?;
        let insufficient = || {
            invalid(
                "worker RAM cannot fit pending actors, ingress, child progress and an execution stage",
            )
        };
        let queue_bytes = config
            .max_queue_bytes_per_replica
            .checked_add(config.max_retained_result_bytes_per_worker)
            .ok_or_else(insufficient)?;
        let pending_actors = config
            .max_queue_bytes_per_replica
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(config.max_pending_requests.checked_mul(64 << 10)?))
            .ok_or_else(insufficient)?;
        // Accepted actors already hold their own working-memory charges. Leave
        // space for the next ingress and for a child when granting a stage.
        let execution_headroom = resources
            .task_memory_limit_bytes
            .checked_add(
                (3 * crate::protocol::MAX_BODY_BYTES + crate::protocol::MAX_DECODED_PAYLOAD_BYTES)
                    as u64,
            )
            .ok_or_else(insufficient)?;
        let floor = queue_bytes
            .checked_add(pending_actors)
            .and_then(|bytes| bytes.checked_add(execution_headroom))
            .and_then(|bytes| bytes.checked_add(STANDALONE_EXECUTION_WORKING_BYTES))
            .ok_or_else(insufficient)?;
        let startup_headroom = resources
            .working_bytes()
            .checked_sub(floor)
            .ok_or_else(insufficient)?;
        Ok(Self {
            queue_bytes,
            execution_headroom,
            startup_headroom,
        })
    }

    fn bytes_per_read(resources: WorkerResources) -> u64 {
        STANDALONE_EXECUTION_WORKING_BYTES + resources.task_memory_limit_bytes
    }

    pub fn read_slots(&self, resources: WorkerResources, cache_bytes: u64) -> Option<usize> {
        // The startup floor already includes the first complete read slot.
        let headroom = self.startup_headroom.checked_sub(cache_bytes)?;
        Some((1 + headroom / Self::bytes_per_read(resources)).min(resources.max_threads) as usize)
    }

    #[cfg(any(test, feature = "s3"))]
    pub fn cache_headroom(&self, resources: WorkerResources) -> u64 {
        let per_read = Self::bytes_per_read(resources);
        let additional_slots = (self.startup_headroom / per_read).min(resources.max_threads - 1);
        self.startup_headroom - additional_slots * per_read
    }
}

fn required(
    lookup: &mut impl FnMut(&str) -> Result<String, VarError>,
    name: &str,
    diagnostic: &'static str,
) -> Result<String, ConfigError> {
    lookup(name)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .ok_or(ConfigError::new(diagnostic))
}

fn readable_file(path: &Path, error: ConfigError) -> Result<(), ConfigError> {
    // Reject special files before opening so a named pipe cannot block startup.
    if !std::fs::metadata(path).map_err(|_| error)?.is_file() {
        return Err(error);
    }
    let file = File::open(path).map_err(|_| error)?;
    if !file.metadata().map_err(|_| error)?.is_file() {
        return Err(error);
    }
    // The opened handle closes here. Bootstrap reopens and parses PEM before binding.
    Ok(())
}

fn read_resource_config<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, ConfigError> {
    use std::io::Read;
    let file =
        File::open(path).map_err(|_| ConfigError::new("resource configuration is unavailable"))?;
    if !file
        .metadata()
        .map_err(|_| ConfigError::new("resource configuration is unavailable"))?
        .is_file()
    {
        return Err(ConfigError::new(
            "resource configuration must be a regular file",
        ));
    }
    let mut bytes = Vec::new();
    file.take(16 * 1024 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ConfigError::new("resource configuration is unavailable"))?;
    if bytes.len() > 16 * 1024 {
        return Err(ConfigError::new(
            "resource configuration exceeds byte limit",
        ));
    }
    serde_json::from_slice(&bytes).map_err(|_| ConfigError::new("invalid resource configuration"))
}

#[cfg(all(test, feature = "oltp"))]
mod direct_retention_tests {
    use super::*;

    /// RV-FINAL M2, Q05/Q06, O15: a queued receipt kept longer than the
    /// direct markers minus the queued-lifetime allowance is refused at
    /// startup, so a marker outlives every receipt of a request that finished
    /// within the allowance.
    #[test]
    fn q05_q06_o15_rv_final_m2_result_retention_leaves_room_for_queued_lifetime() {
        assert_eq!(MAX_RESULT_RETENTION_MS, 43_200_000);
        assert_eq!(
            crate::oltp::mvcc::store::direct::DEFAULT_DIRECT_DEDUP_RETENTION_MS,
            DIRECT_MARKER_RETENTION_MS
        );
        let with = |result_retention_ms| ExecutionConfig {
            result_retention_ms,
            ..ExecutionConfig::default()
        };
        assert!(ExecutionConfig::default().validate().is_ok());
        assert!(with(1).validate().is_ok());
        assert!(with(MAX_RESULT_RETENTION_MS).validate().is_ok());
        assert!(
            with(MAX_RESULT_RETENTION_MS)
                .result_retention_ms
                .checked_add(DIRECT_QUEUED_LIFETIME_ALLOWANCE_MS)
                .is_some_and(|end| end <= DIRECT_MARKER_RETENTION_MS)
        );
        for refused in [0, MAX_RESULT_RETENTION_MS + 1, 86_400_000, u64::MAX] {
            assert!(with(refused).validate().is_err(), "{refused}");
        }
    }
}
