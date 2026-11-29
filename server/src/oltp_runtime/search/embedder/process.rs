use super::{
    Config, EmbedderOptions, FailedEmbeddings, FailedPage, Ports, Range, RangeSource, RetryOptions,
};
use crate::{
    oltp::mvcc::{MvccKey, catalog::CatalogSearchKind},
    oltp_replication::{
        multiplex::Purpose,
        search_rpc::{CallerRole, RoleCheck, RoutesReply},
        types::{ColumnId, GroupKind, Text, WorkerIdentity},
    },
    oltp_runtime::search::{
        cluster::{CatalogVoters, SearchCluster},
        connection::{Bootstrap, invalid, unavailable},
        ports::{SearchFuture, VoterAddr},
        worker::{SearchClient, retry_control, shutdown_signal},
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use futures_util::{StreamExt, stream};
use nabedra_rt::time::{self, Duration, Instant};
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashSet},
    io::Read,
    net::IpAddr,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::Mutex;
use uuid::Uuid;

const MAX_CONFIG_BYTES: u64 = 64 << 10;
const MAX_CA_BYTES: u64 = 1 << 20;
const MAX_TABLES: usize = 4096;
const DISCOVERY_FANOUT: usize = 8;
const PLACEMENT_REFRESH: Duration = Duration::from_secs(5);
const RETRY_LOOKUP_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    bootstrap: PathBuf,
    catalog: Uuid,
    tables: Vec<Uuid>,
    #[serde(default)]
    private_ips: Vec<IpAddr>,
    #[serde(default)]
    credentials: BTreeMap<String, super::provider::CredentialConfig>,
    provider_ca: Option<PathBuf>,
    provider_timeout_ms: Option<u64>,
    poll_ms: Option<u64>,
    parallel_ranges: Option<usize>,
    parallel_calls_per_model: Option<usize>,
}

impl Settings {
    fn parse(path: &Path) -> Result<Self, ProtocolError> {
        let mut text = String::new();
        crate::oltp_runtime::api_process::regular(path, false)?
            .take(MAX_CONFIG_BYTES + 1)
            .read_to_string(&mut text)
            .map_err(|_| invalid("cannot read embedder configuration"))?;
        if text.len() as u64 > MAX_CONFIG_BYTES {
            return Err(invalid("embedder configuration exceeds 64 KiB"));
        }
        let settings: Self = toml::from_str(&text).map_err(|_| invalid("invalid embedder TOML"))?;
        if settings.catalog.is_nil()
            || settings.tables.is_empty()
            || settings.tables.len() > MAX_TABLES
            || settings.tables.iter().any(Uuid::is_nil)
            || settings.tables.iter().collect::<HashSet<_>>().len() != settings.tables.len()
        {
            return Err(invalid("invalid embedder Catalog or table IDs"));
        }
        Ok(settings)
    }

    fn scheduler(&self) -> Config {
        let defaults = Config::default();
        Config {
            poll: self.poll_ms.map_or(defaults.poll, Duration::from_millis),
            parallel_ranges: self.parallel_ranges.unwrap_or(defaults.parallel_ranges),
            parallel_calls_per_model: self
                .parallel_calls_per_model
                .unwrap_or(defaults.parallel_calls_per_model),
        }
    }

    fn provider(&mut self, parent: &Path) -> Result<super::provider::HttpProvider, ProtocolError> {
        let roots = provider_roots(self.provider_ca.as_ref().map(|path| parent.join(path)))?;
        let defaults = super::provider::ProviderConfig::default();
        for credential in self.credentials.values_mut() {
            if let super::provider::CredentialRef::File(path) = &mut credential.source {
                *path = parent.join(&*path);
            }
        }
        super::provider::HttpProvider::new(
            super::provider::ProviderConfig {
                timeout: self
                    .provider_timeout_ms
                    .map_or(defaults.timeout, Duration::from_millis),
                private_ips: std::mem::take(&mut self.private_ips),
                credentials: std::mem::take(&mut self.credentials),
            },
            roots,
        )
    }
}

fn parent(path: &Path) -> &Path {
    path.parent().unwrap_or_else(|| Path::new("."))
}

fn provider_roots(configured: Option<PathBuf>) -> Result<RootCertStore, ProtocolError> {
    let path = configured.or_else(|| {
        [
            "/etc/ssl/cert.pem",
            "/etc/ssl/certs/ca-certificates.crt",
            "/etc/pki/tls/certs/ca-bundle.crt",
        ]
        .into_iter()
        .map(PathBuf::from)
        .find(|path| path.is_file())
    });
    let mut roots = RootCertStore::empty();
    if let Some(path) = path {
        let mut bytes = Vec::new();
        std::fs::File::open(path)
            .and_then(|file| file.take(MAX_CA_BYTES + 1).read_to_end(&mut bytes))
            .map_err(|_| invalid("cannot read embedding provider trust roots"))?;
        if bytes.len() as u64 > MAX_CA_BYTES {
            return Err(invalid("embedding provider trust roots exceed 1 MiB"));
        }
        for cert in CertificateDer::pem_slice_iter(&bytes) {
            roots
                .add(cert.map_err(|_| invalid("invalid embedding provider certificate"))?)
                .map_err(|_| invalid("invalid embedding provider trust roots"))?;
        }
        if roots.is_empty() {
            return Err(invalid("embedding provider trust roots are empty"));
        }
    }
    Ok(roots)
}

pub(crate) struct CatalogRanges {
    cluster: Arc<SearchCluster>,
    tables: Vec<Uuid>,
    placement: Mutex<PlacementCache>,
    changed: AtomicBool,
}

#[derive(Default)]
struct PlacementCache {
    placement: Option<Placement>,
    next_refresh: Option<Instant>,
    peer_revision: Option<u64>,
}

struct Placement {
    group_revision: u64,
    catalog: CatalogVoters,
    ranges: Arc<[Range]>,
}

fn embeddings(reply: &RoutesReply) -> impl Iterator<Item = (&str, ColumnId, &str)> {
    reply
        .columns
        .iter()
        .chain(&reply.building_embeddings)
        .filter_map(|column| {
            if !matches!(&column.kind, CatalogSearchKind::Vector(vector) if vector.source.is_some())
            {
                return None;
            }
            let name = column.name.as_str();
            let binding = reply.descriptor.search.embed.get(name)?;
            Some((name, column.id, binding.model.as_str()))
        })
}

impl CatalogRanges {
    pub(crate) fn new(cluster: Arc<SearchCluster>, tables: Vec<Uuid>) -> Self {
        Self {
            cluster,
            tables,
            placement: Mutex::default(),
            changed: AtomicBool::new(false),
        }
    }

    pub(crate) async fn ranges_at(&self, now: Instant) -> Result<Arc<[Range]>, ProtocolError> {
        let mut cache = self.placement.lock().await;
        let revision = self.cluster.enrollment_revision();
        let changed = self.changed.swap(false, Ordering::AcqRel) || revision != cache.peer_revision;
        if changed || cache.next_refresh.is_none_or(|next| now >= next) {
            cache.next_refresh = Some(now + PLACEMENT_REFRESH);
            cache.peer_revision = revision;
            if changed {
                cache.placement = None;
            }
            cache.placement = Some(self.discover(cache.placement.as_ref()).await?);
        }
        Ok(cache
            .placement
            .as_ref()
            .map_or_else(Arc::default, |placement| placement.ranges.clone()))
    }

    async fn discover(&self, previous: Option<&Placement>) -> Result<Placement, ProtocolError> {
        let group_revision = self.cluster.control.group_inventory_revision().await?;
        let previous = previous.filter(|placement| placement.group_revision == group_revision);
        let mut catalog = match previous {
            Some(placement) => placement.catalog.clone(),
            None => self.cluster.catalog_voters().await?,
        };
        let leaders: BTreeMap<_, _> = previous
            .into_iter()
            .flat_map(|placement| placement.ranges.iter())
            .map(|range| {
                (
                    (range.leader.group.group_id, range.routing_epoch),
                    &range.leader,
                )
            })
            .collect();
        let mut ranges = Vec::new();
        for table in &self.tables {
            let (reply, shards) = match self.cluster.table_routes_on(*table, &mut catalog).await {
                Ok(value) => value,
                Err(error) if error.code == ErrorCode::NotFound => continue,
                Err(error) => return Err(error),
            };
            let columns = embeddings(&reply)
                .map(|(_, column, model)| {
                    let model = Text::try_from(model)
                        .map_err(|_| invalid("invalid Catalog embedding model"))?;
                    Ok((column, model))
                })
                .collect::<Result<Vec<_>, ProtocolError>>()?;
            if columns.is_empty() {
                continue;
            }
            let mut probed = stream::iter(shards)
                .map(|shard| {
                    let known = leaders.get(&(shard.group.group_id, shard.routing_epoch));
                    let columns = &columns;
                    async move {
                        let result = match known {
                            Some(leader) => Ok((*leader).clone()),
                            None => self.cluster.leader(&shard.group, shard.routing_epoch).await,
                        };
                        match result {
                            Ok(leader) => Ok(Some(Range {
                                leader,
                                routing_epoch: shard.routing_epoch,
                                columns: columns.clone(),
                            })),
                            Err(error)
                                if matches!(
                                    error.code,
                                    ErrorCode::SearchUnavailable
                                        | ErrorCode::StorageUnavailable
                                        | ErrorCode::Overloaded
                                ) =>
                            {
                                Ok(None)
                            }
                            Err(error) => Err(error),
                        }
                    }
                })
                .buffer_unordered(DISCOVERY_FANOUT);
            while let Some(range) = probed.next().await {
                ranges.extend(range?);
            }
        }
        Ok(Placement {
            group_revision,
            catalog,
            ranges: ranges.into(),
        })
    }
}

impl RangeSource for CatalogRanges {
    fn ranges(&self) -> SearchFuture<'_, Arc<[Range]>> {
        Box::pin(self.ranges_at(time::now()))
    }

    fn placement_changed(&self) {
        self.changed.store(true, Ordering::Release);
    }
}

fn report(error: ProtocolError) -> &'static str {
    eprintln!(
        "nabedra-db: search embedder {:?}: {}",
        error.code, error.message
    );
    "search embedder failed"
}

pub async fn run_command(options: EmbedderOptions) -> Result<(), &'static str> {
    start(options).await.map_err(report)
}

async fn start(options: EmbedderOptions) -> Result<(), ProtocolError> {
    let mut settings = Settings::parse(&options.config)?;
    let parent_dir = parent(&options.config);
    let bootstrap_path = parent_dir.join(&settings.bootstrap);
    let bootstrap: Bootstrap = crate::oltp_runtime::api_process::protected_json(&bootstrap_path)?;
    let control_group = bootstrap.control.identity.clone();
    let catalog = crate::oltp_replication::types::GroupIdentity {
        kind: GroupKind::Catalog,
        group_id: settings.catalog,
        ..control_group.clone()
    };
    let expected_role = CallerRole::Embed(control_group.database.clone());
    let endpoint = bootstrap.enrollment.endpoint.clone();
    let identity = WorkerIdentity::from(&bootstrap.enrollment);
    let connection = bootstrap.connect(parent(&bootstrap_path))?;
    let client = SearchClient::new(
        connection.transport.client(),
        connection.shared.clone(),
        nabedra_rt::ids::uuid_v4(),
    );
    let cluster = Arc::new(
        SearchCluster::new(
            connection.control.clone(),
            connection.directory.clone(),
            client.clone(),
        )
        .with_catalog(catalog),
    );
    let provider = Arc::new(settings.provider(parent_dir)?);
    let config = settings.scheduler();
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    let startup = async {
        retry_control("embedder revocations", || {
            connection
                .directory
                .seed_remote_revocations(connection.control.as_ref())
        })
        .await?;
        retry_control("embedder enrollment", || {
            connection.directory.refresh(&connection.control)
        })
        .await?;
        if connection.directory.role(&identity) != Some(expected_role) {
            return Err(ProtocolError::new(
                ErrorCode::Unauthorized,
                "TLS bootstrap is not enrolled as this database's embedder",
                Outcome::NotApplied,
            ));
        }
        Ok(())
    };
    tokio::select! {
        _ = &mut shutdown => return connection.registry.close_worker(),
        result = startup => result?,
    }
    let listener = nabedra_transport::backend::current()
        .bind_endpoint(endpoint.as_str())
        .await
        .map_err(|_| unavailable("cannot bind the embedder transport"))?;
    let ports = Ports::new(
        Arc::new(CatalogRanges::new(cluster.clone(), settings.tables)),
        cluster.clone(),
        client,
        provider.clone(),
    );
    let served = connection.registry.reserve(control_group.clone())?;
    served.bind(
        Purpose::SearchQuery,
        Arc::new(super::relay::Endpoint::new(
            control_group,
            connection.directory.clone(),
            ports.models.clone(),
            provider.clone(),
            connection.shared.clone(),
            ports.scheduler.clone(),
        )),
    )?;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let refresh = nabedra_rt::task::spawn(
        connection
            .directory
            .clone()
            .run_refresh(connection.control.clone(), stopped.clone()),
    );
    let revoke = nabedra_rt::task::spawn(
        connection
            .directory
            .run_revocation_refresh(connection.control, stopped),
    );
    let run = super::run(config, ports);
    let mut transport_stop = stop.subscribe();
    let transport = connection.transport.run(listener, async move {
        let _ = transport_stop.changed().await;
    });
    tokio::pin!(transport);
    let (result, listening) = tokio::select! {
        _ = &mut shutdown => (Ok(()), true),
        result = run => (result, true),
        result = &mut transport => (result, false),
    };
    stop.send_replace(true);
    let transport_result = if listening { transport.await } else { Ok(()) };
    let _ = tokio::join!(refresh, revoke);
    connection.registry.close_worker()?;
    result.and(transport_result)
}

struct Failures {
    cluster: Arc<SearchCluster>,
    shards: Vec<crate::oltp::mvcc::catalog::ShardRoute>,
}

impl FailedEmbeddings for Failures {
    fn ranges(&self, table: Uuid) -> SearchFuture<'_, Vec<VoterAddr>> {
        Box::pin(async move {
            let mut voters = Vec::with_capacity(self.shards.len());
            for shard in &self.shards {
                if !matches!(shard.group.kind, GroupKind::Data { table_id, .. } if table_id == table)
                {
                    return Err(invalid("Catalog returned a range from another table"));
                }
                voters.push(
                    self.cluster
                        .leader(&shard.group, shard.routing_epoch)
                        .await?,
                );
            }
            Ok(voters)
        })
    }

    fn failed<'a>(
        &'a self,
        node: &'a VoterAddr,
        after: Option<(MvccKey, ColumnId)>,
    ) -> SearchFuture<'a, FailedPage> {
        Box::pin(async move {
            let epoch = self
                .shards
                .iter()
                .find(|shard| shard.group == node.group)
                .ok_or_else(|| unavailable("embedding failure range disappeared"))?
                .routing_epoch;
            self.cluster.client.failed_page(node, epoch, after).await
        })
    }
}

pub async fn retry_command(options: RetryOptions) -> Result<(), &'static str> {
    let count = retry_failed(options).await.map_err(|error| {
        eprintln!(
            "nabedra-db: retry-embeddings {:?}: {}",
            error.code, error.message
        );
        "retry-embeddings failed"
    })?;
    println!("{}", serde_json::json!({"requeued": count}));
    Ok(())
}

async fn retry_failed(options: RetryOptions) -> Result<u64, ProtocolError> {
    let path = &options.bootstrap;
    let bootstrap = crate::oltp_runtime::registered_process::search_bootstrap(path)
        .or_else(|_| crate::oltp_runtime::data_worker_process::search_bootstrap(path))
        .or_else(|_| crate::oltp_runtime::api_process::protected_json::<Bootstrap>(path))?;
    let identity = WorkerIdentity::from(&bootstrap.enrollment);
    let connection = bootstrap.connect(parent(path))?;
    connection
        .directory
        .seed_remote_revocations(connection.control.as_ref())
        .await?;
    connection.directory.refresh(&connection.control).await?;
    if connection.directory.role(&identity) != Some(CallerRole::Worker) {
        return Err(ProtocolError::new(
            ErrorCode::Unauthorized,
            "retry-embeddings requires a Worker enrollment",
            Outcome::NotApplied,
        ));
    }
    let client = SearchClient::new(
        connection.transport.client(),
        connection.shared,
        nabedra_rt::ids::uuid_v4(),
    );
    let cluster = Arc::new(SearchCluster::new(
        connection.control,
        connection.directory,
        client.clone(),
    ));
    let (table, column, shards) = time::timeout(RETRY_LOOKUP_TIMEOUT, async {
        let table = cluster.table_named(&options.table).await?;
        let (reply, shards) = cluster.table_routes(table).await?;
        if reply.descriptor.name != options.table {
            return Err(unavailable(
                "Catalog table name changed while resolving retry",
            ));
        }
        let column = options
            .column
            .as_ref()
            .map(|name| {
                embeddings(&reply)
                    .find_map(|(current, id, _)| (current == name).then_some(id))
                    .ok_or_else(|| {
                        ProtocolError::new(
                            ErrorCode::NotFound,
                            "embedded column not found",
                            Outcome::NotApplied,
                        )
                    })
            })
            .transpose()?;
        Ok((table, column, shards))
    })
    .await
    .map_err(|_| unavailable("embedding retry lookup timed out"))??;
    super::retry(table, column, &Failures { cluster, shards }, &*client).await
}
