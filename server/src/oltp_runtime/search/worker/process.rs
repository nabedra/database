use super::super::{
    admin::command,
    cluster::SearchCluster,
    connection::{Bootstrap, invalid, unavailable},
};
use super::{
    Config, Directory, Enrollment, SearchClient, SearchControl, SearchFuture, Voter, WorkerOptions,
    launch,
};
use crate::{
    oltp_replication::{
        authority::control::{InventoryPage, search::SearchRequest},
        search_rpc::{RoutesRequest, SearchMember, SearchRead, SearchRole},
        types::{GroupIdentity, GroupKind, Text, WorkerEnrollment},
    },
    protocol::{ErrorCode, ProtocolError, TableDescriptor},
};
use std::{future::Future, io::Read, path::Path, sync::Arc, time::Duration};
use uuid::Uuid;

#[cfg(test)]
mod tests;

struct Cluster {
    cluster: Arc<SearchCluster>,
    enrollment: WorkerEnrollment,
}

impl Directory for Cluster {
    fn enroll(&self, member: Enrollment) -> SearchFuture<'_, ()> {
        Box::pin(async move {
            use crate::oltp_replication::search_rpc::SearchCommand;
            let member = SearchMember {
                database: Text::new(member.database)
                    .map_err(|_| invalid("invalid search database"))?,
                role: SearchRole::Worker,
                enrollment: self.enrollment.clone(),
                zone: Text::new(member.zone).map_err(|_| invalid("invalid search zone"))?,
                budget_bytes: member.budget_bytes,
            };
            // The member key is the worker UUID in byte order and the cursor is exclusive.
            let after = member
                .enrollment
                .worker_id
                .as_u128()
                .checked_sub(1)
                .map(Uuid::from_u128);
            let reply = self
                .cluster
                .control
                .search(SearchRequest::Read(SearchRead::Members { after, max: 1 }))
                .await?;
            let page = reply.decode_section::<InventoryPage<SearchMember>>(0)?;
            check_enrollment(&member, page.items.first())?;
            command(&self.cluster.control, SearchCommand::Enroll(member)).await?;
            Ok(())
        })
    }

    fn voters<'a>(&'a self, group: &'a GroupIdentity) -> SearchFuture<'a, Vec<Voter>> {
        Box::pin(async move {
            let voters = self.cluster.voters(group).await?;
            Ok(voters
                .into_iter()
                .map(|addr| Voter {
                    addr,
                    // Control replica records carry no voter zone.
                    zone: String::new(),
                })
                .collect())
        })
    }

    fn descriptor(&self, table_id: Uuid) -> SearchFuture<'_, TableDescriptor> {
        Box::pin(async move {
            Ok(self
                .cluster
                .routes(RoutesRequest {
                    table_id,
                    after: None,
                    max: 1,
                })
                .await?
                .descriptor)
        })
    }
}

fn check_enrollment(
    configured: &SearchMember,
    enrolled: Option<&SearchMember>,
) -> Result<(), ProtocolError> {
    let enrolled = enrolled
        .filter(|enrolled| {
            enrolled.enrollment == configured.enrollment
                && enrolled.database == configured.database
                && enrolled.role == configured.role
        })
        .ok_or_else(|| invalid("search TLS bootstrap differs from applied Control enrollment"))?;
    let message = match (
        configured.zone == enrolled.zone,
        configured.budget_bytes == enrolled.budget_bytes,
    ) {
        (true, true) => return Ok(()),
        (false, true) => "search TOML zone differs from applied Control enrollment",
        (true, false) => "search TOML budget_bytes differs from applied Control enrollment",
        (false, false) => {
            "search TOML zone and budget_bytes differ from applied Control enrollment"
        }
    };
    Err(invalid(message))
}

pub(in crate::oltp_runtime::search) async fn retry_control<
    T,
    F: Future<Output = Result<T, ProtocolError>>,
>(
    stage: &'static str,
    mut attempt: impl FnMut() -> F,
) -> Result<T, ProtocolError> {
    let mut delay = Duration::from_millis(100);
    loop {
        match attempt().await {
            Err(error)
                if matches!(
                    error.code,
                    ErrorCode::StorageUnavailable
                        | ErrorCode::OutcomeUnknown
                        | ErrorCode::Overloaded
                ) =>
            {
                tracing::debug!(stage, code=?error.code, message=%error.message, delay_ms=delay.as_millis(), "search Control startup retry");
            }
            result => return result,
        }
        nabedra_rt::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(5));
    }
}

pub(super) async fn run(options: WorkerOptions) -> Result<(), &'static str> {
    start(options, shutdown_signal()).await.map_err(|error| {
        eprintln!(
            "nabedra-db: search worker {:?}: {}",
            error.code, error.message
        );
        "search worker failed"
    })
}

async fn start(
    options: WorkerOptions,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), ProtocolError> {
    let mut text = String::new();
    std::fs::File::open(&options.config)
        .and_then(|file| file.take((64 << 10) + 1).read_to_string(&mut text))
        .map_err(|_| invalid("cannot read the search worker configuration"))?;
    let mut config = Config::parse(&text).map_err(invalid)?;
    let bootstrap = config
        .bootstrap
        .take()
        .ok_or_else(|| invalid("search worker needs a TLS bootstrap"))?;
    let parent = options.config.parent().unwrap_or_else(|| Path::new("."));
    let path = parent.join(bootstrap);
    let bootstrap: Bootstrap = super::super::super::api_process::protected_json(&path)?;
    let catalog = config
        .catalog
        .ok_or_else(|| invalid("search worker needs its Catalog id"))?;
    let control_group = bootstrap.control.identity.clone();
    let enrollment = bootstrap.enrollment.clone();
    let catalog = GroupIdentity {
        group_id: catalog,
        kind: GroupKind::Catalog,
        ..control_group.clone()
    };
    catalog
        .validate()
        .map_err(|_| invalid("invalid search Catalog identity"))?;
    if config.worker_id != enrollment.worker_id
        || config.database != control_group.database.as_str()
    {
        return Err(invalid(
            "search worker config differs from its TLS bootstrap",
        ));
    }

    let connection = bootstrap.connect(path.parent().unwrap_or_else(|| Path::new(".")))?;
    let listener = nabedra_transport::backend::current()
        .bind_endpoint(enrollment.endpoint.as_str())
        .await
        .map_err(|_| unavailable("cannot bind the search worker transport"))?;
    let query = connection.registry.reserve(control_group)?;
    let client = SearchClient::new(
        connection.transport.client(),
        connection.shared.clone(),
        nabedra_rt::ids::uuid_v4(),
    );
    let cluster = Arc::new(
        SearchCluster::new(
            connection.control.clone(),
            connection.directory.clone(),
            client,
        )
        .with_catalog(catalog),
    );
    let directory = Arc::new(Cluster {
        cluster: cluster.clone(),
        enrollment,
    });
    let startup = async {
        // The Control voters must recognize the operator-provisioned search member.
        tracing::debug!("search worker loading Control revocations");
        retry_control("revocations", || {
            connection
                .directory
                .seed_remote_revocations(&*connection.control)
        })
        .await?;
        tracing::debug!("search worker loading Control enrollment");
        retry_control("peer directory", || {
            connection.directory.refresh(&connection.control)
        })
        .await?;
        launch(
            config,
            connection.transport.client(),
            connection.shared,
            query,
            connection.directory.clone(),
            cluster,
            directory,
        )
        .await
    };
    tokio::pin!(shutdown);
    let worker = tokio::select! {
        biased;
        _ = &mut shutdown => return connection.registry.close_worker(),
        result = startup => result?,
    };
    tracing::debug!(
        tables = worker.worker.config.tables.len(),
        "search worker started"
    );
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
    let result = connection.transport.run(listener, shutdown).await;
    stop.send_replace(true);
    worker.worker.checkpoint_all().await;
    worker.shutdown();
    let _ = tokio::join!(refresh, revoke);
    connection.registry.close_worker()?;
    result
}

pub(in crate::oltp_runtime::search) async fn shutdown_signal() {
    #[cfg(unix)]
    if let (Ok(mut terminate), Ok(mut interrupt)) = (
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()),
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()),
    ) {
        tokio::select! { _ = terminate.recv() => {}, _ = interrupt.recv() => {} }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
