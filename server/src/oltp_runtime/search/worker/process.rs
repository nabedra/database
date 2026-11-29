use super::super::{
    admin::command,
    connection::{Bootstrap, invalid, unavailable},
};
use super::{
    super::ports::VoterAddr, Config, Directory, Enrollment, SearchClient, SearchControl,
    SearchFuture, Voter, WorkerOptions, launch,
};
use crate::{
    oltp_replication::{
        AppliedPeerDirectory,
        authority::control::{
            ControlClient, InventoryPage,
            search::{MAX_MEMBERS_PAGE, SearchRequest},
        },
        multiplex::PeerDirectory,
        search_rpc::{
            EmbedModel, RoutesReply, RoutesRequest, SearchAssignment, SearchMember, SearchRead,
            SearchReport, SearchRole,
        },
        types::{GroupIdentity, GroupKind, Text, WorkerEnrollment},
    },
    protocol::{ErrorCode, ProtocolError, TableDescriptor},
};
use std::{future::Future, io::Read, path::Path, sync::Arc, time::Duration};
use uuid::Uuid;

#[cfg(test)]
mod tests;

struct Cluster {
    control: Arc<ControlClient>,
    peers: Arc<AppliedPeerDirectory>,
    client: Arc<SearchClient>,
    catalog: GroupIdentity,
    enrollment: WorkerEnrollment,
}

impl SearchControl for Cluster {
    fn assignment(&self, table_id: Uuid) -> SearchFuture<'_, Option<SearchAssignment>> {
        Box::pin(async move {
            let reply = self
                .control
                .search(SearchRequest::Read(SearchRead::Assignment { table_id }))
                .await?;
            Ok((*reply.decode_section::<Option<SearchAssignment>>(0)?).clone())
        })
    }

    fn members(&self) -> SearchFuture<'_, Vec<SearchMember>> {
        Box::pin(async move {
            let mut members = Vec::new();
            let mut after = None;
            loop {
                let reply = self
                    .control
                    .search(SearchRequest::Read(SearchRead::Members {
                        after,
                        max: MAX_MEMBERS_PAGE,
                    }))
                    .await?;
                let page = reply.decode_section::<InventoryPage<SearchMember>>(0)?;
                if members.len() + page.items.len() > 4096 || (!page.done && page.after <= after) {
                    return Err(unavailable(
                        "search member inventory exceeds its bound or did not advance",
                    ));
                }
                members.extend(page.items.iter().cloned());
                if page.done {
                    return Ok(members);
                }
                after = page.after;
            }
        })
    }

    fn models(&self) -> SearchFuture<'_, Vec<EmbedModel>> {
        Box::pin(async move {
            let reply = self
                .control
                .search(SearchRequest::Read(SearchRead::Models))
                .await?;
            Ok((*reply.decode_section::<Vec<EmbedModel>>(0)?).clone())
        })
    }

    fn report(&self, report: SearchReport) -> SearchFuture<'_, ()> {
        Box::pin(async move {
            self.control.search(SearchRequest::Report(report)).await?;
            Ok(())
        })
    }

    fn routes(&self, req: RoutesRequest) -> SearchFuture<'_, RoutesReply> {
        Box::pin(async move {
            let mut failure = unavailable("search Catalog has no available voter");
            for voter in self.voters(&self.catalog).await? {
                match self.client.routes(&voter.addr, req.clone()).await {
                    Ok(routes) if routes.descriptor.id == req.table_id => return Ok(routes),
                    Ok(_) => return Err(invalid("search Catalog replied for another table")),
                    Err(error) => failure = error,
                }
            }
            Err(failure)
        })
    }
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
                .control
                .search(SearchRequest::Read(SearchRead::Members { after, max: 1 }))
                .await?;
            let page = reply.decode_section::<InventoryPage<SearchMember>>(0)?;
            check_enrollment(&member, page.items.first())?;
            command(&self.control, SearchCommand::Enroll(member)).await?;
            Ok(())
        })
    }

    fn voters<'a>(&'a self, group: &'a GroupIdentity) -> SearchFuture<'a, Vec<Voter>> {
        Box::pin(async move {
            let routes = self.control.replica_routes(group).await?;
            Ok(routes
                .members
                .iter()
                .filter_map(|member| {
                    let worker = self.peers.resolve(member.worker_id).ok()?;
                    Some(Voter {
                        addr: VoterAddr {
                            group: group.clone(),
                            node_id: member.node_id,
                            worker,
                        },
                        // The Control replica record carries no zone for a voter.
                        zone: String::new(),
                    })
                })
                .collect())
        })
    }

    fn descriptor(&self, table_id: Uuid) -> SearchFuture<'_, TableDescriptor> {
        Box::pin(async move {
            Ok(self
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

pub(super) async fn retry_control<T, F: Future<Output = Result<T, ProtocolError>>>(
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
                tracing::debug!(stage, code=?error.code, message=%error.message, delay_ms=delay.as_millis(), "search worker Control startup retry");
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
    let cluster = Arc::new(Cluster {
        control: connection.control.clone(),
        peers: connection.directory.clone(),
        client,
        catalog,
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
            cluster.clone(),
            cluster,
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

async fn shutdown_signal() {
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
