//! Shared Catalog and Control reads for enrolled search callers.
use super::{
    connection::{invalid, unavailable},
    ports::{SearchControl, SearchFuture, VoterAddr},
    worker::SearchClient,
};
use crate::{
    oltp::mvcc::{catalog::ShardRoute, json_decode_budget},
    oltp_replication::{
        AppliedPeerDirectory,
        authority::control::{
            ControlClient, GroupRecord, InventoryPage,
            search::{MAX_MEMBERS_PAGE, SearchRequest},
        },
        multiplex::{Decoded, PeerDirectory},
        search_rpc::{
            EmbedModel, RoutesReply, RoutesRequest, SearchAssignment, SearchMember, SearchRead,
            SearchReport,
        },
        types::{GroupIdentity, GroupKind},
    },
    protocol::{ErrorCode, ProtocolError},
};
use futures_util::{StreamExt, stream::FuturesUnordered};
use nabedra_rt::time::{self, Duration};
use std::sync::Arc;
use tokio::sync::OnceCell;
use uuid::Uuid;

const ROUTE_PAGE: u16 = 128;
const MAX_ROUTE_PAGES: usize = 128;
const LEADER_LOCATE_TIMEOUT: Duration = Duration::from_millis(500);

#[derive(Clone)]
pub(super) struct CatalogVoters {
    voters: Vec<VoterAddr>,
    preferred: Option<u64>,
}

pub(crate) struct SearchCluster {
    pub(crate) control: Arc<ControlClient>,
    directory: Arc<AppliedPeerDirectory>,
    pub(crate) client: Arc<SearchClient>,
    catalog: OnceCell<GroupIdentity>,
}

impl SearchCluster {
    pub(crate) fn new(
        control: Arc<ControlClient>,
        directory: Arc<AppliedPeerDirectory>,
        client: Arc<SearchClient>,
    ) -> Self {
        Self {
            control,
            directory,
            client,
            catalog: OnceCell::new(),
        }
    }

    pub(in crate::oltp_runtime) fn with_catalog(mut self, catalog: GroupIdentity) -> Self {
        self.catalog = OnceCell::new_with(Some(catalog));
        self
    }

    pub(super) async fn voters(
        &self,
        group: &GroupIdentity,
    ) -> Result<Vec<VoterAddr>, ProtocolError> {
        let routes = self.control.replica_routes(group).await?;
        Ok(routes
            .members
            .iter()
            .filter_map(|member| {
                let worker = self.directory.resolve(member.worker_id).ok()?;
                Some(VoterAddr {
                    group: group.clone(),
                    node_id: member.node_id,
                    worker,
                })
            })
            .collect())
    }

    pub(crate) async fn leader(
        &self,
        group: &GroupIdentity,
        routing_epoch: u64,
    ) -> Result<VoterAddr, ProtocolError> {
        // Locating the leader only asks for local Raft state. Take a barrier
        // once, on the voter serving at the highest observed term.
        let mut probes = FuturesUnordered::new();
        for voter in self.voters(group).await? {
            probes.push(async move {
                let reply = time::timeout(
                    LEADER_LOCATE_TIMEOUT,
                    self.client.locate_embed_leader(&voter, routing_epoch),
                )
                .await;
                (voter, reply)
            });
        }
        let mut best = None;
        let mut failure = unavailable("no current embedding leader for the range");
        while let Some((voter, reply)) = probes.next().await {
            match reply {
                Ok(Ok(Some(term))) if best.as_ref().is_none_or(|(seen, _)| term > *seen) => {
                    best = Some((term, voter));
                }
                Ok(Err(error))
                    if matches!(
                        error.code,
                        ErrorCode::Unauthorized | ErrorCode::ValidationError
                    ) =>
                {
                    failure = error;
                }
                _ => {}
            }
        }
        let (_, voter) = best.ok_or(failure)?;
        if self.client.embed_leader(&voter, routing_epoch).await? {
            return Ok(voter);
        }
        Err(unavailable("no current embedding leader for the range"))
    }

    pub(super) fn enrollment_revision(&self) -> Option<u64> {
        self.directory.applied_revision()
    }

    pub(super) async fn catalog_voters(&self) -> Result<CatalogVoters, ProtocolError> {
        Ok(CatalogVoters {
            voters: self.voters(self.catalog().await?).await?,
            preferred: None,
        })
    }

    async fn catalog(&self) -> Result<&GroupIdentity, ProtocolError> {
        self.catalog
            .get_or_try_init(|| async {
                let mut inventory = self.inventory().await?;
                while let Some(page) = self.next_groups(&mut inventory).await? {
                    if let Some(catalog) = page
                        .items
                        .iter()
                        .find(|group| group.identity.kind == GroupKind::Catalog)
                    {
                        return Ok(catalog.identity.clone());
                    }
                }
                Err(unavailable("Control has no Catalog placement"))
            })
            .await
    }

    /// The Catalog and its routes are read at the same table version.
    pub(super) async fn table_routes(
        &self,
        table_id: Uuid,
    ) -> Result<(RoutesReply, Vec<ShardRoute>), ProtocolError> {
        self.table_routes_on(table_id, &mut self.catalog_voters().await?)
            .await
    }

    pub(super) async fn table_routes_on(
        &self,
        table_id: Uuid,
        catalog: &mut CatalogVoters,
    ) -> Result<(RoutesReply, Vec<ShardRoute>), ProtocolError> {
        let mut page = self
            .routes_on(
                catalog,
                RoutesRequest {
                    table_id,
                    after: None,
                    max: ROUTE_PAGE,
                },
            )
            .await?;
        let mut shards = std::mem::take(&mut page.shards);
        let mut next = page.next.take();
        for _ in 1..MAX_ROUTE_PAGES {
            let Some(after) = next else {
                return Ok((page, shards));
            };
            let reply = self
                .routes_on(
                    catalog,
                    RoutesRequest {
                        table_id,
                        after: Some(after.clone()),
                        max: ROUTE_PAGE,
                    },
                )
                .await?;
            if reply.schema_epoch != page.schema_epoch
                || reply.routing_epoch != page.routing_epoch
                || reply.next.as_ref() == Some(&after)
                || reply.shards.is_empty()
            {
                return Err(unavailable("Catalog search routes changed while paging"));
            }
            shards.extend(reply.shards);
            next = reply.next;
        }
        if next.is_none() {
            return Ok((page, shards));
        }
        Err(unavailable(
            "Catalog search route pagination exceeded its bound",
        ))
    }

    async fn routes_on(
        &self,
        catalog: &mut CatalogVoters,
        request: RoutesRequest,
    ) -> Result<RoutesReply, ProtocolError> {
        let mut failure = unavailable("search Catalog has no available voter");
        let preferred = catalog
            .preferred
            .take()
            .filter(|_| catalog.voters.len() > 1);
        if let Some(voter) = catalog
            .voters
            .iter()
            .find(|voter| Some(voter.node_id) == preferred)
        {
            match time::timeout(
                LEADER_LOCATE_TIMEOUT,
                self.client.routes(voter, request.clone()),
            )
            .await
            {
                Ok(Ok(reply)) => {
                    catalog.preferred = preferred;
                    return checked_routes(request.table_id, reply);
                }
                Ok(Err(error)) if error.code == ErrorCode::NotFound => {
                    catalog.preferred = preferred;
                    return Err(error);
                }
                Ok(Err(error)) => failure = error,
                Err(_) => {}
            }
        }
        let mut reads = FuturesUnordered::new();
        for voter in catalog
            .voters
            .iter()
            .filter(|voter| Some(voter.node_id) != preferred)
        {
            let request = request.clone();
            reads.push(async move { (voter.node_id, self.client.routes(voter, request).await) });
        }
        while let Some((node_id, reply)) = reads.next().await {
            match reply {
                Ok(reply) => {
                    catalog.preferred = Some(node_id);
                    return checked_routes(request.table_id, reply);
                }
                Err(error) if error.code == ErrorCode::NotFound => {
                    catalog.preferred = Some(node_id);
                    return Err(error);
                }
                Err(error) => failure = error,
            }
        }
        Err(failure)
    }

    /// Retry is an offline operator command. Resolve its table name using the
    /// current Catalog descriptions of tables in the Control group inventory.
    pub(super) async fn table_named(&self, name: &str) -> Result<Uuid, ProtocolError> {
        crate::protocol::validate_identifier(name)?;
        let mut inventory = self.inventory().await?;
        while let Some(page) = self.next_groups(&mut inventory).await? {
            for group in page.items.iter() {
                let GroupKind::Data { table_id, .. } = group.identity.kind else {
                    continue;
                };
                match self
                    .routes(RoutesRequest {
                        table_id,
                        after: None,
                        max: 1,
                    })
                    .await
                {
                    Ok(reply) if reply.descriptor.name == name => return Ok(table_id),
                    Ok(_) => {}
                    Err(error) if error.code == ErrorCode::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
        }
        Err(ProtocolError::new(
            ErrorCode::NotFound,
            "search table not found",
            crate::protocol::Outcome::NotApplied,
        ))
    }

    async fn inventory(&self) -> Result<GroupScan, ProtocolError> {
        Ok(GroupScan {
            revision: self.control.group_inventory_revision().await?,
            after: None,
            done: false,
        })
    }

    async fn next_groups(
        &self,
        scan: &mut GroupScan,
    ) -> Result<Option<Decoded<InventoryPage<GroupRecord>>>, ProtocolError> {
        if scan.done {
            return Ok(None);
        }
        let reply = self.control.groups(scan.revision, scan.after).await?;
        let body = reply.sections[0]
            .as_ref()
            .ok_or_else(|| invalid("missing Control inventory"))?;
        let budget = json_decode_budget(body.as_slice())?;
        let reply = reply.reserve_decode(self.client.resources(), budget)?;
        let page = reply.decode_section::<InventoryPage<GroupRecord>>(0)?;
        if page.revision != scan.revision || (!page.done && page.after <= scan.after) {
            return Err(unavailable("Control group inventory changed while paging"));
        }
        scan.after = page.after;
        scan.done = page.done;
        Ok(Some(page))
    }
}

struct GroupScan {
    revision: u64,
    after: Option<Uuid>,
    done: bool,
}

fn checked_routes(table: Uuid, reply: RoutesReply) -> Result<RoutesReply, ProtocolError> {
    if reply.descriptor.id != table {
        return Err(invalid("search Catalog replied for another table"));
    }
    Ok(reply)
}

impl SearchControl for SearchCluster {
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
        Box::pin(async move { self.routes_on(&mut self.catalog_voters().await?, req).await })
    }
}
