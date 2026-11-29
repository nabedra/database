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
use std::sync::Arc;
use tokio::sync::OnceCell;
use uuid::Uuid;

const ROUTE_PAGE: u16 = 128;
const MAX_ROUTE_PAGES: usize = 128;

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
        // The first voter in Control placement may be disconnected while a
        // different voter already leads. Do not spend the caller's whole
        // deadline waiting for that one probe to fail.
        let mut probes = FuturesUnordered::new();
        for voter in self.voters(group).await? {
            probes.push(async move {
                let reply = self.client.embed_leader(&voter, routing_epoch).await;
                (voter, reply)
            });
        }
        let mut failure = unavailable("no current embedding leader for the range");
        while let Some((voter, reply)) = probes.next().await {
            match reply {
                Ok(true) => return Ok(voter),
                Err(error)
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
        Err(failure)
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
        let mut page = self
            .routes(RoutesRequest {
                table_id,
                after: None,
                max: ROUTE_PAGE,
            })
            .await?;
        let mut shards = std::mem::take(&mut page.shards);
        let mut next = page.next.take();
        for _ in 1..MAX_ROUTE_PAGES {
            let Some(after) = next else {
                return Ok((page, shards));
            };
            let reply = self
                .routes(RoutesRequest {
                    table_id,
                    after: Some(after.clone()),
                    max: ROUTE_PAGE,
                })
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
        Box::pin(async move {
            let mut reads = FuturesUnordered::new();
            for voter in self.voters(self.catalog().await?).await? {
                let request = req.clone();
                reads.push(async move { self.client.routes(&voter, request).await });
            }
            let mut failure = unavailable("search Catalog has no available voter");
            while let Some(reply) = reads.next().await {
                match reply {
                    Ok(reply) if reply.descriptor.id == req.table_id => return Ok(reply),
                    Ok(_) => return Err(invalid("search Catalog replied for another table")),
                    Err(error) if error.code == ErrorCode::NotFound => return Err(error),
                    Err(error) => failure = error,
                }
            }
            Err(failure)
        })
    }
}
