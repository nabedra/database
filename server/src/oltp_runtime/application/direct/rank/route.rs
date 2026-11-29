//! The gateway's `SearchRoute` (contract-w2 2.4, gateway rule 1): the table's
//! descriptor, Control's `SearchAssignment`, the Catalog's ranges and the
//! published column incarnations. A cached route may be stale (SearchRoute
//! `StartQuery`); the query refreshes it once on a stale answer
//! (SearchAssign `GatewayRefreshes`, `Retry`; IndexLifecycle `GatewayRefreshes`).
use super::{RankPorts, unavailable};
use crate::{
    oltp::mvcc::{
        catalog::{CatalogSearchKind, ShardRoute},
        store::KeySpan,
    },
    oltp_replication::search_rpc::{
        PublishedColumn, QueryRange, RoutesRequest, SearchRole,
    },
    oltp_runtime::search::ports::{SearchEndpoint, SearchFuture},
    protocol::{ProtocolError, TableDescriptor},
};
use super::coverage::{Interval, interval, intersect, normalize};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;
use uuid::Uuid;

/// Tables whose route the gateway keeps.
const CACHE_TABLES: usize = 256;
const ROUTE_TTL: Duration = Duration::from_secs(5);
/// Catalog ranges read per `Routes` page, and pages per table.
const ROUTE_PAGE: u16 = 256;
const MAX_ROUTE_PAGES: usize = 64;
/// Replicas a shard may list.
const MAX_REPLICAS: usize = 8;

/// The table's descriptor as the Catalog holds it, with its schema epoch.
/// The gateway validates every ranked query against it before any request.
pub(crate) trait SearchCatalog: Send + Sync {
    /// `None` when the table does not exist.
    fn describe<'a>(&'a self, table_id: Uuid) -> SearchFuture<'a, Option<(TableDescriptor, u64)>>;
}

/// One search shard: the Catalog ranges inside its spans and its replicas.
#[derive(Debug)]
pub(crate) struct RouteShard {
    pub ranges: Vec<QueryRange>,
    /// With `draining`: a draining replica still serves, but last.
    pub replicas: Vec<(SearchEndpoint, bool)>,
}

#[derive(Debug)]
pub(crate) struct SearchRoute {
    pub table: TableDescriptor,
    pub assignment_epoch: u64,
    pub columns: Vec<PublishedColumn>,
    /// Every Catalog range of the table, ascending.
    pub ranges: Vec<QueryRange>,
    pub shards: Vec<RouteShard>,
}
impl SearchRoute {
    /// The published incarnation that ranks `column`: its vector column, or
    /// its full-text index for `match`.
    pub(crate) fn column(&self, column: &str, text: bool) -> Option<&PublishedColumn> {
        self.columns.iter().find(|c| match &c.kind {
            CatalogSearchKind::Vector(_) => !text && c.name.as_str() == column,
            CatalogSearchKind::FullText { column: name, .. } => text && name.as_str() == column,
        })
    }
    /// The language of a full-text incarnation.
    pub(crate) fn language(&self, id: u16) -> Option<&str> {
        self.columns.iter().find_map(|c| match &c.kind {
            CatalogSearchKind::FullText { language, .. } if c.id == id => Some(language.as_str()),
            _ => None,
        })
    }
}

/// What one shard is asked: the ranges whose span meets `keys`, and the
/// part of each it must cover.
pub(crate) struct ShardAsk<'r> {
    pub shard: &'r RouteShard,
    pub ranges: Vec<QueryRange>,
    pub requested: Vec<KeySpan>,
}

/// Pruning by key bounds: every range that meets `keys`, grouped by the
/// shard that holds it, and the requested key span (the pruned spans of every
/// Catalog range, also those no shard holds, so that a hole in the
/// assignment fails the tiling).
pub(crate) fn prune<'r>(route: &'r SearchRoute, keys: &[Interval]) -> (Vec<ShardAsk<'r>>, Vec<KeySpan>) {
    let pieces = |range: &QueryRange| intersect(&[interval(&range.span)], keys);
    let mut requested = Vec::new();
    for range in &route.ranges {
        requested.extend(pieces(range));
    }
    let asks = route
        .shards
        .iter()
        .filter_map(|shard| {
            let mut ask = ShardAsk {
                shard,
                ranges: Vec::new(),
                requested: Vec::new(),
            };
            for range in &shard.ranges {
                let parts = pieces(range);
                if !parts.is_empty() {
                    ask.ranges.push(range.clone());
                    ask.requested.extend(parts.into_iter().map(super::coverage::span));
                }
            }
            (!ask.ranges.is_empty()).then_some(ask)
        })
        .collect();
    let requested = normalize(requested)
        .into_iter()
        .map(super::coverage::span)
        .collect();
    (asks, requested)
}

/// Routes by table, bounded.
#[derive(Default)]
pub(crate) struct RouteCache {
    inner: Mutex<HashMap<Uuid, (Arc<SearchRoute>, Instant)>>,
}
impl RouteCache {
    pub(crate) fn cached(&self, table_id: Uuid) -> Option<Arc<SearchRoute>> {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner
            .get(&table_id)
            .filter(|(_, at)| nabedra_rt::time::elapsed(*at) < ROUTE_TTL)
            .map(|(route, _)| route.clone())
    }
    pub(crate) fn forget(&self, table_id: Uuid) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.remove(&table_id);
    }
    fn insert(&self, table_id: Uuid, route: Arc<SearchRoute>) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if inner.len() >= CACHE_TABLES && !inner.contains_key(&table_id) {
            let oldest = inner.iter().min_by_key(|(_, (_, at))| *at).map(|(id, _)| *id);
            if let Some(oldest) = oldest {
                inner.remove(&oldest);
            }
        }
        inner.insert(table_id, (route, nabedra_rt::time::now()));
    }
    /// The cached route, or a new one. `stale` is a route a query found
    /// stale: unless another query already replaced it, it is read again.
    pub(crate) async fn get(
        &self,
        ports: &RankPorts,
        table_id: Uuid,
        stale: Option<&Arc<SearchRoute>>,
    ) -> Result<Option<Arc<SearchRoute>>, ProtocolError> {
        if let Some(current) = self.cached(table_id)
            && stale.is_none_or(|old| !Arc::ptr_eq(old, &current))
        {
            return Ok(Some(current));
        }
        match fetch(ports, table_id).await? {
            Some(route) => {
                let route = Arc::new(route);
                self.insert(table_id, route.clone());
                Ok(Some(route))
            }
            None => {
                self.forget(table_id);
                Ok(None)
            }
        }
    }
}

async fn fetch(ports: &RankPorts, table_id: Uuid) -> Result<Option<SearchRoute>, ProtocolError> {
    let Some((table, schema_epoch)) = ports.catalog.describe(table_id).await? else {
        return Ok(None);
    };
    if table.id != table_id {
        return Err(unavailable("the Catalog answered for another table"));
    }
    let assignment = ports
        .control
        .assignment(table_id)
        .await?
        .filter(|a| a.table_id == table_id)
        .ok_or_else(|| unavailable("the table has no search assignment"))?;
    let mut shards: Vec<ShardRoute> = Vec::new();
    let mut columns = None;
    let mut after = None;
    let mut routing_epoch = None;
    for _ in 0..MAX_ROUTE_PAGES {
        let page = ports
            .control
            .routes(RoutesRequest {
                table_id,
                after: after.take(),
                max: ROUTE_PAGE,
            })
            .await?;
        if page.schema_epoch != schema_epoch
            || page.descriptor != table
            || page.shards.len() > usize::from(ROUTE_PAGE)
            || *routing_epoch.get_or_insert(page.routing_epoch) != page.routing_epoch
        {
            return Err(unavailable("the table's routes changed while read"));
        }
        shards.extend(page.shards);
        columns.get_or_insert(page.columns);
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    if after.is_some() {
        return Err(unavailable("the table has too many ranges to search"));
    }
    let ranges: Vec<QueryRange> = shards
        .into_iter()
        .map(|s| QueryRange {
            group: s.group,
            routing_epoch: s.routing_epoch,
            span: s.span,
        })
        .collect();
    let spans: Vec<KeySpan> = ranges.iter().map(|r| r.span.clone()).collect();
    let whole_table = KeySpan { start: None, end: None };
    if spans.iter().any(|span| {
        let (start, end) = interval(span);
        start >= end
    }) || !super::coverage::tiles(&[whole_table], &spans)
    {
        return Err(unavailable("the Catalog ranges do not tile the table"));
    }
    let members: HashMap<Uuid, SearchEndpoint> = ports
        .control
        .members()
        .await?
        .into_iter()
        .filter(|m| m.role == SearchRole::Worker)
        .map(|m| {
            (
                m.enrollment.worker_id,
                SearchEndpoint {
                    worker_id: m.enrollment.worker_id,
                    enrollment: m.enrollment,
                    zone: m.zone,
                },
            )
        })
        .collect();
    let route_shards = assignment
        .shards
        .iter()
        .map(|shard| {
            let spans = normalize(shard.spans.iter().map(interval).collect());
            RouteShard {
                ranges: ranges
                    .iter()
                    .filter(|r| {
                        let (start, end) = interval(&r.span);
                        spans.iter().any(|(s, e)| *s <= start && end <= *e)
                    })
                    .cloned()
                    .collect(),
                replicas: shard
                    .replicas
                    .iter()
                    .take(MAX_REPLICAS)
                    .filter_map(|r| {
                        let endpoint = members.get(&r.worker_id)?.clone();
                        Some((endpoint, r.draining.is_some()))
                    })
                    .collect(),
            }
        })
        .collect();
    Ok(Some(SearchRoute {
        table,
        assignment_epoch: assignment.epoch,
        columns: columns.unwrap_or_default(),
        ranges,
        shards: route_shards,
    }))
}
