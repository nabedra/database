//! Routes reads the committed Catalog through its normal linearizable participant.
use super::*;
use crate::oltp::mvcc::{
    MvccKey,
    catalog::{
        CatalogHandle, CatalogRead, ColumnLife, OwnedRecord, RoutingPage, RoutingRoot, TableRecord,
    },
};
use std::sync::OnceLock;

pub(crate) type CatalogSlot = OnceLock<CatalogHandle>;

pub(super) fn plan(
    endpoint: &SearchRpcEndpoint,
    _session: &AuthenticatedSession,
    prologue: &SearchPrologue,
    mut plan: ReceivePlan,
) -> Result<ReceivePlan, ProtocolError> {
    if prologue.vector_bytes != 0 || !(1..=16 << 10).contains(&prologue.body_bytes) {
        return Err(invalid());
    }
    if endpoint.catalog.is_none() {
        return Err(unsupported());
    }
    reader(endpoint)?;
    // JSON's decoded strings and containers can exceed the wire length.
    plan.decode_budget_bytes = 64 << 10;
    Ok(plan)
}

fn unavailable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "search Catalog is unavailable",
        Outcome::NotApplied,
    )
}

fn reader(endpoint: &SearchRpcEndpoint) -> Result<&CatalogHandle, ProtocolError> {
    endpoint
        .catalog
        .as_ref()
        .and_then(|slot| slot.get())
        .ok_or_else(unavailable)
}

fn record<T>(read: CatalogRead<T>) -> Result<Option<OwnedRecord<T>>, ProtocolError> {
    match read {
        CatalogRead::Blocked(_) => Err(unavailable()),
        CatalogRead::Value { record, .. } => Ok(record),
    }
}

pub(super) async fn handle(
    endpoint: &SearchRpcEndpoint,
    _session: AuthenticatedSession,
    prologue: SearchPrologue,
    sections: ChargedSections,
) -> Result<ChargedReply, ProtocolError> {
    let body = sections.section(0).ok_or_else(invalid)?;
    let header = SearchHeader::decode(&prologue, body.as_slice())?;
    let SearchMethod::Routes(request) = header.method else {
        return Err(invalid());
    };
    let catalog = reader(endpoint)?;
    let wait = std::time::Duration::from_millis(u64::from(header.deadline_ms.min(30_000)));
    let routes = nabedra_rt::time::timeout(wait, read(catalog, request))
        .await
        .map_err(|_| unavailable())??;
    feed::reply(
        catalog.resources(),
        MethodName::Routes,
        header.call,
        SearchAnswer::Routes(routes),
        VectorSection::default(),
    )
}

async fn read(catalog: &CatalogHandle, req: RoutesRequest) -> Result<RoutesReply, ProtocolError> {
    let table_id = req.table_id;
    if table_id.is_nil() || req.max == 0 {
        return Err(invalid());
    }
    // Bound the amount of routing metadata retained for one response. A
    // caller may ask for more and resume at the returned exclusive span end.
    let max = usize::from(req.max.min(128));
    let key = MvccKey::CatalogTable { table_id };
    let (version, table) = match catalog.read_latest::<TableRecord>(key.clone()).await? {
        CatalogRead::Value {
            version,
            record: Some(table),
        } => (version, table),
        CatalogRead::Value { record: None, .. } => {
            return Err(ProtocolError::new(
                ErrorCode::NotFound,
                "search table not found",
                Outcome::NotApplied,
            ));
        }
        CatalogRead::Blocked(_) => return Err(unavailable()),
    };
    let root = record(
        catalog
            .read_latest::<RoutingRoot>(MvccKey::CatalogRoutingRoot { table_id })
            .await?,
    )?
    .ok_or_else(unavailable)?;
    if root.routing_epoch != table.routing_epoch {
        return Err(unavailable());
    }
    let mut page_id = root.first_page;
    let mut scanning = req.after.is_none();
    let mut shards = Vec::new();
    let mut next = None;
    while let Some(id) = page_id {
        let page = record(
            catalog
                .read_latest::<RoutingPage>(MvccKey::CatalogRoutingPage {
                    table_id,
                    page_id: id,
                })
                .await?,
        )?
        .ok_or_else(unavailable)?;
        for shard in page.shards.iter() {
            // A continuation refers to the start of the next span. If a split
            // changed the boundary, the caller must restart pagination.
            scanning |= shard.span.start == req.after;
            if !scanning {
                continue;
            }
            if shards.len() == max {
                next = Some(shard.span.start.clone().ok_or_else(unavailable)?);
                break;
            }
            shards.push(shard.clone());
        }
        if next.is_some() {
            break;
        }
        page_id = page.next_page;
    }
    if !scanning
        || !matches!(
            catalog.read_latest::<TableRecord>(key).await?,
            CatalogRead::Value { version: current, record: Some(_) } if current == version
        )
    {
        return Err(unavailable());
    }
    let columns = table
        .search
        .iter()
        .flat_map(|search| &search.columns)
        .filter(|column| column.state == ColumnLife::Ready)
        .cloned()
        .collect();
    Ok(RoutesReply {
        descriptor: table.descriptor.clone(),
        schema_epoch: table.schema_epoch,
        routing_epoch: table.routing_epoch,
        shards,
        next,
        columns,
    })
}
