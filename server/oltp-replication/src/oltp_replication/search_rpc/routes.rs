//! Routes reads the committed Catalog through its normal linearizable participant.
use super::*;
use crate::oltp::mvcc::{
    MvccKey,
    catalog::{
        CatalogHandle, CatalogRead, CatalogSearchKind, ColumnLife, OwnedRecord, RoutingPage, RoutingRoot, TableRecord,
    },
};
use std::sync::OnceLock;

#[cfg(test)]
mod tests;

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
    // caller may ask for more and resume at the returned routing page.
    let max = usize::from(req.max.min(128));
    let key = MvccKey::CatalogTable { table_id };
    let (version, table) = match catalog.read_latest::<TableRecord>(key.clone()).await? {
        CatalogRead::Value {
            version: Some(version),
            record: Some(table),
        } => (version, table),
        CatalogRead::Value { record: None, .. } => {
            return Err(ProtocolError::new(
                ErrorCode::NotFound,
                "search table not found",
                Outcome::NotApplied,
            ));
        }
        _ => return Err(unavailable()),
    };
    let (mut page_id, mut offset) = if let Some(cursor) = req.after {
        if cursor.table_version != version || cursor.page_id.is_nil() {
            return Err(unavailable());
        }
        (Some(cursor.page_id), usize::from(cursor.shard_offset))
    } else {
        let root = record(
            catalog
                .read_latest::<RoutingRoot>(MvccKey::CatalogRoutingRoot { table_id })
                .await?,
        )?
        .ok_or_else(unavailable)?;
        if root.routing_epoch != table.routing_epoch {
            return Err(unavailable());
        }
        (root.first_page, 0)
    };
    let mut shards = Vec::new();
    let mut next = None;
    'pages: while let Some(id) = page_id {
        let page = record(
            catalog
                .read_latest::<RoutingPage>(MvccKey::CatalogRoutingPage {
                    table_id,
                    page_id: id,
                })
                .await?,
        )?
        .ok_or_else(unavailable)?;
        let start = std::mem::take(&mut offset);
        if start >= page.shards.len() {
            return Err(unavailable());
        }
        for (index, shard) in page.shards.iter().enumerate().skip(start) {
            shards.push(shard.clone());
            if shards.len() == max {
                let (page_id, shard_offset) = if index + 1 < page.shards.len() {
                    (
                        Some(id),
                        u8::try_from(index + 1).map_err(|_| unavailable())?,
                    )
                } else {
                    (page.next_page, 0)
                };
                next = page_id.map(|page_id| RoutesCursor {
                    page_id,
                    table_version: version,
                    shard_offset,
                });
                break 'pages;
            }
        }
        page_id = page.next_page;
    }
    // A split or schema change can commit after the first table read.
    if !matches!(
        catalog.read_latest::<TableRecord>(key).await?,
        CatalogRead::Value { version: Some(current), record: Some(_) } if current == version
    ) {
        return Err(unavailable());
    }
    let (mut columns, mut building_embeddings) = (Vec::new(), Vec::new());
    for column in table
        .search
        .iter()
        .flat_map(|search| &search.columns)
    {
        match &column.state {
            ColumnLife::Ready => columns.push(column.clone()),
            ColumnLife::Building if matches!(&column.kind, CatalogSearchKind::Vector(vector) if vector.source.is_some()) => {
                building_embeddings.push(column.clone());
            }
            _ => {}
        }
    }
    Ok(RoutesReply {
        descriptor: table.descriptor.clone(),
        schema_epoch: table.schema_epoch,
        routing_epoch: table.routing_epoch,
        shards,
        next,
        columns,
        building_embeddings,
    })
}
