use super::{
    cluster::SearchCluster,
    embedder::relay::MAX_REPLY_BYTES,
    ports::{EmbedCall, EmbeddingProvider, SearchControl, SearchFuture},
    query_embed::{CachedQueryEmbedder, RegistryCache},
    worker::SearchQueryClient,
};
use crate::{
    oltp_replication::{
        search_rpc::{
            EmbedModel, QueryEmbedRequest, RoutesRequest, SearchAnswer, SearchMember, SearchMethod,
            SearchRole,
        },
        types::{GroupIdentity, WorkerIdentity},
    },
    oltp_runtime::application::direct::{DirectGateway, RankPorts, Ranker, SearchCatalog},
    protocol::{ErrorCode, Outcome, ProtocolError, TableDescriptor},
};
use bytes::Bytes;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use uuid::Uuid;

const QUERY_EMBED_CACHE_BYTES: usize = 4 << 20;

pub(in crate::oltp_runtime) fn install(
    gateway: &DirectGateway,
    cluster: Arc<SearchCluster>,
    control: GroupIdentity,
) {
    let query = Arc::new(SearchQueryClient::new(
        cluster.client.clone(),
        control.clone(),
    ));
    let provider = Arc::new(QueryProvider {
        cluster: cluster.clone(),
        query: query.clone(),
        control,
        embedders: RegistryCache::default(),
        next: AtomicUsize::new(0),
    });
    gateway.install_ranker(Ranker::new(RankPorts {
        control: cluster.clone(),
        catalog: cluster.clone(),
        workers: query,
        embedder: Arc::new(CachedQueryEmbedder::new(
            cluster,
            provider,
            QUERY_EMBED_CACHE_BYTES,
        )),
        // The gateway currently has no zone setting. Ranker uses queue depth
        // and worker ID to order replicas that have no zone preference.
        zone: String::new(),
    }));
}

impl SearchCatalog for SearchCluster {
    fn describe(&self, table_id: Uuid) -> SearchFuture<'_, Option<(TableDescriptor, u64)>> {
        Box::pin(async move {
            match self
                .routes(RoutesRequest {
                    table_id,
                    after: None,
                    max: 1,
                })
                .await
            {
                Ok(reply) => Ok(Some((reply.descriptor, reply.schema_epoch))),
                Err(error) if error.code == ErrorCode::NotFound => Ok(None),
                Err(error) => Err(error),
            }
        })
    }
}

struct QueryProvider {
    cluster: Arc<SearchCluster>,
    query: Arc<SearchQueryClient>,
    control: GroupIdentity,
    embedders: RegistryCache<SearchMember>,
    next: AtomicUsize,
}

fn unavailable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::SearchUnavailable,
        "query embedding relay is unavailable",
        Outcome::NotApplied,
    )
}

impl EmbeddingProvider for QueryProvider {
    fn embed<'a>(
        &'a self,
        model: &'a EmbedModel,
        texts: &'a [&'a str],
        call: EmbedCall,
    ) -> SearchFuture<'a, Vec<Vec<f32>>> {
        Box::pin(async move {
            let (EmbedCall::Query { deadline }, [text]) = (call, texts) else {
                return Err(unavailable());
            };
            let members = self
                .embedders
                .get(async {
                    let mut members = self.cluster.members().await?;
                    members.retain(|member| {
                        member.role == SearchRole::Embedder
                            && member.database == self.control.database
                    });
                    Ok(members)
                })
                .await?;
            let mut error = unavailable();
            for member in relay_candidates(&members, &self.next) {
                let receiver = WorkerIdentity::from(&member.enrollment);
                let request = SearchMethod::QueryEmbed(QueryEmbedRequest {
                    model: model.name.clone(),
                    text: (*text).to_owned(),
                });
                match self
                    .query
                    .request_until(receiver, request, Bytes::new(), MAX_REPLY_BYTES, deadline)
                    .await
                {
                    Ok((SearchAnswer::QueryEmbed(vector), bytes))
                        if vector.offset == 0 && vector.len as usize == bytes.len() =>
                    {
                        return Ok(vec![vector.f32s(&bytes)?]);
                    }
                    Ok(_) => return Err(unavailable()),
                    Err(refused) if refused.code == ErrorCode::ValidationError => {
                        return Err(refused);
                    }
                    Err(refused) => error = refused,
                }
            }
            Err(error)
        })
    }
}

fn relay_candidates<'a, T>(
    members: &'a [T],
    next: &AtomicUsize,
) -> impl Iterator<Item = &'a T> {
    let turn = next.fetch_add(1, Ordering::Relaxed);
    let first = turn.checked_rem(members.len()).unwrap_or_default();
    (0..members.len().min(2)).map(move |offset| &members[(first + offset) % members.len()])
}

#[cfg(test)]
#[test]
fn vs12_query_embedding_rotates_the_preferred_enrolled_relay() {
    let next = AtomicUsize::new(0);
    let members = [1, 2, 3];
    for expected in [[1, 2], [2, 3], [3, 1], [1, 2]] {
        assert_eq!(relay_candidates(&members, &next).copied().collect::<Vec<_>>(), expected);
    }
    assert_eq!(relay_candidates::<u8>(&[], &next).count(), 0);
}
