use super::{
    cluster::SearchCluster,
    embedder::relay::MAX_REPLY_BYTES,
    ports::{EmbeddingProvider, SearchControl, SearchFuture},
    query_embed::CachedQueryEmbedder,
    worker::SearchQueryClient,
};
use crate::{
    oltp_replication::{
        search_rpc::{
            EmbedModel, QueryEmbedRequest, RoutesRequest, SearchAnswer, SearchMethod, SearchRole,
        },
        types::{GroupIdentity, WorkerIdentity},
    },
    oltp_runtime::application::direct::{DirectGateway, RankPorts, Ranker, SearchCatalog},
    protocol::{ErrorCode, Outcome, ProtocolError, TableDescriptor},
};
use bytes::Bytes;
use std::sync::Arc;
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
    ) -> SearchFuture<'a, Vec<Vec<f32>>> {
        Box::pin(async move {
            let [text] = texts else {
                return Err(unavailable());
            };
            let members = self.cluster.members().await?;
            let mut error = unavailable();
            for member in members
                .iter()
                .filter(|member| {
                    member.role == SearchRole::Embedder && member.database == self.control.database
                })
                .take(2)
            {
                let receiver = WorkerIdentity::from(&member.enrollment);
                let request = SearchMethod::QueryEmbed(QueryEmbedRequest {
                    model: model.name.clone(),
                    text: (*text).to_owned(),
                });
                match self
                    .query
                    .request(receiver, request, Bytes::new(), MAX_REPLY_BYTES)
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
