//! Query embedding through the embedder, with a byte-bounded LRU.
use super::ports::{EmbeddingProvider, QueryEmbedder, SearchControl, SearchFuture};
use crate::{
    oltp_replication::types::ColumnId,
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use nabedra_rt::time::{self, Duration};
use sha2::{Digest, Sha256};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

const DEADLINE: Duration = Duration::from_secs(10);
type Key = (String, [u8; 32]);

pub(crate) struct CachedQueryEmbedder {
    control: Arc<dyn SearchControl>,
    provider: Arc<dyn EmbeddingProvider>,
    cache: Mutex<Cache>,
}

impl CachedQueryEmbedder {
    /// `provider` on a gateway relays to an embedder with egress.
    pub(crate) fn new(
        control: Arc<dyn SearchControl>,
        provider: Arc<dyn EmbeddingProvider>,
        bytes: usize,
    ) -> Self {
        Self {
            control,
            provider,
            cache: Mutex::new(Cache {
                bytes,
                used: 0,
                order: VecDeque::new(),
            }),
        }
    }
}

impl QueryEmbedder for CachedQueryEmbedder {
    fn embed_query<'a>(
        &'a self,
        _table_id: Uuid,
        _column: ColumnId,
        model: &'a str,
        text: &'a str,
    ) -> SearchFuture<'a, Arc<[f32]>> {
        Box::pin(async move {
            if model.len() > 128 || text.len() > super::embedder::provider::MAX_TEXT_BYTES {
                return Err(unavailable());
            }
            let key = (model.to_owned(), Sha256::digest(text.as_bytes()).into());
            if let Some(value) = self
                .cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&key)
            {
                return Ok(value);
            }
            let value = time::timeout(DEADLINE, async {
                let models = self.control.models().await?;
                let model = models
                    .iter()
                    .find(|item| item.name.as_str() == model)
                    .ok_or_else(unavailable)?;
                let mut vectors = self.provider.embed(model, &[text]).await?;
                if !super::embedder::valid_vectors(model, 1, &vectors)
                    || !(1..=4096).contains(&model.dim)
                {
                    return Err(unavailable());
                }
                vectors
                    .pop()
                    .map(Arc::<[f32]>::from)
                    .ok_or_else(unavailable)
            })
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
            self.cache
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key, value.clone());
            Ok(value)
        })
    }
}

struct Cache {
    bytes: usize,
    used: usize,
    order: VecDeque<(Key, Arc<[f32]>, usize)>,
}

impl Cache {
    fn get(&mut self, key: &Key) -> Option<Arc<[f32]>> {
        let index = self
            .order
            .iter()
            .position(|(candidate, _, _)| candidate == key)?;
        let entry = self.order.remove(index)?;
        let value = entry.1.clone();
        self.order.push_back(entry);
        Some(value)
    }

    fn insert(&mut self, key: Key, value: Arc<[f32]>) {
        let charge = 256 + key.0.capacity() + std::mem::size_of_val(value.as_ref());
        if charge > self.bytes {
            return;
        }
        if let Some(index) = self
            .order
            .iter()
            .position(|(candidate, _, _)| *candidate == key)
            && let Some((_, _, old)) = self.order.remove(index)
        {
            self.used -= old;
        }
        while charge > self.bytes - self.used {
            let Some((_, _, old)) = self.order.pop_front() else {
                return;
            };
            self.used -= old;
        }
        self.used += charge;
        self.order.push_back((key, value, charge));
    }
}

fn unavailable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::SearchUnavailable,
        "query embedding unavailable",
        Outcome::NotApplied,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn vs12_query_cache_keys_model_and_text_and_recovers_from_provider_errors() {
        use crate::oltp_replication::{search_rpc::EmbedModel, types::Text};
        use crate::oltp_runtime::search::testkit::{FakeControl, FakeProvider};
        let model = |name| EmbedModel {
            name: Text::try_from(name).unwrap(),
            endpoint: Text::try_from("https://example.test").unwrap(),
            model: Text::try_from("test").unwrap(),
            dim: 1,
            credential_ref: Text::try_from("local").unwrap(),
            max_batch: 1,
            max_rps: 1,
            allow_hosts: Vec::new(),
        };
        let control = Arc::new(FakeControl::default());
        for _ in 0..4 {
            control.models.push(Ok(vec![model("a"), model("b")]));
        }
        let provider = Arc::new(FakeProvider::default());
        let service = CachedQueryEmbedder::new(control, provider.clone(), 1024);
        let query = |model, text| service.embed_query(Uuid::nil(), 1, model, text);
        provider.embed.push(Err(unavailable()));
        assert_eq!(
            query("a", "first").await.unwrap_err().code,
            ErrorCode::SearchUnavailable
        );
        provider.embed.push(Ok(vec![vec![1.0]]));
        assert_eq!(&*query("a", "first").await.unwrap(), &[1.0]);
        assert_eq!(&*query("a", "first").await.unwrap(), &[1.0]);
        provider.embed.push(Ok(vec![vec![2.0]]));
        assert_eq!(&*query("b", "first").await.unwrap(), &[2.0]);
        provider.embed.push(Ok(vec![vec![3.0]]));
        assert_eq!(&*query("a", "second").await.unwrap(), &[3.0]);
        assert_eq!(provider.embed.calls().len(), 4);
    }

    #[test]
    fn vs12_query_cache_uses_byte_budget_and_recency() {
        let mut cache = Cache {
            bytes: 600,
            used: 0,
            order: VecDeque::new(),
        };
        let key = |n| ("m".to_owned(), [n; 32]);
        cache.insert(key(1), Arc::from([1.0; 4]));
        cache.insert(key(2), Arc::from([2.0; 4]));
        assert_eq!(cache.get(&key(1)).as_deref(), Some(&[1.0; 4][..]));
        cache.insert(key(3), Arc::from([3.0; 4]));
        assert!(cache.get(&key(2)).is_none());
        assert!(cache.get(&key(1)).is_some());
        cache.insert(key(4), Arc::from([4.0; 128]));
        assert!(cache.get(&key(4)).is_none());
        assert!(cache.get(&key(3)).is_some());
    }
}
