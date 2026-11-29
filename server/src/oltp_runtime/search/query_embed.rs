//! Query embedding through the embedder, with a byte-bounded LRU.
use super::ports::{EmbedCall, EmbeddingProvider, QueryEmbedder, SearchControl, SearchFuture};
use crate::{
    oltp_replication::{search_rpc::EmbedModel, types::ColumnId},
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use nabedra_rt::time::{self, Duration, Instant};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

const REGISTRY_TTL: Duration = Duration::from_secs(5);
type Key = (String, [u8; 32]);

pub(super) struct RegistryCache<T>(tokio::sync::Mutex<Option<(Instant, Arc<[T]>)>>);

impl<T> Default for RegistryCache<T> {
    fn default() -> Self {
        Self(tokio::sync::Mutex::new(None))
    }
}

impl<T> RegistryCache<T> {
    pub(super) async fn get(
        &self,
        read: impl Future<Output = Result<Vec<T>, ProtocolError>>,
    ) -> Result<Arc<[T]>, ProtocolError> {
        self.get_if(read, |_| true).await
    }

    async fn get_if(
        &self,
        read: impl Future<Output = Result<Vec<T>, ProtocolError>>,
        accepts: impl FnOnce(&[T]) -> bool,
    ) -> Result<Arc<[T]>, ProtocolError> {
        let mut cached = self.0.lock().await;
        if let Some((expires, values)) = cached.as_ref()
            && time::now() < *expires
            && accepts(values)
        {
            return Ok(values.clone());
        }
        let values: Arc<[_]> = read.await?.into();
        *cached = Some((time::now() + REGISTRY_TTL, values.clone()));
        Ok(values)
    }
}

pub(super) struct ModelRegistry {
    control: Arc<dyn SearchControl>,
    cache: RegistryCache<EmbedModel>,
}

impl ModelRegistry {
    pub(super) fn new(control: Arc<dyn SearchControl>) -> Self {
        Self {
            control,
            cache: RegistryCache::default(),
        }
    }

    pub(super) async fn models(&self) -> Result<Arc<[EmbedModel]>, ProtocolError> {
        self.cache.get(self.control.models()).await
    }

    pub(super) async fn refresh_missing(&self, name: &str) -> Result<Arc<[EmbedModel]>, ProtocolError> {
        self.cache
            .get_if(self.control.models(), |models| {
                models.iter().any(|model| model.name.as_str() == name)
            })
            .await
    }
}

pub(crate) struct CachedQueryEmbedder {
    registry: ModelRegistry,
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
            registry: ModelRegistry::new(control),
            provider,
            cache: Mutex::new(Cache::new(bytes)),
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
        deadline: Instant,
    ) -> SearchFuture<'a, Arc<[f32]>> {
        Box::pin(async move {
            if time::now() >= deadline
                || model.len() > 128
                || text.len() > super::embedder::provider::MAX_TEXT_BYTES
            {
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
            let value = time::timeout_at(deadline, async {
                let models = self.registry.models().await.map_err(|_| unavailable())?;
                let model = models
                    .iter()
                    .find(|item| item.name.as_str() == model)
                    .ok_or_else(|| ProtocolError::new(
                        ErrorCode::NotFound,
                        "the column's embedding model is not registered",
                        Outcome::NotApplied,
                    ))?;
                let mut vectors = self
                    .provider
                    .embed(model, &[text], EmbedCall::Query { deadline })
                    .await
                    .map_err(|error| match error.code {
                        ErrorCode::ValidationError => error,
                        _ => unavailable(),
                    })?;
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
            .map_err(|_| unavailable())??;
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
    entries: HashMap<Arc<Key>, Entry>,
    oldest: Option<Arc<Key>>,
    newest: Option<Arc<Key>>,
}

struct Entry {
    value: Arc<[f32]>,
    charge: usize,
    older: Option<Arc<Key>>,
    newer: Option<Arc<Key>>,
}

impl Cache {
    fn new(bytes: usize) -> Self {
        Self {
            bytes,
            used: 0,
            entries: HashMap::new(),
            oldest: None,
            newest: None,
        }
    }

    fn get(&mut self, key: &Key) -> Option<Arc<[f32]>> {
        if self.newest.as_deref() == Some(key) {
            return self.entries.get(key).map(|entry| entry.value.clone());
        }
        let (key, entry) = self.remove(key)?;
        let value = entry.value.clone();
        self.push_newest(key, entry);
        Some(value)
    }

    fn insert(&mut self, key: Key, value: Arc<[f32]>) {
        let charge = 256 + key.0.capacity() + std::mem::size_of_val(value.as_ref());
        if charge > self.bytes {
            return;
        }
        self.remove(&key);
        while charge > self.bytes - self.used {
            let Some(oldest) = self.oldest.clone() else {
                return;
            };
            self.remove(&oldest);
        }
        self.push_newest(
            Arc::new(key),
            Entry {
                value,
                charge,
                older: None,
                newer: None,
            },
        );
    }

    fn remove(&mut self, key: &Key) -> Option<(Arc<Key>, Entry)> {
        let (key, mut entry) = self.entries.remove_entry(key)?;
        let older = entry.older.take();
        let newer = entry.newer.take();
        if let Some(older) = older.as_deref() {
            self.entries
                .get_mut(older)
                .expect("linked cache entry")
                .newer = newer.clone();
        } else {
            self.oldest = newer.clone();
        }
        if let Some(newer) = newer.as_deref() {
            self.entries
                .get_mut(newer)
                .expect("linked cache entry")
                .older = older;
        } else {
            self.newest = older;
        }
        self.used -= entry.charge;
        Some((key, entry))
    }

    fn push_newest(&mut self, key: Arc<Key>, mut entry: Entry) {
        if let Some(newest) = self.newest.as_deref() {
            self.entries
                .get_mut(newest)
                .expect("linked cache entry")
                .newer = Some(key.clone());
        } else {
            self.oldest = Some(key.clone());
        }
        entry.older = self.newest.replace(key.clone());
        self.used += entry.charge;
        self.entries.insert(key, entry);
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

    #[tokio::test(start_paused = true)]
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
        for _ in 0..2 {
            control.models.push(Ok(vec![model("a"), model("b")]));
        }
        let provider = Arc::new(FakeProvider::default());
        let service = CachedQueryEmbedder::new(control.clone(), provider.clone(), 1024);
        let query = |model, text| {
            service.embed_query(Uuid::nil(), 1, model, text, time::now() + REGISTRY_TTL)
        };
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
        time::sleep(REGISTRY_TTL - Duration::from_millis(1)).await;
        provider.embed.push(Ok(vec![vec![3.0]]));
        assert_eq!(&*query("a", "second").await.unwrap(), &[3.0]);
        assert_eq!(provider.embed.calls().len(), 4);
        assert_eq!(control.models.calls().len(), 1);
        time::sleep(Duration::from_millis(1)).await;
        provider.embed.push(Ok(vec![vec![4.0]]));
        assert_eq!(&*query("a", "third").await.unwrap(), &[4.0]);
        assert_eq!(control.models.calls().len(), 2);
    }

    #[test]
    fn vs12_query_cache_uses_byte_budget_and_recency() {
        let mut cache = Cache::new(600);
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

    #[test]
    fn vs12_query_cache_replaces_promoted_entries_and_evicts_until_the_value_fits() {
        let mut cache = Cache::new(900);
        let key = |n| ("m".to_owned(), [n; 32]);
        for n in 1..=3 {
            cache.insert(key(n), Arc::from([f32::from(n); 4]));
        }
        assert_eq!(cache.get(&key(2)).as_deref(), Some(&[2.0; 4][..]));
        assert_eq!(cache.get(&key(1)).as_deref(), Some(&[1.0; 4][..]));
        cache.insert(key(3), Arc::from([4.0; 100]));
        assert_eq!(cache.get(&key(1)).as_deref(), None);
        assert_eq!(cache.get(&key(2)).as_deref(), None);
        assert_eq!(cache.get(&key(3)).as_deref(), Some(&[4.0; 100][..]));

        cache.insert(key(3), Arc::from([5.0; 4]));
        cache.insert(key(4), Arc::from([4.0; 4]));
        cache.insert(key(5), Arc::from([5.0; 4]));
        assert_eq!(cache.entries.len(), 3);
        assert_eq!(cache.get(&key(3)).as_deref(), Some(&[5.0; 4][..]));
        assert_eq!(cache.used, 3 * (256 + 1 + 4 * size_of::<f32>()));
    }
}
