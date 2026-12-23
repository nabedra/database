//! A single distributed runtime supports either conditional object adapter.
use super::{
    Download, HttpStore, KeyPage, ObjectAccessError, ObjectStore, ObjectVersion, StorageError,
    VersionCursor, VersionPage, WriteCondition,
};
#[derive(Clone)]
pub enum RuntimeStore {
    Http(HttpStore),
    #[cfg(test)]
    Fixture {
        backend: HttpStore,
        _reservation: std::sync::Arc<dyn Send + Sync>,
    },
    #[cfg(feature = "s3")]
    S3(super::S3Store),
}
// The S3 SDK's futures are large. Box them in the S3 arms so callers of
// RuntimeStore do not carry that state through every nested storage await,
// including when the selected backend is HTTP.
impl ObjectStore for RuntimeStore {
    fn clock(&self) -> Option<&super::Clock> {
        match self {
            Self::Http(s) => s.clock(),
            #[cfg(test)]
            Self::Fixture { backend, .. } => backend.clock(),
            #[cfg(feature = "s3")]
            Self::S3(s) => s.clock(),
        }
    }
    async fn get(&self, key: &str) -> Result<Download, StorageError> {
        match self {
            Self::Http(s) => s.get(key).await,
            #[cfg(test)]
            Self::Fixture { backend, .. } => backend.get(key).await,
            #[cfg(feature = "s3")]
            Self::S3(s) => Box::pin(s.get(key)).await,
        }
    }
    async fn get_range(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Download, StorageError> {
        match self {
            Self::Http(s) => s.get_range(key, range).await,
            #[cfg(test)]
            Self::Fixture { backend, .. } => backend.get_range(key, range).await,
            #[cfg(feature = "s3")]
            Self::S3(s) => Box::pin(s.get_range(key, range)).await,
        }
    }
    async fn authorize_get(&self, key: &str) -> Result<(), ObjectAccessError> {
        match self {
            Self::Http(s) => s.authorize_get(key).await,
            #[cfg(test)]
            Self::Fixture { backend, .. } => backend.authorize_get(key).await,
            #[cfg(feature = "s3")]
            Self::S3(s) => Box::pin(s.authorize_get(key)).await,
        }
    }
    async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        condition: WriteCondition<'_>,
    ) -> Result<String, StorageError> {
        match self {
            Self::Http(s) => s.put(key, bytes, condition).await,
            #[cfg(test)]
            Self::Fixture { backend, .. } => backend.put(key, bytes, condition).await,
            #[cfg(feature = "s3")]
            Self::S3(s) => Box::pin(s.put(key, bytes, condition)).await,
        }
    }
    async fn list_keys(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<KeyPage, StorageError> {
        match self {
            Self::Http(s) => s.list_keys(prefix, after, limit).await,
            #[cfg(test)]
            Self::Fixture { backend, .. } => backend.list_keys(prefix, after, limit).await,
            #[cfg(feature = "s3")]
            Self::S3(s) => Box::pin(s.list_keys(prefix, after, limit)).await,
        }
    }
    async fn list_versions(
        &self,
        prefix: &str,
        cursor: Option<&VersionCursor>,
        limit: usize,
    ) -> Result<VersionPage, StorageError> {
        match self {
            Self::Http(s) => s.list_versions(prefix, cursor, limit).await,
            #[cfg(test)]
            Self::Fixture { backend, .. } => backend.list_versions(prefix, cursor, limit).await,
            #[cfg(feature = "s3")]
            Self::S3(s) => Box::pin(s.list_versions(prefix, cursor, limit)).await,
        }
    }
    async fn delete_version(&self, key: &str, version_id: &str) -> Result<(), StorageError> {
        match self {
            Self::Http(s) => s.delete_version(key, version_id).await,
            #[cfg(test)]
            Self::Fixture { backend, .. } => backend.delete_version(key, version_id).await,
            #[cfg(feature = "s3")]
            Self::S3(s) => Box::pin(s.delete_version(key, version_id)).await,
        }
    }
    async fn delete_versions(&self, versions: &[ObjectVersion]) -> Result<(), StorageError> {
        match self {
            Self::Http(s) => s.delete_versions(versions).await,
            #[cfg(test)]
            Self::Fixture { backend, .. } => backend.delete_versions(versions).await,
            #[cfg(feature = "s3")]
            Self::S3(s) => Box::pin(s.delete_versions(versions)).await,
        }
    }
}
