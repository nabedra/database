//! A build without S3 reaches nothing outside the database.
use super::StorageError;
use bytes::Bytes;
use std::ops::Range;

#[derive(Clone)]
pub(crate) struct Outside(std::convert::Infallible);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Found {
    pub key: String,
    pub size: u64,
    pub etag: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub(crate) enum Failure {
    NotFound,
    Denied,
    Changed,
    Unavailable,
}

impl Outside {
    pub async fn connect() -> Result<Self, StorageError> {
        Err(StorageError::Configuration)
    }

    pub async fn list(
        &self,
        _: &str,
        _: &str,
        _: i32,
        _: Option<String>,
    ) -> Result<(Vec<Found>, Option<String>), Failure> {
        match self.0 {}
    }

    pub async fn read(&self, _: &str, _: &str, _: &str, _: Range<u64>) -> Result<Bytes, Failure> {
        match self.0 {}
    }

    pub async fn delete(&self, _: &str, _: &str) -> Result<(), Failure> {
        match self.0 {}
    }

    pub async fn create(&self, _: &str, _: &str, _: Bytes) -> Result<(), Failure> {
        match self.0 {}
    }
}
