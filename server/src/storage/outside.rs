//! Objects that don't belong to the database, in any bucket that the server's own identity can use. Which
//! of them a user may name is decided by [`crate::engine::files`].
use super::{StorageError, common::retry_reads, s3};
use aws_sdk_s3::{
    Client,
    error::{ProvideErrorMetadata, SdkError},
    primitives::ByteStream,
};
use bytes::{Bytes, BytesMut};
use std::ops::Range;

#[derive(Clone)]
pub(crate) struct Outside(Client);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Found {
    pub key: String,
    pub size: u64,
    pub etag: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    /// No such bucket or object.
    NotFound,
    /// The server's identity may not do it.
    Denied,
    /// The object isn't the one that was listed, or it is there already.
    Changed,
    Unavailable,
}

fn failure<E: ProvideErrorMetadata, R>(error: &SdkError<E, R>, status: Option<u16>) -> Failure {
    match (status, error.code()) {
        (Some(401 | 403), _) => Failure::Denied,
        (Some(404), _) => Failure::NotFound,
        (Some(409 | 412 | 416), _) => Failure::Changed,
        _ => Failure::Unavailable,
    }
}

macro_rules! sent {
    ($request:expr) => {
        $request.await.map_err(|error| {
            let status = error
                .raw_response()
                .map(|response| response.status().as_u16());
            failure(&error, status)
        })
    };
}

fn again(failure: &Failure) -> bool {
    *failure == Failure::Unavailable
}

impl Outside {
    /// The one client of this process.
    pub async fn connect() -> Result<Self, StorageError> {
        static PROCESS: tokio::sync::OnceCell<Outside> = tokio::sync::OnceCell::const_new();
        let make = || async { s3::own_client().await.map(Self) };
        PROCESS.get_or_try_init(make).await.cloned()
    }

    /// Objects whose key starts with `prefix`, in order, and what asks for the ones after them.
    pub async fn list(
        &self,
        bucket: &str,
        prefix: &str,
        most: i32,
        after: Option<String>,
    ) -> Result<(Vec<Found>, Option<String>), Failure> {
        let page = retry_reads(
            || async {
                sent!(
                    self.0
                        .list_objects_v2()
                        .bucket(bucket)
                        .prefix(prefix)
                        .max_keys(most)
                        .set_continuation_token(after.clone())
                        .send()
                )
            },
            again,
        )
        .await?;
        let next = page
            .next_continuation_token
            .filter(|_| page.is_truncated == Some(true));
        let found = page.contents.unwrap_or_default().into_iter();
        let found = found
            .map(|one| {
                Some(Found {
                    key: one.key?,
                    size: u64::try_from(one.size?).ok()?,
                    etag: one.e_tag.filter(|etag| !etag.is_empty())?,
                })
            })
            .collect::<Option<_>>();
        Ok((found.ok_or(Failure::Unavailable)?, next))
    }

    /// Bytes of an object, if it still is the one that was listed.
    pub async fn read(
        &self,
        bucket: &str,
        key: &str,
        etag: &str,
        range: Range<u64>,
    ) -> Result<Bytes, Failure> {
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        let count = usize::try_from(range.end - range.start).map_err(|_| Failure::Unavailable)?;
        retry_reads(
            || async {
                let mut response = sent!(
                    self.0
                        .get_object()
                        .bucket(bucket)
                        .key(key)
                        .if_match(etag)
                        .range(format!("bytes={}-{}", range.start, range.end - 1))
                        .send()
                )?;
                let mut bytes = BytesMut::with_capacity(count);
                while let Some(part) = response.body.next().await {
                    let part = part.map_err(|_| Failure::Unavailable)?;
                    if part.len() > count - bytes.len() {
                        return Err(Failure::Unavailable);
                    }
                    bytes.extend_from_slice(&part);
                }
                match bytes.len() == count {
                    true => Ok(bytes.freeze()),
                    false => Err(Failure::Unavailable),
                }
            },
            again,
        )
        .await
    }

    pub async fn delete(&self, bucket: &str, key: &str) -> Result<(), Failure> {
        retry_reads(
            || async { sent!(self.0.delete_object().bucket(bucket).key(key).send()).map(drop) },
            again,
        )
        .await
    }

    /// Writes an object that isn't there yet. `Changed` can also mean that an earlier try of this wrote
    /// it, when the bucket didn't answer that one.
    pub async fn create(&self, bucket: &str, key: &str, bytes: Bytes) -> Result<(), Failure> {
        retry_reads(
            || async {
                let request = self
                    .0
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .if_none_match("*");
                sent!(request.body(ByteStream::from(bytes.clone())).send()).map(drop)
            },
            again,
        )
        .await
    }
}
