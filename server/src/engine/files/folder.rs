//! A folder in a bucket that an export is written to.
use super::{Path, connect, refused};
use crate::{
    columns::invalid,
    protocol::ProtocolError,
    storage::outside::{Failure, Found, Outside},
};
use bytes::Bytes;

pub(crate) struct Folder {
    client: Outside,
    path: Path,
}

impl Folder {
    pub async fn open(path: &str) -> Result<Self, ProtocolError> {
        let mut path = Path::parse(path)?;
        if path.is_pattern() {
            return Err(invalid(format!(
                "an export goes to one folder, and \"{}\" is a pattern",
                path.key
            )));
        }
        path.key = path.key.trim_end_matches('/').to_owned();
        if path.key.is_empty() {
            return Err(invalid("an export needs a folder: s3://bucket/folder"));
        }
        Ok(Self {
            client: connect().await?,
            path,
        })
    }

    fn key(&self, name: &str) -> String {
        format!("{}/{name}", self.path.key)
    }

    fn told(&self, failure: Failure, name: &str) -> ProtocolError {
        refused(
            failure,
            &format!("s3://{}/{}", self.path.bucket, self.key(name)),
        )
    }

    /// The names in the folder, up to `most` or a little more.
    pub async fn names(&self, most: usize) -> Result<Vec<Found>, ProtocolError> {
        let prefix = self.key("");
        let (mut found, mut after) = (Vec::new(), None);
        loop {
            let page = self
                .client
                .list(&self.path.bucket, &prefix, 1000, after)
                .await
                .map_err(|failure| self.told(failure, ""))?;
            found.extend(page.0.into_iter().map(|one| Found {
                key: one.key[prefix.len()..].to_owned(),
                ..one
            }));
            after = page.1;
            if after.is_none() || found.len() >= most {
                return Ok(found);
            }
        }
    }

    /// The whole of a small file. Nothing if it isn't there.
    pub async fn read(&self, name: &str, most: u64) -> Result<Option<Bytes>, ProtocolError> {
        let key = self.key(name);
        let told = |failure| self.told(failure, name);
        let (found, _) = self
            .client
            .list(&self.path.bucket, &key, 1, None)
            .await
            .map_err(told)?;
        let Some(file) = found.into_iter().find(|one| one.key == key) else {
            return Ok(None);
        };
        let range = 0..file.size.min(most);
        let bytes = self
            .client
            .read(&self.path.bucket, &key, &file.etag, range)
            .await;
        bytes.map(Some).map_err(told)
    }

    /// Writes a file. Whether it wasn't there before.
    pub async fn create(&self, name: &str, bytes: Bytes) -> Result<bool, ProtocolError> {
        match self
            .client
            .create(&self.path.bucket, &self.key(name), bytes)
            .await
        {
            Ok(()) => Ok(true),
            Err(Failure::Changed) => Ok(false),
            Err(failure) => Err(self.told(failure, name)),
        }
    }

    /// Removes files. One that can't be removed stays.
    pub async fn remove(&self, names: impl IntoIterator<Item = String>) {
        for name in names {
            let _ = self
                .client
                .delete(&self.path.bucket, &self.key(&name))
                .await;
        }
    }
}
