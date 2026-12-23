//! A plan with the moment of the data it reads, for results that take several requests.
use super::{Query, tables};
use crate::{
    engine::storage_failure,
    protocol::{ErrorCode, Outcome, PlanText, ProtocolError},
    storage::{ObjectAccessError, ObjectKey, ObjectStore, ReaderPin, Storage},
    worker_pool::WorkerPool,
};
use serde::{Deserialize, Serialize};

/// Other workers keep a copy, so any of them can go on with the result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PinnedPlan {
    pub plan: PlanText,
    pub pins: Vec<ReaderPin>,
}

impl PinnedPlan {
    /// Fails when a pin is gone, which is when the files could be deleted.
    pub(crate) async fn prove<B: ObjectStore>(
        &self,
        storage: &Storage<B>,
    ) -> Result<(), ProtocolError> {
        let each = self.pins.iter().map(|pin| async move {
            let now = storage
                .load_reader_pin(pin.snapshot().descriptor.id, pin.pin_id())
                .await
                .map_err(storage_failure)?;
            if now == *pin { Ok(()) } else { Err(gone()) }
        });
        futures_util::future::try_join_all(each).await.map(drop)
    }

    /// Checks that the user of these credentials can still read the tables.
    pub(crate) async fn authorize<B: ObjectStore>(
        &self,
        storage: &Storage<B>,
    ) -> Result<(), ProtocolError> {
        let keys = self.pins.iter().flat_map(|pin| {
            let snapshot = pin.snapshot();
            let table = snapshot.descriptor.id;
            [
                ObjectKey::table_head(table),
                ObjectKey::range_index_page(table, snapshot.index.root.as_bytes()),
            ]
        });
        let each = keys.map(|key| async move {
            storage
                .authorize_object(&key)
                .await
                .map_err(|error| match error {
                    ObjectAccessError::Denied => ProtocolError::new(
                        ErrorCode::Unauthorized,
                        "these credentials can't read the table",
                        Outcome::NotApplied,
                    ),
                    ObjectAccessError::Storage(_) => gone(),
                })
        });
        futures_util::future::try_join_all(each).await.map(drop)
    }

    /// Checks the plan before anything runs. Says whether it looks at rows one by one, so that its first
    /// rows come soon.
    pub(crate) async fn check<B: ObjectStore>(
        &self,
        storage: &Storage<B>,
        pool: &WorkerPool,
    ) -> Result<bool, ProtocolError> {
        let tables = tables(storage, pool, &self.pins, self.plan.plan()).await?;
        Ok(Query::new(self.plan.plan(), &tables)?.row_by_row())
    }
}

fn gone() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::StorageUnavailable,
        "the tables of this result can't be read now",
        Outcome::NotApplied,
    )
}
