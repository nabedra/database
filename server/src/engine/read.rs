//! One durable table snapshot per read.
use super::partition::{ReadFile, storage_failure};
use super::{Engine, ExecuteResult, failure, open_accounted_index, partition};
use crate::{
    protocol::{ErrorCode, KeyPayload, Operation, ProtocolError, Row},
    storage::{ObjectStore, ReaderPin, TableSnapshot},
};
use std::sync::Arc;

impl<B: ObjectStore + 'static> Engine<B> {
    pub(super) async fn execute_read(
        &self,
        operation: Operation,
        pin: Option<&ReaderPin>,
    ) -> Result<ExecuteResult, ProtocolError> {
        match operation {
            Operation::Describe(payload) => {
                return self
                    .describe(payload.name)
                    .await
                    .map(ExecuteResult::Descriptor);
            }
            Operation::DescribeId(payload) => {
                return self
                    .describe_id(payload.table_id)
                    .await
                    .map(ExecuteResult::Descriptor);
            }
            Operation::DescribeFiles(payload) => return ExecuteResult::files(payload).await,
            Operation::List(_) => return self.list().await.map(ExecuteResult::Descriptors),
            Operation::ListPage(payload) => {
                return self
                    .list_page(payload)
                    .await
                    .map(ExecuteResult::TableListPage);
            }
            _ => {}
        }
        let snapshot = pin
            .ok_or_else(|| failure(ErrorCode::ValidationError, "reader pin is required"))?
            .snapshot();
        operation.validate_for_table(&snapshot.descriptor)?;
        match operation {
            Operation::Export(payload) => {
                let (pin, target) = (pin.expect("it was looked at above"), self.partition_size());
                super::export(
                    self.clone(),
                    self.worker_pool(),
                    &payload,
                    pin,
                    target,
                    None,
                )
                .await
                .map(ExecuteResult::Exported)
            }
            Operation::Get(payload) => self
                .read_get(snapshot, payload)
                .await
                .map(ExecuteResult::Row),
            Operation::Collect(_) | Operation::Count(_) | Operation::Explain(_) => {
                Err(super::plan::expected_plan())
            }
            _ => Err(failure(
                ErrorCode::UnsupportedOperation,
                "expected a read operation",
            )),
        }
    }

    pub async fn get(&self, payload: KeyPayload) -> Result<Option<Row>, ProtocolError> {
        let ExecuteResult::Row(row) = self.execute(Operation::Get(payload)).await? else {
            unreachable!("get returns a row");
        };
        Ok(row)
    }

    async fn read_get(
        &self,
        snapshot: &TableSnapshot,
        payload: KeyPayload,
    ) -> Result<Option<Row>, ProtocolError> {
        let table = &snapshot.descriptor;
        let located = {
            let index = open_accounted_index(
                self.storage(),
                self.worker_pool(),
                table.id,
                &snapshot.index,
                false,
            )
            .await?;
            index.route(&payload.key).await.map_err(storage_failure)?
        };
        let Some(located) = located else {
            return Ok(None);
        };
        if crate::snapshot::is_large(table, &located.shard.file) {
            let pool = self.worker_pool();
            return super::plan::one_row(self, pool, table, &located.shard, payload.key).await;
        }
        partition::read_row(
            self.worker_pool(),
            self.storage(),
            self.partition_cache(),
            self.kept_files().map(Arc::as_ref),
            table.clone(),
            ReadFile::Indexed(Arc::new(located)),
            payload.key,
        )
        .await
    }
}
