//! Adapter from the Data leader's embedding endpoints to the direct executor.
use super::{
    DirectExecutor, DirectLeaderServices,
    ports::{SearchFuture, SetVectorCall, SetVectorProposer},
};
use crate::{
    oltp::mvcc::{
        MvccKey,
        store::{ParticipantEpochs, ParticipantHandle, search::SearchReply},
        vector::VectorValue,
    },
    oltp_replication::search_rpc::{
        SetRequest,
        embed::{self, EmbedColumn, EmbedExecutor},
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use std::sync::{Arc, Weak};

pub(super) fn spawn(_services: &DirectLeaderServices, _executor: &Arc<DirectExecutor>) {}

// The fx-oltp-direct hook installs this adapter from DirectExecutor::install.
pub(crate) fn install<T>(
    executor: &Arc<T>,
    resources: &Arc<crate::oltp::pool::WorkerSharedResources>,
) where
    T: SetVectorProposer + EmbedColumns + 'static,
{
    embed::install(resources, Arc::new(Leader(Arc::downgrade(executor))));
}

pub(crate) trait EmbedColumns {
    fn columns<'a>(
        &'a self,
        handle: &'a ParticipantHandle,
        epochs: &'a ParticipantEpochs,
    ) -> SearchFuture<'a, Vec<EmbedColumn>>;
}

struct Leader<T>(Weak<T>);

impl<T: SetVectorProposer + EmbedColumns + Send + Sync + 'static> EmbedExecutor for Leader<T> {
    fn columns<'a>(
        &'a self,
        handle: &'a ParticipantHandle,
        epochs: &'a ParticipantEpochs,
    ) -> SearchFuture<'a, Vec<EmbedColumn>> {
        Box::pin(async move {
            self.0
                .upgrade()
                .ok_or_else(unavailable)?
                .columns(handle, epochs)
                .await
        })
    }

    fn set<'a>(
        &'a self,
        handle: &'a ParticipantHandle,
        request: SetRequest,
        value: VectorValue,
    ) -> SearchFuture<'a, SearchReply> {
        Box::pin(async move {
            let MvccKey::Row {
                table_id,
                primary_key,
            } = request.key
            else {
                return Err(ProtocolError::new(
                    ErrorCode::ValidationError,
                    "embedding requires a row key",
                    Outcome::NotApplied,
                ));
            };
            let call = SetVectorCall {
                routing_epoch: request.routing_epoch,
                table_id,
                primary_key,
                column: request.column,
                source_version: request.source_version,
                value,
            };
            self.0
                .upgrade()
                .ok_or_else(unavailable)?
                .set_vector(handle, call)
                .await
        })
    }
}

fn unavailable() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::SearchUnavailable,
        "embedding executor unavailable",
        Outcome::NotApplied,
    )
}
