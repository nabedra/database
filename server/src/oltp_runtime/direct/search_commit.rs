//! SetVector through the same latches and range clock as ordinary direct writes.
use super::*;
use crate::{
    oltp::mvcc::{
        catalog::{CatalogSearchKind, ColumnLife},
        store::{embed::SetVector, search::SearchReply},
    },
    oltp_replication::{search_rpc::embed::EmbedColumn, types::Text},
    oltp_runtime::search::{
        embed_leader::EmbedColumns,
        ports::{SearchFuture, SetVectorCall, SetVectorProposer},
    },
};

impl EmbedColumns for DirectExecutor {
    fn columns<'a>(
        &'a self,
        handle: &'a ParticipantHandle,
        epochs: &'a ParticipantEpochs,
    ) -> SearchFuture<'a, Vec<EmbedColumn>> {
        Box::pin(async move {
            if !self.gate.direct_active() || !self.gate.vector() || epochs.direct_schema.is_none() {
                return Ok(Vec::new());
            }
            let GroupKind::Data { table_id, .. } = handle.identity().kind else {
                return Err(invalid("embedding requires a Data group"));
            };
            let lookup = self
                .schema
                .table(
                    table_id,
                    epochs.schema_epoch,
                    epochs.direct_schema,
                    epochs.authority,
                )
                .await?;
            let SchemaLookup::Table(table) = lookup else {
                return Ok(Vec::new());
            };
            let Some(search) = &table.search else {
                return Ok(Vec::new());
            };
            search
                .columns
                .iter()
                .filter_map(|column| {
                    if !matches!(column.state, ColumnLife::Building | ColumnLife::Ready) {
                        return None;
                    }
                    let CatalogSearchKind::Vector(vector) = &column.kind else {
                        return None;
                    };
                    let source = vector.source.clone()?;
                    let model = &table
                        .descriptor
                        .search
                        .embed
                        .get(column.name.as_str())?
                        .model;
                    Some(
                        Text::try_from(model.as_str())
                            .map(|model| EmbedColumn {
                                id: column.id,
                                name: column.name.clone(),
                                source,
                                model,
                            })
                            .map_err(|_| invalid("invalid embedding model name")),
                    )
                })
                .collect()
        })
    }
}

impl SetVectorProposer for DirectExecutor {
    fn set_vector<'a>(
        &'a self,
        handle: &'a ParticipantHandle,
        req: SetVectorCall,
    ) -> SearchFuture<'a, SearchReply> {
        Box::pin(async move {
            if !self.gate.direct_active() || !self.gate.vector() {
                return Ok(SearchReply::Rejected(Fault::DirectInactive));
            }
            let deadline = nabedra_rt::time::now() + MAX_DIRECT_DEADLINE;
            let key = MvccKey::Row {
                table_id: req.table_id,
                primary_key: req.primary_key.clone(),
            };
            let encoded = serde_json::to_vec(&key).map_err(|_| corrupt())?;
            let _latch = self
                .latches
                .lock([encoded.as_slice()], deadline)
                .await
                .map_err(|_| latch_timeout())?;
            let clock = handle.direct_clock()?;
            loop {
                let Some(token) = clock.leader_token() else {
                    return Err(unavailable_not_applied());
                };
                let epochs = by(deadline, handle.direct_epochs()).await?;
                if epochs.routing_epoch != req.routing_epoch {
                    return Ok(SearchReply::Rejected(Fault::StaleEpoch));
                }
                let Some(schema) = epochs
                    .direct_schema
                    .filter(|schema| schema.lifecycle.is_some())
                else {
                    return Ok(SearchReply::Rejected(Fault::DirectInactive));
                };
                by(deadline, handle.direct_barrier()).await?;
                let expected_version = match by(deadline, handle.direct_latest(key.clone())).await?
                {
                    LatestRead::Value {
                        version: Some(version),
                        value: Some(_),
                    } => version,
                    LatestRead::Value { .. } => return Ok(SearchReply::Obsolete),
                    LatestRead::Blocked => return Ok(SearchReply::Rejected(Fault::Incomplete)),
                    LatestRead::NotOwned => return Ok(SearchReply::Rejected(Fault::StaleEpoch)),
                    LatestRead::SplitInProgress => {
                        return Ok(SearchReply::Rejected(Fault::SplitInProgress));
                    }
                };
                let commit_ts = by(deadline, self.timestamps.commit_ts()).await?;
                let command = OwnedCommand::new_owned(
                    ParticipantCommand::SetVector(SetVector {
                        authority: epochs.authority,
                        table_id: req.table_id,
                        schema_epoch: schema.epoch,
                        routing_epoch: req.routing_epoch,
                        primary_key: req.primary_key.clone(),
                        column: req.column,
                        source_version: req.source_version,
                        expected_version,
                        commit_ts,
                        value: req.value.clone(),
                    }),
                    handle.resources(),
                    ByteClass::Data,
                )?;
                match clock.register_pending(token, commit_ts, vec![key.clone()]) {
                    Ok(()) => {}
                    Err(ClockRejection::StaleTimestamp { .. } | ClockRejection::Duplicate) => {
                        if self.pause(deadline, RetryCause::StaleTimestamp).await {
                            continue;
                        }
                        return Err(unavailable_not_applied());
                    }
                    Err(ClockRejection::NotServing) => return Err(unavailable_not_applied()),
                    Err(ClockRejection::InvalidKey) => {
                        return Err(invalid("embedding key cannot be encoded"));
                    }
                }
                let reply =
                    match nabedra_rt::time::timeout_at(deadline, handle.propose(command)).await {
                        Ok(Ok(applied)) => applied.reply,
                        Ok(Err(error)) => {
                            if error.outcome == Outcome::NotApplied {
                                clock.settle(commit_ts);
                            }
                            return Err(error);
                        }
                        Err(_) => {
                            return Err(ProtocolError::new(
                                ErrorCode::OutcomeUnknown,
                                "embedding proposal deadline expired",
                                Outcome::Unknown,
                            ));
                        }
                    };
                match reply {
                    ParticipantReply::Search(SearchReply::Rejected(Fault::Conflict))
                        if self.pause(deadline, RetryCause::Conflict).await =>
                    {
                        continue;
                    }
                    ParticipantReply::Search(reply) => return Ok(reply),
                    _ => return Err(corrupt()),
                }
            }
        })
    }
}

impl DirectExecutor {
    pub(crate) fn embedding_backfill_timestamps(&self) -> Option<&DirectTimestampClient> {
        (self.gate.direct_active() && self.gate.vector()).then_some(&self.timestamps)
    }
}
