//! Exact mutation outcomes contain only the existing metadata/unit/count/bool
//! results or a bounded protocol error. Row/query results are never accepted.
use super::proofs::invalid;
use crate::{
    owned::serialized_digest,
    types::{Digest, Page, Text},
};
use nabedra_protocol::protocol::{
    ColumnType, ErrorCode, ErrorResponse, Outcome, ProtocolError, Schema, SuccessResponse,
    TableDescriptor, TableFormat,
};
use nabedra_resources::memory::ScratchLease;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt};
/// Equality describes the durable value. The local ownership lease is excluded
/// from serialization and follows every clone of heap-bearing reply metadata.
#[derive(Clone, Default)]
struct ReplyOwner(Option<std::sync::Arc<ScratchLease>>);
impl fmt::Debug for ReplyOwner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ReplyOwner")
    }
}
impl PartialEq for ReplyOwner {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl Eq for ReplyOwner {}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutcomeColumn {
    name: Text<64>,
    #[serde(
        serialize_with = "column_type_name",
        deserialize_with = "bounded_column_type"
    )]
    ty: ColumnType,
    /// Whether it can be empty.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    nullable: bool,
}
fn column_type_name<S: serde::Serializer>(
    ty: &ColumnType,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    ty.legacy_name()
        .ok_or_else(|| serde::ser::Error::custom("invalid bounded column type"))?
        .serialize(serializer)
}
fn bounded_column_type<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<ColumnType, D::Error> {
    let ty = Text::<7>::deserialize(deserializer)?;
    ColumnType::from_legacy_name(ty.as_str())
        .ok_or_else(|| serde::de::Error::custom("invalid bounded column type"))
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutcomeTable {
    id: uuid::Uuid,
    name: Text<64>,
    key: Text<64>,
    schema: Page<OutcomeColumn>,
    /// Whether the table was created with `columns`, which have an order.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    declared: bool,
    #[serde(skip)]
    owner: ReplyOwner,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum MutationValue {
    Unit,
    Count(u64),
    Changed(bool),
    Created(OutcomeTable),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutationFailure {
    code: ErrorCode,
    message: Text<4096>,
    outcome: Outcome,
    #[serde(skip)]
    owner: ReplyOwner,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum MutationOutcome {
    Success(MutationValue),
    Failure(MutationFailure),
}
impl MutationOutcome {
    pub fn is_not_applied(&self) -> bool {
        matches!(
            self,
            Self::Failure(MutationFailure {
                outcome: Outcome::NotApplied,
                ..
            })
        )
    }
    pub fn retain_owner(&mut self, owner: std::sync::Arc<ScratchLease>) {
        match self {
            Self::Success(MutationValue::Created(table)) => table.owner.0 = Some(owner),
            Self::Failure(error) => error.owner.0 = Some(owner),
            _ => {}
        }
    }
    pub fn response_hash(&self, request_id: uuid::Uuid) -> Result<Digest, ProtocolError> {
        match self.result() {
            Ok(data) => serialized_digest(&SuccessResponse { request_id, data }),
            Err(error) => serialized_digest(&ErrorResponse {
                request_id: Some(request_id),
                error,
            }),
        }
    }
    pub fn digest(&self) -> Result<Digest, ProtocolError> {
        let value = match self.result() {
            Ok(value) => value,
            Err(error) => serde_json::to_value(error).map_err(|_| invalid())?,
        };
        serialized_digest(&value)
    }
    pub fn from_success(json: &impl AsRef<str>) -> Result<Self, ProtocolError> {
        let input = json.as_ref();
        let value = match input.as_bytes().first() {
            Some(b'n') if input == "null" => MutationValue::Unit,
            Some(b't' | b'f') => {
                MutationValue::Changed(serde_json::from_str(input).map_err(|_| invalid())?)
            }
            Some(b'0'..=b'9') => {
                MutationValue::Count(serde_json::from_str(input).map_err(|_| invalid())?)
            }
            Some(b'{') => {
                let table: TableDescriptor = serde_json::from_str(input).map_err(|_| invalid())?;
                if !table.column_ids.is_empty() {
                    return Err(invalid());
                }
                table.validate()?;
                let created = OutcomeTable {
                    owner: ReplyOwner::default(),
                    id: table.id,
                    name: Text::new(table.name).map_err(|_| invalid())?,
                    key: Text::new(table.key).map_err(|_| invalid())?,
                    declared: table.schema.is_declared(),
                    schema: Page::new(
                        table
                            .schema
                            .iter()
                            .map(|(name, ty)| {
                                Ok(OutcomeColumn {
                                    name: Text::new(name.clone()).map_err(|_| invalid())?,
                                    ty: ty.clone(),
                                    nullable: table.nullable_columns.contains(name),
                                })
                            })
                            .collect::<Result<_, ProtocolError>>()?,
                    )
                    .map_err(|_| invalid())?,
                };
                created.descriptor()?.validate()?;
                MutationValue::Created(created)
            }
            _ => return Err(invalid()),
        };
        Ok(Self::Success(value))
    }
    pub fn failure(error: ProtocolError) -> Result<Self, ProtocolError> {
        Ok(Self::Failure(MutationFailure {
            owner: ReplyOwner::default(),
            code: error.code,
            message: Text::new(error.message).map_err(|_| invalid())?,
            outcome: error.outcome,
        }))
    }
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Success(MutationValue::Created(table)) => {
                table.name.capacity_bytes()
                    + table.key.capacity_bytes()
                    + table.schema.capacity() * std::mem::size_of::<OutcomeColumn>()
                    + table
                        .schema
                        .iter()
                        .map(|column| column.name.capacity_bytes())
                        .sum::<usize>()
            }
            Self::Failure(error) => error.message.capacity_bytes(),
            _ => 0,
        }
    }
    pub fn result(&self) -> Result<serde_json::Value, ProtocolError> {
        match self {
            Self::Success(value) => match value {
                MutationValue::Unit => Ok(serde_json::Value::Null),
                MutationValue::Changed(value) => Ok((*value).into()),
                MutationValue::Count(value) => Ok((*value).into()),
                MutationValue::Created(table) => {
                    serde_json::to_value(table.descriptor()?).map_err(|_| invalid())
                }
            },
            Self::Failure(error) => Err(ProtocolError::new(
                error.code,
                error.message.as_str(),
                error.outcome,
            )),
        }
    }
}
impl OutcomeTable {
    fn descriptor(&self) -> Result<TableDescriptor, ProtocolError> {
        let columns = self
            .schema
            .iter()
            .map(|column| (column.name.as_str().to_owned(), column.ty.clone()));
        let schema = if self.declared {
            Schema::declared(columns.collect()).ok_or_else(invalid)?
        } else {
            if !self
                .schema
                .iter()
                .is_sorted_by(|a, b| a.name.as_str() < b.name.as_str())
            {
                return Err(invalid());
            }
            columns.collect()
        };
        let descriptor = TableDescriptor {
            id: self.id,
            name: self.name.as_str().to_owned(),
            key: self.key.as_str().to_owned(),
            format: TableFormat::Parquet,
            schema,
            nullable_columns: self
                .schema
                .iter()
                .filter(|column| column.nullable)
                .map(|column| column.name.as_str().to_owned())
                .collect(),
            column_ids: BTreeMap::new(),
        };
        descriptor.validate()?;
        Ok(descriptor)
    }
}
