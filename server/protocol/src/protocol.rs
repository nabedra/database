//! Wire data and validation only. Call `parse_request`, resolve a table, then
//! `Operation::validate_for_table` before executing table-bound operations.
mod query_limit;

pub use crate::{
    ExactCount,
    schema::Schema,
    tables::ColumnsPayload,
    types::{ColumnType, KeyType, Typed},
};
use crate::{
    plan::{BadRows, FileFormat, Plan},
    tables::{AddColumnWire, CreateWire},
    types::shorten,
};
pub use query_limit::QueryLimit;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::DeserializeOwned};
use serde_json::{Value, value::RawValue};
use std::collections::{BTreeMap, BTreeSet};
use std::{fmt, sync::Arc};
use uuid::Uuid;

pub const MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_CATALOG_BYTES: usize = 1024 * 1024;
pub const MAX_BATCH_ROWS: usize = 10_000;
pub const MAX_RESULT_ROWS: usize = 10_000;
pub const MAX_TABLE_ROWS: usize = 100_000;
pub const MAX_DECODED_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_SCHEMA_COLUMNS: usize = 128;
/// Values of plain types in a row, with every field of a record counted.
pub const MAX_SCHEMA_LEAVES: usize = 1024;
/// Root predicate has depth one, including comparison leaves.
pub const MAX_PREDICATE_DEPTH: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    ValidationError,
    UnsupportedOperation,
    Unauthorized,
    NotFound,
    Conflict,
    LimitExceeded,
    Overloaded,
    StorageUnavailable,
    #[doc(hidden)]
    SplitPublicationPending,
    OutcomeUnknown,
    InternalError,
}
impl ErrorCode {
    pub fn status_code(self) -> u16 {
        match self {
            Self::ValidationError | Self::UnsupportedOperation => 400,
            Self::Unauthorized => 401,
            Self::NotFound => 404,
            Self::Conflict => 409,
            Self::LimitExceeded => 413,
            Self::Overloaded => 429,
            Self::StorageUnavailable | Self::SplitPublicationPending | Self::OutcomeUnknown => 503,
            Self::InternalError => 500,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    NotApplied,
    Unknown,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProtocolError {
    pub code: ErrorCode,
    pub message: String,
    pub outcome: Outcome,
}
impl ProtocolError {
    pub fn new(code: ErrorCode, message: impl Into<String>, outcome: Outcome) -> Self {
        Self {
            code,
            message: message.into(),
            outcome,
        }
    }
    pub fn status_code(&self) -> u16 {
        self.code.status_code()
    }
}
impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for ProtocolError {}
pub(crate) fn invalid(message: impl Into<String>) -> ProtocolError {
    ProtocolError::new(ErrorCode::ValidationError, message, Outcome::NotApplied)
}
pub(crate) fn limit(message: &str) -> ProtocolError {
    ProtocolError::new(ErrorCode::LimitExceeded, message, Outcome::NotApplied)
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuccessResponse<T> {
    pub request_id: Uuid,
    pub data: T,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorResponse {
    pub request_id: Option<Uuid>,
    pub error: ProtocolError,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum TableFormat {
    #[serde(rename = "parquet")]
    Parquet,
}
// Deserialize a string before matching variants: Serde's derived unit enums
// also accept externally tagged objects, which are not part of this wire format.
macro_rules! string_enum_deserialize {
    ($ty:ident, $($wire:literal => $variant:ident),+ $(,)?) => {
        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                match String::deserialize(d)?.as_str() {
                    $($wire => Ok(Self::$variant),)+
                    other => Err(serde::de::Error::unknown_variant(other, &[$($wire),+])),
                }
            }
        }
    };
}
string_enum_deserialize!(TableFormat, "parquet" => Parquet);
string_enum_deserialize!(AggregateFn, "count" => Count, "sum" => Sum, "avg" => Avg,
    "min" => Min, "max" => Max);
string_enum_deserialize!(ComparisonOp, "eq" => Eq, "ne" => Ne, "gt" => Gt,
    "ge" => Ge, "lt" => Lt, "le" => Le);

pub type ColumnId = u64;
pub type Row = BTreeMap<String, Scalar>;

/// One value of a row, in the form it has on the wire: a decimal, a date, a timestamp and bytes are
/// text, and a list or a record is the text of its JSON. The column's type says which it is.
///
/// Deserialization requires JSON raw-value support so syntax is checked before
/// serde_json can interpret its private number markers. Deserialize directly
/// from JSON or a serde_json::Value, rather than through Serde content buffers.
#[derive(Debug, Clone, PartialEq)]
pub enum Scalar {
    Null,
    Utf8(String),
    Int64(i64),
    Float64(f64),
    Bool(bool),
    Nested(String),
}
impl<'de> Deserialize<'de> for Scalar {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(d)?;
        let text = raw.get().trim_start();
        if text.starts_with(['{', '[']) {
            return Ok(Self::Nested(raw.get().trim().to_owned()));
        }
        match serde_json::from_str::<Value>(text).map_err(serde::de::Error::custom)? {
            Value::Null => Ok(Self::Null),
            Value::String(v) => Ok(Self::Utf8(v)),
            Value::Bool(v) => Ok(Self::Bool(v)),
            Value::Number(v) => {
                // arbitrary_precision retains integer syntax even outside i64 bounds.
                let text = v.to_string();
                if text.contains(['.', 'e', 'E']) {
                    let n = text.parse::<f64>().map_err(serde::de::Error::custom)?;
                    if n.is_finite() {
                        Ok(Self::Float64(n))
                    } else {
                        Err(serde::de::Error::custom("float64 must be finite"))
                    }
                } else {
                    text.parse::<i64>()
                        .map(Self::Int64)
                        .map_err(serde::de::Error::custom)
                }
            }
            _ => Err(serde::de::Error::custom("expected a scalar")),
        }
    }
}
impl Serialize for Scalar {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Null => s.serialize_unit(),
            Self::Utf8(v) => s.serialize_str(v),
            Self::Int64(v) => s.serialize_i64(*v),
            Self::Bool(v) => s.serialize_bool(*v),
            Self::Float64(v) => match crate::values::float_word(*v) {
                Some(word) => s.serialize_str(word),
                None => s.serialize_f64(*v),
            },
            Self::Nested(v) => RawValue::from_string(v.clone())
                .map_err(serde::ser::Error::custom)?
                .serialize(s),
        }
    }
}
/// Key syntax is restricted before a schema is available.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Key {
    Utf8(String),
    Int64(i64),
}
impl Key {
    pub fn validate(&self, ty: KeyType) -> Result<(), ProtocolError> {
        match (self, ty) {
            (Self::Utf8(_), KeyType::Utf8) | (Self::Int64(_), KeyType::Int64) => Ok(()),
            _ => Err(invalid("key type does not match schema")),
        }
    }
}

/// A table as it is stored and as nodes pass it on. Clients get `public()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDescriptor {
    pub id: Uuid,
    pub name: String,
    pub schema: Schema,
    /// The column that identifies a row. Empty for a table without one, which is what `query.save` makes.
    /// Its files are in the order of its rows, by their number.
    pub key: String,
    pub format: TableFormat,
    pub nullable_columns: BTreeSet<String>,
    /// Stable IDs for live columns, assigned by the engine. Empty for legacy descriptors.
    pub column_ids: BTreeMap<String, ColumnId>,
}
impl TableDescriptor {
    /// The type of what orders the rows: the key, or their number.
    pub fn key_type(&self) -> KeyType {
        if !self.is_keyed() {
            return KeyType::Int64;
        }
        self.schema[&self.key]
            .key_type()
            .expect("a checked table has a text or int key")
    }

    pub fn is_nullable(&self, column: &str) -> bool {
        self.nullable_columns.contains(column)
    }

    pub fn is_keyed(&self) -> bool {
        !self.key.is_empty()
    }

    /// What a client gets. A table of the `columns` form answers with what created it, so the ids its
    /// files use stay inside.
    pub fn public(mut self) -> Self {
        if self.schema.is_declared() {
            self.column_ids.clear();
        }
        self
    }

    pub fn validate(&self) -> Result<(), ProtocolError> {
        validate_columns(&self.name, &self.schema)?;
        if self.is_keyed() {
            validate_key(&self.schema, &self.key)?;
        }
        validate_nullable_columns(&self.schema, &self.key, &self.nullable_columns)?;
        if !self.column_ids.is_empty() {
            if self.column_ids.len() != self.schema.len()
                || !self
                    .column_ids
                    .keys()
                    .all(|name| self.schema.contains_key(name))
            {
                return Err(invalid("column_ids must cover exactly the schema columns"));
            }
            let mut ids = BTreeSet::new();
            if !self.column_ids.values().all(|id| ids.insert(*id)) {
                return Err(invalid("column_ids must be unique within the table"));
            }
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatePayload {
    pub name: String,
    pub schema: Schema,
    pub key: String,
    pub format: TableFormat,
    pub nullable_columns: BTreeSet<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DescribePayload {
    pub name: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmptyPayload {}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TablePayload {
    pub table_id: Uuid,
}
pub const DEFAULT_TABLE_LIST_PAGE_LIMIT: usize = 100;
pub const MAX_TABLE_LIST_PAGE_LIMIT: usize = 1000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListPagePayload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableMembership {
    pub name: String,
    pub table_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableListPage {
    pub entries: Vec<TableMembership>,
    pub next: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddColumnPayload {
    pub table_id: Uuid,
    pub column: String,
    pub column_type: ColumnType,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropColumnPayload {
    pub table_id: Uuid,
    pub column: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowPayload {
    pub table_id: Uuid,
    pub row: Row,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchPayload {
    pub table_id: Uuid,
    pub rows: Vec<Row>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyPayload {
    pub table_id: Uuid,
    pub key: Key,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdatePayload {
    pub table_id: Uuid,
    pub key: Key,
    pub values: Row,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryPayload {
    pub table_id: Uuid,
    #[serde(deserialize_with = "deserialize_object")]
    pub query: Query,
}

/// A plan with the text it came in, which is how it travels between workers.
#[derive(Debug, Clone)]
pub struct PlanText {
    json: Arc<str>,
    plan: Arc<Plan>,
}
impl PlanText {
    pub fn parse(json: &str) -> Result<Self, ProtocolError> {
        Ok(Self {
            plan: Arc::new(Plan::parse(json.as_bytes())?),
            json: json.into(),
        })
    }
    pub fn json(&self) -> &str {
        &self.json
    }
    pub fn plan(&self) -> &Plan {
        &self.plan
    }
}
impl PartialEq for PlanText {
    fn eq(&self, other: &Self) -> bool {
        self.json == other.json
    }
}
impl Serialize for PlanText {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let raw: &RawValue = serde_json::from_str(&self.json).map_err(serde::ser::Error::custom)?;
        raw.serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for PlanText {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(d)?;
        Self::parse(raw.get()).map_err(serde::de::Error::custom)
    }
}

/// How the values of a result are written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultFormat {
    #[default]
    Json,
    Arrow,
}
impl ResultFormat {
    fn is_json(&self) -> bool {
        *self == Self::Json
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PlanPayload {
    pub plan: PlanText,
    #[serde(skip_serializing_if = "ResultFormat::is_json")]
    pub format: ResultFormat,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct NextPayload {
    pub next: String,
}

/// What `query.save` does with a table that is there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SaveMode {
    /// Refuses it.
    Create,
    Append,
    Replace,
    Merge,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SavePayload {
    pub plan: PlanText,
    pub name: String,
    pub mode: SaveMode,
    /// The user's name for this run. One that finished changes nothing when it comes again.
    #[serde(deserialize_with = "required_nullable")]
    pub job: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoadPayload {
    pub table_id: Uuid,
    pub files: String,
    pub format: FileFormat,
    pub bad_rows: BadRows,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DescribeFilesPayload {
    pub files: String,
    pub format: FileFormat,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportPayload {
    pub table_id: Uuid,
    pub path: String,
}

/// Longer than anybody needs for the path of files, or for the name of a job.
const MAX_PATH_BYTES: usize = 2048;
const MAX_JOB_BYTES: usize = 256;

fn validate_path(path: &str) -> Result<(), ProtocolError> {
    if !(1..=MAX_PATH_BYTES).contains(&path.len()) {
        return Err(invalid(format!(
            "a path of files has 1 to {MAX_PATH_BYTES} bytes"
        )));
    }
    Ok(())
}

/// Longer than any `next` that a server gives.
const MAX_NEXT_BYTES: usize = 256;

/// What `query.collect`, `query.count` and `query.explain` take from an OLAP client.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AskWire {
    plan: Option<Box<RawValue>>,
    next: Option<String>,
    format: Option<ResultFormat>,
}
fn decode_ask(name: &str, raw: &RawValue) -> Result<Operation, ProtocolError> {
    let collect = name == "query.collect";
    let takes = if collect {
        "query.collect takes a \"plan\", with \"format\": \"arrow\" for Arrow, or \"next\" alone"
    } else {
        "query.count and query.explain take a \"plan\" alone"
    };
    let ask: AskWire = deserialize_object(&mut serde_json::Deserializer::from_str(raw.get()))
        .map_err(|_| invalid(takes))?;
    match (ask.plan, ask.next, ask.format) {
        (None, Some(next), None) if collect && (1..=MAX_NEXT_BYTES).contains(&next.len()) => {
            Ok(Operation::Next(NextPayload { next }))
        }
        (Some(plan), None, format) if collect || format.is_none() => {
            let payload = PlanPayload {
                plan: PlanText::parse(plan.get())?,
                format: format.unwrap_or_default(),
            };
            Ok(match name {
                "query.collect" => Operation::CollectPlan(payload),
                "query.count" => Operation::CountPlan(payload),
                _ => Operation::ExplainPlan(payload),
            })
        }
        _ => Err(invalid(takes)),
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "operation", content = "payload", deny_unknown_fields)]
pub enum Operation {
    #[serde(rename = "table.create")]
    Create(CreatePayload),
    #[serde(rename = "table.describe")]
    Describe(DescribePayload),
    #[serde(rename = "table.list")]
    List(EmptyPayload),
    #[serde(rename = "table.list_page")]
    ListPage(ListPagePayload),
    #[serde(rename = "table.describe_id")]
    DescribeId(TablePayload),
    #[serde(rename = "table.drop")]
    Drop(TablePayload),
    #[serde(rename = "table.add_column")]
    AddColumn(AddColumnPayload),
    #[serde(rename = "table.drop_column")]
    DropColumn(DropColumnPayload),
    #[serde(rename = "table.insert")]
    Insert(RowPayload),
    #[serde(rename = "table.insert_many")]
    InsertMany(BatchPayload),
    /// `table.insert_many` with the values by column.
    #[serde(rename = "table.insert_many")]
    InsertColumns(ColumnsPayload),
    #[serde(rename = "table.get")]
    Get(KeyPayload),
    #[serde(rename = "table.update")]
    Update(UpdatePayload),
    #[serde(rename = "table.upsert")]
    Upsert(RowPayload),
    #[serde(rename = "table.delete")]
    Delete(KeyPayload),
    #[serde(rename = "query.collect")]
    Collect(QueryPayload),
    #[serde(rename = "query.count")]
    Count(QueryPayload),
    #[serde(rename = "query.explain")]
    Explain(QueryPayload),
    #[serde(rename = "query.collect")]
    CollectPlan(PlanPayload),
    /// `query.collect` for the following part of a result.
    #[serde(rename = "query.collect")]
    Next(NextPayload),
    #[serde(rename = "query.count")]
    CountPlan(PlanPayload),
    #[serde(rename = "query.explain")]
    ExplainPlan(PlanPayload),
    #[serde(rename = "query.save")]
    Save(SavePayload),
    #[serde(rename = "table.load")]
    Load(LoadPayload),
    #[serde(rename = "table.export")]
    Export(ExportPayload),
    #[serde(rename = "files.describe")]
    DescribeFiles(DescribeFilesPayload),
}
impl<'de> Deserialize<'de> for Operation {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            operation: String,
            payload: Box<RawValue>,
        }
        // Preserve raw scalars even when payload precedes the operation tag.
        let wire: Wire = deserialize_object(d)?;
        decode_operation(&wire.operation, &wire.payload, false).map_err(serde::de::Error::custom)
    }
}
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Request {
    pub request_id: Uuid,
    #[serde(flatten)]
    pub operation: Operation,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRequest {
    request_id: Uuid,
    operation: String,
    payload: Box<RawValue>,
}
impl<'de> Deserialize<'de> for Request {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        decode_request(deserialize_object(d)?, false).map_err(serde::de::Error::custom)
    }
}
/// Authoritative byte entry point preserves unsupported_operation classification
/// and enforces body size. Direct Serde deserialization has only Serde errors.
pub fn parse_request(bytes: &[u8]) -> Result<Request, ProtocolError> {
    decode_request(parse_raw_request(bytes)?, false)
}

/// Reject OLAP-only operations and values before general validation.
pub fn parse_oltp_request(bytes: &[u8]) -> Result<Request, ProtocolError> {
    decode_request(parse_raw_request(bytes)?, true)
}

fn parse_raw_request(bytes: &[u8]) -> Result<RawRequest, ProtocolError> {
    if bytes.len() > MAX_BODY_BYTES {
        return Err(limit("request body exceeds 8 MiB"));
    }
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let raw = deserialize_object(&mut deserializer)
        .map_err(|_| invalid("invalid request envelope or UUID"))?;
    deserializer
        .end()
        .map_err(|_| invalid("trailing request content"))?;
    Ok(raw)
}
fn payload<T: DeserializeOwned>(raw: &RawValue) -> Result<T, ProtocolError> {
    deserialize_object(&mut serde_json::Deserializer::from_str(raw.get()))
        .map_err(|_| invalid("malformed operation payload"))
}
fn decode_request(raw: RawRequest, oltp: bool) -> Result<Request, ProtocolError> {
    if oltp
        && matches!(
            raw.operation.as_str(),
            "table.add_column" | "table.drop_column" | "table.list_page" | "table.describe_id"
        )
    {
        return Err(unsupported_operation());
    }
    let mut operation = decode_operation(&raw.operation, &raw.payload, oltp)?;
    if oltp {
        if let Operation::InsertColumns(columns) = operation {
            operation = Operation::InsertMany(columns.into_rows()?);
        }
        operation.validate_oltp()?;
    }
    operation.validate()?;
    Ok(Request {
        request_id: raw.request_id,
        operation,
    })
}
fn decode_operation(name: &str, p: &RawValue, oltp: bool) -> Result<Operation, ProtocolError> {
    let operation = match name {
        "table.create" => Operation::Create(payload::<CreateWire>(p)?.try_into()?),
        "table.describe" => Operation::Describe(payload(p)?),
        "table.list" => Operation::List(payload(p)?),
        "table.list_page" => Operation::ListPage(payload(p)?),
        "table.describe_id" => Operation::DescribeId(payload(p)?),
        "table.drop" => Operation::Drop(payload(p)?),
        "table.add_column" => Operation::AddColumn(payload::<AddColumnWire>(p)?.try_into()?),
        "table.drop_column" => Operation::DropColumn(payload(p)?),
        "table.insert" => Operation::Insert(payload(p)?),
        "table.insert_many" => payload::<InsertManyWire>(p)?.try_into()?,
        "table.get" => Operation::Get(payload(p)?),
        "table.update" => Operation::Update(payload(p)?),
        "table.upsert" => Operation::Upsert(payload(p)?),
        "table.delete" => Operation::Delete(payload(p)?),
        "query.collect" | "query.count" | "query.explain" if !oltp => decode_ask(name, p)?,
        "query.collect" => Operation::Collect(payload(p)?),
        "query.count" => Operation::Count(payload(p)?),
        "query.explain" => Operation::Explain(payload(p)?),
        "query.save" if !oltp => Operation::Save(payload(p)?),
        "table.load" if !oltp => Operation::Load(payload(p)?),
        "table.export" if !oltp => Operation::Export(payload(p)?),
        "files.describe" if !oltp => Operation::DescribeFiles(payload(p)?),
        _ => return Err(unsupported_operation()),
    };
    Ok(operation)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InsertManyWire {
    table_id: Uuid,
    #[serde(default)]
    rows: Option<Vec<Row>>,
    #[serde(default)]
    columns: Option<Vec<String>>,
    #[serde(default)]
    values: Option<Vec<Box<RawValue>>>,
}
impl TryFrom<InsertManyWire> for Operation {
    type Error = ProtocolError;
    fn try_from(wire: InsertManyWire) -> Result<Self, ProtocolError> {
        match (wire.rows, wire.columns, wire.values) {
            (Some(rows), None, None) => Ok(Self::InsertMany(BatchPayload {
                table_id: wire.table_id,
                rows,
            })),
            (None, Some(columns), Some(values)) => Ok(Self::InsertColumns(ColumnsPayload {
                table_id: wire.table_id,
                columns,
                values,
            })),
            _ => Err(invalid(
                "table.insert_many takes \"columns\" with the names and \"values\" with a list for each",
            )),
        }
    }
}
fn unsupported_operation() -> ProtocolError {
    ProtocolError::new(
        ErrorCode::UnsupportedOperation,
        "unsupported operation",
        Outcome::NotApplied,
    )
}
impl Operation {
    /// Stable wire operation name for diagnostics.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Create(_) => "table.create",
            Self::Describe(_) => "table.describe",
            Self::List(_) => "table.list",
            Self::ListPage(_) => "table.list_page",
            Self::DescribeId(_) => "table.describe_id",
            Self::Drop(_) => "table.drop",
            Self::AddColumn(_) => "table.add_column",
            Self::DropColumn(_) => "table.drop_column",
            Self::Insert(_) => "table.insert",
            Self::InsertMany(_) | Self::InsertColumns(_) => "table.insert_many",
            Self::Get(_) => "table.get",
            Self::Update(_) => "table.update",
            Self::Upsert(_) => "table.upsert",
            Self::Delete(_) => "table.delete",
            Self::Collect(_) | Self::CollectPlan(_) | Self::Next(_) => "query.collect",
            Self::Count(_) | Self::CountPlan(_) => "query.count",
            Self::Explain(_) | Self::ExplainPlan(_) => "query.explain",
            Self::Save(_) => "query.save",
            Self::Load(_) => "table.load",
            Self::Export(_) => "table.export",
            Self::DescribeFiles(_) => "files.describe",
        }
    }

    /// Whether execution may publish a catalog change, including no-op writes.
    pub fn is_mutation(&self) -> bool {
        match self {
            Self::Create(_)
            | Self::Drop(_)
            | Self::AddColumn(_)
            | Self::DropColumn(_)
            | Self::Insert(_)
            | Self::InsertMany(_)
            | Self::InsertColumns(_)
            | Self::Update(_)
            | Self::Upsert(_)
            | Self::Delete(_)
            | Self::Save(_)
            | Self::Load(_) => true,
            Self::Describe(_)
            | Self::List(_)
            | Self::ListPage(_)
            | Self::DescribeId(_)
            | Self::Get(_)
            | Self::Collect(_)
            | Self::Count(_)
            | Self::Explain(_)
            | Self::CollectPlan(_)
            | Self::Next(_)
            | Self::CountPlan(_)
            | Self::ExplainPlan(_)
            | Self::Export(_)
            | Self::DescribeFiles(_) => false,
        }
    }

    /// Engine restrictions for OLTP admission, including constructed operations.
    pub fn validate_oltp(&self) -> Result<(), ProtocolError> {
        let has_null = |row: &Row| row.values().any(|value| matches!(value, Scalar::Null));
        let rows: &mut dyn Iterator<Item = &Row> = match self {
            Self::Insert(p) | Self::Upsert(p) => &mut std::iter::once(&p.row),
            Self::InsertMany(p) => &mut p.rows.iter(),
            Self::Update(p) => &mut std::iter::once(&p.values),
            _ => &mut std::iter::empty(),
        };
        for row in rows {
            if let Some((name, _)) = row
                .iter()
                .find(|(_, value)| matches!(value, Scalar::Nested(_)))
            {
                return Err(invalid(format!(
                    "column \"{}\": an OLTP table has no lists and no records",
                    shorten(name)
                )));
            }
        }
        let null_value = match self {
            Self::AddColumn(_)
            | Self::DropColumn(_)
            | Self::ListPage(_)
            | Self::DescribeId(_)
            | Self::Save(_)
            | Self::Load(_)
            | Self::Export(_)
            | Self::DescribeFiles(_) => {
                return Err(unsupported_operation());
            }
            Self::InsertColumns(_) => {
                return Err(invalid("an OLTP table takes its rows one by one"));
            }
            Self::Create(p) if p.schema.values().any(|ty| ty.legacy_name().is_none()) => {
                let (name, ty) = p
                    .schema
                    .iter()
                    .find(|(_, ty)| ty.legacy_name().is_none())
                    .expect("a column that was just seen");
                return Err(invalid(format!(
                    "column \"{}\": an OLTP table takes text, int, float and bool, not {ty}",
                    shorten(name)
                )));
            }
            Self::Create(p) if p.schema.is_declared() && !p.nullable_columns.is_empty() => {
                let name = p
                    .nullable_columns
                    .first()
                    .expect("a column that was just seen");
                return Err(invalid(format!(
                    "column \"{}\": an OLTP table has no columns that can be empty, so its type is {} \
                     without the ?",
                    shorten(name),
                    p.schema[name]
                )));
            }
            Self::Create(p) if !p.nullable_columns.is_empty() => {
                return Err(invalid(
                    "nullable columns are only supported by the OLAP engine",
                ));
            }
            Self::Insert(p) | Self::Upsert(p) => has_null(&p.row),
            Self::InsertMany(p) => p.rows.iter().any(has_null),
            Self::Update(p) => has_null(&p.values),
            Self::Collect(p) | Self::Count(p) | Self::Explain(p) => return p.query.validate_oltp(),
            _ => false,
        };
        if null_value {
            return Err(invalid(
                "null row values are only supported by the OLAP engine",
            ));
        }
        Ok(())
    }

    /// Checks independent of catalog resolution. Call again for constructed values.
    pub fn validate(&self) -> Result<(), ProtocolError> {
        match self {
            Self::Create(p) => {
                validate_schema(&p.name, &p.schema, &p.key)?;
                validate_nullable_columns(&p.schema, &p.key, &p.nullable_columns)
            }
            Self::AddColumn(p) => validate_identifier(&p.column),
            Self::DropColumn(p) => validate_identifier(&p.column),
            Self::Describe(p) => validate_identifier(&p.name),
            Self::ListPage(p)
                if p.limit
                    .is_some_and(|n| !(1..=MAX_TABLE_LIST_PAGE_LIMIT).contains(&n)) =>
            {
                Err(invalid("table list page limit must be between 1 and 1000"))
            }
            Self::InsertMany(p) if p.rows.len() > MAX_BATCH_ROWS => {
                Err(limit("batch exceeds 10000 rows"))
            }
            Self::InsertColumns(p) => p.validate(),
            Self::Save(p) => {
                validate_identifier(&p.name)?;
                match &p.job {
                    Some(job) if !(1..=MAX_JOB_BYTES).contains(&job.len()) => Err(invalid(format!(
                        "the name of a job has 1 to {MAX_JOB_BYTES} bytes"
                    ))),
                    _ => Ok(()),
                }
            }
            Self::Load(p) if p.bad_rows == BadRows::Keep => Err(invalid(
                "a table can't keep bad rows. \"bad_rows\" is \"stop\" or \"skip\"",
            )),
            Self::Load(p) => validate_path(&p.files),
            Self::Export(p) => validate_path(&p.path),
            Self::DescribeFiles(p) => validate_path(&p.files),
            Self::Collect(p) | Self::Count(p) | Self::Explain(p) => p.query.validate_structure(),
            _ => Ok(()),
        }
    }
    /// Catalog resolution and not_found errors belong to the engine. This method
    /// validates types and column references against the resolved descriptor.
    pub fn validate_for_table(&self, table: &TableDescriptor) -> Result<(), ProtocolError> {
        self.validate()?;
        table.validate()?;
        let id = match self {
            Self::Drop(p) | Self::DescribeId(p) => p.table_id,
            Self::AddColumn(p) => p.table_id,
            Self::DropColumn(p) => p.table_id,
            Self::Insert(p) | Self::Upsert(p) => p.table_id,
            Self::InsertMany(p) => p.table_id,
            Self::InsertColumns(p) => p.table_id,
            Self::Get(p) | Self::Delete(p) => p.table_id,
            Self::Update(p) => p.table_id,
            Self::Load(p) => p.table_id,
            Self::Export(p) => p.table_id,
            Self::Collect(p) | Self::Count(p) | Self::Explain(p) => p.table_id,
            _ => return Ok(()),
        };
        if id != table.id {
            return Err(invalid("descriptor does not match table_id"));
        }
        match self {
            Self::AddColumn(p) => {
                if table.schema.contains_key(&p.column) {
                    return Err(invalid("column already exists"));
                }
                if table.schema.len() >= MAX_SCHEMA_COLUMNS {
                    return Err(invalid("schema requires 1 to 128 columns"));
                }
                Ok(())
            }
            Self::DropColumn(p) => {
                if p.column == table.key {
                    return Err(invalid("cannot drop the primary key"));
                }
                if !table.schema.contains_key(&p.column) {
                    return Err(invalid("unknown column to drop"));
                }
                Ok(())
            }
            Self::Upsert(_) | Self::Get(_) | Self::Delete(_) | Self::Update(_)
                if !table.is_keyed() =>
            {
                Err(invalid(format!(
                    "table \"{}\" has no key to find a row by. A query with a condition finds rows",
                    table.name
                )))
            }
            Self::Insert(p) | Self::Upsert(p) => validate_row(&p.row, table, RowMode::Complete),
            Self::InsertMany(p) => p
                .rows
                .iter()
                .try_for_each(|row| validate_row(row, table, RowMode::Complete)),
            Self::InsertColumns(p) => p.validate_for_table(table),
            Self::Get(p) | Self::Delete(p) => p.key.validate(table.key_type()),
            Self::Update(p) => {
                p.key.validate(table.key_type())?;
                validate_row(&p.values, table, RowMode::PartialUpdate)
            }
            Self::Collect(p) | Self::Count(p) | Self::Explain(p) => p.query.validate(&table.schema),
            _ => Ok(()),
        }
    }

    /// [`Self::validate_for_table`] for an OLTP table, whose floats are finite: its indexes order them.
    pub fn validate_for_oltp_table(&self, table: &TableDescriptor) -> Result<(), ProtocolError> {
        self.validate_for_table(table)?;
        let finite = |row: &Row| match row.iter().find(|(name, value)| {
            match (value, table.schema.get(name)) {
                (Scalar::Utf8(_), Some(ColumnType::Float64)) => true,
                (Scalar::Float64(value), _) => !value.is_finite(),
                _ => false,
            }
        }) {
            Some((name, _)) => Err(invalid(format!(
                "column \"{name}\": a float of an OLTP table is a finite number"
            ))),
            None => Ok(()),
        };
        match self {
            Self::Insert(p) | Self::Upsert(p) => finite(&p.row),
            Self::InsertMany(p) => p.rows.iter().try_for_each(finite),
            Self::Update(p) => finite(&p.values),
            _ => Ok(()),
        }
    }
}

pub fn validate_identifier(name: &str) -> Result<(), ProtocolError> {
    let b = name.as_bytes();
    if !(1..=64).contains(&b.len())
        || !(b[0].is_ascii_alphabetic() || b[0] == b'_')
        || !b[1..]
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || *c == b'_')
    {
        return Err(invalid("identifier must match [A-Za-z_][A-Za-z0-9_]{0,63}"));
    }
    Ok(())
}
pub fn validate_schema(name: &str, schema: &Schema, key: &str) -> Result<(), ProtocolError> {
    validate_columns(name, schema)?;
    validate_key(schema, key)
}
fn validate_columns(name: &str, schema: &Schema) -> Result<(), ProtocolError> {
    validate_identifier(name)?;
    if !(1..=MAX_SCHEMA_COLUMNS).contains(&schema.len()) {
        return Err(invalid("schema requires 1 to 128 columns"));
    }
    for column in schema.keys() {
        validate_identifier(column)?;
    }
    let leaves: usize = schema.values().map(ColumnType::leaves).sum();
    if leaves > MAX_SCHEMA_LEAVES {
        return Err(invalid(format!(
            "a table has {MAX_SCHEMA_LEAVES} values in a row at most, with each field of a record \
             counted, and this one has {leaves}"
        )));
    }
    Ok(())
}
fn validate_key(schema: &Schema, key: &str) -> Result<(), ProtocolError> {
    match schema.get(key) {
        Some(ty) if ty.key_type().is_some() => Ok(()),
        Some(ty) if schema.is_declared() => Err(invalid(format!(
            "the key \"{key}\" is text or int, not {ty}"
        ))),
        _ => Err(invalid("primary key must name a utf8 or int64 column")),
    }
}
fn validate_nullable_columns(
    schema: &Schema,
    key: &str,
    nullable_columns: &BTreeSet<String>,
) -> Result<(), ProtocolError> {
    if nullable_columns.contains(key) {
        return Err(invalid("primary key cannot be nullable"));
    }
    if !nullable_columns
        .iter()
        .all(|column| schema.contains_key(column))
    {
        return Err(invalid("nullable_columns must name schema columns"));
    }
    Ok(())
}
pub fn validate_scalar(value: &Scalar, ty: &ColumnType) -> Result<(), ProtocolError> {
    if ty.legacy_name().is_none() || matches!((value, ty), (Scalar::Utf8(_), ColumnType::Float64)) {
        return crate::values::check_scalar(value, ty).map_err(invalid);
    }
    match (value, ty) {
        (Scalar::Utf8(_), ColumnType::Utf8)
        | (Scalar::Int64(_), ColumnType::Int64)
        | (Scalar::Bool(_), ColumnType::Bool)
        | (Scalar::Float64(_), ColumnType::Float64) => Ok(()),
        _ => Err(not_exact()),
    }
}
fn not_exact() -> ProtocolError {
    invalid("scalar must match exact column type")
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowMode {
    Complete,
    PartialUpdate,
}
pub fn validate_row(
    row: &Row,
    table: &TableDescriptor,
    mode: RowMode,
) -> Result<(), ProtocolError> {
    if mode == RowMode::Complete
        && table.nullable_columns.is_empty()
        && row.len() != table.schema.len()
    {
        return Err(invalid("complete row must contain every schema column"));
    }
    if mode == RowMode::PartialUpdate && row.contains_key(&table.key) {
        return Err(invalid("update cannot contain the primary key"));
    }
    for (column, value) in row {
        let ty = table
            .schema
            .get(column)
            .ok_or_else(|| invalid("unknown row column"))?;
        if !matches!(value, Scalar::Null) || !table.nullable_columns.contains(column) {
            validate_scalar(value, ty).map_err(|error| named(table, column, ty, value, error))?;
        }
    }
    if mode == RowMode::Complete
        && row.len() < table.schema.len()
        && table
            .schema
            .keys()
            .any(|column| !row.contains_key(column) && !table.nullable_columns.contains(column))
    {
        return Err(invalid("complete row must contain every required column"));
    }
    Ok(())
}

/// Tables of the `columns` form name the column. The older messages are part of the older form.
fn named(
    table: &TableDescriptor,
    column: &str,
    ty: &ColumnType,
    value: &Scalar,
    error: ProtocolError,
) -> ProtocolError {
    if !table.schema.is_declared() {
        return error;
    }
    if matches!(value, Scalar::Null) {
        return invalid(format!("column \"{column}\": its type {ty} can't be empty"));
    }
    invalid(format!("column \"{column}\": {error}"))
}

// deserialize_with keeps Option fields required while accepting explicit null.
fn required_nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(d)
}
fn required_nullable_limit<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<QueryLimit>, D::Error> {
    let raw = Box::<RawValue>::deserialize(d)?;
    let text = raw.get().trim();
    if text == "null" {
        return Ok(None);
    }
    QueryLimit::from_decimal(text)
        .map(Some)
        .map_err(serde::de::Error::custom)
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Query {
    #[serde(deserialize_with = "required_nullable")]
    pub select: Option<Vec<String>>,
    #[serde(deserialize_with = "required_nullable")]
    pub filter: Option<Predicate>,
    #[serde(deserialize_with = "required_nullable")]
    pub group_by: Option<Vec<String>>,
    #[serde(deserialize_with = "required_nullable_aggregates")]
    pub aggregates: Option<Vec<Aggregate>>,
    #[serde(deserialize_with = "required_nullable_object")]
    pub order_by: Option<OrderBy>,
    #[serde(deserialize_with = "required_nullable_limit")]
    pub limit: Option<QueryLimit>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Aggregate {
    pub name: String,
    #[serde(rename = "fn")]
    pub function: AggregateFn,
    #[serde(deserialize_with = "required_nullable")]
    pub column: Option<String>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AggregateFn {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderBy {
    pub column: String,
    pub desc: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ComparisonOp {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Predicate {
    Comparison(Comparison),
    Logical(LogicalPredicate),
    Null(NullPredicate),
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Comparison {
    pub op: ComparisonOp,
    pub column: String,
    #[serde(deserialize_with = "plain_scalar")]
    pub value: Scalar,
}
/// This form of a query has no lists and no records to compare with.
fn plain_scalar<'de, D: Deserializer<'de>>(d: D) -> Result<Scalar, D::Error> {
    match Scalar::deserialize(d)? {
        Scalar::Nested(_) => Err(serde::de::Error::custom(
            "a comparison takes a single value",
        )),
        value => Ok(value),
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum NullPredicate {
    IsNull { column: String },
    IsNotNull { column: String },
}
impl NullPredicate {
    pub fn column(&self) -> &str {
        match self {
            Self::IsNull { column } | Self::IsNotNull { column } => column,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum LogicalPredicate {
    And { args: Vec<Predicate> },
    Or { args: Vec<Predicate> },
    Not { arg: Box<Predicate> },
}
impl<'de> Deserialize<'de> for Predicate {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(d)?;
        decode_predicate(&raw, 1).map_err(serde::de::Error::custom)
    }
}
fn decode_predicate(raw: &RawValue, depth: usize) -> Result<Predicate, ProtocolError> {
    // Untagged/internal-tagged derives buffer scalar numbers as private maps.
    // Dispatch from raw JSON instead, including every nested predicate. Bound
    // recursion here because each raw subtree starts a fresh JSON deserializer.
    if depth > MAX_PREDICATE_DEPTH {
        return Err(invalid("predicate depth exceeds 32"));
    }
    #[derive(Deserialize)]
    struct Tag {
        op: String,
    }
    let tag: Tag = payload(raw)?;
    match tag.op.as_str() {
        "and" | "or" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Args {
                #[serde(rename = "op")]
                _op: String,
                args: Vec<Box<RawValue>>,
            }
            let wire: Args = payload(raw)?;
            let args = wire
                .args
                .iter()
                .map(|arg| decode_predicate(arg, depth + 1))
                .collect::<Result<_, _>>()?;
            Ok(Predicate::Logical(if tag.op == "and" {
                LogicalPredicate::And { args }
            } else {
                LogicalPredicate::Or { args }
            }))
        }
        "not" => {
            #[derive(Deserialize)]
            #[serde(deny_unknown_fields)]
            struct Arg {
                #[serde(rename = "op")]
                _op: String,
                arg: Box<RawValue>,
            }
            let wire: Arg = payload(raw)?;
            let arg = Box::new(decode_predicate(&wire.arg, depth + 1)?);
            Ok(Predicate::Logical(LogicalPredicate::Not { arg }))
        }
        "is_null" | "is_not_null" => payload(raw).map(Predicate::Null),
        _ => payload(raw).map(Predicate::Comparison),
    }
}
impl<'de> Deserialize<'de> for LogicalPredicate {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        match Predicate::deserialize(d)? {
            Predicate::Logical(value) => Ok(value),
            Predicate::Comparison(_) | Predicate::Null(_) => {
                Err(serde::de::Error::custom("expected a logical predicate"))
            }
        }
    }
}
// Serde structs can otherwise accept positional JSON arrays. Wire objects must
// carry named fields, including nested query/order/predicate objects.
#[doc(hidden)]
pub fn deserialize_object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<T, D::Error> {
    struct ObjectVisitor<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for ObjectVisitor<T> {
        type Value = T;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }
    d.deserialize_map(ObjectVisitor(std::marker::PhantomData))
}
struct Object<T>(T);
impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        deserialize_object(d).map(Self)
    }
}
fn required_nullable_object<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    Option::<Object<T>>::deserialize(d).map(|v| v.map(|o| o.0))
}
fn required_nullable_aggregates<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<Vec<Aggregate>>, D::Error> {
    Option::<Vec<Object<Aggregate>>>::deserialize(d)
        .map(|items| items.map(|items| items.into_iter().map(|item| item.0).collect()))
}
impl Query {
    /// Project the limit only when the caller's row count already fits in a word.
    pub fn limit_u64(&self) -> Option<u64> {
        self.limit.as_ref().and_then(QueryLimit::as_u64)
    }

    /// Whether either aggregate field is populated, including invalid combinations.
    pub fn is_aggregate(&self) -> bool {
        self.group_by.is_some() || self.aggregates.is_some()
    }

    /// Check OLTP engine restrictions before general query validation.
    pub fn validate_oltp(&self) -> Result<(), ProtocolError> {
        if self.is_aggregate() {
            return Err(invalid("aggregates are only supported by the OLAP engine"));
        }
        if let Some(filter) = &self.filter {
            filter.validate_oltp_at(1)?;
        }
        Ok(())
    }

    pub fn validate_structure(&self) -> Result<(), ProtocolError> {
        if self.is_aggregate() {
            let aggregates = self
                .aggregates
                .as_deref()
                .ok_or_else(|| invalid("group_by requires aggregates"))?;
            if !(1..=64).contains(&aggregates.len()) {
                return Err(invalid("aggregates must contain 1 to 64 entries"));
            }
            if self.select.is_some() {
                return Err(invalid("select must be null with aggregates"));
            }
            let mut outputs = BTreeSet::new();
            if let Some(keys) = &self.group_by {
                if !(1..=16).contains(&keys.len()) {
                    return Err(invalid("group_by must contain 1 to 16 columns"));
                }
                for key in keys {
                    validate_identifier(key)?;
                    if !outputs.insert(key) {
                        return Err(invalid("group_by columns must be unique"));
                    }
                }
            }
            for aggregate in aggregates {
                validate_identifier(&aggregate.name)?;
                if !outputs.insert(&aggregate.name) {
                    return Err(invalid("aggregate output names must be unique"));
                }
                match (aggregate.function, &aggregate.column) {
                    (AggregateFn::Count, None) => {}
                    (_, Some(column)) => validate_identifier(column)?,
                    (_, None) => return Err(invalid("aggregate requires a column")),
                }
            }
            if let Some(order) = &self.order_by
                && !outputs.contains(&order.column)
            {
                return Err(invalid("order_by must name an aggregate output column"));
            }
        }
        if let Some(columns) = &self.select {
            if columns.is_empty() {
                return Err(invalid("select must be nonempty"));
            }
            let mut seen = BTreeSet::new();
            for col in columns {
                validate_identifier(col)?;
                if !seen.insert(col) {
                    return Err(invalid("selected columns must be unique"));
                }
            }
        }
        if let Some(order) = &self.order_by {
            validate_identifier(&order.column)?;
        }
        if let Some(filter) = &self.filter {
            filter.validate_at(None, 1)?;
        }
        Ok(())
    }
    pub fn validate(&self, schema: &Schema) -> Result<(), ProtocolError> {
        self.validate_structure()?;
        self.validate_query_columns(schema)
    }

    fn validate_query_columns(&self, schema: &Schema) -> Result<(), ProtocolError> {
        if let Some(keys) = &self.group_by {
            for key in keys {
                compared_type(schema, key)?;
            }
        }
        if let Some(aggregates) = &self.aggregates {
            for aggregate in aggregates {
                let Some(column) = &aggregate.column else {
                    continue;
                };
                let ty = column_type(schema, column)?;
                if aggregate.function == AggregateFn::Count {
                    continue;
                }
                match (
                    aggregate.function,
                    compared_type(schema, column).and(Ok(ty))?,
                ) {
                    (_, ColumnType::Bool) => {
                        return Err(invalid("bool columns cannot be aggregated"));
                    }
                    (AggregateFn::Sum | AggregateFn::Avg, ColumnType::Utf8) => {
                        return Err(invalid("sum and avg require a numeric column"));
                    }
                    _ => {}
                }
            }
        }
        if let Some(cols) = &self.select {
            for col in cols {
                column_type(schema, col)?;
            }
        }
        if self.aggregates.is_none()
            && let Some(order) = &self.order_by
        {
            compared_type(schema, &order.column)?;
        }
        if let Some(filter) = &self.filter {
            filter.validate_at(Some(schema), 1)?;
        }
        Ok(())
    }
}
fn column_type<'a>(schema: &'a Schema, column: &str) -> Result<&'a ColumnType, ProtocolError> {
    schema
        .get(column)
        .ok_or_else(|| invalid("unknown query column"))
}
/// The older queries compare, sort and total the four types they were made for.
fn compared_type<'a>(schema: &'a Schema, column: &str) -> Result<&'a ColumnType, ProtocolError> {
    let ty = column_type(schema, column)?;
    if ty.legacy_name().is_none() {
        return Err(invalid(format!(
            "column \"{column}\" is {ty}, and this form of a query can only read it, not compare, sort \
             or total it"
        )));
    }
    Ok(ty)
}
impl Predicate {
    pub fn validate(&self, schema: &Schema) -> Result<(), ProtocolError> {
        self.validate_at(Some(schema), 1)
    }
    fn validate_oltp_at(&self, depth: usize) -> Result<(), ProtocolError> {
        if depth > MAX_PREDICATE_DEPTH {
            return Err(invalid("predicate depth exceeds 32"));
        }
        let null_predicate = || invalid("null predicates are only supported by the OLAP engine");
        match self {
            Self::Comparison(p) if matches!(p.value, Scalar::Null) => Err(null_predicate()),
            Self::Null(_) => Err(null_predicate()),
            Self::Comparison(_) => Ok(()),
            Self::Logical(LogicalPredicate::And { args } | LogicalPredicate::Or { args }) => args
                .iter()
                .try_for_each(|arg| arg.validate_oltp_at(depth + 1)),
            Self::Logical(LogicalPredicate::Not { arg }) => arg.validate_oltp_at(depth + 1),
        }
    }
    fn validate_at(&self, schema: Option<&Schema>, depth: usize) -> Result<(), ProtocolError> {
        if depth > MAX_PREDICATE_DEPTH {
            return Err(invalid("predicate depth exceeds 32"));
        }
        match self {
            Self::Comparison(p) => {
                validate_identifier(&p.column)?;
                if let Some(schema) = schema {
                    let ty = compared_type(schema, &p.column)?;
                    if matches!((&p.value, ty), (Scalar::Utf8(_), ColumnType::Float64)) {
                        return Err(not_exact());
                    }
                    if !matches!(p.value, Scalar::Null) {
                        validate_scalar(&p.value, ty)?;
                    }
                    if *ty == ColumnType::Bool
                        && !matches!(p.op, ComparisonOp::Eq | ComparisonOp::Ne)
                    {
                        return Err(invalid("bool supports only eq and ne"));
                    }
                } else if matches!(p.value,Scalar::Float64(v) if !v.is_finite()) {
                    return Err(invalid("float64 must be finite"));
                }
                Ok(())
            }
            Self::Null(p) => {
                validate_identifier(p.column())?;
                if let Some(schema) = schema {
                    column_type(schema, p.column())?;
                }
                Ok(())
            }
            Self::Logical(LogicalPredicate::And { args } | LogicalPredicate::Or { args }) => {
                if args.is_empty() {
                    return Err(invalid("logical args must be nonempty"));
                }
                args.iter()
                    .try_for_each(|arg| arg.validate_at(schema, depth + 1))
            }
            Self::Logical(LogicalPredicate::Not { arg }) => arg.validate_at(schema, depth + 1),
        }
    }
}

/// Lexical limits before typed JSON decoding, including opaque RawValue fields.
#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub enum JsonBoundsError {
    LimitExceeded,
    InvalidRecord,
}
#[doc(hidden)]
pub fn json_input(bytes: &[u8], cap: usize) -> Result<(), JsonBoundsError> {
    json_input_at_depth(bytes, cap, 32)
}
/// Logical predicate nodes may contain both an object and an args array.
/// Preserve the public depth-32 predicate contract without relaxing internal
/// storage/control JSON. This remains below serde_json's depth-128 stack guard.
#[doc(hidden)]
pub fn request_json_input(bytes: &[u8]) -> Result<(), JsonBoundsError> {
    json_input_at_depth(bytes, MAX_BODY_BYTES, (2 * MAX_PREDICATE_DEPTH + 8) as u32)
}
fn json_input_at_depth(bytes: &[u8], cap: usize, max_depth: u32) -> Result<(), JsonBoundsError> {
    if bytes.len() > cap {
        return Err(JsonBoundsError::LimitExceeded);
    }
    let (mut depth, mut string, mut escape) = (0u32, false, false);
    for b in bytes {
        if string {
            if escape {
                escape = false;
            } else if *b == b'\\' {
                escape = true;
            } else if *b == b'"' {
                string = false;
            }
        } else {
            match b {
                b'"' => string = true,
                b'{' | b'[' => {
                    depth += 1;
                    if depth > max_depth {
                        return Err(JsonBoundsError::InvalidRecord);
                    }
                }
                b'}' | b']' => {
                    depth = depth.checked_sub(1).ok_or(JsonBoundsError::InvalidRecord)?;
                }
                _ => {}
            }
        }
    }
    Ok(())
}
