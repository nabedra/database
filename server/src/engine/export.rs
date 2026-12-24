//! A table as Parquet files that need nothing of this server, with a list of them that other systems know.
//!
//! The files have the columns under their own names. The list is the first entry of a Delta log, because
//! it is one JSON file that Spark, DuckDB, pandas and most other systems can read, and which is there or
//! isn't: until then the export doesn't exist, however many of its files do. An export has a folder of
//! its own, so systems that don't know such lists can read all Parquet files of the folder instead.
use super::{
    files::Folder,
    plan::{Asked, Fit, Made, Others, Store, To},
};
use crate::{
    partition_size::PartitionSize,
    protocol::{
        ColumnType, ErrorCode, ExportPayload, Outcome, PlanText, ProtocolError, TableDescriptor,
    },
    storage::{IndexedShard, ObjectStore, ReaderPin, TableSnapshot},
    worker_pool::WorkerPool,
};
use nabedra_protocol::types::Typed;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{Arc, atomic::AtomicU32};
use uuid::Uuid;

/// The first entry of the log.
const LIST: &str = "_delta_log/00000000000000000000.json";
/// What the entry starts with says whose export it is.
const HEAD_BYTES: u64 = 1 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Exported {
    pub files: u64,
    pub rows: u64,
}

/// What an export says of itself in its list.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Of {
    table: Uuid,
    /// The rows of the table at one moment have one name, whoever writes them.
    moment: String,
    #[serde(flatten)]
    exported: Exported,
}

fn conflict(message: impl Into<String>) -> ProtocolError {
    ProtocolError::new(ErrorCode::Conflict, message, Outcome::NotApplied)
}

/// Writes the table as the reader has it, and then the list.
pub(crate) async fn export<B: ObjectStore + 'static, S: Store<B>>(
    store: S,
    pool: &WorkerPool,
    payload: &ExportPayload,
    pin: &ReaderPin,
    target: PartitionSize,
    others: Option<&dyn Others>,
) -> Result<Exported, ProtocolError> {
    let folder = Arc::new(Folder::open(&payload.path).await?);
    let snapshot = pin.snapshot();
    if let Some(there) = there(&folder, snapshot, &payload.path).await? {
        return Ok(there);
    }
    let id = nabedra_rt::ids::uuid_v4();
    let own = |name: &str| name.starts_with(&prefix(id));
    match write(store, pool, payload, pin, target, others, &folder, id).await {
        Ok(exported) => {
            // An export that was cut off leaves files that aren't in the list.
            let names = folder.names(usize::MAX).await.unwrap_or_default();
            let old = names.into_iter().map(|one| one.key);
            folder
                .remove(old.filter(|name| is_file(name) && !own(name)))
                .await;
            Ok(exported)
        }
        Err(error) => {
            let names = folder.names(usize::MAX).await.unwrap_or_default();
            let new = names.into_iter().map(|one| one.key);
            // Whether the list is there isn't known when the bucket didn't answer.
            if error.code != ErrorCode::StorageUnavailable {
                folder.remove(new.filter(|name| own(name))).await;
            }
            // Another attempt of the same export may have been faster.
            match there(&folder, snapshot, &payload.path).await {
                Ok(Some(there)) => Ok(there),
                _ => Err(error),
            }
        }
    }
}

/// The export of the same rows that is in the folder already. Refuses a folder with anything else.
async fn there(
    folder: &Folder,
    snapshot: &TableSnapshot,
    path: &str,
) -> Result<Option<Exported>, ProtocolError> {
    if let Some(list) = folder.read(LIST, HEAD_BYTES).await? {
        let first = list.split(|byte| *byte == b'\n').next().unwrap_or_default();
        let of = serde_json::from_slice::<Value>(first)
            .ok()
            .and_then(|mut line| {
                serde_json::from_value::<Of>(line["commitInfo"]["nabedra"].take()).ok()
            });
        return match of {
            Some(of) if of.table == snapshot.descriptor.id && of.moment == moment(snapshot) => {
                Ok(Some(of.exported))
            }
            _ => Err(conflict(format!(
                "\"{path}\" has an export with other rows. Give each export a folder of its own"
            ))),
        };
    }
    let names = folder.names(1).await?;
    match names.iter().find(|one| !is_file(&one.key)) {
        Some(other) => Err(conflict(format!(
            "\"{path}\" has other files, such as \"{}\". Give each export a folder of its own",
            nabedra_protocol::types::shorten(&other.key)
        ))),
        None => Ok(None),
    }
}

fn prefix(id: Uuid) -> String {
    format!("nabedra-{}-", id.simple())
}

pub(crate) fn file_name(id: Uuid, ordinal: u32) -> String {
    format!("{}{ordinal:05}.parquet", prefix(id))
}

/// Whether some export made this file.
fn is_file(name: &str) -> bool {
    name.strip_prefix("nabedra-")
        .and_then(|rest| rest.strip_suffix(".parquet"))
        .and_then(|rest| rest.split_once('-'))
        .is_some_and(|(id, ordinal)| {
            Uuid::try_parse(id).is_ok() && ordinal.bytes().all(|byte| byte.is_ascii_digit())
        })
}

fn moment(snapshot: &TableSnapshot) -> String {
    use sha2::{Digest, Sha256};
    let all = serde_json::to_vec(&(&snapshot.index, &snapshot.descriptor));
    let digest = Sha256::digest(all.expect("it was read from JSON"));
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[expect(clippy::too_many_arguments, reason = "one caller, which has them all")]
async fn write<B: ObjectStore + 'static, S: Store<B>>(
    store: S,
    pool: &WorkerPool,
    payload: &ExportPayload,
    pin: &ReaderPin,
    target: PartitionSize,
    others: Option<&dyn Others>,
    folder: &Arc<Folder>,
    id: Uuid,
) -> Result<Exported, ProtocolError> {
    let table = Arc::new(pin.snapshot().descriptor.clone());
    let plan = PlanText::parse(&format!(
        r#"{{"version":{},"from":{{"table":"{}","columns":{}}},"steps":[]}}"#,
        nabedra_protocol::plan::PLAN_VERSION,
        payload.table_id,
        serde_json::to_string(&table.schema.keys().collect::<Vec<_>>()).expect("names are JSON"),
    ))?;
    let asked = Asked::new(store, pool, plan, std::slice::from_ref(pin), others).await?;
    let fit = Fit::new(Arc::clone(&table), &asked.columns()?)?;
    let to = To {
        target,
        commit: id,
        ordinal: Arc::new(AtomicU32::new(0)),
        folder: Some(Arc::clone(folder)),
    };
    let Made::Files { shards, rows } = asked.store(fit, false, to).await? else {
        unreachable!("the rows go to files as they come")
    };
    let exported = Exported {
        files: shards.len() as u64,
        rows,
    };
    let of = Of {
        table: table.id,
        moment: moment(pin.snapshot()),
        exported,
    };
    let now = crate::node::queue_runtime::now_ms();
    if folder
        .create(LIST, list(&table, &of, &shards, now).into())
        .await?
    {
        return Ok(exported);
    }
    Err(conflict(format!(
        "another export to \"{}\" was faster. Give each export a folder of its own",
        payload.path
    )))
}

/// The entry of the log: what the table is, and each file with its size and its rows.
fn list(table: &TableDescriptor, of: &Of, files: &[IndexedShard], now: u64) -> Vec<u8> {
    let fields = table.schema.iter().map(|(name, ty)| {
        json!({"name": name, "type": delta(ty), "nullable": table.is_nullable(name), "metadata": {}})
    });
    let schema = json!({"type": "struct", "fields": fields.collect::<Vec<_>>()});
    let mut lines = vec![
        json!({"commitInfo": {"timestamp": now, "operation": "CREATE TABLE AS SELECT",
            "operationParameters": {}, "isBlindAppend": true, "nabedra": of}}),
        json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        json!({"metaData": {"id": table.id, "name": table.name,
            "format": {"provider": "parquet", "options": {}}, "schemaString": schema.to_string(),
            "partitionColumns": [], "configuration": {}, "createdTime": now}}),
    ];
    lines.extend(files.iter().map(|one| {
        let file = &one.file;
        json!({"add": {"path": &*file.object, "partitionValues": {}, "size": file.byte_size,
            "modificationTime": now, "dataChange": true,
            "stats": json!({"numRecords": file.row_count}).to_string()}})
    }));
    let mut text = Vec::new();
    for line in lines {
        serde_json::to_writer(&mut text, &line).expect("JSON goes to memory");
        text.push(b'\n');
    }
    text
}

/// The name of a type in the log, or its description.
fn delta(ty: &ColumnType) -> Value {
    let name = match ty {
        ColumnType::Utf8 => "string",
        ColumnType::Int64 => "long",
        ColumnType::Int32 => "integer",
        ColumnType::Int16 => "short",
        ColumnType::Int8 => "byte",
        ColumnType::Float64 => "double",
        ColumnType::Float32 => "float",
        ColumnType::Bool => "boolean",
        ColumnType::Date => "date",
        ColumnType::Timestamp => "timestamp",
        ColumnType::Bytes => "binary",
        ColumnType::Decimal { digits, scale } => {
            return format!("decimal({digits},{scale})").into();
        }
        ColumnType::List(item) => {
            return json!({"type": "array", "elementType": delta(&item.ty),
                "containsNull": item.nullable});
        }
        ColumnType::Record(fields) => {
            let field = |(name, Typed { ty, nullable }): &(String, Typed)| json!({"name": name, "type": delta(ty), "nullable": nullable, "metadata": {}});
            return json!({"type": "struct", "fields": fields.iter().map(field).collect::<Vec<_>>()});
        }
    };
    name.into()
}
