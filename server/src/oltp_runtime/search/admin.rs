//! Operator commands over the Control Authority lane.
use super::connection::{Bootstrap, invalid};
use crate::{
    oltp_replication::{
        authority::control::{
            ControlClient, ControlReply,
            search::{SearchRequest, SearchStatus},
        },
        search_rpc::{
            EmbedModel, SearchAssignment, SearchCommand, SearchControlReply, SearchMember,
            SearchMove, SearchRead,
        },
        types::Text,
    },
    protocol::{ErrorCode, Outcome, ProtocolError},
};
use serde::Serialize;
use std::{
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};
use uuid::Uuid;

/// The connection every admin command uses.
#[derive(Debug, clap::Args)]
pub struct AdminTarget {
    /// A registered operator's worker bootstrap, or a protected search TLS bootstrap.
    #[arg(long)]
    pub bootstrap: PathBuf,
}

impl AdminTarget {
    fn control(&self) -> Result<Arc<ControlClient>, ProtocolError> {
        let path = &self.bootstrap;
        let bootstrap = super::super::registered_process::search_bootstrap(path)
            .or_else(|_| super::super::data_worker_process::search_bootstrap(path))
            .or_else(|_| super::super::api_process::protected_json::<Bootstrap>(path))?;
        Ok(bootstrap
            .connect(path.parent().unwrap_or_else(|| Path::new(".")))?
            .control)
    }
}

/// `nabedra-db search status`.
#[derive(Debug, clap::Args)]
pub struct StatusOptions {
    #[command(flatten)]
    pub target: AdminTarget,
    #[arg(long)]
    pub table: Uuid,
}

/// `nabedra-db search enroll`.
#[derive(Debug, clap::Args)]
pub struct EnrollOptions {
    #[command(flatten)]
    pub target: AdminTarget,
    /// JSON SearchMember enrollment, including the provisioned TLS certificate digest.
    #[arg(long)]
    pub member: PathBuf,
}

/// `nabedra-db search assign`.
#[derive(Debug, clap::Args)]
pub struct AssignOptions {
    #[command(flatten)]
    pub target: AdminTarget,
    #[arg(long)]
    pub table: Uuid,
    /// The search shard to change.
    #[arg(long)]
    pub shard: u32,
    /// The search worker to add.
    #[arg(long)]
    pub add: Uuid,
    /// The search worker to remove once the new one is ready.
    #[arg(long)]
    pub remove: Option<Uuid>,
}

/// `nabedra-db search model`.
#[derive(Debug, clap::Args)]
pub struct ModelOptions {
    #[command(flatten)]
    pub target: AdminTarget,
    /// A TOML file with one `EmbedModel` to set.
    #[arg(long, conflicts_with = "drop", required_unless_present = "drop")]
    pub set: Option<PathBuf>,
    /// The name of a model to drop.
    #[arg(long)]
    pub drop: Option<String>,
}

pub(super) async fn command(
    control: &ControlClient,
    command: SearchCommand,
) -> Result<u64, ProtocolError> {
    let reply = control
        .search(SearchRequest::Command {
            operation_id: nabedra_rt::ids::uuid_v4(),
            command,
        })
        .await?;
    match &*reply.decode_section::<ControlReply>(0)? {
        ControlReply::Search(SearchControlReply::Done { epoch }) => Ok(*epoch),
        ControlReply::Search(SearchControlReply::Conflict { .. }) => Err(ProtocolError::new(
            ErrorCode::Conflict,
            "search assignment changed",
            Outcome::NotApplied,
        )),
        ControlReply::Search(SearchControlReply::Refused(message)) => Err(ProtocolError::new(
            ErrorCode::ValidationError,
            message.as_str(),
            Outcome::NotApplied,
        )),
        _ => Err(invalid("unexpected search Control command reply")),
    }
}

fn print<T: Serialize>(value: &T) -> Result<(), ProtocolError> {
    println!(
        "{}",
        serde_json::to_string(value).map_err(|_| invalid("cannot serialize search reply"))?
    );
    Ok(())
}

fn report(error: ProtocolError) -> &'static str {
    eprintln!("nabedra-db: search {:?}: {}", error.code, error.message);
    "search command failed"
}

pub async fn status(options: StatusOptions) -> Result<(), &'static str> {
    let control = options.target.control().map_err(report)?;
    let reply = control
        .search(SearchRequest::Read(SearchRead::Status {
            table_id: options.table,
        }))
        .await
        .map_err(report)?;
    print(&*reply.decode_section::<SearchStatus>(0).map_err(report)?).map_err(report)
}

pub async fn enroll(options: EnrollOptions) -> Result<(), &'static str> {
    let control = options.target.control().map_err(report)?;
    let member: SearchMember = super::super::read_config(&options.member).map_err(report)?;
    let epoch = command(&control, SearchCommand::Enroll(member))
        .await
        .map_err(report)?;
    print(&serde_json::json!({ "epoch": epoch })).map_err(report)
}

pub async fn assign(options: AssignOptions) -> Result<(), &'static str> {
    let control = options.target.control().map_err(report)?;
    let table_id = options.table;
    let reply = control
        .search(SearchRequest::Read(SearchRead::Assignment { table_id }))
        .await
        .map_err(report)?;
    let expected_epoch = reply
        .decode_section::<Option<SearchAssignment>>(0)
        .map_err(report)?
        .as_ref()
        .as_ref()
        .map_or(0, |assignment| assignment.epoch);
    let epoch = expected_epoch
        .checked_add(1)
        .ok_or("search assignment epoch exhausted")?;
    command(
        &control,
        SearchCommand::BeginMove {
            table_id,
            expected_epoch,
            mv: SearchMove {
                shard: options.shard,
                add: options.add,
                remove: options.remove,
                epoch,
            },
        },
    )
    .await
    .map_err(report)?;
    print(&serde_json::json!({ "pending_epoch": epoch })).map_err(report)
}

pub async fn model(options: ModelOptions) -> Result<(), &'static str> {
    let control = options.target.control().map_err(report)?;
    let change = if let Some(path) = options.set {
        let mut text = String::new();
        super::super::api_process::regular(&path, false)
            .map_err(report)?
            .take(65537)
            .read_to_string(&mut text)
            .map_err(|_| "cannot read search model")?;
        if text.len() > 65536 {
            return Err("search model exceeds 64 KiB");
        }
        SearchCommand::SetModel(
            toml::from_str::<EmbedModel>(&text).map_err(|_| "invalid search model TOML")?,
        )
    } else {
        let name = options.drop.ok_or("supply --set or --drop")?;
        SearchCommand::DropModel {
            name: Text::new(name).map_err(|_| "invalid search model name")?,
        }
    };
    let epoch = command(&control, change).await.map_err(report)?;
    print(&serde_json::json!({ "epoch": epoch })).map_err(report)
}
