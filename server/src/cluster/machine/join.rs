//! Joining, on both sides. The new machine shows its key, the token and where it answers. The one
//! that made the token checks them and answers with the settings of the database, over TLS and
//! only to a machine that the bucket's list has just let in.
use super::{
    Failure, Outcome, directory,
    door::{Door, Peer},
    files::{self, Files},
    host::{Host, Silence, ask, body, reply},
    identity::Identity,
    measure,
    members::{self, Machine},
    tls::{Expect, Service},
    token::{self, Token},
    unhex,
};
use crate::{
    cluster::startup_material::composition::joining,
    config::WorkerResources,
    storage::{ObjectKey, RuntimeStore, Storage, StorageError, WriteCondition},
};
use axum::{
    Extension,
    extract::{Request, State},
    response::Response,
};
use nabedra_rt::{task, time};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fs,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{TcpListener, UdpSocket},
    time::Instant,
};

const VERSION: &str = env!("CARGO_PKG_VERSION");

fn version() -> String {
    // The join journey needs a machine of another version.
    #[cfg(feature = "test-hooks")]
    if let Ok(version) = std::env::var("NABEDRA_TEST_VERSION") {
        return version;
    }
    VERSION.into()
}

/// Joining works or says why not within this time.
const JOIN: Duration = Duration::from_secs(9);
const REACH: Duration = Duration::from_secs(2);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Question {
    secret: String,
    version: String,
    address: SocketAddr,
    resources: WorkerResources,
}

impl Question {
    fn token_sha256(&self) -> Outcome<String> {
        unhex(&self.secret)
            .and_then(|secret| secret.try_into().ok())
            .map(|secret| token::hash(&secret))
            .ok_or_else(|| Failure::new("The token is not valid."))
    }
}

fn check_version(theirs: &str) -> Outcome<()> {
    if theirs == VERSION {
        return Ok(());
    }
    Err(Failure(format!(
        "The database runs Nabedra {VERSION} and the new machine has {theirs}. Install {VERSION} \
         there and use the same two lines again."
    )))
}

/// Whether the new machine may join, before it is asked to look at the bucket.
pub(super) async fn check(
    State(host): State<Arc<Host>>,
    Extension(peer): Extension<Peer>,
    request: Request,
) -> Response {
    let result = async {
        let _permit = host.joining.acquire().await;
        let question: Question = body(request).await?;
        check_version(&question.version)?;
        let (list, _) = members::load(&host.directory.storage)
            .await?
            .ok_or_else(|| Failure::new("The database has no list of machines."))?;
        list.check_token(&question.token_sha256()?, peer.id)?;
        let back = question.address;
        let port = back.port();
        let identity = &host.directory.identity;
        directory::connect(identity, Service::Machine, Expect::Key(peer.key), back)
            .await
            .map_err(|error| {
                Failure(format!(
                    "The machines of the database cannot reach the new one at {back} over TCP \
                     ({error}). Open TCP and UDP port {port} between the machines, or say the \
                     right address with --address."
                ))
            })?;
        if !nabedra_swim::reaches(back, REACH).await {
            return Err(Failure(format!(
                "The machines of the database reach the new one at {back} over TCP but not over \
                 UDP. Open UDP port {port} between the machines."
            )));
        }
        Ok(json!({ "config": host.config }))
    };
    reply(result.await)
}

/// Puts the new machine on the list and gives it the tokens of the database.
pub(super) async fn admit(
    State(host): State<Arc<Host>>,
    Extension(peer): Extension<Peer>,
    request: Request,
) -> Response {
    let result = async {
        let question: Question = body(request).await?;
        check_version(&question.version)?;
        let hash = question.token_sha256()?;
        let machine = Machine::new(peer.id, &peer.key, question.address, question.resources);
        let list = members::change(
            &host.directory.storage,
            time::now() + Duration::from_secs(5),
            |list| list.admit(&hash, machine.clone()),
        )
        .await?;
        host.directory.take(list).await;
        Ok(json!({ "auth": host.auth, "cluster_name": host.name }))
    };
    reply(result.await)
}

/// What this side made, to take away again if the join does not work.
struct Made<'a> {
    files: &'a Files,
    done: bool,
}

impl Drop for Made<'_> {
    fn drop(&mut self) {
        if !self.done {
            for path in [&self.files.config, &self.files.auth, &self.files.key] {
                let _ = fs::remove_file(path);
            }
        }
    }
}

/// Makes this machine one of the database and writes its three files.
pub(super) async fn join(
    files: &Files,
    typed: &str,
    token: &str,
    address: Option<SocketAddr>,
) -> Outcome<String> {
    let token = Token::decode(token)?;
    let end = time::now() + JOIN;
    for path in [&files.config, &files.auth, &files.key] {
        if path.exists() {
            return Err(Failure(format!(
                "{} is already there. If this machine is part of a database, start it with \
                 nabedra database serve. If not, move the file away, or choose another one with \
                 --config.",
                path.display()
            )));
        }
    }
    let to = tokio::net::lookup_host(typed)
        .await
        .ok()
        .and_then(|mut found| found.next())
        .ok_or_else(|| {
            Failure(format!(
                "{typed} is not the address of a machine. It looks like {}.",
                token.address
            ))
        })?;
    let identity = Identity::new()?;
    let reached_at = match address {
        Some(address) => address,
        None => SocketAddr::new(directory::own_ip(Some(to))?, token.address.port()),
    };
    let everywhere = if reached_at.is_ipv4() {
        Ipv4Addr::UNSPECIFIED.into()
    } else {
        Ipv6Addr::UNSPECIFIED.into()
    };
    let bind = SocketAddr::new(everywhere, reached_at.port());
    let taken = |error: std::io::Error| {
        Failure(format!(
            "Cannot listen on port {} ({error}). Another program may use it; choose a free one \
             with --address {}:PORT.",
            bind.port(),
            reached_at.ip()
        ))
    };
    let here = Place {
        reached_at,
        bind,
        chosen: address.is_some(),
    };
    let listener = TcpListener::bind(bind).await.map_err(taken)?;
    let socket = UdpSocket::bind(bind).await.map_err(taken)?;
    // While the machine joins, others can only find out that they reach it.
    let door = Door::new(&identity, None, None)?.open(listener);
    let mut listening = task::JoinSet::new();
    task::spawn_in(&mut listening, async move {
        let mut packet = [0; 64];
        loop {
            if let Ok((length, from)) = socket.recv_from(&mut packet).await
                && let Some(answer) = nabedra_swim::answer(&packet[..length])
            {
                let _ = socket.send_to(&answer, from).await;
            }
        }
    });
    let result = enter(files, &token, &identity, to, here, end).await;
    door.abort();
    result
}

/// Where the new machine is.
struct Place {
    reached_at: SocketAddr,
    bind: SocketAddr,
    /// Somebody chose the address. If not, the machine finds it again at every start.
    chosen: bool,
}

async fn enter(
    files: &Files,
    token: &Token,
    identity: &Identity,
    to: SocketAddr,
    here: Place,
    end: Instant,
) -> Outcome<String> {
    let expect = Expect::Fingerprint(token.fingerprint);
    // The real numbers depend on settings this machine does not have yet.
    let mut question = Question {
        secret: super::hex(&token.secret),
        version: version(),
        address: here.reached_at,
        resources: WorkerResources::default(),
    };
    let ask = |path: &'static str, question: &Question| {
        let question = serde_json::to_value(question).unwrap_or_default();
        async move {
            ask(
                identity,
                Service::Machine,
                expect,
                to,
                path,
                Some(&question),
                end,
            )
            .await
        }
    };
    let unreached = |silence: Silence| match silence {
        Silence::Unreachable(why) => Failure(format!(
            "No machine of the database answers at {to} ({why}). The token was made by the machine \
             at {}. Check the address, that the machine runs, and that TCP and UDP port {} are \
             open between the two.",
            token.address,
            to.port()
        )),
        Silence::WrongMachine => Failure(format!(
            "The machine at {to} is not the one that made the token, so it got nothing from this \
             one. The token was made by the machine at {}.",
            token.address
        )),
        Silence::Refused(reason) => Failure(reason),
    };
    let checked = ask("/join/check", &question).await.map_err(unreached)?;
    if !nabedra_swim::reaches(to, REACH).await {
        return Err(Failure(format!(
            "This machine reaches {to} over TCP but not over UDP. Open UDP port {} between the \
             machines.",
            to.port()
        )));
    }
    let auth_name = files
        .auth
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| Failure::new("The name of the configuration file is not valid."))?;
    let mut settings = vec![
        ("bind", json!(here.bind.to_string())),
        ("auth_file", json!(auth_name)),
    ];
    if here.chosen {
        settings.push(("address", json!(here.reached_at.to_string())));
    }
    let config = files::own(checked["config"].clone(), &settings)?;
    // The tokens come later, so the file with them cannot be read yet.
    let (settled, material, limits) = joining(&files.config, &config, end.into_std()).map_err(|_| {
        Failure::new(
            "The settings of the database name a file that this machine does not have. Copy the \
             storage token file to the same place here.",
        )
    })?;
    let template = &settled.template;
    let place = files::place(template);
    question.resources = measure::resources(&template.execution, limits)?;
    let bucket = files::storage(template, &material).await?;
    time::timeout_at(end, check_access(&bucket, &place))
        .await
        .map_err(|_| {
            Failure(format!(
                "{place} did not answer this machine in time. Check that the machine has its own \
                 access to the bucket, such as a role, and that its network reaches it."
            ))
        })??;
    let mut made = Made { files, done: false };
    identity.write(&files.key)?;
    let admitted = async {
        loop {
            match ask("/join/admit", &question).await {
                // The answer got lost, and asking again changes nothing.
                Err(Silence::Unreachable(_)) if time::now() + REACH < end => {
                    time::sleep(Duration::from_millis(200)).await;
                }
                answer => return answer.map_err(unreached),
            }
        }
    };
    let finish = async {
        let admitted = admitted.await?;
        settings.push(("cluster_name", admitted["cluster_name"].clone()));
        let mut auth = serde_json::to_vec_pretty(&admitted["auth"])
            .map_err(|_| Failure::new("The other machine sent no tokens."))?;
        auth.push(b'\n');
        files::write_new(&files.auth, &auth)?;
        files::write_new(
            &files.config,
            &files::own(checked["config"].clone(), &settings)?,
        )
    };
    if let Err(failure) = finish.await {
        // It may be on the list already. This machine has its own access to the bucket.
        let _ = members::change(&bucket, time::now() + Duration::from_secs(3), |list| {
            list.machines.retain(|machine| machine.id != identity.id);
            Ok(())
        })
        .await;
        return Err(failure);
    }
    made.done = true;
    Ok(format!(
        "This machine is now part of the database in {place}. Start it with: nabedra database \
         serve"
    ))
}

/// Whether this machine may read and write the bucket. Nothing is changed: the write names a
/// version that never was, so a store that allows it answers that it is not the current one.
async fn check_access(bucket: &Storage<RuntimeStore>, place: &str) -> Outcome<()> {
    let denied = |what: &str, error: StorageError| {
        Failure(format!(
            "This machine may not {what} {place} ({error}). A token never brings access to the \
             bucket: give the machine its own, such as a role that may read, write, list and \
             delete there, and use the same two lines again."
        ))
    };
    let key = ObjectKey::machines();
    let list = match bucket.read(&key, 1 << 20).await {
        Ok(object) => object,
        Err(StorageError::NotFound) => {
            return Err(Failure(format!(
                "{place} as this machine sees it does not hold the database. Check the region and \
                 the endpoint it uses."
            )));
        }
        Err(error) => return Err(denied("read", error)),
    };
    match bucket
        .put(
            &key,
            list.bytes,
            WriteCondition::Match("\"00000000000000000000000000000000\""),
        )
        .await
    {
        Err(StorageError::Conflict) => Ok(()),
        Err(error) => Err(denied("write to", error)),
        Ok(_) => Err(Failure(format!(
            "{place} does not keep a conditional write from replacing newer data, which the \
             database needs."
        ))),
    }
}
