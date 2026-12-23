//! What a running machine answers to other machines about itself, and what it asks them.
use super::{
    Failure, Outcome,
    directory::{self, Directory},
    door::Peer,
    identity::Identity,
    join,
    tls::{Expect, Service},
};
use axum::{
    Extension, Router,
    body::Body,
    extract::{Request, State},
    response::Response,
    routing::{get, post},
};
use http_body_util::BodyExt;
use hyper_util::rt::TokioIo;
use nabedra_rt::{task, time};
use nabedra_swim::Liveness;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::watch, time::Instant};
use uuid::Uuid;

const MAX_BYTES: usize = 1 << 20;
/// What a machine says of another one that answers.
pub(super) const ANSWERS: &str = "answers";

/// What the machine is to do next.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Wish {
    Run,
    Stop,
    Leave,
}

pub(super) struct Host {
    pub(super) directory: Arc<Directory>,
    pub(super) name: String,
    /// The configuration and the tokens of the database, for a machine that joins.
    pub(super) config: Value,
    pub(super) auth: Value,
    /// The worker process that runs here now, by its incarnation.
    pub(super) worker: Arc<Mutex<Option<Uuid>>>,
    pub(super) wish: watch::Sender<Wish>,
    /// How leaving ended.
    pub(super) left: watch::Sender<Option<Result<(), String>>>,
    /// Joins being checked. Each costs a few requests to the bucket.
    pub(super) joining: tokio::sync::Semaphore,
}

pub(super) fn router(host: Arc<Host>) -> Router {
    Router::new()
        .route("/worker", get(worker))
        .route("/machines", get(machines))
        .route("/leave", post(leave))
        .route("/join/check", post(join::check))
        .route("/join/admit", post(join::admit))
        .with_state(host)
}

pub(super) fn reply(result: Outcome<Value>) -> Response {
    let (status, body) = match result {
        Ok(value) => (200, value),
        Err(Failure(reason)) => (409, json!({ "error": reason })),
    };
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("a valid response")
}

pub(super) async fn body<T: for<'de> Deserialize<'de>>(request: Request) -> Outcome<T> {
    let bytes = axum::body::to_bytes(request.into_body(), 64 * 1_024)
        .await
        .map_err(|_| Failure::new("The request is too large."))?;
    serde_json::from_slice(&bytes).map_err(|_| {
        Failure(format!(
            "This machine does not understand the request. It has Nabedra {}; both machines need \
             the same version.",
            env!("CARGO_PKG_VERSION")
        ))
    })
}

fn listed(peer: &Peer) -> Outcome<()> {
    if peer.listed {
        Ok(())
    } else {
        Err(Failure::new(
            "Only machines of the database may ask this. The machine that asked is not one.",
        ))
    }
}

async fn worker(State(host): State<Arc<Host>>, Extension(peer): Extension<Peer>) -> Response {
    let incarnation = *host.worker.lock().unwrap_or_else(|e| e.into_inner());
    reply(listed(&peer).map(|()| json!({ "incarnation": incarnation })))
}

async fn machines(State(host): State<Arc<Host>>, Extension(peer): Extension<Peer>) -> Response {
    let list = || {
        let states = host.directory.members();
        let states = states.machines.iter().map(|machine| {
            let state = match host.directory.liveness(machine.id) {
                Some(Liveness::Alive | Liveness::Suspect) => ANSWERS,
                Some(Liveness::Left) => "left",
                Some(Liveness::Dead) => "does not answer",
                None => "unknown",
            };
            (machine.id.to_string(), Value::from(state))
        });
        json!({
            "states": Value::Object(states.collect()),
            "clock_ahead_ms": host.directory.storage.clock_wrong_by_ms(),
        })
    };
    reply(listed(&peer).map(|()| list()))
}

/// Answers when the machine has finished its work and is no longer part of the database.
async fn leave(State(host): State<Arc<Host>>, Extension(peer): Extension<Peer>) -> Response {
    let result = async {
        listed(&peer)?;
        if host.directory.members().machines.len() == 1 {
            return Err(Failure::new(
                "This is the last machine of the database. Stop it instead; the data stays in the \
                 bucket and it can start again.",
            ));
        }
        let mut left = host.left.subscribe();
        host.wish.send_if_modified(|wish| {
            let run = *wish == Wish::Run;
            if run {
                // How it ended when somebody asked before.
                host.left.send_replace(None);
                *wish = Wish::Leave;
            }
            run
        });
        let ended = left
            .wait_for(Option::is_some)
            .await
            .map_err(|_| Failure::new("The machine stopped before it had left."))?;
        match ended.as_ref() {
            Some(Err(reason)) => Err(Failure(reason.clone())),
            _ => Ok(json!({})),
        }
    };
    reply(result.await)
}

/// Why another machine gave no answer.
pub(super) enum Silence {
    /// Nothing reached it, or its answer got lost.
    Unreachable(String),
    /// Somebody else is there.
    WrongMachine,
    Refused(String),
}

/// One request to another machine, or to this one from its command line.
pub(super) async fn ask(
    identity: &Identity,
    service: Service,
    expect: Expect,
    to: SocketAddr,
    path: &str,
    question: Option<&Value>,
    deadline: Instant,
) -> Result<Value, Silence> {
    let lost = |error: &dyn std::fmt::Display| Silence::Unreachable(error.to_string());
    let exchange = async {
        let stream = directory::connect(identity, service, expect, to)
            .await
            .map_err(|error| {
                let wrong = error
                    .get_ref()
                    .and_then(|inner| inner.downcast_ref::<rustls::Error>())
                    .is_some_and(|error| matches!(error, rustls::Error::InvalidCertificate(_)));
                if wrong {
                    Silence::WrongMachine
                } else {
                    lost(&error)
                }
            })?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|error| lost(&error))?;
        let mut tasks = task::JoinSet::new();
        task::spawn_in(&mut tasks, async move {
            let _ = connection.await;
        });
        let mut request = hyper::Request::builder()
            .uri(path)
            .header("host", to.to_string());
        let body = match question {
            Some(value) => {
                let body = value.to_string();
                request = request
                    .method("POST")
                    .header("content-type", "application/json")
                    .header("content-length", body.len());
                Body::from(body)
            }
            None => Body::empty(),
        };
        let request = request.body(body).map_err(|error| lost(&error))?;
        let response = sender
            .send_request(request)
            .await
            .map_err(|error| lost(&error))?;
        let status = response.status();
        let bytes = http_body_util::Limited::new(response.into_body(), MAX_BYTES)
            .collect()
            .await
            .map_err(|error| lost(&error))?
            .to_bytes();
        let value: Value = serde_json::from_slice(&bytes).unwrap_or_default();
        if status == 200 {
            return Ok(value);
        }
        let reason = value["error"]
            .as_str()
            .or_else(|| value["error"]["message"].as_str())
            .unwrap_or("it refused without a reason");
        Err(Silence::Refused(reason.to_owned()))
    };
    time::timeout_at(deadline, exchange)
        .await
        .map_err(|_| Silence::Unreachable("no answer in time".into()))?
}

/// Tells the API that leads the cluster something, whichever machine that is. Only that one
/// answers with success.
pub(super) async fn tell_leader(
    directory: &Directory,
    what: &str,
    value: Value,
    within: Duration,
) -> bool {
    let end = time::now() + within;
    let path = format!("/internal/v1/machine/{what}");
    loop {
        let list = directory.members();
        for machine in &list.machines {
            let mine = machine.id == directory.identity.id;
            let (true, Some(key)) = (mine || directory.answers(machine.id), machine.key()) else {
                continue;
            };
            let told = ask(
                &directory.identity,
                Service::Api,
                Expect::Key(key),
                machine.address,
                &path,
                Some(&value),
                (time::now() + Duration::from_secs(10)).min(end),
            )
            .await;
            if told.is_ok() {
                return true;
            }
        }
        if time::now() + Duration::from_millis(250) >= end {
            return false;
        }
        time::sleep(Duration::from_millis(250)).await;
    }
}

/// What another machine says about the worker that the cluster counts on there.
pub(super) enum There {
    /// The machine is not on the list, so nobody listens to it any more.
    NotAMachine,
    /// The incarnation it runs now, if any.
    Runs(Option<Uuid>),
    Silent,
}

pub(super) async fn worker_there(directory: &Directory, id: Uuid) -> There {
    let machine = match directory.look_up(id).await {
        Ok(Some(machine)) => machine,
        Ok(None) => return There::NotAMachine,
        Err(_) => return There::Silent,
    };
    let Some(key) = machine.key() else {
        return There::Silent;
    };
    let answer = ask(
        &directory.identity,
        Service::Machine,
        Expect::Key(key),
        machine.address,
        "/worker",
        None,
        time::now() + Duration::from_secs(4),
    )
    .await;
    match answer {
        Ok(value) => There::Runs(
            value["incarnation"]
                .as_str()
                .and_then(|id| Uuid::parse_str(id).ok()),
        ),
        Err(_) => There::Silent,
    }
}
