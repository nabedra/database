//! A running machine: one port, SWIM, and an API and a worker that start, stop and start again
//! together.
use super::{
    Failure, Outcome,
    directory::{self, Directory},
    door::{Door, Rooms},
    files::{self, Files},
    host::{self, Host, There, Wish, tell_leader, worker_there},
    identity::{Identity, lock},
    measure,
    members::{self, Machine, Members},
    tls::Service,
};
use crate::{
    cluster::{
        leading::LOOK_ANYWAY,
        member::{NodeState, Registration},
        runtime::run_machine_api,
        state::Control,
    },
    config::WorkerResources,
    network, node,
    storage::{RuntimeStore, Storage, StorageError},
};
use nabedra_rt::{task, time};
use serde_json::{Value, json};
use std::{
    net::{IpAddr, SocketAddr},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, UdpSocket, UnixStream},
    sync::watch,
};
use uuid::Uuid;

pub(super) const TAKEN_OUT: &str = "This machine was taken out of the database, so the others \
     refuse it. To add it again, move its three files away and use the lines that nabedra database \
     invite prints on a machine of the database.";
/// How long a machine waits before it looks whether the cluster still counts on its worker, after
/// the others said something new about each other or about it.
const LOOK: Duration = Duration::from_secs(1);
/// A machine that did not run for this long looks as well.
const FROZEN: Duration = Duration::from_secs(5);
const AGAIN: Duration = Duration::from_secs(1);

/// What the API and the worker of a machine use of it, in place of listeners, certificates and
/// configured addresses of their own.
#[derive(Clone)]
pub(crate) struct Seat {
    pub(crate) directory: Arc<Directory>,
    pub(crate) rooms: Arc<Rooms>,
    pub(crate) endpoint: String,
    pub(crate) resources: WorkerResources,
    /// The incarnation of the worker that runs now.
    pub(crate) worker: Arc<Mutex<Option<Uuid>>>,
    /// What answers reads on this machine, since its worker runs.
    pub(crate) reader: Arc<Mutex<Option<Arc<node::reading::Reader>>>>,
    stop: watch::Receiver<bool>,
}

impl Seat {
    pub(crate) fn id(&self) -> Uuid {
        self.directory.identity.id
    }

    pub(crate) fn client(&self, service: Service) -> node::http::HttpClient {
        node::http::HttpClient::between_machines(directory::Connector {
            directory: self.directory.clone(),
            service,
        })
    }

    /// Returns when the worker is to finish what it has and stop.
    pub(crate) async fn stopped(&self) {
        let _ = self.stop.clone().wait_for(|stop| *stop).await;
    }
}

pub(super) async fn serve(
    config: &Path,
    cluster_name: Option<String>,
    cold_start: bool,
) -> Outcome<()> {
    let files = Files::new(config)?;
    let (prepared, own) = files.prepare()?;
    let input = &prepared.input.value;
    let bucket = files::storage(&input.template, &prepared.backend).await?;
    let resources = measure::resources(&input.template.execution, own.limits)?;
    let list = members::load(&bucket).await?.map(|(list, _)| list);
    let identity = match (Identity::read(&files.key)?, &list) {
        (Some(identity), _) => identity,
        (None, None) => {
            let identity = Identity::new()?;
            identity.write(&files.key)?;
            identity
        }
        (None, Some(_)) => {
            return Err(Failure(format!(
                "The database already has machines and this one has no key at {}. Restore the \
                 key, or move the configuration away and use the lines that nabedra database \
                 invite prints on a machine of the database.",
                files.key.display()
            )));
        }
    };
    let _lock = lock(&files.key)?;
    let taken = |error: std::io::Error| {
        Failure(format!(
            "Cannot listen on {} ({error}). Another program may use the port.",
            input.bind
        ))
    };
    let listener = TcpListener::bind(&input.bind).await.map_err(taken)?;
    let bound = listener.local_addr().map_err(taken)?;
    let socket = UdpSocket::bind(bound).await.map_err(taken)?;
    let address = match input.address {
        Some(address) => address,
        None if !bound.ip().is_unspecified() => bound,
        None => {
            // The way to another machine says it best.
            let other = list
                .iter()
                .flat_map(|list| &list.machines)
                .find(|machine| machine.id != identity.id);
            SocketAddr::new(directory::own_ip(other.map(|m| m.address))?, bound.port())
        }
    };
    let me = Machine::new(identity.id, &identity.public, address, resources);
    let list = enlist(&bucket, input.cluster_id, list, me).await?;
    let name = cluster_name
        .or_else(|| input.cluster_name.clone())
        .unwrap_or_else(|| "Nabedra".into());
    let clients = crate::runtime::retained_tls(own.clients.as_ref())
        .map_err(|_| Failure::new("The certificate in tls is not usable."))?
        .map(|config| config.get_inner());
    let secure = clients.is_some();

    let directory = Directory::new(identity, bucket, socket, list).await;
    let door = Door::new(&directory.identity, clients, Some(directory.clone()))?;
    let rooms = door.rooms.clone();
    let machine_room = rooms.open(Service::Machine);
    let auth = &prepared.auth;
    let host = Arc::new(Host {
        directory: directory.clone(),
        name,
        config: files::shared(&prepared.input.bytes)?,
        auth: json!({
            "admin_token": auth.admin_token,
            "data_token": auth.data_token,
            "enrollment_token": auth.enrollment_token,
        }),
        worker: Arc::default(),
        wish: watch::Sender::new(Wish::Run),
        left: watch::Sender::new(None),
        joining: tokio::sync::Semaphore::new(4),
    });
    let door = door.open(listener);
    let (close, closed) = watch::channel(false);
    let questions = task::spawn(network::serve_streams(
        machine_room,
        host::router(host.clone()),
        64,
        async move {
            let mut closed = closed;
            let _ = closed.wait_for(|closed| *closed).await;
        },
    ));
    let signals = host.clone();
    let signals = task::spawn(async move {
        crate::runtime::shutdown_signal().await;
        signals.wish.send_replace(Wish::Stop);
    });
    // Programs on this machine use this URL; the port is the one others use too.
    let local: IpAddr = match bound.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => std::net::Ipv4Addr::LOCALHOST.into(),
        IpAddr::V6(ip) if ip.is_unspecified() => std::net::Ipv6Addr::LOCALHOST.into(),
        ip => ip,
    };
    let url = format!(
        "http{}://{}",
        if secure && !local.is_loopback() {
            "s"
        } else {
            ""
        },
        SocketAddr::new(local, bound.port())
    );
    let running = Running {
        config: files.config.clone(),
        host: host.clone(),
        rooms,
        resources,
        endpoint: directory::endpoint(address),
        url,
        announced: AtomicBool::new(false),
    };
    let result = tokio::select! {
        () = async {
            directory.follow().await;
            if *host.wish.borrow() == Wish::Leave {
                std::future::pending::<()>().await;
            }
        } => {
            // The others refuse this machine already, so there is nothing to hand over.
            Err(Failure::new(TAKEN_OUT))
        }
        result = running.run(cold_start) => result,
    };
    if *host.wish.borrow() == Wish::Leave {
        let left = match &result {
            Ok(()) => Ok(()),
            Err(Failure(reason)) => Err(reason.clone()),
        };
        host.left.send_replace(Some(left));
    }
    close.send_replace(true);
    let _ = time::timeout(Duration::from_secs(5), questions).await;
    door.abort();
    signals.abort();
    result
}

/// Makes the list say what is true of this machine now. A database without a list gets one.
async fn enlist(
    bucket: &Storage<RuntimeStore>,
    database: Uuid,
    list: Option<Members>,
    me: Machine,
) -> Outcome<Members> {
    let list = match list {
        Some(list) => list,
        None => members::create(bucket, Members::new(database, me.clone())).await?,
    };
    if list.database != database {
        return Err(Failure::new(
            "The bucket holds another database than the configuration says.",
        ));
    }
    let Some(known) = list.machine(me.id) else {
        return Err(Failure::new(TAKEN_OUT));
    };
    if known.same(&me) {
        return Ok(list);
    }
    members::change(bucket, time::now() + Duration::from_secs(20), |list| {
        let Some(known) = list.machine(me.id) else {
            return Err(Failure::new(TAKEN_OUT));
        };
        let mut me = me.clone();
        me.joined_at_ms = known.joined_at_ms;
        list.put(me)
    })
    .await
}

struct Running {
    config: PathBuf,
    host: Arc<Host>,
    rooms: Arc<Rooms>,
    resources: WorkerResources,
    endpoint: String,
    url: String,
    announced: AtomicBool,
}

/// A run of the cluster that is over, and the workers that did not say so themselves.
struct Over {
    run: Uuid,
    gone: Vec<(Uuid, Uuid)>,
}

enum End {
    /// The API and the worker have stopped as asked.
    Finished,
    Again(&'static str),
}

/// Returns after this process did not run for a while.
async fn frozen() {
    let step = Duration::from_secs(1);
    loop {
        let (began, wall) = (time::now(), time::wall_now());
        time::sleep(step).await;
        let slept = time::wall_now().duration_since(wall).unwrap_or_default();
        if slept.max(time::elapsed(began)) >= FROZEN {
            return;
        }
    }
}

impl Running {
    async fn run(&self, cold_start: bool) -> Outcome<()> {
        let mut cold_start = cold_start;
        loop {
            let over = tokio::select! {
                () = self.unwished() => break,
                over = self.previous_run(cold_start) => over,
            };
            match Box::pin(self.round(over)).await? {
                End::Finished => break,
                End::Again(why) => {
                    eprintln!("nabedra: this machine starts its API and worker again: {why}");
                    // Somebody asked for a new run once.
                    cold_start = false;
                    tokio::select! {
                        () = self.unwished() => break,
                        () = time::sleep(AGAIN) => {}
                    }
                }
            }
        }
        if *self.host.wish.borrow() == Wish::Leave {
            let directory = &self.host.directory;
            let me = directory.identity.id;
            let end = time::now() + Duration::from_secs(20);
            members::change(&directory.storage, end, |list| {
                list.machines.retain(|machine| machine.id != me);
                Ok(())
            })
            .await?;
            directory.say_goodbye().await;
        }
        Ok(())
    }

    async fn unwished(&self) {
        let _ = self
            .host
            .wish
            .subscribe()
            .wait_for(|wish| *wish != Wish::Run)
            .await;
    }

    async fn control(&self) -> Result<Option<Control>, StorageError> {
        let end = time::now() + Duration::from_secs(10);
        match self.host.directory.storage.load_control(end).await {
            Ok(loaded) => Ok(Some(loaded.root().clone())),
            Err(StorageError::NotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The last run, if it is over. Accepted work waits in the memory of the workers, so a new
    /// run may begin only when none of them runs any more. A worker is over when its machine says
    /// so, when its machine is no longer on the list, or when it was this machine's, whose key
    /// this process has locked. Silence proves nothing, so then this machine waits.
    async fn previous_run(&self, cold_start: bool) -> Option<Over> {
        let directory = &self.host.directory;
        let mut said = false;
        loop {
            let read = async {
                let Some(root) = self.control().await? else {
                    return Ok(None);
                };
                let catalog = directory.storage.load_table_namespace().await?;
                Ok::<_, StorageError>(Some((root, catalog.fence().run_id)))
            };
            let (root, run) = match read.await {
                Ok(Some(read)) => read,
                // The API makes the records of a new database, and finishes making them.
                Ok(None) | Err(StorageError::NotFound) => return None,
                Err(error) => {
                    if !said {
                        said = true;
                        eprintln!("nabedra: cannot read the bucket ({error}); trying again");
                    }
                    time::sleep(AGAIN).await;
                    continue;
                }
            };
            let begun = root.scheduler.scheduler_term > 0
                && root.nodes.iter().any(|node| {
                    node.registration == Registration::Verified
                        || !node.retired_incarnations.is_empty()
                });
            if !begun {
                return None;
            }
            let mut silent = Vec::new();
            let mut gone = Vec::new();
            for node in root.nodes.iter().filter(|node| {
                node.registration == Registration::Verified
                    && matches!(node.state, NodeState::Ready | NodeState::Draining)
            }) {
                let Some(incarnation) = node.incarnation else {
                    continue;
                };
                if node.node_id == directory.identity.id {
                    // `round` says so in any case.
                    continue;
                }
                match worker_there(directory, node.node_id).await {
                    There::Runs(Some(runs)) if runs == incarnation => return None,
                    There::Runs(_) | There::NotAMachine => gone.push((node.node_id, incarnation)),
                    There::Silent => silent.push(node.node_id),
                }
            }
            if silent.is_empty() || cold_start {
                return Some(Over { run, gone });
            }
            if !said {
                said = true;
                let names: Vec<_> = silent.iter().map(Uuid::to_string).collect();
                eprintln!(
                    "nabedra: waiting for {}. They had work of the database and do not answer, so \
                     nobody knows whether they still do it. Start them. If they are gone for good, \
                     take each out with: nabedra database leave --machine ID",
                    names.join(", ")
                );
            }
            time::sleep(AGAIN).await;
        }
    }

    /// Runs the API and the worker until the machine is to stop or needs both anew.
    async fn round(&self, over: Option<Over>) -> Outcome<End> {
        let (mut control, channel) = UnixStream::pair()
            .map_err(|error| Failure(format!("Cannot start the API: {error}.")))?;
        let (stop_worker, stop) = watch::channel(false);
        let seat = Seat {
            directory: self.host.directory.clone(),
            rooms: self.rooms.clone(),
            endpoint: self.endpoint.clone(),
            resources: self.resources,
            worker: self.host.worker.clone(),
            reader: Arc::default(),
            stop,
        };
        let run = over.as_ref().map(|over| over.run);
        let mut api = Box::pin(run_machine_api(
            self.config.clone(),
            channel,
            run,
            seat.clone(),
        ));
        let started = tokio::select! {
            _ = &mut api => return Ok(End::Again("the API did not start")),
            started = self.start_api(&mut control) => started,
        };
        if let Err(why) = started {
            drop(control);
            let _ = api.await;
            return Ok(End::Again(why));
        }
        let mut worker = Box::pin(self.worker(seat, over));
        let mut stopped = None;
        let end = tokio::select! {
            _ = &mut api => {
                // The worker finishes what it has. The other machines have APIs for it.
                stop_worker.send_replace(true);
                worker.await;
                return Ok(End::Again("the API stopped"));
            }
            why = &mut worker => {
                stopped = Some(());
                End::Again(why)
            }
            () = self.finished() => End::Finished,
        };
        stop_worker.send_replace(true);
        // The API answers while the worker finishes, and says afterwards that it has.
        tokio::select! {
            () = async {
                if stopped.is_none() {
                    worker.await;
                }
                self.report_gone(Duration::from_secs(20)).await;
            } => {
                drop(control);
                let _ = api.await;
            }
            _ = &mut api => {}
        }
        Ok(end)
    }

    /// Returns when the machine is to stop, and has handed over its work if it is to leave.
    async fn finished(&self) {
        loop {
            self.unwished().await;
            if *self.host.wish.borrow() != Wish::Leave {
                return;
            }
            match self.hand_over().await {
                Ok(()) => return,
                Err(Failure(why)) => {
                    // It stays and works on.
                    self.host.wish.send_if_modified(|wish| {
                        let leave = *wish == Wish::Leave;
                        if leave {
                            *wish = Wish::Run;
                        }
                        leave
                    });
                    self.host.left.send_replace(Some(Err(why)));
                }
            }
        }
    }

    /// Runs the worker, again and again if it has to be, while other machines keep the accepted
    /// work. Returns why the whole machine has to begin again.
    async fn worker(&self, seat: Seat, over: Option<Over>) -> &'static str {
        for (node, incarnation) in over.into_iter().flat_map(|over| over.gone) {
            self.tell_gone(node, incarnation, Duration::from_secs(30))
                .await;
        }
        loop {
            // The worker can only come back when the cluster knows that the one before is over.
            self.report_gone(Duration::from_secs(30)).await;
            let (stop, stopping) = watch::channel(false);
            let mut worker = Box::pin(node::runtime::run_machine_worker(
                self.config.clone(),
                Seat {
                    stop: stopping,
                    ..seat.clone()
                },
            ));
            let why = tokio::select! {
                _ = &mut worker => None,
                why = self.lost() => Some(why),
                () = seat.stopped() => Some("it is to stop"),
            };
            if why.is_some() {
                stop.send_replace(true);
                let _ = worker.await;
            }
            *self.running() = None;
            let why = why.unwrap_or("the worker stopped");
            if *seat.stop.borrow() || !self.others_work().await {
                return why;
            }
            eprintln!("nabedra: this machine starts its worker again: {why}");
            tokio::select! {
                () = seat.stopped() => return why,
                () = time::sleep(AGAIN) => {}
            }
        }
    }

    fn running(&self) -> std::sync::MutexGuard<'_, Option<Uuid>> {
        self.host.worker.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn others_work(&self) -> bool {
        let me = self.host.directory.identity.id;
        match self.control().await {
            Ok(Some(root)) => root.nodes.iter().any(|node| {
                node.node_id != me
                    && node.state == NodeState::Ready
                    && node.registration == Registration::Verified
            }),
            Ok(None) => false,
            // Nothing works without the bucket, and starting everything again does not help.
            Err(_) => true,
        }
    }

    async fn start_api(&self, control: &mut UnixStream) -> Result<(), &'static str> {
        use crate::supervisor::{frame, send};
        const LOST: &str = "the API did not start";
        let init = json!({
            "version": 1, "type": "init", "name": self.host.name,
            "initial_policy": {"mode": "fixed", "desired": 1, "min_nodes": 1, "max_nodes": 1},
            "provisioning": "external", "bridge": null,
        });
        let soon = || time::now() + Duration::from_secs(5);
        send(control, &init, soon()).await.map_err(|_| LOST)?;
        loop {
            // The API ends by itself when it makes no progress.
            let message = frame(control, None).await.map_err(|_| LOST)?;
            let message: Value = serde_json::from_slice(&message).map_err(|_| LOST)?;
            match message["type"].as_str() {
                Some("prepared") => {
                    let activate = json!({"version": 1, "type": "activate"});
                    send(control, &activate, soon()).await.map_err(|_| LOST)?;
                }
                Some("ready") => break,
                Some("recovering") => {}
                Some("fatal") if message["code"] == "incompatible_cluster" => {
                    return Err(
                        "the database in the bucket was made with other settings or tokens than \
                         this machine has",
                    );
                }
                _ => return Err(LOST),
            }
        }
        if !self.announced.swap(true, Ordering::Relaxed) {
            println!(
                "{}",
                json!({"event": "nabedra.serve.launched", "bound_url": self.url})
            );
        }
        Ok(())
    }

    async fn tell_gone(&self, node: Uuid, incarnation: Uuid, within: Duration) {
        let gone = json!({"node_id": node, "incarnation": incarnation});
        tell_leader(&self.host.directory, "gone", gone, within).await;
    }

    /// Says that the worker the cluster counts on here has stopped, so nobody waits to notice it.
    async fn report_gone(&self, within: Duration) {
        let me = self.host.directory.identity.id;
        let running = *self.running();
        let Ok(Some(root)) = self.control().await else {
            return;
        };
        let over = root.nodes.iter().find(|node| {
            node.node_id == me && !matches!(node.state, NodeState::Lost | NodeState::Stopped)
        });
        if let Some(incarnation) = over.and_then(|node| node.incarnation)
            && running != Some(incarnation)
        {
            self.tell_gone(me, incarnation, within).await;
        }
    }

    /// Returns when the cluster no longer counts on the worker that runs here, for example after
    /// this machine was frozen.
    async fn lost(&self) -> &'static str {
        let me = self.host.directory.identity.id;
        let mut news = self.host.directory.news();
        loop {
            // Whoever writes it down needs a moment more than the news.
            let looks = tokio::select! {
                _ = news.changed() => 3,
                () = frozen() => 3,
                () = time::sleep(LOOK_ANYWAY) => 1,
            };
            for _ in 0..looks {
                time::sleep(LOOK).await;
                let running = *self.running();
                let (Some(running), Ok(Some(root))) = (running, self.control().await) else {
                    continue;
                };
                let lost = root.nodes.iter().any(|node| {
                    node.node_id == me
                        && node.incarnation == Some(running)
                        && matches!(node.state, NodeState::Lost | NodeState::Stopped)
                });
                if lost {
                    return "the others had not heard from it for too long";
                }
            }
        }
    }

    /// Gets this machine no more work, and its place as the coordinator to another one.
    async fn hand_over(&self) -> Outcome<()> {
        let directory = &self.host.directory;
        let me = directory.identity.id;
        let end = time::now() + Duration::from_secs(60);
        let drain = json!({ "node_id": me });
        if !tell_leader(directory, "drain", drain, Duration::from_secs(60)).await {
            return Err(Failure::new(
                "No other machine could take over the work within a minute, so this one stays. \
                 Look at nabedra database machines, and try again when another one answers.",
            ));
        }
        while time::now() < end {
            if let Ok(Some(root)) = self.control().await
                && root.scheduler.coordinator_node != Some(me)
            {
                break;
            }
            time::sleep(Duration::from_millis(250)).await;
        }
        // Others may still act on what they read just before.
        time::sleep(Duration::from_secs(2)).await;
        Ok(())
    }
}
