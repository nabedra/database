//! What a running machine knows about the others: the list from the bucket, and from SWIM who
//! answers. Every connection it makes to another machine goes through here.
use super::{
    Failure, Outcome,
    identity::{Identity, PublicKey, id_of},
    members::{self, Machine, Members},
    tls::{self, Expect, Service},
};
use crate::storage::{RuntimeStore, Storage};
use hyper::Uri;
use hyper_util::{
    client::legacy::connect::{Connected, Connection},
    rt::TokioIo,
};
use nabedra_rt::{ids, time};
use nabedra_swim::{Gossip, Liveness, Member, Sender};
use rustls::pki_types::ServerName;
use std::{
    future::Future,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, RwLock},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpStream, UdpSocket},
    sync::watch,
    time::Instant,
};
use tokio_rustls::{TlsConnector, client::TlsStream};
use uuid::Uuid;

/// Somebody without a place on the list can make this machine read it once in this time.
const READ_AGAIN: Duration = Duration::from_secs(1);
/// SWIM brings the news of a change. This is for a machine that SWIM does not reach.
const READ_ANYWAY: Duration = crate::cluster::leading::LOOK_ANYWAY;
const CONNECT: Duration = Duration::from_secs(3);
/// A machine that crashed closes no connection. One that has nothing to say for this long is
/// asked, and the connection ends when three questions, a second apart, get no answer.
const QUIET: Duration = Duration::from_secs(2);
const ASK_AGAIN: Duration = Duration::from_secs(1);
const ASK: u32 = 3;

pub(crate) struct Directory {
    pub(crate) identity: Identity,
    pub(crate) storage: Arc<Storage<RuntimeStore>>,
    gossip: Gossip,
    members: RwLock<Arc<Members>>,
    /// When the last read of the list began.
    read_at: tokio::sync::Mutex<Instant>,
    removed: watch::Sender<bool>,
}

impl Directory {
    /// `list` must have this machine on it.
    pub(crate) async fn new(
        identity: Identity,
        storage: Arc<Storage<RuntimeStore>>,
        socket: UdpSocket,
        list: Members,
    ) -> Arc<Self> {
        let gossip = Gossip::start(
            socket,
            Sender {
                database: list.database,
                id: identity.id,
                key: identity.key.clone(),
            },
        );
        let directory = Self {
            identity,
            storage,
            gossip,
            members: RwLock::new(Arc::new(list.clone())),
            read_at: tokio::sync::Mutex::new(time::now()),
            removed: watch::Sender::new(false),
        };
        directory.take(list).await;
        Arc::new(directory)
    }

    pub(crate) fn members(&self) -> Arc<Members> {
        self.members
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub(crate) async fn take(&self, list: Members) {
        let list = Arc::new(list);
        let members: Vec<_> = list
            .machines
            .iter()
            .filter_map(|machine| {
                Some(Member {
                    id: machine.id,
                    key: machine.key()?,
                    addr: machine.address,
                })
            })
            .collect();
        {
            let mut current = self
                .members
                .write()
                .unwrap_or_else(|error| error.into_inner());
            if list.revision < current.revision {
                return;
            }
            *current = list.clone();
        }
        self.gossip.members(list.revision, &members).await;
        if list.machine(self.identity.id).is_none() {
            self.removed.send_replace(true);
        }
    }

    /// Reads the list again, unless another caller did since this call began.
    async fn refresh(&self) {
        let asked = time::now();
        let mut read_at = self.read_at.lock().await;
        if *read_at >= asked {
            return;
        }
        time::sleep_until(*read_at + READ_AGAIN).await;
        *read_at = time::now();
        if let Ok(Some((list, _))) = members::load(&self.storage).await {
            self.take(list).await;
        }
    }

    /// Keeps the list as new as the bucket's. Returns when this machine is no longer on it.
    pub(crate) async fn follow(&self) {
        let mut removed = self.removed.subscribe();
        loop {
            tokio::select! {
                _ = removed.wait_for(|removed| *removed) => return,
                () = self.gossip.outdated() => {}
                () = time::sleep(READ_ANYWAY) => {}
            }
            self.refresh().await;
        }
    }

    /// Whether the key belongs to a machine of the database. A key this machine has not seen may
    /// be of one that has just joined.
    pub(super) async fn knows(&self, key: &PublicKey) -> bool {
        let id = id_of(key);
        if self.members().machine(id).is_none() {
            self.refresh().await;
        }
        self.members().machine(id).is_some()
    }

    /// The machine as the bucket has it, for a decision that a stale list could get wrong.
    pub(super) async fn look_up(&self, id: Uuid) -> Outcome<Option<Machine>> {
        if let Some(machine) = self.members().machine(id) {
            return Ok(Some(machine.clone()));
        }
        let (list, _) = members::load(&self.storage)
            .await?
            .ok_or_else(|| Failure::new("The bucket has no list of machines."))?;
        let machine = list.machine(id).cloned();
        self.take(list).await;
        Ok(machine)
    }

    /// Whether `id` gets offered work. A wrong answer costs time and nothing else.
    pub(crate) fn answers(&self, id: Uuid) -> bool {
        self.gossip.answers(id)
    }

    pub(crate) fn liveness(&self, id: Uuid) -> Option<Liveness> {
        self.gossip.liveness(id)
    }

    /// Changes whenever SWIM holds something else for a machine than before, this one included.
    pub(crate) fn news(&self) -> watch::Receiver<u64> {
        self.gossip.news()
    }

    /// Whether at least half of the machines answer, this one included.
    pub(crate) fn hears_half(&self) -> bool {
        let list = self.members();
        let hears = list.machines.iter().filter(|m| self.answers(m.id)).count();
        2 * hears >= list.machines.len()
    }

    pub(super) async fn say_goodbye(&self) {
        self.gossip.leave().await;
    }

    /// Where the APIs of the database answer: this machine first, then the others that answer, in
    /// any order.
    pub(crate) fn api_urls(&self) -> Vec<String> {
        let list = self.members();
        let mut others: Vec<_> = list
            .machines
            .iter()
            .filter(|m| m.id != self.identity.id && self.answers(m.id))
            .map(|m| (ids::random_u64(), endpoint(m.address)))
            .collect();
        others.sort_unstable();
        list.machine(self.identity.id)
            .map(|me| endpoint(me.address))
            .into_iter()
            .chain(others.into_iter().map(|(_, url)| url))
            .collect()
    }

    async fn connect(&self, service: Service, to: SocketAddr) -> io::Result<TlsStream<TcpStream>> {
        let key = |list: &Members| {
            list.machines
                .iter()
                .find(|machine| machine.address == to)
                .and_then(Machine::key)
        };
        let known = key(&self.members());
        let known = match known {
            Some(known) => known,
            None => {
                self.refresh().await;
                key(&self.members()).ok_or_else(|| {
                    io::Error::other("no machine of the database has this address")
                })?
            }
        };
        connect(&self.identity, service, Expect::Key(known), to).await
    }
}

/// How the cluster records call a machine.
pub(crate) fn endpoint(address: SocketAddr) -> String {
    format!("https://{address}")
}

pub(super) async fn connect(
    identity: &Identity,
    service: Service,
    expect: Expect,
    to: SocketAddr,
) -> io::Result<TlsStream<TcpStream>> {
    let config = tls::client(identity, service, expect).map_err(io::Error::other)?;
    time::timeout(CONNECT, async {
        let stream = TcpStream::connect(to).await?;
        stream.set_nodelay(true)?;
        notice_a_crash(&stream)?;
        TlsConnector::from(Arc::new(config))
            .connect(ServerName::IpAddress(to.ip().into()), stream)
            .await
    })
    .await
    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
}

fn notice_a_crash(stream: &TcpStream) -> io::Result<()> {
    let socket = socket2::SockRef::from(stream);
    socket.set_tcp_keepalive(
        &socket2::TcpKeepalive::new()
            .with_time(QUIET)
            .with_interval(ASK_AGAIN)
            .with_retries(ASK),
    )?;
    // Bytes on their way that nobody confirms stop the questions, so they have a limit too.
    #[cfg(target_os = "linux")]
    socket.set_tcp_user_timeout(Some(QUIET + ASK_AGAIN * ASK))?;
    Ok(())
}

/// The connections of an HTTP client to one kind of server on the other machines.
#[derive(Clone)]
pub(crate) struct Connector {
    pub(crate) directory: Arc<Directory>,
    pub(crate) service: Service,
}

impl tower_service::Service<Uri> for Connector {
    type Response = TokioIo<Line>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let Self { directory, service } = self.clone();
        Box::pin(async move {
            let to = uri
                .authority()
                .and_then(|authority| authority.as_str().parse().ok())
                .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
            let stream = directory.connect(service, to).await?;
            Ok(TokioIo::new(Line(stream)))
        })
    }
}

pub(crate) struct Line(TlsStream<TcpStream>);

impl Connection for Line {
    fn connected(&self) -> Connected {
        Connected::new()
    }
}

impl AsyncRead for Line {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buffer)
    }
}

impl AsyncWrite for Line {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// The address other machines reach this one at, when nobody said it: the one this machine uses
/// to talk to `toward`, or to the internet.
pub(super) fn own_ip(toward: Option<SocketAddr>) -> Outcome<std::net::IpAddr> {
    // Connecting a UDP socket sends nothing. The address is one reserved for documentation.
    let toward = toward.unwrap_or_else(|| SocketAddr::from(([192, 0, 2, 1], 9)));
    let any: SocketAddr = if toward.is_ipv4() {
        ([0, 0, 0, 0], 0).into()
    } else {
        (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
    };
    std::net::UdpSocket::bind(any)
        .and_then(|socket| {
            socket.connect(toward)?;
            socket.local_addr()
        })
        .map(|address| address.ip())
        .or_else(|error| {
            // A machine without a network can still be a database of its own.
            if toward.ip() == std::net::Ipv4Addr::new(192, 0, 2, 1) {
                Ok(std::net::Ipv4Addr::LOCALHOST.into())
            } else {
                Err(error)
            }
        })
        .map_err(|error| {
            Failure(format!(
                "Cannot find the address of this machine ({error}). Say it with --address."
            ))
        })
}
