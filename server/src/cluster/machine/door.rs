//! The one port of a machine. The first bytes of a connection say what it is: TLS between
//! machines, TLS of a client if the database has a certificate, or plain HTTP, which is only for
//! programs on the same machine. Each goes to the server it is for, through memory.
use super::{
    directory::Directory,
    identity::{Identity, PublicKey, id_of},
    tls::{self, Service},
};
use crate::cluster::machine::{Failure, Outcome};
use nabedra_rt::{task, time};
use rustls::ServerConfig;
use std::{
    future::pending,
    io,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc},
    task::JoinHandle,
};
use tokio_rustls::{LazyConfigAcceptor, server::TlsStream};
use uuid::Uuid;

/// Connections that did not say yet what they are.
const ENTERING: usize = 256;
const HANDSHAKE: Duration = Duration::from_secs(5);
const TLS_HANDSHAKE: u8 = 0x16;

/// The machine on the other side of a connection. TLS proved that it has the key.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Peer {
    pub(crate) id: Uuid,
    pub(crate) key: PublicKey,
    /// Whether the key was on the list when it came in.
    pub(crate) listed: bool,
}

pub(crate) struct Stream {
    io: Io,
    peer: Option<Peer>,
}

enum Io {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl Stream {
    pub(crate) fn peer(&self) -> Option<Peer> {
        self.peer
    }
}

/// The connections for one server.
pub(crate) struct Streams(tokio::sync::Mutex<mpsc::Receiver<Stream>>);

impl Streams {
    pub(crate) async fn next(&self) -> Stream {
        match self.0.lock().await.recv().await {
            Some(stream) => stream,
            None => pending().await,
        }
    }
}

/// Where the door sends connections now. A server that starts takes the place of the one before.
#[derive(Default)]
pub(crate) struct Rooms([Mutex<Option<mpsc::Sender<Stream>>>; Service::ALL.len()]);

impl Rooms {
    pub(crate) fn open(&self, service: Service) -> Streams {
        let (sender, receiver) = mpsc::channel(64);
        *self.room(service) = Some(sender);
        Streams(tokio::sync::Mutex::new(receiver))
    }

    fn room(&self, service: Service) -> std::sync::MutexGuard<'_, Option<mpsc::Sender<Stream>>> {
        self.0[service as usize]
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn enter(&self, service: Service, stream: Stream) {
        let sender = self.room(service).clone();
        if let Some(sender) = sender {
            // A server with a full queue closes connections as a full listener does.
            let _ = sender.try_send(stream);
        }
    }
}

pub(crate) struct Door {
    machines: Arc<ServerConfig>,
    clients: Option<Arc<ServerConfig>>,
    pub(crate) rooms: Arc<Rooms>,
    /// Without it, as on a machine that is joining, only questions about the machine are heard.
    directory: Option<Arc<Directory>>,
}

impl Door {
    pub(crate) fn new(
        identity: &Identity,
        clients: Option<Arc<ServerConfig>>,
        directory: Option<Arc<Directory>>,
    ) -> Outcome<Self> {
        let machines = tls::server(identity)
            .map_err(|error| Failure(format!("Cannot use the key of this machine: {error}.")))?;
        Ok(Self {
            machines: Arc::new(machines),
            clients,
            rooms: Arc::default(),
            directory,
        })
    }

    /// Lets connections in until the handle is aborted.
    pub(crate) fn open(self, listener: TcpListener) -> JoinHandle<()> {
        let door = Arc::new(self);
        task::spawn(async move {
            let entering = Arc::new(Semaphore::new(ENTERING));
            loop {
                let Ok(permit) = entering.clone().acquire_owned().await else {
                    return;
                };
                match listener.accept().await {
                    Ok((stream, from)) => {
                        let door = door.clone();
                        task::spawn(async move {
                            let _ = time::timeout(HANDSHAKE, door.enter(stream, from)).await;
                            drop(permit);
                        });
                    }
                    // No file descriptors left, for example.
                    Err(_) => time::sleep(Duration::from_millis(100)).await,
                }
            }
        })
    }

    async fn enter(&self, stream: TcpStream, from: SocketAddr) -> io::Result<()> {
        // TLS flights and later exchanges must not wait on Nagle's algorithm.
        let _ = stream.set_nodelay(true);
        let mut first = [0];
        if stream.peek(&mut first).await? == 0 {
            return Ok(());
        }
        if first[0] != TLS_HANDSHAKE {
            return self.plain(stream, from).await;
        }
        let start = LazyConfigAcceptor::new(rustls::server::Acceptor::default(), stream).await?;
        let machine = start.client_hello().alpn().is_some_and(|mut offered| {
            offered.any(|name| Service::ALL.iter().any(|s| s.protocol() == name))
        });
        if !machine {
            if let Some(clients) = &self.clients {
                let stream = start.into_stream(clients.clone()).await?;
                self.rooms.enter(
                    Service::Api,
                    Stream {
                        io: Io::Tls(Box::new(stream)),
                        peer: None,
                    },
                );
            }
            return Ok(());
        }
        let stream = start.into_stream(self.machines.clone()).await?;
        let (_, session) = stream.get_ref();
        let service = Service::ALL
            .into_iter()
            .find(|service| session.alpn_protocol() == Some(service.protocol()));
        let key = session
            .peer_certificates()
            .and_then(|chain| tls::key_of(chain.first()?));
        let (Some(service), Some(key)) = (service, key) else {
            return Ok(());
        };
        let listed = match &self.directory {
            Some(directory) => directory.knows(&key).await,
            None => false,
        };
        if listed || service == Service::Machine {
            self.rooms.enter(
                service,
                Stream {
                    io: Io::Tls(Box::new(stream)),
                    peer: Some(Peer {
                        id: id_of(&key),
                        key,
                        listed,
                    }),
                },
            );
        }
        Ok(())
    }

    async fn plain(&self, mut stream: TcpStream, from: SocketAddr) -> io::Result<()> {
        if from.ip().to_canonical().is_loopback() {
            self.rooms.enter(
                Service::Api,
                Stream {
                    io: Io::Plain(stream),
                    peer: None,
                },
            );
            return Ok(());
        }
        let body = r#"{"request_id":null,"error":{"code":"unauthorized","message":"this machine answers requests from other machines only through TLS: set tls in its configuration, or send the request on the machine itself","outcome":"not_applied"}}"#;
        let answer = format!(
            "HTTP/1.1 403 Forbidden\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\
             connection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(answer.as_bytes()).await?;
        stream.shutdown().await?;
        // Closing with unread bytes would reset the connection before the answer arrives.
        let mut rest = [0; 1_024];
        while tokio::io::AsyncReadExt::read(&mut stream, &mut rest).await? > 0 {}
        Ok(())
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut self.io {
            Io::Plain(io) => Pin::new(io).poll_read(cx, buffer),
            Io::Tls(io) => Pin::new(io).poll_read(cx, buffer),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut self.io {
            Io::Plain(io) => Pin::new(io).poll_write(cx, bytes),
            Io::Tls(io) => Pin::new(io).poll_write(cx, bytes),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.io {
            Io::Plain(io) => Pin::new(io).poll_flush(cx),
            Io::Tls(io) => Pin::new(io).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.io {
            Io::Plain(io) => Pin::new(io).poll_shutdown(cx),
            Io::Tls(io) => Pin::new(io).poll_shutdown(cx),
        }
    }
}
