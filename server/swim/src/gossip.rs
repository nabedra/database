use crate::{Config, Input, Liveness, MAX_PACKET, Output, Swim, wire};
use nabedra_rt::{ids, task, time};
use ring::signature::Ed25519KeyPair;
use std::{
    collections::BTreeMap,
    net::{Ipv6Addr, SocketAddr},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::{
    net::UdpSocket,
    sync::{Notify, watch},
};
use uuid::Uuid;

/// A machine on the list in the bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Member {
    pub id: Uuid,
    pub key: [u8; 32],
    pub addr: SocketAddr,
}

/// This machine, as the others know it.
pub struct Sender {
    pub database: Uuid,
    pub id: Uuid,
    pub key: Arc<Ed25519KeyPair>,
}

/// The gossip of one machine. It stops when the last clone is dropped.
#[derive(Clone)]
pub struct Gossip(Arc<Inner>);

struct Inner {
    shared: Arc<Shared>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Shared {
    sender: Sender,
    socket: UdpSocket,
    start: time::Instant,
    state: Mutex<State>,
    wake: Notify,
    refresh: Notify,
    news: watch::Sender<u64>,
}

struct State {
    swim: Swim,
    keys: BTreeMap<Uuid, [u8; 32]>,
}

impl Gossip {
    pub fn start(socket: UdpSocket, sender: Sender) -> Self {
        let swim = Swim::new(Config::default(), sender.id, ids::random_u64());
        let shared = Arc::new(Shared {
            sender,
            socket,
            start: time::now(),
            state: Mutex::new(State {
                swim,
                keys: BTreeMap::new(),
            }),
            wake: Notify::new(),
            refresh: Notify::new(),
            news: watch::Sender::new(0),
        });
        let task = task::spawn(run(shared.clone()));
        Self(Arc::new(Inner { shared, task }))
    }

    /// Takes the list of members as it stands in the bucket.
    pub async fn members(&self, revision: u64, members: &[Member]) {
        let shared = &self.0.shared;
        let out = {
            let mut state = shared.state();
            state.keys = members.iter().map(|m| (m.id, m.key)).collect();
            state.swim.step(
                shared.now(),
                Input::Members {
                    revision,
                    members: members.iter().map(|m| (m.id, m.addr)).collect(),
                },
            )
        };
        shared.emit(out).await;
        shared.wake.notify_one();
    }

    /// Whether to offer work to `id`. A suspect still gets work: most of them answer again.
    pub fn answers(&self, id: Uuid) -> bool {
        matches!(
            self.0.shared.state().swim.liveness(id),
            Some(Liveness::Alive | Liveness::Suspect)
        )
    }

    pub fn liveness(&self, id: Uuid) -> Option<Liveness> {
        self.0.shared.state().swim.liveness(id)
    }

    /// Counts the changes in what this machine holds for the others, and in what they held for it: it
    /// learns that it was dead for them.
    pub fn news(&self) -> watch::Receiver<u64> {
        self.0.shared.news.subscribe()
    }

    /// Returns when another machine has a newer list than the one given to [`Self::members`], or
    /// is not on it.
    pub async fn outdated(&self) {
        self.0.shared.refresh.notified().await;
    }

    /// Tells the others that this machine leaves.
    pub async fn leave(&self) {
        let shared = &self.0.shared;
        let out = shared.state().swim.step(shared.now(), Input::Leave);
        shared.emit(out).await;
    }
}

impl Shared {
    fn now(&self) -> u64 {
        time::elapsed(self.start).as_millis() as u64
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    async fn emit(&self, out: Vec<Output>) {
        for output in out {
            match output {
                Output::Send { to, message } => {
                    let packet = wire::encode(
                        self.sender.database,
                        &self.sender.key,
                        time::unix_ms(),
                        &message,
                    );
                    // A packet that cannot leave is a lost packet.
                    let _ = self.socket.send_to(&packet, to).await;
                }
                Output::Refresh => self.refresh.notify_one(),
                Output::Changed(_) => self.news.send_modify(|count| *count += 1),
            }
        }
    }
}

/// An unsigned question any machine answers, with an answer that is no question and no larger, so
/// it cannot be used to flood somebody.
const QUESTION: &[u8; 16] = b"nabedra swim ask";
const ANSWER: &[u8; 16] = b"nabedra swim yes";

/// What to send back if `packet` asks whether packets arrive here.
pub fn answer(packet: &[u8]) -> Option<[u8; 32]> {
    let nonce: &[u8; 16] = packet.strip_prefix(QUESTION)?.try_into().ok()?;
    let mut answer = [0; 32];
    answer[..16].copy_from_slice(ANSWER);
    answer[16..].copy_from_slice(nonce);
    Some(answer)
}

/// Whether packets reach the machine at `to` and its answers come back.
pub async fn reaches(to: SocketAddr, within: Duration) -> bool {
    let any: SocketAddr = if to.is_ipv4() {
        ([0, 0, 0, 0], 0).into()
    } else {
        (Ipv6Addr::UNSPECIFIED, 0).into()
    };
    let nonce = ids::uuid_v4().into_bytes();
    let ask = async {
        let socket = UdpSocket::bind(any).await.ok()?;
        socket.connect(to).await.ok()?;
        let mut packet = [0; 64];
        loop {
            let _ = socket.send(&[*QUESTION, nonce].concat()).await;
            let answered = time::timeout(Duration::from_millis(200), async {
                while let Ok(length) = socket.recv(&mut packet).await {
                    if packet[..length] == [*ANSWER, nonce].concat() {
                        return true;
                    }
                }
                false
            });
            match answered.await {
                Ok(true) => return Some(()),
                // The port is closed; it may still open.
                Ok(false) => time::sleep(Duration::from_millis(200)).await,
                Err(_) => {}
            }
        }
    };
    matches!(time::timeout(within, ask).await, Ok(Some(())))
}

async fn run(shared: Arc<Shared>) {
    let mut packet = [0; MAX_PACKET + 1];
    loop {
        let due = shared.start + Duration::from_millis(shared.state().swim.due());
        let input = tokio::select! {
            received = shared.socket.recv_from(&mut packet) => {
                let Ok((length, from)) = received else {
                    // Linux reports the unreachable port of an earlier packet here.
                    continue;
                };
                let packet = &packet[..length];
                if let Some(answer) = answer(packet) {
                    let _ = shared.socket.send_to(&answer, from).await;
                    continue;
                }
                let message = {
                    let state = shared.state();
                    if wire::sender(packet).is_some_and(|id| !state.keys.contains_key(&id)) {
                        shared.refresh.notify_one();
                        continue;
                    }
                    wire::decode(
                        shared.sender.database,
                        time::unix_ms(),
                        packet,
                        &state.keys,
                    )
                };
                match message {
                    Some(message) => Input::Receive(message),
                    None => continue,
                }
            }
            () = time::sleep_until(due) => Input::Tick,
            () = shared.wake.notified() => continue,
        };
        let (out, refuted) = {
            let mut state = shared.state();
            let before = state.swim.me();
            let out = state.swim.step(shared.now(), input);
            (out, state.swim.me() != before)
        };
        if refuted {
            shared.news.send_modify(|count| *count += 1);
        }
        shared.emit(out).await;
    }
}
