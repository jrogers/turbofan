//! Runs a [`Node`] on tokio: TCP for peers, clients and operators, TLS over it if configured
//! ([`crate::tls`]), and the log, meta and snapshots on disk.
//!
//! One task owns the node and does everything in order. Connection tasks only frame bytes and
//! check handshakes, and hand frames to it over a channel. It carries out the node's outputs
//! by the node's rule, without waiting on the disk: a blocking thread writes a batch, reads back
//! the log records the node asks for, and syncs, while the node goes on with its inputs, and
//! then the task tells the node and sends what waited for it. The batches taken meanwhile are
//! written together, with one sync, which is the group commit.
//!
//! Peer connections go one way: each node dials every other to send to it, and reads what
//! arrives on the connections dialled to it. It dials the members, as they change, and the
//! peers in its configuration: for a node joining a cluster, the way to the leader before it
//! knows the members. A frame that can't be sent (the peer is down or
//! slow) is dropped, and Raft sends it again.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::File;
use std::io;
use std::net::SocketAddr;
use std::panic::RefUnwindSafe;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinHandle, JoinSet};

use crate::codec::{self, MAGIC, MAX_FRAME_BYTES};
pub use crate::log::Fsync;
use crate::log::Log;
use crate::meta::MetaFile;
use crate::metrics;
use crate::node::{self, ConnId, Node, Service};
use crate::pipeline::{self, Pipeline};
use crate::raft::{Election, Entries, Frame, MAX_READ_BYTES, Member, NodeId, Persist, Role, SnapshotRead};
use crate::tls::{self, NodeTls};
use crate::{snapshot, wire};

/// Inputs waiting for the node, from clients and from the rest: past this, connections wait to
/// hand theirs over.
const MAX_QUEUED_INPUTS: usize = 4096;
/// Inputs taken into one batch before persisting it, a connection's counted by its frames. What
/// arrives meanwhile, a follower's acks among them, waits for the batch, so a smaller one is
/// sooner sent and committed: on c9gd at 256, not 1024, writes over the network did 17-24% more
/// at a lower p50, for a little more CPU a message on one machine, where the nodes share it.
const MAX_BATCH_INPUTS: usize = 256;
/// The most frames a connection hands the node at once: those it has read whole, together.
const MAX_FRAMES_AN_INPUT: usize = 256;
/// Frames waiting to go to one peer, or sends of them to one connection, each up to a frame's
/// limit of bytes ([`by_connection`]). Past this a peer's are dropped (Raft resends) and a client
/// too slow to read is disconnected.
const MAX_QUEUED_FRAMES: usize = 4096;
/// How long to wait before dialling a peer again, doubled each time it fails, up to
/// [`MAX_REDIAL`], and back to this once it's connected.
const REDIAL: Duration = Duration::from_millis(100);
/// The longest wait before dialling an unreachable peer again.
const MAX_REDIAL: Duration = Duration::from_secs(1);
/// The buffer frames to a peer are written through: acks and heartbeats, tens of bytes, gather
/// in it, a thousand to a write; an append bigger than it goes straight to the connection.
const PEER_WRITE_BUFFER_BYTES: usize = 64 * 1024;
/// How long to wait to accept again after accepting failed.
const ACCEPT_RETRY: Duration = Duration::from_millis(50);
/// How long a node that has stopped waits, for what it sent last to go out.
const STOP_GRACE: Duration = Duration::from_millis(200);
/// How often the node's gauges are published.
const METRICS_EVERY: Duration = Duration::from_secs(1);
/// How long a new connection has to say hello.
const HELLO_TIMEOUT: Duration = Duration::from_secs(5);
/// Client connections kept at once: one a session, and there are at most [`node::MAX_SESSIONS`].
/// At the limit a listener accepts no more until one closes, so the file descriptors a node holds
/// are bounded (raise its `ulimit -n` to match).
const MAX_CLIENT_CONNECTIONS: usize = node::MAX_SESSIONS;
/// Peer or operator connections kept at once: a cluster has a few nodes and fewer operators.
/// Neither is timed out for being idle (a follower says nothing to another while a leader lasts,
/// and an operator waits on a snapshot), so keep strangers out with tokens or TLS.
const MAX_OTHER_CONNECTIONS: usize = 256;

/// Where a node keeps its state, and where it listens.
///
/// Non-exhaustive, so that a new setting isn't a breaking change: build it with `new`, then set
/// what differs.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Config {
    /// The node's own configuration.
    pub node: node::Config,
    /// Which service this cluster runs: a connection for another is refused.
    pub service_id: u32,
    /// The log, meta and snapshots.
    pub data_dir: PathBuf,
    /// Whether the log is synced: by default once a batch, before it's acknowledged. The term and
    /// vote, and snapshots, are synced regardless.
    pub log_fsync: Fsync,
    /// Peers' addresses, `host:port`, this node's included: it dials the others as well as the
    /// members, looking a host name up again each time it dials, so a node may move.
    pub peer_addrs: Vec<(NodeId, String)>,
    /// Where it listens for peers: with none, its own of `peer_addrs`, which must then be an IP
    /// address.
    pub peer_listen: Option<SocketAddr>,
    /// Where it listens for clients.
    pub client_listen: SocketAddr,
    /// Where it listens for operators. Without TLS on it, keep it on a private interface.
    pub admin_listen: SocketAddr,
    /// The token an operator's hello must carry, at most [`MAX_TOKEN_BYTES`]: a connection without
    /// it is refused. With none, any is taken.
    pub admin_token: Option<Vec<u8>>,
    /// The token every node's hello to a peer carries, and must, at most [`MAX_TOKEN_BYTES`]: the
    /// same on every node. With none, a node sends none and takes any peer.
    pub peer_token: Option<Vec<u8>>,
    /// TLS on all three listeners and to peers, or with no peer CA, on the admin listener only.
    /// With none, everything is plain TCP. Every node of the cluster must agree on TLS to peers
    /// and clients; the admin listener's is each node's own.
    pub tls: Option<NodeTls>,
    /// Whether the node runs on three threads of its own that never sleep, polling their sockets
    /// rather than waiting on them: the node on one, its peers' connections on another, and its
    /// clients' and operators' on the third. On Linux, a fifth off a request on its own, for three
    /// cores held whether busy or not (the guide's *Spinning* section). Off by default: the node
    /// runs on the caller's runtime.
    pub spin: bool,
    /// Called with each [`Fault`]: a refused or failed connection, a peer it can't reach. By
    /// default, nothing is.
    pub on_fault: OnFault,
}

impl Config {
    /// A node of `node`'s configuration, serving cluster `service_id`, with its state in
    /// `data_dir`, listening for peers on its own of `peer_addrs` (which it dials the others of),
    /// for clients on `client_listen` and for operators on `admin_listen`. Its log is synced once a
    /// batch, and it has no tokens and no TLS: set them after.
    #[must_use]
    pub fn new(
        node: node::Config,
        service_id: u32,
        data_dir: impl Into<PathBuf>,
        peer_addrs: Vec<(NodeId, SocketAddr)>,
        client_listen: SocketAddr,
        admin_listen: SocketAddr,
    ) -> Self {
        Self {
            node,
            service_id,
            data_dir: data_dir.into(),
            log_fsync: Fsync::default(),
            peer_addrs: peer_addrs.into_iter().map(|(id, addr)| (id, addr.to_string())).collect(),
            peer_listen: None,
            client_listen,
            admin_listen,
            admin_token: None,
            peer_token: None,
            tls: None,
            spin: false,
            on_fault: OnFault::default(),
        }
    }
}

/// Which listener a connection came in on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Listener {
    Peer,
    Client,
    Admin,
}

impl fmt::Display for Listener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Peer => "peer",
            Self::Client => "client",
            Self::Admin => "admin",
        })
    }
}

/// Something wrong with the node or the cluster that the node carries on through, for
/// [`Config::on_fault`]: what an operator may need to fix; and the elections it takes part in,
/// which say how often, and why, the cluster loses its leader. A client's or operator's connection that
/// fails or is refused isn't one, any more than a stranger's: a refused one is told why. What stops
/// the node isn't one either, but [`serve`]'s error.
#[derive(Debug)]
#[non_exhaustive]
pub enum Fault {
    /// Accepting on a listener failed (out of file descriptors, say): it tries again shortly.
    Accept { listener: Listener, error: io::Error },
    /// A connection to the peer listener failed before its hello was read: TLS failed, it closed,
    /// or it said nothing within five seconds.
    Handshake { from: SocketAddr, error: io::Error },
    /// A connection to the peer listener was refused: the wrong token, another cluster, a
    /// certificate that doesn't name the node.
    Refused { from: SocketAddr, reason: &'static str },
    /// A peer sent a malformed frame, or one too long, and its connection was closed.
    Malformed { from: SocketAddr },
    /// Dialling the peer at `addr`, or writing to it, failed: it's dialled again, less often the
    /// longer it fails, but at least once a second.
    Peer { addr: String, error: io::Error },
    /// The node's TLS files changed and didn't load: it goes on with those that last did.
    TlsReload { error: io::Error },
    /// The node started with its log in doubt: damage was dropped from it, on this start or an
    /// earlier one, which may have held entries it acknowledged. Elections need more votes until
    /// a leader has caught it up, and may not be won (the guide's *A log in doubt*). `dropped`
    /// says what was, a line each time.
    Doubt { dropped: String },
    /// The node began an election, won one, or stood down: each is reported, none alike.
    Election(Election),
}

impl Fault {
    /// What makes a fault the same as another, to report it once a [`FAULT_QUIET`]: its kind, and
    /// where it's from (by IP address: a peer redials from another port).
    fn key(&self) -> (&'static str, String) {
        match self {
            Self::Accept { listener, .. } => ("accept", listener.to_string()),
            Self::Handshake { from, .. } => ("handshake", from.ip().to_string()),
            Self::Refused { from, .. } => ("refused", from.ip().to_string()),
            Self::Malformed { from } => ("malformed", from.ip().to_string()),
            Self::Peer { addr, .. } => ("peer", addr.clone()),
            Self::TlsReload { .. } => ("tls", String::new()),
            Self::Doubt { .. } => ("doubt", String::new()),
            // Each of its own term, so none is like another.
            Self::Election(election) => ("election", format!("{election:?}")),
        }
    }
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Accept { listener, error } => write!(f, "{listener} listener: accept failed: {error}"),
            Self::Handshake { from, error } => write!(f, "peer listener: {from}: handshake: {error}"),
            Self::Refused { from, reason } => write!(f, "peer listener: {from}: refused: {reason}"),
            Self::Malformed { from } => write!(f, "peer listener: {from}: malformed frame"),
            Self::Peer { addr, error } => write!(f, "peer {addr}: {error}"),
            Self::TlsReload { error } => write!(f, "TLS reload: {error}"),
            Self::Doubt { dropped } if dropped.is_empty() => f.write_str("log in doubt: damage was dropped"),
            Self::Doubt { dropped } => write!(f, "log in doubt: {}", dropped.replace('\n', "; ")),
            Self::Election(election) => write!(f, "election: {election}"),
        }
    }
}

/// How long after a fault is reported one like it isn't ([`Fault::key`]): a peer that's down, or
/// misconfigured, is redialled every second, which would else be a report a second.
const FAULT_QUIET: Duration = Duration::from_secs(60);
/// Faults remembered to keep quiet about: past this, all are forgotten, and reported again.
const MAX_FAULTS_REMEMBERED: usize = 256;

/// What [`Config::on_fault`] calls with each [`Fault`], once a minute at most for faults alike: on
/// the task that met it, so it mustn't block (a log line or a counter, not a request).
/// Unwind-safe, as [`Config`] is: what it captures that isn't, wrap in
/// [`AssertUnwindSafe`](std::panic::AssertUnwindSafe).
#[derive(Clone)]
pub struct OnFault {
    call: Arc<dyn Fn(&Fault) + Send + Sync + RefUnwindSafe>,
    /// When each fault was last reported, by its key.
    reported: Arc<Mutex<HashMap<(&'static str, String), Instant>>>,
}

impl OnFault {
    /// Calls `f` with each fault.
    pub fn new(f: impl Fn(&Fault) + Send + Sync + RefUnwindSafe + 'static) -> Self {
        Self { call: Arc::new(f), reported: Arc::default() }
    }

    pub(crate) fn report(&self, fault: Fault) {
        if self.due(fault.key(), Instant::now()) {
            (self.call)(&fault);
        }
    }

    /// Whether a fault of `key` is to be reported `now`: none like it within [`FAULT_QUIET`].
    fn due(&self, key: (&'static str, String), now: Instant) -> bool {
        let mut reported = self.reported.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if reported.get(&key).is_some_and(|&at| now.duration_since(at) < FAULT_QUIET) {
            return false;
        }
        if reported.len() >= MAX_FAULTS_REMEMBERED {
            reported.retain(|_, &mut at| now.duration_since(at) < FAULT_QUIET);
            if reported.len() >= MAX_FAULTS_REMEMBERED {
                reported.clear();
            }
        }
        reported.insert(key, now);
        true
    }

    /// Reports `result`'s error if it's a malformed frame: else it's the connection closing.
    fn malformed<T>(&self, result: &io::Result<T>, from: SocketAddr) {
        if result.as_ref().is_err_and(|e| e.kind() == io::ErrorKind::InvalidData) {
            self.report(Fault::Malformed { from });
        }
    }
}

/// Ignores them.
impl Default for OnFault {
    fn default() -> Self {
        Self::new(|_| {})
    }
}

impl fmt::Debug for OnFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OnFault")
    }
}

/// Refuses a token over [`MAX_TOKEN_BYTES`].
fn check_tokens(config: &Config) -> io::Result<()> {
    for (name, token) in [("admin_token", &config.admin_token), ("peer_token", &config.peer_token)] {
        if token.as_ref().is_some_and(|t| t.len() > MAX_TOKEN_BYTES) {
            let message = format!("{name}: at most {MAX_TOKEN_BYTES} bytes");
            return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
        }
    }
    Ok(())
}

/// The longest token a hello carries.
pub const MAX_TOKEN_BYTES: usize = 255;
/// The longest hello taken: a few fixed fields and a token, with a kilobyte's room for fields to
/// come. A connection's first frame is read before anything is known of it, so not up to
/// [`MAX_FRAME_BYTES`]: else each stranger's connection may hold a megabyte.
pub(crate) const MAX_HELLO_BYTES: usize = MAX_TOKEN_BYTES + 1024;

/// Starts a new cluster from the snapshot file `from`: a copy of a node's, taken off it to back
/// the cluster up. Writes `config.data_dir` for [`serve`] to run, with the same `config`, as the
/// one member of the new cluster: this node, from the snapshot's state, of a new epoch so that
/// nodes of the old cluster can't talk to it. It grows with [`Admin::add_member`]. What the old
/// cluster applied after the snapshot is lost; a client that saw any of it closes its session
/// ([`CloseReason::Diverged`](crate::CloseReason::Diverged)). Returns the snapshot's index and
/// the new epoch.
///
/// [`Admin::add_member`]: crate::Admin::add_member
///
/// # Errors
///
/// If `data_dir` holds anything (it's never overwritten), this node isn't among `config`'s
/// members, the snapshot can't be read or is damaged, or writing fails: then empty `data_dir`
/// and try again.
pub fn restore(from: &Path, config: &Config) -> io::Result<(u64, u64)> {
    let dir = &config.data_dir;
    if dir.exists() && std::fs::read_dir(dir)?.next().is_some() {
        return Err(io::Error::new(io::ErrorKind::AlreadyExists, format!("{} isn't empty", dir.display())));
    }
    let id = config.node.raft.id;
    let me = config.node.raft.members.iter().find(|m| m.id == id);
    let me = me.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "this node isn't among the members"))?;
    let me = Member { learner: false, ..me.clone() };
    let (snapshot, mut bytes) = snapshot::open(from)?;
    let epoch = node::mint_epoch(wall_ns(), id);
    let state = node::with_epoch(&mut bytes, epoch)?;
    let snapshots = dir.join("snapshots");
    crate::log::create_dir_durably(&snapshots)?;
    let writer: node::SnapshotWriter = Box::new(move |out| {
        out.write_all(&state)?;
        io::copy(&mut bytes, out).map(drop)
    });
    snapshot::save(&snapshots, snapshot.index, snapshot.term, vec![me], writer, true)?;
    // Its first election is of a term after the snapshot's, as the old cluster's next would be.
    let (mut meta, _) = MetaFile::open(&dir.join("meta"))?;
    meta.save(crate::meta::Meta { term: snapshot.term, vote: None })?;
    Ok((snapshot.index, epoch))
}

enum Input {
    /// Frames a connection read together: up to [`MAX_FRAMES_AN_INPUT`].
    Peer(NodeId, Vec<Vec<u8>>),
    Client(ConnId, Vec<Vec<u8>>),
    Admin(ConnId, Vec<Vec<u8>>),
    Open(ConnId, mpsc::Sender<Vec<u8>>),
    Closed(ConnId),
    /// A snapshot from [`node::Outputs::save`] is written, or writing it failed.
    SnapshotSaved(io::Result<crate::raft::Snapshot>),
}

/// Runs a node of `service` until the cluster is shut down (`Ok`), or an IO error stops it: as
/// [`serve_until`], never told to stop.
///
/// # Errors
///
/// As [`serve_until`].
pub async fn serve<S: Service + 'static>(config: Config, service: S) -> io::Result<()> {
    serve_until(config, service, std::future::pending()).await
}

/// Runs a node of `service` until the cluster is shut down or `stop` completes (`Ok`), or an IO
/// error stops it. On `stop`, as a process manager's SIGTERM, say, a leader first hands
/// leadership to the voter most caught up, and stops once it follows, or after an election
/// timeout: the cluster is led again in a round trip, not after an election timeout of silence.
/// A node that doesn't lead stops at once. Either way, once its write under way is done.
///
/// With [`Config::spin`], the node runs on threads of its own, and this task only waits for it:
/// dropped, it tells the node to stop, as `stop` would, and the node stops on its own.
///
/// # Errors
///
/// If the data directory can't be opened (or another process has it), a listener can't bind,
/// or the disk fails. A failed write or sync leaves the node's durable state unknown, so it
/// stops; restart it, and it recovers from what's on disk.
pub async fn serve_until<S: Service + 'static>(
    config: Config,
    service: S,
    stop: impl Future<Output = ()>,
) -> io::Result<()> {
    if config.spin {
        return serve_spinning(config, service, stop).await;
    }
    let here = tokio::runtime::Handle::current();
    serve_on(config, service, stop, here.clone(), here).await
}

/// [`serve_until`] with [`Config::spin`]: the node on a thread of its own, its peers' connections
/// on another and its clients' and operators' on a third, each spinning; until `stop`, or this
/// is dropped.
async fn serve_spinning<S: Service + 'static>(
    config: Config,
    service: S,
    stop: impl Future<Output = ()>,
) -> io::Result<()> {
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new().name("turbofan-node".into()).spawn(move || {
        // Told to stop, or what would tell it gone.
        let stop = async { drop(stop_rx.await) };
        let _ = done_tx.send(spin(config, service, stop));
    })?;
    let gone = || io::Error::other("the node's thread panicked");
    let mut done = std::pin::pin!(done_rx);
    tokio::select! {
        () = stop => {}
        done = &mut done => return done.unwrap_or_else(|_| Err(gone())),
    }
    let _ = stop_tx.send(());
    done.await.unwrap_or_else(|_| Err(gone()))
}

/// Runs the node on this thread, spinning, and its connections on two more: returning once they
/// have stopped and their listeners are closed, for a node started again to bind them.
fn spin<S: Service + 'static>(config: Config, service: S, stop: impl Future<Output = ()>) -> io::Result<()> {
    let mut threads = Spinning { stopped: Arc::default(), threads: Vec::new() };
    let peer_io = threads.start("turbofan-peer")?;
    let client_io = threads.start("turbofan-client")?;
    // Dropped first, its tasks with it, then `threads`, which stops and joins theirs.
    let runtime = Spinning::runtime()?;
    runtime.block_on(async {
        tokio::spawn(Spinning::spin(Arc::default()));
        serve_on(config, service, stop, peer_io, client_io).await
    })
}

/// The threads a spinning node's connections run on, each a runtime that never sleeps: dropped,
/// they stop, dropping their runtimes and with them their tasks and listeners, and are joined.
struct Spinning {
    stopped: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Spinning {
    /// A runtime on a thread of its own, `name`, spinning until `self` is dropped.
    fn start(&mut self, name: &str) -> io::Result<tokio::runtime::Handle> {
        let runtime = Self::runtime()?;
        let handle = runtime.handle().clone();
        let stopped = self.stopped.clone();
        let thread =
            std::thread::Builder::new().name(name.into()).spawn(move || runtime.block_on(Self::spin(stopped)))?;
        self.threads.push(thread);
        Ok(handle)
    }

    /// One thread's runtime: what a task wakes is pushed onto its queue, not a wake-up of another
    /// thread.
    fn runtime() -> io::Result<tokio::runtime::Runtime> {
        tokio::runtime::Builder::new_current_thread().enable_all().build()
    }

    /// Never done until `stopped`, so the runtime running it never sleeps: each time round it
    /// polls its sockets without waiting (`yield_now` defers it till after they're polled).
    async fn spin(stopped: Arc<AtomicBool>) {
        while !stopped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    }
}

impl Drop for Spinning {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// [`serve_until`], the peers' connections' tasks on `peer_io`'s runtime, the clients' and
/// operators' on `client_io`'s, the node's on this one.
async fn serve_on<S: Service + 'static>(
    config: Config,
    service: S,
    stop: impl Future<Output = ()>,
    peer_io: tokio::runtime::Handle,
    client_io: tokio::runtime::Handle,
) -> io::Result<()> {
    check_tokens(&config)?;
    let (tls, reloading) = tls::start(config.tls.clone(), config.on_fault.clone())?;
    let peer_ids = tls.borrow().as_ref().is_some_and(|t| t.peer_ids);
    let id = config.node.raft.id;
    let (node, storage, lock, clock) = open_node(&config, service)?;
    let snapshots = storage.snapshots.clone();

    let own = config.peer_addrs.iter().find(|(m, _)| *m == id).and_then(|(_, a)| a.parse().ok());
    let own = config.peer_listen.or(own).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "no peer address for this node, or a host name and no peer_listen")
    })?;
    // On the runtime that serves it, whose reactor then watches it: bound here, for an error to
    // stop this.
    let listen = |addr, on: &tokio::runtime::Handle| {
        let listener = std::net::TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let _on = on.enter();
        TcpListener::from_std(listener)
    };
    let (peer_listener, client_listener, admin_listener) =
        (listen(own, &peer_io)?, listen(config.client_listen, &client_io)?, listen(config.admin_listen, &client_io)?);
    let (inputs, rx) = mpsc::channel(MAX_QUEUED_INPUTS);
    // Clients' apart, so a backlogged leader can stop taking them and still take peers' acks.
    let (client_inputs, client_rx) = mpsc::channel(MAX_QUEUED_INPUTS);
    // Every task is in here, so they all stop when `serve` does.
    let mut tasks = JoinSet::new();
    let epoch = Arc::new(AtomicU64::new(node.epoch()));
    let hello = Hello { service_id: config.service_id, node_id: Some(id), epoch };
    let peer_token: Option<Arc<[u8]>> = config.peer_token.as_deref().map(Arc::from);
    tasks.spawn_on(reloading, &client_io);
    let accepting = accept_peers(
        peer_listener,
        hello.clone(),
        peer_token.clone(),
        tls.clone(),
        peer_ids,
        inputs.clone(),
        config.on_fault.clone(),
    );
    tasks.spawn_on(accepting, &peer_io);
    let next_conn = Arc::new(AtomicU64::new(1));
    let token = config.admin_token.as_deref().map(Arc::from);
    let (clients, operators) =
        gates(&hello, &tls, client_inputs, inputs.clone(), config.node.session_timeout, token, &config.on_fault);
    tasks.spawn_on(accept(client_listener, clients, next_conn.clone()), &client_io);
    tasks.spawn_on(accept(admin_listener, operators, next_conn), &client_io);
    let contacts = config.peer_addrs.clone();
    let mut core = Core {
        node,
        storage: Some(storage),
        pipeline: Pipeline::default(),
        writing: None,
        fsync: config.log_fsync,
        written_inline: None,
        snapshots,
        lock,
        inputs,
        clock,
        published: Instant::now(),
        hello,
        peer_token: peer_token.unwrap_or_else(|| Arc::from(&[][..])),
        tls,
        peer_ids,
        contacts,
        peers: HashMap::new(),
        dials: JoinSet::new(),
        peer_io,
        conns: HashMap::new(),
        faults: config.on_fault.clone(),
    };
    let peers = core.node.raft().peers();
    core.dial(&peers);
    core.run(rx, client_rx, stop, config.node.raft.election_timeout).await
}

/// The node, and everything it sends through.
struct Core<S> {
    node: Node<S>,
    /// Away on a blocking thread while it persists.
    storage: Option<Storage>,
    /// The node's batches, between taken and durable.
    pipeline: Pipeline,
    /// The write under way, and the storage back with it.
    writing: Option<JoinHandle<Written>>,
    /// How the log is synced, which says which writes are made on the node's task
    /// ([`writes_inline`]).
    fsync: Fsync,
    /// A write made on the node's task, for the loop to hand back before it waits on anything.
    written_inline: Option<Written>,
    /// Where snapshots are saved, apart from the batches, reporting back on `inputs`.
    snapshots: PathBuf,
    /// The node's directory lock ([`Log::lock`]), for a snapshot being saved to hold: else, the
    /// node's task stopped, it goes with the storage, and a node started again in this process
    /// saves its own beside it.
    lock: Arc<File>,
    inputs: mpsc::Sender<Input>,
    clock: Clock,
    /// When the gauges were last published.
    published: Instant,
    hello: Hello,
    /// What its hellos to peers carry: [`Config::peer_token`], or nothing.
    peer_token: Arc<[u8]>,
    /// Its TLS, as it stands: what it dials peers with, if it has it.
    tls: tls::Current,
    /// Whether a peer's certificate must name the member dialled ([`NodeTls::peer_ids`]).
    peer_ids: bool,
    /// Peers to dial whatever the members are.
    contacts: Vec<(NodeId, String)>,
    /// The peers dialled: where, the frames for them, and the task dialling.
    peers: HashMap<NodeId, (String, mpsc::Sender<Frame>, AbortHandle)>,
    dials: JoinSet<()>,
    /// Where the peers' connections' tasks run.
    peer_io: tokio::runtime::Handle,
    conns: HashMap<ConnId, mpsc::Sender<Vec<u8>>>,
    /// What [`dial_peer`]s report to.
    faults: OnFault,
}

impl<S: Service + 'static> Core<S> {
    /// Runs the node until it stops, or `stop` completes and it has handed leadership over (or
    /// `handover` has passed trying).
    async fn run(
        mut self,
        mut rx: mpsc::Receiver<Input>,
        mut client_rx: mpsc::Receiver<Input>,
        stop: impl Future<Output = ()>,
        handover: Duration,
    ) -> io::Result<()> {
        let mut stop = std::pin::pin!(stop);
        // Told to stop, and by when it stops leading or stops regardless.
        let mut leaving: Option<Instant> = None;
        loop {
            self.flush();
            if let Some(written) = self.written_inline.take() {
                self.written(written)?;
                continue;
            }
            if self.published.elapsed() >= METRICS_EVERY {
                self.published = Instant::now();
                self.node.metrics(self.clock.now()).publish();
            }
            let stopped = self.node.stopped();
            let left = leaving.is_some_and(|by| self.node.raft().role() != Role::Leader || Instant::now() >= by);
            if (stopped || left) && self.writing.is_none() {
                tokio::time::sleep(STOP_GRACE).await;
                return Ok(());
            }
            let take_inputs = !stopped && self.pipeline.takes_inputs();
            let wake = self.clock.instant(self.node.next_deadline());
            let wake = leaving.map_or(wake, |by| wake.min(by));
            tokio::select! {
                () = &mut stop, if leaving.is_none() => {
                    // With no handover begun, nothing to wait for.
                    let wait = if self.node.transfer_leadership() { handover } else { Duration::ZERO };
                    leaving = Some(Instant::now() + wait);
                }
                written = async { self.writing.as_mut().expect("guarded").await }, if self.writing.is_some() => {
                    self.writing = None;
                    self.written(written.map_err(io::Error::other)?)?;
                }
                input = rx.recv(), if take_inputs => {
                    let Some(input) = input else { return Ok(()) };
                    let mut taken = self.handle(input)?;
                    while taken < MAX_BATCH_INPUTS {
                        let Ok(input) = rx.try_recv() else { break };
                        taken += self.handle(input)?;
                    }
                }
                // A backlogged leader leaves clients waiting, so TCP holds them back, until what
                // it has proposed commits.
                input = client_rx.recv(), if take_inputs && !self.node.raft().backlogged() => {
                    let Some(input) = input else { return Ok(()) };
                    let mut taken = self.handle(input)?;
                    while taken < MAX_BATCH_INPUTS {
                        if self.node.raft().backlogged() {
                            break;
                        }
                        let Ok(input) = client_rx.try_recv() else { break };
                        taken += self.handle(input)?;
                    }
                }
                () = tokio::time::sleep_until(wake.into()), if take_inputs => self.tick(&mut rx)?,
            }
        }
    }

    /// Ticks the node, once it has taken what its peers have sent: held up for an election timeout,
    /// it would otherwise act on their silence with their acks and appends waiting. Only what's
    /// queued now ([`MAX_QUEUED_INPUTS`] at most), so a busy queue doesn't put the tick off.
    fn tick(&mut self, rx: &mut mpsc::Receiver<Input>) -> io::Result<()> {
        for _ in 0..rx.len() {
            let Ok(input) = rx.try_recv() else { break };
            self.handle(input)?;
        }
        self.node.on_tick(self.clock.now());
        Ok(())
    }

    /// Hands `input` to the node, returning how many inputs it counts as: a connection's, its
    /// frames.
    fn handle(&mut self, input: Input) -> io::Result<usize> {
        let now = self.clock.now();
        match input {
            Input::Peer(from, frames) => {
                for frame in &frames {
                    self.node.on_peer(from, &decode(frame), now);
                }
                return Ok(frames.len());
            }
            Input::Client(conn, frames) => {
                for frame in &frames {
                    self.node.on_client(conn, &decode(frame), now);
                }
                return Ok(frames.len());
            }
            Input::Admin(conn, frames) => {
                for frame in &frames {
                    self.node.on_admin(conn, &decode(frame), now);
                }
                return Ok(frames.len());
            }
            Input::Open(conn, tx) => {
                self.conns.insert(conn, tx);
            }
            // Unless the node was told already, as it dropped one too slow to read.
            Input::Closed(conn) => {
                if self.conns.remove(&conn).is_some() {
                    self.node.on_disconnect(conn);
                }
            }
            Input::SnapshotSaved(saved) => self.node.on_snapshot_saved(saved?),
        }
        Ok(1)
    }

    /// Takes the node's outputs, and carries out what goes at once (see [`crate::pipeline`]),
    /// starting a write if there's one to start. A leader's appends go first, so followers write
    /// them while it does.
    fn flush(&mut self) {
        let taken = self.pipeline.take(&mut self.node);
        self.hello.epoch.store(self.node.epoch(), Ordering::Relaxed);
        metrics::record_latencies(&taken.latencies);
        for &election in &taken.elections {
            self.faults.report(Fault::Election(election));
        }
        self.send_peers(taken.peer_appends);
        self.send_clients(taken.client_sends);
        self.send_peers(taken.peer_sends);
        if let Some(peers) = &taken.peers {
            self.dial(peers);
        }
        if let Some(save) = taken.save {
            let (dir, inputs, lock) = (self.snapshots.clone(), self.inputs.clone(), self.lock.clone());
            tokio::task::spawn_blocking(move || {
                // Held to the end: stopped, a node's task goes, but not this thread.
                let _lock = lock;
                let saved = snapshot::save(&dir, save.index, save.term, save.members, save.writer, true);
                // Gone only if the node stopped.
                let _ = inputs.blocking_send(Input::SnapshotSaved(saved));
            });
        }
        if let Some(batches) = taken.write {
            let mut storage = self.storage.take().expect("storage is back between writes");
            if writes_inline(self.fsync, &batches) {
                let done = storage.write(&batches);
                self.written_inline = Some(Written { storage, done });
                return;
            }
            self.writing = Some(tokio::task::spawn_blocking(move || {
                let done = storage.write(&batches);
                Written { storage, done }
            }));
        }
    }

    /// The write is durable: tells the node, and sends what waited for it.
    fn written(&mut self, written: Written) -> io::Result<()> {
        let Written { storage, done } = written;
        self.storage = Some(storage);
        let (reads, chunks, captured) = done?;
        self.send_clients(captured);
        let mut snapshot = None;
        if let Some(index) = self.pipeline.restore() {
            // ponytail: reads the snapshot on the node's task, which waits for it anyway; a
            // blocking thread if a big restore starves the connection tasks.
            let loaded = snapshot::load(&self.snapshots)?.filter(|(s, _)| s.index == index);
            let (_, bytes) = loaded.ok_or_else(|| io::Error::other("the installed snapshot is gone"))?;
            snapshot = Some(bytes);
        }
        let from = snapshot.as_mut().map(|b| -> &mut dyn io::Read { b });
        let now = self.clock.now();
        let sends = self.pipeline.written(&mut self.node, &reads, &chunks, from, now)?;
        self.send_peers(sends);
        Ok(())
    }

    fn send_clients(&mut self, sends: Vec<(ConnId, Vec<u8>)>) {
        for (conn, frames) in by_connection(sends) {
            let Some(tx) = self.conns.get(&conn) else { continue };
            if tx.try_send(frames).is_err() {
                // Too slow to read, or gone: its task ends when its sender is dropped.
                self.conns.remove(&conn);
                self.node.on_disconnect(conn);
            }
        }
    }

    /// Dials `members` and the contacts, a member's address taking precedence, and stops dialling
    /// any other peer.
    fn dial(&mut self, members: &[Member]) {
        // Those stopped below, the last time, reaped: each is kept till joined.
        while self.dials.try_join_next().is_some() {}
        let mut wanted: HashMap<NodeId, String> = self.contacts.iter().cloned().collect();
        wanted.extend(members.iter().map(|m| (m.id, m.peer.clone())));
        wanted.retain(|&id, _| Some(id) != self.hello.node_id);
        self.peers.retain(|id, (addr, _, task)| {
            let keep = wanted.get(id) == Some(addr);
            if !keep {
                task.abort();
            }
            keep
        });
        for (id, addr) in wanted {
            if !self.peers.contains_key(&id) {
                let (tx, rx) = mpsc::channel(MAX_QUEUED_FRAMES);
                let dial = dial_peer(
                    addr.clone(),
                    self.hello.clone(),
                    self.peer_token.clone(),
                    self.tls.clone(),
                    self.peer_ids.then_some(id),
                    rx,
                    self.faults.clone(),
                );
                let task = self.dials.spawn_on(dial, &self.peer_io);
                self.peers.insert(id, (addr, tx, task));
            }
        }
    }

    fn send_peers(&self, frames: Vec<(NodeId, Frame)>) {
        for (to, frame) in frames {
            if let Some((_, tx, _)) = self.peers.get(&to) {
                // Full or down: Raft resends.
                let _ = tx.try_send(frame);
            }
        }
    }
}

/// A frame from a connection task, which already checked it decodes.
fn decode(frame: &[u8]) -> wire::Decoded<'_> {
    codec::decode_frame(frame).ok().flatten().expect("connection tasks pass only whole, valid frames").0
}

/// The log, the meta file and the snapshot directory.
#[derive(Debug)]
struct Storage {
    dir: PathBuf,
    log: Log,
    meta: MetaFile,
    snapshots: PathBuf,
    /// [`node::Config::snapshots_kept`].
    snapshots_kept: usize,
}

impl Storage {
    /// Opens a node's durable state, keeping `window_bytes` of the log's records in memory.
    #[allow(clippy::type_complexity, reason = "the four parts of a node's durable state")]
    fn open(
        dir: &Path,
        fsync: Fsync,
        window_bytes: usize,
    ) -> io::Result<(Self, crate::meta::Meta, Option<(crate::raft::Snapshot, impl io::Read + use<>)>, Entries)> {
        let snapshots = dir.join("snapshots");
        crate::log::create_dir_durably(&snapshots)?;
        // A node killed between renaming a snapshot into place and syncing that left it to be lost
        // with the power, and the log is about to be compacted, or reset, to go on from it.
        crate::log::sync_dir(&snapshots)?;
        let snapshot = snapshot::load(&snapshots)?;
        let mut entries = Entries::default();
        let mut log = Log::open(&dir.join("log"), fsync, |record| entries.recover(record, window_bytes))?;
        log.resume(snapshot.as_ref().map(|(s, _)| (s.index, s.term)), &mut entries)?;
        let (meta_file, meta) = MetaFile::open(&dir.join("meta"))?;
        Ok((Self { dir: dir.to_owned(), log, meta: meta_file, snapshots, snapshots_kept: 1 }, meta, snapshot, entries))
    }

    /// Writes `batches` in order, each one's reads and captures after its operations, then syncs.
    /// Returns the records and snapshot chunks read, a read that an earlier batch asked for once,
    /// and the answers to the captures.
    ///
    /// Appends running on from one batch to the next are written together: a leader gives a
    /// small batch nearly every turn, and a write of hundreds, each its own syscall, took far
    /// longer than its sync.
    fn write(&mut self, batches: &[pipeline::Batch]) -> io::Result<Done> {
        let (mut reads, mut chunks, mut captured) = (Vec::new(), Vec::new(), Vec::new());
        let (mut froms, mut offsets) = (HashSet::new(), HashSet::new());
        let mut appends = Vec::new();
        for batch in batches {
            for op in &batch.persist {
                if let Persist::Append(records) = op {
                    appends.extend_from_slice(records);
                } else {
                    self.append(&mut appends)?;
                    self.apply(op)?;
                }
            }
            if !batch.reads.is_empty() || !batch.snapshot_reads.is_empty() || !batch.captures.is_empty() {
                self.append(&mut appends)?;
            }
            for &from in &batch.reads {
                if froms.insert(from) {
                    reads.push(self.log.read(from, MAX_READ_BYTES)?);
                }
            }
            for &read @ SnapshotRead { index, offset } in &batch.snapshot_reads {
                if offsets.insert(read) {
                    chunks.push((index, offset, snapshot::read(&self.snapshots, index, offset, MAX_READ_BYTES)?));
                }
            }
            captured.extend(batch.captures.iter().map(|c| (c.conn, self.capture(c))));
        }
        self.append(&mut appends)?;
        self.log.sync()?;
        Ok((reads, chunks, captured))
    }

    /// Makes `capture`, and answers it: a capture that fails is refused, saying why.
    fn capture(&self, capture: &node::Capture) -> Vec<u8> {
        let (refused, snapshot_index, detail) = match crate::capture::make(&self.dir, &self.log, capture.to) {
            Ok((dir, snapshot)) => (0, snapshot, dir.display().to_string()),
            Err(e) => (1, 0, format!("capture: {e}")),
        };
        // A path or an error, far shorter than a payload: cut to fit, should one not be.
        let detail = &detail.as_bytes()[..detail.len().min(codec::MAX_PAYLOAD_BYTES)];
        let mut frame = Vec::new();
        let (request_id, to) = (capture.request_id, capture.to);
        let captured = wire::Captured { request_id, refused, snapshot_index, to, detail };
        codec::encode_frame(&captured, &mut frame).expect("a payload's length fits");
        frame
    }

    /// Writes the `records` gathered so far, if any, and empties them.
    fn append(&mut self, records: &mut Vec<u8>) -> io::Result<()> {
        if !records.is_empty() {
            self.log.append(records)?;
            records.clear();
        }
        Ok(())
    }

    fn apply(&mut self, op: &Persist) -> io::Result<()> {
        match op {
            Persist::Meta(meta) => self.meta.save(*meta)?,
            Persist::Append(records) => self.log.append(records)?,
            Persist::TruncateFrom(index) => self.log.truncate_from(*index)?,
            Persist::Trust => self.log.trust()?,
            Persist::Compact { log, snapshot } => {
                self.log.compact_to(*log)?;
                snapshot::remove_older(&self.snapshots, *snapshot, self.snapshots_kept)?;
            }
            Persist::SnapshotChunk { offset, bytes, .. } => snapshot::write_chunk(&self.snapshots, *offset, bytes)?,
            Persist::InstallSnapshot { snapshot, replace_log } => {
                snapshot::install(&self.snapshots, snapshot, true)?;
                snapshot::remove_older(&self.snapshots, snapshot.index, self.snapshots_kept)?;
                if *replace_log {
                    self.log.reset(snapshot.index + 1)?;
                } else {
                    self.log.compact_to(snapshot.index)?;
                }
            }
        }
        Ok(())
    }
}

/// Appends of at most this many bytes, unsynced, are written on the node's task. A bigger
/// write goes to a blocking thread, the node building its next batch meanwhile. One message in
/// flight writes ~100 bytes: inline, a commit was 11 µs sooner at p50 (25 at p99). Under load,
/// writing every batch inline cost 7% of throughput and two thirds more at p99; up to 16 KiB,
/// 3% and an eighth; up to 4 KiB, within the runs' noise.
const MAX_INLINE_WRITE_BYTES: usize = 4 << 10;

/// Whether `batches` are written on the node's task: unsynced (with [`Fsync::Never`] a write is
/// only a copy into the page cache, quicker than handing it to a blocking thread and waking it),
/// and appends alone, few: nothing read, compacted or installed, which may take a while.
fn writes_inline(fsync: Fsync, batches: &[pipeline::Batch]) -> bool {
    if fsync != Fsync::Never {
        return false;
    }
    let mut bytes = 0;
    for batch in batches {
        if !batch.reads.is_empty() || !batch.snapshot_reads.is_empty() || !batch.captures.is_empty() {
            return false;
        }
        for op in &batch.persist {
            let Persist::Append(records) = op else { return false };
            bytes += records.len();
        }
    }
    bytes <= MAX_INLINE_WRITE_BYTES
}

/// A write done: what was read for it, or the error that stops the node.
struct Written {
    storage: Storage,
    done: io::Result<Done>,
}

/// What a write read: records, snapshot chunks (index, offset, bytes), and the answers to
/// captures, for admin connections.
type Done = (Vec<Vec<u8>>, Vec<(u64, u64, Vec<u8>)>, Vec<(ConnId, Vec<u8>)>);

/// How far the clock is slewed toward the wall clock: up to this many parts per million faster
/// or slower than the monotonic clock, as NTP slews.
const SLEW_PPM: u64 = 500;

/// Cluster time, what the leader stamps into the log: nanoseconds since the Unix epoch. It
/// starts at the wall clock and runs on the monotonic clock, slewed toward the wall clock by up
/// to [`SLEW_PPM`]. So it tracks the wall clock, and other nodes', over a long uptime, but never
/// jumps (Raft's timeouts run on it too) and never goes backwards: a wall clock stepped back is
/// slowly waited for. The node holds cluster time still if a new leader's is behind.
#[derive(Debug, Clone, Copy)]
struct Clock {
    start: Instant,
    slewed: Slewed,
}

impl Clock {
    fn new() -> Self {
        Self { start: Instant::now(), slewed: Slewed::new(wall_ns()) }
    }

    fn now(&mut self) -> u64 {
        let mono = u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX / 2);
        self.slewed.advance(mono, wall_ns())
    }

    /// When the monotonic clock reaches cluster time `ns`.
    fn instant(&self, ns: u64) -> Instant {
        self.start + Duration::from_nanos(self.slewed.mono_at(ns))
    }
}

/// [`Clock`]'s arithmetic, on readings of the monotonic and wall clocks it's given: public for the
/// simulation, which gives each node clocks of its own, but not part of the API.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct Slewed {
    /// The monotonic clock, since the node started, and cluster time, when last read.
    mono: u64,
    ns: u64,
}

impl Slewed {
    /// Started at wall time `wall`.
    #[must_use]
    pub fn new(wall: u64) -> Self {
        Self { mono: 0, ns: wall }
    }

    /// Cluster time at monotonic time `mono`, slewed toward wall time `wall`.
    pub fn advance(&mut self, mono: u64, wall: u64) -> u64 {
        let elapsed = mono.saturating_sub(self.mono);
        let slew = elapsed / (1_000_000 / SLEW_PPM);
        let free = self.ns + elapsed;
        let ns = if wall > free { free + (wall - free).min(slew) } else { free - (free - wall).min(slew) };
        (self.mono, self.ns) = (self.mono.max(mono), ns);
        ns
    }

    /// When the monotonic clock reaches cluster time `ns`, near enough: a tick that's early by
    /// the slew finds nothing due and waits again.
    #[must_use]
    pub fn mono_at(&self, ns: u64) -> u64 {
        self.mono + ns.saturating_sub(self.ns)
    }
}

fn wall_ns() -> u64 {
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since_epoch.as_nanos()).unwrap_or(u64::MAX / 2)
}

/// What a node says, and checks, in the handshake.
#[derive(Debug, Clone)]
pub(crate) struct Hello {
    pub(crate) service_id: u32,
    /// None for a client or an operator.
    pub(crate) node_id: Option<NodeId>,
    /// The cluster's epoch ([`Node::epoch`]), as the node last applied it: 0 for none yet, and
    /// for a client or an operator.
    pub(crate) epoch: Arc<AtomicU64>,
}

impl Hello {
    /// A hello as `role`, with a `token` (empty for none).
    ///
    /// # Panics
    ///
    /// If the token is over [`MAX_TOKEN_BYTES`].
    pub(crate) fn frame(&self, role: wire::Role, token: &[u8]) -> Vec<u8> {
        let mut frame = Vec::new();
        let hello = wire::Hello {
            magic: MAGIC,
            service_id: self.service_id,
            role,
            node_id: NodeId::to_wire(self.node_id),
            epoch: self.epoch(),
            token,
        };
        codec::encode_frame(&hello, &mut frame).expect("a token of at most 255 bytes");
        frame
    }

    fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Relaxed)
    }

    /// Whether a peer that knows epoch `theirs` is of this cluster: unless both know one, and
    /// they differ.
    fn same_cluster(&self, theirs: u64) -> bool {
        let ours = self.epoch();
        ours == 0 || theirs == 0 || ours == theirs
    }

    /// The hello in `frame`, if it's one for this service from `role`.
    pub(crate) fn check<'a>(&self, frame: &'a [u8], role: wire::Role) -> Option<wire::HelloRef<'a>> {
        let Ok(Some((wire::Decoded::Hello(h), _))) = codec::decode_frame(frame) else { return None };
        (h.magic() == MAGIC && h.service_id() == self.service_id && h.role() == role).then_some(h)
    }
}

/// Whether `a` is `b`, comparing every byte: how long a wrong token takes says nothing of how
/// much of it was right (only, perhaps, of its length).
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |diff, (x, y)| diff | (x ^ y)) == 0
}

/// Writes `frames` and flushes them: TLS may hold some back until then.
pub(crate) async fn write_frames<'a>(
    writer: &mut (impl AsyncWrite + Unpin),
    frames: impl IntoIterator<Item = &'a [u8]>,
) -> io::Result<()> {
    for frame in frames {
        writer.write_all(frame).await?;
    }
    writer.flush().await
}

/// Reads one whole frame, length and all, refusing one over [`MAX_FRAME_BYTES`].
///
/// # Errors
///
/// If reading fails, the connection closes, or the frame is too long.
pub(crate) async fn read_frame(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    read_frame_up_to(reader, MAX_FRAME_BYTES).await
}

/// Reads a connection's first frame, its hello, refusing one over [`MAX_HELLO_BYTES`].
async fn read_hello(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    read_frame_up_to(reader, MAX_HELLO_BYTES).await
}

/// [`read_frame`], refusing one over `max` bytes by its length, before anything is allocated.
async fn read_frame_up_to(reader: &mut (impl AsyncRead + Unpin), max: usize) -> io::Result<Vec<u8>> {
    let len = reader.read_u32_le().await?;
    let len = usize::try_from(len).map_err(io::Error::other)?;
    if len > max {
        return Err(io::Error::new(io::ErrorKind::InvalidData, format!("a frame of {len} bytes, over {max}")));
    }
    let mut frame = vec![0; 4 + len];
    frame[..4].copy_from_slice(&u32::try_from(len).expect("checked").to_le_bytes());
    reader.read_exact(&mut frame[4..]).await?;
    Ok(frame)
}

/// Reads a frame that decodes, skipping any of a type this node doesn't know (from a newer
/// version): a malformed one ends the connection.
async fn read_valid_frame(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Vec<u8>> {
    loop {
        let frame = read_frame(reader).await?;
        match codec::decode_frame(&frame) {
            Ok(Some(_)) => return Ok(frame),
            Err(e) if e.is_unknown_message() => {}
            _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "malformed frame")),
        }
    }
}

/// How long a connection may go without a frame, timed by one timer for its life. A timer a frame
/// would register and drop an entry in tokio's timer, under its lock, for every message. This one
/// moves on only when it fires, to the limit after the last frame: once a limit at most.
struct Idle {
    limit: Duration,
    last_frame: tokio::time::Instant,
    timer: Pin<Box<tokio::time::Sleep>>,
}

impl Idle {
    fn new(limit: Duration) -> Self {
        let now = tokio::time::Instant::now();
        Self { limit, last_frame: now, timer: Box::pin(tokio::time::sleep_until(now + limit)) }
    }
}

/// Reads into `frames` those of `reader`'s that have arrived whole, waiting for none, until there
/// are [`MAX_FRAMES_AN_INPUT`]; skipping any of a type this node doesn't know, as
/// [`read_valid_frame`] does. A malformed one fails, after the frames before it.
async fn read_buffered(reader: &mut tls::ReadHalf, frames: &mut Vec<Vec<u8>>) -> io::Result<()> {
    while frames.len() < MAX_FRAMES_AN_INPUT && whole_frame(reader.buffer()) {
        // In the buffer: read without waiting on the connection.
        let frame = read_frame(reader).await?;
        match codec::decode_frame(&frame) {
            Ok(Some(_)) => frames.push(frame),
            Err(e) if e.is_unknown_message() => {}
            _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "malformed frame")),
        }
    }
    Ok(())
}

/// Whether `buffered` starts with a whole frame, its length and all.
fn whole_frame(buffered: &[u8]) -> bool {
    let Some(len) = buffered.first_chunk::<4>().map(|len| u32::from_le_bytes(*len)) else { return false };
    usize::try_from(len).is_ok_and(|len| buffered.len() - 4 >= len)
}

/// [`read_valid_frame`], failing if none comes within `idle`'s limit of the last. The read lives
/// through the timer firing early: a frame half read isn't lost.
async fn read_within(reader: &mut (impl AsyncRead + Unpin), idle: Option<&mut Idle>) -> io::Result<Vec<u8>> {
    let Some(idle) = idle else { return read_valid_frame(reader).await };
    let read = read_valid_frame(reader);
    tokio::pin!(read);
    loop {
        tokio::select! {
            frame = &mut read => {
                idle.last_frame = tokio::time::Instant::now();
                return frame;
            }
            () = idle.timer.as_mut() => {
                let due = idle.last_frame + idle.limit;
                if tokio::time::Instant::now() >= due {
                    return Err(io::Error::from(io::ErrorKind::TimedOut));
                }
                idle.timer.as_mut().reset(due);
            }
        }
    }
}

/// Reads from peers: any node of this service whose hello has `token`, if there is one, since a
/// member this node hasn't heard was added may lead; and with `peer_ids`, whose certificate names
/// the node its hello says.
async fn accept_peers(
    listener: TcpListener,
    hello: Hello,
    token: Option<Arc<[u8]>>,
    tls: tls::Current,
    peer_ids: bool,
    inputs: mpsc::Sender<Input>,
    faults: OnFault,
) {
    let mut conns = JoinSet::new();
    loop {
        room(&mut conns, MAX_OTHER_CONNECTIONS).await;
        let Some((stream, addr)) = accepted(&listener, Listener::Peer, &faults).await else { continue };
        let (tls, plain_beside) =
            tls.borrow().as_ref().map_or((None, None), |t| (t.peer.clone(), t.plain.then_some("peer")));
        let (inputs, token, hello, faults) = (inputs.clone(), token.clone(), hello.clone(), faults.clone());
        conns.spawn(async move {
            let handshake = async {
                let (mut stream, cert) = tls::accept(stream, tls.as_ref(), plain_beside).await?;
                let first = read_hello(&mut stream).await?;
                io::Result::Ok((stream, cert, first))
            };
            let (stream, cert, first) = match shake(handshake).await {
                Ok(shaken) => shaken,
                Err(error) => return faults.report(Fault::Handshake { from: addr, error }),
            };
            let refused = |reason| faults.report(Fault::Refused { from: addr, reason });
            let Some(theirs) = hello.check(&first, wire::Role::Peer) else {
                return refused("not a peer's hello for this service");
            };
            if token.as_ref().is_some_and(|token| !same(theirs.token(), token)) {
                return refused("wrong peer token");
            }
            let epoch = theirs.epoch();
            if !hello.same_cluster(epoch) {
                return refused("another cluster's epoch");
            }
            let Some(from) = NodeId::from_wire(theirs.node_id()) else { return refused("no node id") };
            if Some(from) == hello.node_id {
                return refused("this node's own id");
            }
            if peer_ids && !tls::names(cert.as_ref(), from) {
                return refused("its certificate doesn't name the node its hello says");
            }
            // Only read, but its writing half kept: dropping it would close the dialler's way in.
            let (mut reader, _writer) = stream.split();
            read_peer(&mut reader, (from, addr), epoch, &hello, &inputs, &faults).await;
        });
    }
}

/// The next connection on `listener`, or none if accepting failed (reported, and after a wait).
async fn accepted(listener: &TcpListener, which: Listener, faults: &OnFault) -> Option<(TcpStream, SocketAddr)> {
    match listener.accept().await {
        Ok(accepted) => Some(accepted),
        Err(error) => {
            faults.report(Fault::Accept { listener: which, error });
            // Out of file descriptors, say: not again at once, in a loop that holds a core.
            tokio::time::sleep(ACCEPT_RETRY).await;
            None
        }
    }
}

/// What `handshake` yields, if it does within [`HELLO_TIMEOUT`].
async fn shake<T>(handshake: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    let shaken = tokio::time::timeout(HELLO_TIMEOUT, handshake).await;
    shaken.unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::TimedOut, "no hello in time")))
}

/// Hands the node what a peer sends, until it sends something malformed, the connection fails,
/// or it's found of another cluster.
async fn read_peer(
    reader: &mut tls::ReadHalf,
    (from, addr): (NodeId, SocketAddr),
    epoch: u64,
    hello: &Hello,
    inputs: &mpsc::Sender<Input>,
    faults: &OnFault,
) {
    loop {
        let frame = read_valid_frame(reader).await;
        faults.malformed(&frame, addr);
        let Ok(frame) = frame else { return };
        // With the rest read whole meanwhile, as a client's are: a leader's acks from a
        // follower come many at once, each else an input of its own.
        let mut frames = vec![frame];
        let rest = read_buffered(reader, &mut frames).await;
        // Checked again as this node learns its epoch, or it changes: a connection from
        // another cluster's node is dropped then.
        if !hello.same_cluster(epoch) {
            let reason = "another cluster's epoch";
            return faults.report(Fault::Refused { from: addr, reason });
        }
        faults.malformed(&rest, addr);
        if inputs.send(Input::Peer(from, frames)).await.is_err() || rest.is_err() {
            return;
        }
    }
}

/// Waits until `conns` has fewer than `max` running, reaping the finished.
async fn room(conns: &mut JoinSet<()>, max: usize) {
    while conns.try_join_next().is_some() {}
    while conns.len() >= max {
        conns.join_next().await;
    }
}

/// What a client or operator listener's connections share.
#[derive(Clone)]
struct Gate {
    role: wire::Role,
    hello: Hello,
    /// The token their hellos must have, if there is one.
    token: Option<Arc<[u8]>>,
    /// The node's TLS, as it stands.
    tls: tls::Current,
    inputs: mpsc::Sender<Input>,
    /// How long a connection may say nothing: for a client the session timeout, by which its
    /// session is gone.
    idle: Option<Duration>,
    faults: OnFault,
}

impl Gate {
    fn listener(&self) -> Listener {
        if self.role == wire::Role::Admin { Listener::Admin } else { Listener::Client }
    }
}

/// The client listener's gate and the operators'. An operator's frames go on `inputs`, with
/// peers', not on `client_inputs`, so a backlogged leader that stops taking clients' still
/// answers operators; and an operator's connection is never timed out, where a client's is once
/// its session would be.
fn gates(
    hello: &Hello,
    tls: &tls::Current,
    client_inputs: mpsc::Sender<Input>,
    inputs: mpsc::Sender<Input>,
    session_timeout: Duration,
    admin_token: Option<Arc<[u8]>>,
    faults: &OnFault,
) -> (Gate, Gate) {
    let clients = Gate {
        role: wire::Role::Client,
        hello: hello.clone(),
        token: None,
        tls: tls.clone(),
        inputs: client_inputs,
        idle: Some(session_timeout),
        faults: faults.clone(),
    };
    let operators = Gate { role: wire::Role::Admin, token: admin_token, inputs, idle: None, ..clients.clone() };
    (clients, operators)
}

/// Takes clients or operators, through `gate`.
async fn accept(listener: TcpListener, gate: Gate, next_conn: Arc<AtomicU64>) {
    let max = if gate.role == wire::Role::Client { MAX_CLIENT_CONNECTIONS } else { MAX_OTHER_CONNECTIONS };
    let mut conns = JoinSet::new();
    loop {
        room(&mut conns, max).await;
        let Some((stream, _)) = accepted(&listener, gate.listener(), &gate.faults).await else { continue };
        let conn = next_conn.fetch_add(1, Ordering::Relaxed);
        conns.spawn(serve_connection(stream, conn, gate.clone()));
    }
}

/// A client's or operator's connection: hello each way, then frames in to the node and out from
/// it, until either side closes or nothing comes for `idle`.
async fn serve_connection(stream: TcpStream, conn: ConnId, gate: Gate) {
    let Gate { role, hello, token, tls, inputs, idle, .. } = gate;
    let admin = role == wire::Role::Admin;
    // The admin listener's TLS is each node's own: never plain beside it.
    let (tls, plain_beside) = match tls.borrow().as_ref() {
        Some(t) if admin => (Some(t.admin.clone()), None),
        Some(t) => (t.client.clone(), t.plain.then_some("client")),
        None => (None, None),
    };
    let handshake = async {
        let (mut stream, _) = tls::accept(stream, tls.as_ref(), plain_beside).await?;
        let first = read_hello(&mut stream).await?;
        io::Result::Ok((stream, first))
    };
    let Ok((stream, first)) = shake(handshake).await else { return };
    let (mut reader, mut writer) = stream.split();
    let Some(theirs) = hello.check(&first, role) else { return };
    if token.is_some_and(|token| !same(theirs.token(), &token)) {
        let mut refusal = Vec::new();
        codec::encode_frame(&wire::Unauthorized {}, &mut refusal).expect("empty");
        let _ = write_frames(&mut writer, [&refusal[..]]).await;
        return;
    }
    if write_frames(&mut writer, [&hello.frame(role, &[])[..]]).await.is_err() {
        return;
    }
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(MAX_QUEUED_FRAMES);
    if inputs.send(Input::Open(conn, tx)).await.is_err() {
        return;
    }
    let mut write = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            if writer.write_all(&frame).await.is_err() {
                return;
            }
            // Flushed (TLS may hold some back) once there's nothing more to write.
            if rx.is_empty() && writer.flush().await.is_err() {
                return;
            }
        }
    });
    let mut idle = idle.map(Idle::new);
    loop {
        tokio::select! {
            frame = read_within(&mut reader, idle.as_mut()) => {
                let Ok(frame) = frame else { break };
                // With the rest read whole meanwhile: one input for them all, not one a frame, which
                // a busy node's connections queued for.
                let mut frames = vec![frame];
                let rest = read_buffered(&mut reader, &mut frames).await;
                let input = if role == wire::Role::Admin { Input::Admin(conn, frames) } else { Input::Client(conn, frames) };
                if inputs.send(input).await.is_err() || rest.is_err() {
                    break;
                }
            }
            // The node dropped the connection, or writing failed.
            _ = &mut write => break,
        }
    }
    write.abort();
    let _ = inputs.send(Input::Closed(conn)).await;
}

/// The node `config` describes, from what's in its data directory: with its storage, a handle on
/// the directory's lock ([`Log::lock`]), and the clock it started at.
fn open_node<S: Service>(config: &Config, service: S) -> io::Result<(Node<S>, Storage, Arc<File>, Clock)> {
    let (mut storage, meta, snapshot, log) =
        Storage::open(&config.data_dir, config.log_fsync, config.node.raft.log_window_bytes)?;
    storage.snapshots_kept = config.node.snapshots_kept;
    if let Some(dropped) = crate::log::doubt(&config.data_dir.join("log"))? {
        config.on_fault.report(Fault::Doubt { dropped });
    }
    let mut clock = Clock::new();
    let mut node =
        Node::new(config.node.clone(), service, meta, snapshot.as_ref().map(|s| s.0.clone()), log, clock.now());
    if let Some((_, mut bytes)) = snapshot {
        node.restore(&mut bytes)?;
    }
    let lock = Arc::new(storage.log.lock()?);
    Ok((node, storage, lock, clock))
}

/// `sends` joined by connection, each connection's frames in order, for one send on its queue
/// rather than one a frame: a send each was a fifth of a busy leader's task, in the queue's
/// atomics, and woke the connection's writer as often. Each joined up to a frame's limit of bytes,
/// so that what a queue holds is bounded as it was, [`MAX_QUEUED_FRAMES`] of them.
fn by_connection(sends: Vec<(ConnId, Vec<u8>)>) -> Vec<(ConnId, Vec<u8>)> {
    let mut joined: Vec<(ConnId, Vec<u8>)> = Vec::new();
    // Where each connection's latest is in `joined`.
    let mut latest: HashMap<ConnId, usize> = HashMap::new();
    for (conn, frame) in sends {
        match latest.get(&conn) {
            Some(&at) if joined[at].1.len() + frame.len() <= MAX_FRAME_BYTES => {
                joined[at].1.extend_from_slice(&frame);
            }
            _ => {
                latest.insert(conn, joined.len());
                joined.push((conn, frame));
            }
        }
    }
    joined
}

/// Into `batch`, `first` and what else is queued, until they come to a frame's limit.
fn gather(first: Frame, rx: &mut mpsc::Receiver<Frame>, batch: &mut Vec<Frame>) {
    batch.clear();
    let mut bytes = first.len();
    batch.push(first);
    while bytes < MAX_FRAME_BYTES {
        let Ok(frame) = rx.try_recv() else { break };
        bytes += frame.len();
        batch.push(frame);
    }
}

/// The wait before dialling again after one of `redial` failed.
fn backoff(redial: Duration) -> Duration {
    (redial * 2).min(MAX_REDIAL)
}

/// Keeps a connection to a peer and writes what the node sends it, redialling when it drops,
/// less often the longer it's unreachable.
async fn dial_peer(
    addr: String,
    hello: Hello,
    token: Arc<[u8]>,
    tls: tls::Current,
    node: Option<NodeId>,
    mut rx: mpsc::Receiver<Frame>,
    faults: OnFault,
) {
    let failed = |error| faults.report(Fault::Peer { addr: addr.clone(), error });
    let mut batch = Vec::new();
    let mut redial = REDIAL;
    loop {
        let dial = tls.borrow().as_ref().and_then(|t| t.dial.clone());
        let connected = tokio::time::timeout(HELLO_TIMEOUT, tls::connect(&addr, dial.as_ref(), node)).await;
        let connected = connected.unwrap_or_else(|_| Err(io::Error::new(io::ErrorKind::TimedOut, "dial timed out")));
        let stream = match connected {
            Ok(stream) => stream,
            Err(error) => {
                failed(error);
                tokio::time::sleep(redial).await;
                redial = backoff(redial);
                continue;
            }
        };
        // Small frames gathered into fewer writes (over TLS, fewer records); an append with its
        // records, past the buffer, goes straight through, not copied again.
        let mut stream = BufWriter::with_capacity(PEER_WRITE_BUFFER_BYTES, stream);
        let epoch = hello.epoch();
        if let Err(error) = write_frames(&mut stream, [&hello.frame(wire::Role::Peer, &token)[..]]).await {
            failed(error);
            tokio::time::sleep(redial).await;
            redial = backoff(redial);
            continue;
        }
        redial = REDIAL;
        loop {
            let Some(frame) = rx.recv().await else { return };
            // Its epoch changed since its hello said: dialled again, for the peer to check the new
            // one. Else one that said none would go on being taken for one of any cluster.
            if hello.epoch() != epoch {
                break;
            }
            gather(frame, &mut rx, &mut batch);
            let written = async {
                for frame in &batch {
                    stream.write_all(frame).await?;
                }
                stream.flush().await
            };
            if let Err(error) = written.await {
                failed(error);
                break;
            }
        }
        tokio::time::sleep(REDIAL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A batch of `persist` and nothing to read.
    fn batch(persist: Vec<Persist>) -> pipeline::Batch {
        pipeline::Batch { persist, reads: Vec::new(), snapshot_reads: Vec::new(), captures: Vec::new() }
    }

    /// Interleaved connections' frames are joined by connection, each in order, and a join stops
    /// short of a frame's limit: what follows starts the next, sent after it.
    #[test]
    fn client_frames_are_joined_by_connection_in_order() {
        let sends = vec![(1, vec![1]), (2, vec![2]), (1, vec![3]), (2, vec![4]), (1, vec![5])];
        assert_eq!(by_connection(sends), vec![(1, vec![1, 3, 5]), (2, vec![2, 4])]);

        let half = MAX_FRAME_BYTES / 2;
        let sends = vec![(1, vec![1; half]), (1, vec![2; half]), (1, vec![3]), (2, vec![4])];
        let joined = by_connection(sends);
        let shape: Vec<(ConnId, usize)> = joined.iter().map(|(c, b)| (*c, b.len())).collect();
        assert_eq!(shape, vec![(1, MAX_FRAME_BYTES), (1, 1), (2, 1)]);
        assert_eq!(joined[1].1, vec![3], "after the full one");
    }

    /// Appends of `bytes`, in one batch.
    fn appends(bytes: usize) -> pipeline::Batch {
        batch(vec![Persist::Append(vec![0; bytes])])
    }

    /// Unsynced appends are written on the node's task up to MAX_INLINE_WRITE_BYTES, counted
    /// across batches; anything synced, bigger, read or not an append goes to a thread.
    #[test]
    fn only_small_unsynced_appends_are_written_inline() {
        let small = MAX_INLINE_WRITE_BYTES / 2;
        assert!(writes_inline(Fsync::Never, &[appends(100)]));
        assert!(writes_inline(Fsync::Never, &[appends(small), appends(MAX_INLINE_WRITE_BYTES - small)]));
        assert!(!writes_inline(Fsync::Never, &[appends(small), appends(MAX_INLINE_WRITE_BYTES - small + 1)]));
        assert!(!writes_inline(Fsync::Never, &[appends(MAX_INLINE_WRITE_BYTES + 1)]));
        assert!(!writes_inline(Fsync::EachBatch, &[appends(100)]));
        assert!(!writes_inline(Fsync::Never, &[batch(vec![Persist::Compact { log: 1, snapshot: 1 }])]));
        let mut read = appends(100);
        read.reads.push(1);
        assert!(!writes_inline(Fsync::Never, &[read]));
        let mut snapshot_read = appends(100);
        snapshot_read.snapshot_reads.push(SnapshotRead { index: 1, offset: 0 });
        assert!(!writes_inline(Fsync::Never, &[snapshot_read]));
        let mut capture = appends(100);
        capture.captures.push(node::Capture { conn: 1, request_id: 1, to: 1 });
        assert!(!writes_inline(Fsync::Never, &[capture]));
    }

    /// Appends from several batches are written together, and a batch's read still sees every
    /// append before it, its own included.
    #[test]
    fn a_writes_appends_are_joined_and_read_back() {
        let dir = tempfile::tempdir().unwrap();
        let (mut storage, ..) = Storage::open(dir.path(), Fsync::Never, usize::MAX).unwrap();
        let append = |index| {
            let mut records = Vec::new();
            crate::codec::Record { term: 1, index, payload: b"x" }.encode_into(&mut records);
            let (reads, snapshot_reads, captures) = (Vec::new(), Vec::new(), Vec::new());
            pipeline::Batch { persist: vec![Persist::Append(records)], reads, snapshot_reads, captures }
        };
        let read = pipeline::Batch { reads: vec![1], ..append(3) };
        let (reads, ..) = storage.write(&[append(1), append(2), read, append(4)]).unwrap();
        let indices: Vec<u64> = crate::codec::records(&reads[0]).map(|r| r.unwrap().index).collect();
        assert_eq!(indices, [1, 2, 3], "the read follows its own batch's append, not the next");
        assert_eq!(storage.log.next_index(), 5);
    }

    /// Records of `term` at `indices`, whose payload is the term.
    fn records(term: u64, indices: std::ops::RangeInclusive<u64>) -> Vec<u8> {
        let mut records = Vec::new();
        for index in indices {
            crate::codec::Record { term, index, payload: &term.to_le_bytes() }.encode_into(&mut records);
        }
        records
    }

    /// The `(index, term)` of each record in `bytes`.
    fn terms(bytes: &[u8]) -> Vec<(u64, u64)> {
        crate::codec::records(bytes).map(|r| r.unwrap()).map(|r| (r.index, r.term)).collect()
    }

    /// A follower whose log a new leader's replaces from an index on has the leader's records
    /// there, and its own before: appends gathered from the batches before are written before the
    /// truncation, those after it after, and a restart finds the same.
    #[test]
    fn a_truncation_falls_between_the_appends_around_it() {
        let dir = tempfile::tempdir().unwrap();
        let (mut storage, ..) = Storage::open(dir.path(), Fsync::EachBatch, usize::MAX).unwrap();
        let replaced = batch(vec![Persist::TruncateFrom(3), Persist::Append(records(2, 3..=3))]);
        storage.write(&[batch(vec![Persist::Append(records(1, 1..=4))]), replaced]).unwrap();
        let expected = [(1, 1), (2, 1), (3, 2)];
        assert_eq!(terms(&storage.log.read(1, usize::MAX).unwrap()), expected);
        drop(storage);

        let (mut storage, ..) = Storage::open(dir.path(), Fsync::EachBatch, usize::MAX).unwrap();
        assert_eq!(storage.log.next_index(), 4);
        assert_eq!(terms(&storage.log.read(1, usize::MAX).unwrap()), expected, "after a restart");
    }

    /// A log in doubt is still in doubt after a restart, until the node says to trust it: then it
    /// isn't, nor after the next.
    #[test]
    fn a_log_trusted_is_not_in_doubt_after_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let open = || Storage::open(dir.path(), Fsync::EachBatch, usize::MAX).unwrap().0;
        drop(open());
        std::fs::write(dir.path().join("log/00000000000000000001.log"), [0; 40]).unwrap();
        assert!(open().log.in_doubt());
        let mut storage = open();
        assert!(storage.log.in_doubt(), "still, after a restart");
        storage.write(&[batch(vec![Persist::Trust])]).unwrap();
        assert!(!storage.log.in_doubt());
        drop(storage);
        assert!(!open().log.in_doubt(), "nor after a restart");
    }

    /// A leader's snapshot that the log goes on from, agreeing with it, leaves the records after
    /// it, dropping only the segments it covers and the older snapshot; one that replaces the log
    /// leaves no records. Either way the snapshot is what a restart loads.
    #[test]
    fn a_snapshot_installed_keeps_the_log_after_it_unless_it_replaces_it() {
        for replace_log in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let snapshots = dir.path().join("snapshots");
            drop(Storage::open(dir.path(), Fsync::Never, usize::MAX).unwrap());
            // A segment a record.
            let mut log = Log::open_simulated(&dir.path().join("log"), 1, Vec::new(), |_| {}).unwrap();
            log.append(&records(1, 1..=5)).unwrap();
            drop(log);
            let save = |dir: &Path, index| {
                let writer: node::SnapshotWriter = Box::new(|out| out.write_all(b"state"));
                snapshot::save(dir, index, 1, Vec::new(), writer, false).unwrap()
            };
            save(&snapshots, 1);
            let leaders = save(tempfile::tempdir().unwrap().path(), 3);

            let (mut storage, ..) = Storage::open(dir.path(), Fsync::EachBatch, usize::MAX).unwrap();
            let chunk = |offset, bytes: &[u8]| Persist::SnapshotChunk { index: 3, offset, bytes: bytes.to_vec() };
            let install = Persist::InstallSnapshot { snapshot: leaders.clone(), replace_log };
            storage.write(&[batch(vec![chunk(0, b"sta"), chunk(3, b"te")]), batch(vec![install])]).unwrap();
            let next_index = if replace_log { 4 } else { 6 };
            // Before a restart too, which resets a log that disagrees with the snapshot.
            assert_eq!(storage.log.next_index(), next_index);
            drop(storage);

            let (mut storage, _, loaded, _) = Storage::open(dir.path(), Fsync::EachBatch, usize::MAX).unwrap();
            let (loaded, mut state) = loaded.expect("installed");
            assert_eq!(loaded, leaders);
            assert_eq!(io::read_to_string(&mut state).unwrap(), "state");
            let segment = |first: u64| dir.path().join(format!("log/{first:020}.log")).exists();
            assert_eq!([1, 2, 3].map(segment), [false; 3], "covered by the snapshot");
            assert_eq!(std::fs::read_dir(&snapshots).unwrap().count(), 1, "the older snapshot removed");
            assert_eq!(storage.log.next_index(), next_index, "after a restart");
            if !replace_log {
                assert_eq!(terms(&storage.log.read(4, 0).unwrap()), [(4, 1)]);
                assert_eq!(terms(&storage.log.read(5, 0).unwrap()), [(5, 1)]);
            }
        }
    }

    /// A capture in a batch sees the batch's appends, and starts after the snapshot: here a log
    /// that holds nothing before it.
    #[test]
    fn a_capture_sees_its_batchs_appends() {
        let dir = tempfile::tempdir().unwrap();
        let (mut storage, ..) = Storage::open(dir.path(), Fsync::Never, usize::MAX).unwrap();
        snapshot::save(&dir.path().join("snapshots"), 3, 1, Vec::new(), Box::new(|_| Ok(())), false).unwrap();
        storage.log.reset(4).unwrap();
        let mut records = Vec::new();
        for index in [4, 5] {
            crate::codec::Record { term: 1, index, payload: b"x" }.encode_into(&mut records);
        }
        let capture = node::Capture { conn: 9, request_id: 1, to: 5 };
        let (reads, snapshot_reads) = (Vec::new(), Vec::new());
        let batch =
            pipeline::Batch { persist: vec![Persist::Append(records)], reads, snapshot_reads, captures: vec![capture] };
        let (.., captured) = storage.write(&[batch]).unwrap();
        let (conn, frame) = &captured[0];
        let Some((wire::Decoded::Captured(m), _)) = codec::decode_frame(frame).unwrap() else { panic!() };
        let detail = String::from_utf8_lossy(m.detail()).into_owned();
        assert_eq!((*conn, m.refused(), m.snapshot_index(), m.to()), (9, 0, 3, 5), "{detail}");
        assert!(Path::new(&detail).join("log").join(format!("{:020}.log", 4)).exists());
    }

    /// An unreachable peer is dialled less and less often, but at least once a [`MAX_REDIAL`].
    #[test]
    fn redials_back_off_to_a_ceiling() {
        let waits: Vec<_> = std::iter::successors(Some(REDIAL), |&r| Some(backoff(r))).take(6).collect();
        let ms = |n| Duration::from_millis(n);
        assert_eq!(waits, [ms(100), ms(200), ms(400), ms(800), ms(1000), ms(1000)]);
    }

    /// Frames queued for a peer are written together up to a frame's limit, the rest left for the
    /// next write; and a write is of whatever's queued, one frame or more.
    #[test]
    fn frames_to_a_peer_are_gathered_up_to_a_frames_limit() {
        let (tx, mut rx) = mpsc::channel(8);
        let quarter = || Frame::new(vec![0; MAX_FRAME_BYTES / 4]);
        for _ in 0..6 {
            tx.try_send(quarter()).unwrap();
        }
        let mut batch = vec![quarter()];
        gather(rx.try_recv().unwrap(), &mut rx, &mut batch);
        assert_eq!(batch.len(), 4, "the one before, cleared");
        gather(rx.try_recv().unwrap(), &mut rx, &mut batch);
        assert_eq!(batch.len(), 2, "the rest");
        tx.try_send(quarter()).unwrap();
        gather(Frame::new(vec![0; 1]), &mut rx, &mut batch);
        assert_eq!(batch.len(), 2);
    }

    /// Peers are of one cluster unless both know its epoch, and they differ: a node that knows
    /// none yet (joining, or a new cluster's before its first leader names it) talks to any.
    #[test]
    fn peers_of_another_epoch_are_of_another_cluster() {
        let hello = |epoch| Hello { service_id: 1, node_id: Some(NodeId(1)), epoch: Arc::new(AtomicU64::new(epoch)) };
        assert!(hello(7).same_cluster(7));
        assert!(!hello(7).same_cluster(8));
        assert!(hello(7).same_cluster(0));
        assert!(hello(0).same_cluster(8));
        let ours = hello(0);
        let theirs = 8;
        assert!(ours.same_cluster(theirs));
        ours.epoch.store(7, Ordering::Relaxed);
        assert!(!ours.same_cluster(theirs), "once this node learns its epoch");
    }

    /// What has arrived whole is read without waiting: the frames after the first, an unknown
    /// one skipped, up to one only half arrived, which waits; at most `MAX_FRAMES_AN_INPUT`; and
    /// a malformed one fails after those before it.
    #[tokio::test]
    async fn frames_read_whole_are_taken_together() {
        let keepalive = |session| {
            let mut frame = Vec::new();
            codec::encode_frame(&wire::KeepAlive { session }, &mut frame).unwrap();
            frame
        };
        let mut unknown = keepalive(9);
        unknown[6..8].copy_from_slice(&999_u16.to_le_bytes());
        let half = keepalive(4);
        let bytes = [keepalive(1), keepalive(2), unknown, keepalive(3), half[..half.len() - 1].to_vec()].concat();
        let reader =
            |bytes: Vec<u8>| -> tls::ReadHalf { tokio::io::BufReader::new(Box::new(std::io::Cursor::new(bytes))) };
        let mut ours = reader(bytes);
        let mut frames = vec![read_frame(&mut ours).await.unwrap()];
        read_buffered(&mut ours, &mut frames).await.unwrap();
        assert_eq!(frames, [keepalive(1), keepalive(2), keepalive(3)]);
        assert!(!whole_frame(ours.buffer()), "the half arrived waits");

        // A buffer is filled by the read of a connection's first frame.
        let mut ours = reader(vec![keepalive(1); MAX_FRAMES_AN_INPUT + 1].concat());
        let mut frames = vec![read_frame(&mut ours).await.unwrap()];
        read_buffered(&mut ours, &mut frames).await.unwrap();
        assert_eq!(frames.len(), MAX_FRAMES_AN_INPUT, "though more had arrived");
        assert!(whole_frame(ours.buffer()));

        let mut malformed = keepalive(2);
        malformed[8..10].copy_from_slice(&7_u16.to_le_bytes());
        let mut ours = reader([keepalive(1), malformed, keepalive(3)].concat());
        let mut frames = vec![read_frame(&mut ours).await.unwrap()];
        assert!(read_buffered(&mut ours, &mut frames).await.is_err());
        assert_eq!(frames, [keepalive(1)], "those before it");
    }

    /// A peer's frames before a malformed one reach the node, and none after: it's dropped there,
    /// and reported. None at all from a peer found of another cluster, refused as one.
    #[tokio::test]
    async fn a_peer_is_read_up_to_a_malformed_frame() {
        let keepalive = |session| {
            let mut frame = Vec::new();
            codec::encode_frame(&wire::KeepAlive { session }, &mut frame).unwrap();
            frame
        };
        let mut malformed = keepalive(2);
        malformed[8..10].copy_from_slice(&7_u16.to_le_bytes());
        let bytes = [keepalive(1), malformed, keepalive(3)].concat();
        let reader = || -> tls::ReadHalf { tokio::io::BufReader::new(Box::new(std::io::Cursor::new(bytes.clone()))) };
        let hello = Hello { service_id: 1, node_id: Some(NodeId(1)), epoch: Arc::new(AtomicU64::new(7)) };
        let (inputs, mut taken) = mpsc::channel(8);
        let reported = Arc::new(std::sync::Mutex::new(Vec::new()));
        let faults = OnFault::new({
            let reported = reported.clone();
            move |fault| reported.lock().unwrap().push(fault.to_string())
        });
        let from = (NodeId(2), "10.0.0.2:7000".parse().unwrap());
        read_peer(&mut reader(), from, 7, &hello, &inputs, &faults).await;
        let Ok(Input::Peer(NodeId(2), frames)) = taken.try_recv() else { panic!("the frame before it") };
        assert_eq!(frames, [keepalive(1)]);
        assert!(taken.try_recv().is_err(), "none after it");
        assert_eq!(
            reported.lock().unwrap().drain(..).collect::<Vec<_>>(),
            ["peer listener: 10.0.0.2:7000: malformed frame"]
        );

        read_peer(&mut reader(), from, 8, &hello, &inputs, &faults).await;
        assert!(taken.try_recv().is_err(), "another cluster's");
        let refused = "peer listener: 10.0.0.2:7000: refused: another cluster's epoch";
        assert_eq!(reported.lock().unwrap().drain(..).collect::<Vec<_>>(), [refused]);
    }

    /// A fault like one reported within [`FAULT_QUIET`] isn't reported: like by kind and IP
    /// address, not port. After it, it is again; and a full memory forgets, not refuses.
    #[test]
    fn a_fault_is_reported_once_a_quiet_spell() {
        let calls = Arc::new(AtomicU64::new(0));
        let faults = OnFault::new({
            let calls = calls.clone();
            move |_| {
                calls.fetch_add(1, Ordering::Relaxed);
            }
        });
        let refused = |from: &str| Fault::Refused { from: from.parse().unwrap(), reason: "wrong peer token" };
        faults.report(refused("10.0.0.2:5001"));
        faults.report(refused("10.0.0.2:5002"));
        assert_eq!(calls.load(Ordering::Relaxed), 1, "the same peer, redialled");
        faults.report(refused("10.0.0.3:5001"));
        faults.report(Fault::Malformed { from: "10.0.0.2:5003".parse().unwrap() });
        assert_eq!(calls.load(Ordering::Relaxed), 3, "another peer, another kind");

        let now = Instant::now();
        let key = refused("10.0.0.2:1").key();
        assert!(!faults.due(key.clone(), now + FAULT_QUIET / 2));
        assert!(faults.due(key.clone(), now + FAULT_QUIET), "due again after the quiet spell");
        for ip in 0..MAX_FAULTS_REMEMBERED {
            assert!(faults.due(("refused", format!("10.1.0.{ip}")), now + FAULT_QUIET));
        }
        assert!(faults.reported.lock().unwrap().len() <= MAX_FAULTS_REMEMBERED);
    }

    /// A connection from a newer node isn't dropped for a message this one doesn't know: it's
    /// skipped, and the next read.
    #[tokio::test]
    async fn a_frame_of_an_unknown_type_is_skipped() {
        let mut unknown = Vec::new();
        codec::encode_frame(&wire::KeepAlive { session: 1 }, &mut unknown).unwrap();
        unknown[6..8].copy_from_slice(&999_u16.to_le_bytes());
        let mut known = Vec::new();
        codec::encode_frame(&wire::KeepAlive { session: 2 }, &mut known).unwrap();
        let bytes = [unknown, known.clone()].concat();
        assert_eq!(read_valid_frame(&mut &bytes[..]).await.unwrap(), known);

        let mut malformed = known.clone();
        malformed[8..10].copy_from_slice(&7_u16.to_le_bytes());
        // A frame after it, so a malformed one skipped would read that, not fail at the end.
        let bytes = [malformed, known].concat();
        let read = read_valid_frame(&mut &bytes[..]).await;
        assert_eq!(read.unwrap_err().kind(), io::ErrorKind::InvalidData, "another schema's");
    }

    /// A frame up to `MAX_FRAME_BYTES` is read; one longer is refused by its length, before
    /// anything is allocated for it.
    #[tokio::test]
    async fn a_frame_over_the_limit_is_refused() {
        let at_limit = [&u32::try_from(MAX_FRAME_BYTES).unwrap().to_le_bytes()[..], &vec![0; MAX_FRAME_BYTES]].concat();
        assert_eq!(read_frame(&mut &at_limit[..]).await.unwrap(), at_limit);
        let over = u32::try_from(MAX_FRAME_BYTES + 1).unwrap().to_le_bytes();
        let read = read_frame(&mut &over[..]).await;
        assert_eq!(read.unwrap_err().kind(), io::ErrorKind::InvalidData, "by its length, not for want of bytes");
    }

    /// A hello with the longest token is taken; a first frame longer than a hello can be is
    /// refused by its length, before anything is allocated for it.
    #[tokio::test]
    async fn a_first_frame_longer_than_a_hello_is_refused() {
        let hello = Hello { service_id: 7, node_id: None, epoch: Arc::new(AtomicU64::new(0)) };
        let longest = hello.frame(wire::Role::Client, &[b't'; MAX_TOKEN_BYTES]);
        assert!(longest.len() <= MAX_HELLO_BYTES, "{} bytes", longest.len());
        assert_eq!(read_hello(&mut &longest[..]).await.unwrap(), longest);
        let over = u32::try_from(MAX_HELLO_BYTES + 1).unwrap().to_le_bytes();
        let read = read_hello(&mut &over[..]).await;
        assert_eq!(read.unwrap_err().kind(), io::ErrorKind::InvalidData, "by its length, not for want of bytes");
    }

    /// Tokens match only byte for byte: one of the same length a byte off doesn't, wherever it is.
    #[test]
    fn a_token_matches_only_byte_for_byte() {
        assert!(same(b"secret", b"secret"));
        assert!(!same(b"secret", b"secreT"));
        assert!(!same(b"secret", b"Secret"));
        assert!(!same(b"secret", b"secret!"));
        assert!(!same(b"ab", b"ba"), "differences that cancel out");
        assert!(same(b"", b""));
    }

    /// A hello is taken only with the magic, the service and the role expected.
    #[test]
    fn a_hello_is_taken_only_for_this_service_and_role() {
        let ours = Hello { service_id: 7, node_id: None, epoch: Arc::new(AtomicU64::new(0)) };
        let other_service = Hello { service_id: 8, ..ours.clone() };
        assert!(ours.check(&ours.frame(wire::Role::Client, b""), wire::Role::Client).is_some());
        assert!(ours.check(&ours.frame(wire::Role::Client, b""), wire::Role::Peer).is_none(), "another role");
        assert!(ours.check(&other_service.frame(wire::Role::Client, b""), wire::Role::Client).is_none());
        let mut frame = Vec::new();
        let hello =
            wire::Hello { magic: MAGIC ^ 1, service_id: 7, role: wire::Role::Client, node_id: 0, epoch: 0, token: b"" };
        codec::encode_frame(&hello, &mut frame).unwrap();
        assert!(ours.check(&frame, wire::Role::Client).is_none(), "another magic");
    }

    /// A token as long as a hello carries is taken; one longer is refused as the node starts.
    #[test]
    fn a_token_longer_than_a_hello_carries_is_refused() {
        let unused = "127.0.0.1:1".parse().unwrap();
        let node = node::Config::new(NodeId(1), Vec::new());
        let config = |admin: usize, peer: usize| Config {
            admin_token: Some(vec![b'a'; admin]),
            peer_token: Some(vec![b'p'; peer]),
            ..Config::new(node.clone(), 1, "unused", Vec::new(), unused, unused)
        };
        assert!(check_tokens(&config(MAX_TOKEN_BYTES, MAX_TOKEN_BYTES)).is_ok());
        // The other at the limit, taken: the one over it is what's refused.
        for (admin, peer) in [(MAX_TOKEN_BYTES + 1, MAX_TOKEN_BYTES), (MAX_TOKEN_BYTES, MAX_TOKEN_BYTES + 1)] {
            assert_eq!(check_tokens(&config(admin, peer)).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        }
    }

    /// A listener at its limit waits for a connection to close before it takes another.
    #[tokio::test]
    async fn a_listener_at_its_limit_waits_for_room() {
        let mut conns = JoinSet::new();
        let (close, closed) = tokio::sync::oneshot::channel::<()>();
        conns.spawn(async {
            let _ = closed.await;
        });
        conns.spawn(std::future::pending());
        let wait = Duration::from_millis(50);
        tokio::time::timeout(wait, room(&mut conns, 3)).await.expect("room under the limit");
        assert!(tokio::time::timeout(wait, room(&mut conns, 2)).await.is_err(), "none at the limit");
        close.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), room(&mut conns, 2)).await.expect("room once one closes");
        assert_eq!(conns.len(), 1, "the closed one reaped");
    }

    /// Operators' frames go on the node's own queue, not clients', and their connections are never
    /// timed out; clients' are after the session timeout. Each gate has its own role and token.
    #[test]
    fn operators_are_on_the_nodes_queue_and_never_idle() {
        let (tls, _reloading) = tls::start(None, OnFault::default()).unwrap();
        let hello = Hello { service_id: 7, node_id: Some(NodeId(1)), epoch: Arc::new(AtomicU64::new(0)) };
        let ((inputs, mut taken), (client_inputs, mut clients_taken)) = (mpsc::channel(1), mpsc::channel(1));
        let timeout = Duration::from_secs(9);
        let (clients, operators) =
            gates(&hello, &tls, client_inputs, inputs, timeout, Some(Arc::from(&b"t"[..])), &OnFault::default());
        assert_eq!((clients.idle, operators.idle), (Some(timeout), None));
        assert_eq!((clients.role, operators.role), (wire::Role::Client, wire::Role::Admin));
        assert_eq!((clients.token.as_deref(), operators.token.as_deref()), (None, Some(&b"t"[..])));
        operators.inputs.try_send(Input::Closed(1)).unwrap();
        clients.inputs.try_send(Input::Closed(2)).unwrap();
        assert!(matches!(taken.try_recv(), Ok(Input::Closed(1))));
        assert!(matches!(clients_taken.try_recv(), Ok(Input::Closed(2))));
    }

    /// A connection that says nothing for `idle` fails to read; with no `idle`, it waits on.
    #[tokio::test]
    async fn a_silent_connection_times_out() {
        let (_theirs, mut ours) = tokio::io::duplex(64);
        let idle = Duration::from_millis(50);
        let read = read_within(&mut ours, Some(&mut Idle::new(idle))).await;
        assert_eq!(read.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(tokio::time::timeout(idle * 2, read_within(&mut ours, None)).await.is_err(), "no idle limit");
    }

    /// Frames coming within the limit of each other keep a connection open well past it, its timer
    /// firing early and moving on; a frame written in halves either side of a firing is read
    /// whole; and once they stop, it times out, not before the limit after the last.
    #[tokio::test]
    async fn frames_keep_a_connection_open() {
        let (mut theirs, mut ours) = tokio::io::duplex(1024);
        let limit = Duration::from_millis(100);
        let mut idle = Idle::new(limit);
        let mut frame = Vec::new();
        codec::encode_frame(&wire::Unauthorized {}, &mut frame).unwrap();
        let start = tokio::time::Instant::now();
        // In tenths of the limit, from the start: whole frames 0.6 apart, the second in halves
        // either side of the timer's first firing, at 1.0.
        let (first, second) = frame.split_at(3);
        let writes =
            [(6, &frame[..]), (8, first), (12, second), (18, &frame), (24, &frame), (30, &frame), (36, &frame)];
        let writer = {
            let writes = writes.map(|(at, bytes)| (start + limit * at / 10, bytes.to_vec()));
            tokio::spawn(async move {
                for (at, bytes) in writes {
                    tokio::time::sleep_until(at).await;
                    theirs.write_all(&bytes).await.unwrap();
                }
                theirs
            })
        };
        for _ in 0..6 {
            assert_eq!(read_within(&mut ours, Some(&mut idle)).await.unwrap(), frame);
        }
        assert!(start.elapsed() > limit * 3, "open past the limit");
        let _theirs = writer.await.unwrap();
        let last = tokio::time::Instant::now();
        let read = read_within(&mut ours, Some(&mut idle)).await;
        assert_eq!(read.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(last.elapsed() >= limit * 9 / 10, "not before the limit after the last frame");
    }

    const SECOND: u64 = 1_000_000_000;

    /// Slewed toward the wall clock at most 500 ppm, either way, so it closes a gap without
    /// jumping and never goes backwards.
    #[test]
    fn the_clock_slews_toward_the_wall_clock() {
        let base = 1_700_000_000 * SECOND;
        let mut clock = Slewed::new(base);
        // The wall clock is a millisecond ahead: closed over two seconds, half a millisecond each.
        assert_eq!(clock.advance(SECOND, base + SECOND + 1_000_000), base + SECOND + 500_000);
        assert_eq!(clock.advance(2 * SECOND, base + 2 * SECOND + 1_000_000), base + 2 * SECOND + 1_000_000);
        // Stepped back an hour: it runs slow, never back.
        let at = clock.advance(3 * SECOND, base - 3600 * SECOND);
        assert_eq!(at, base + 3 * SECOND + 1_000_000 - 500_000);
        // A monotonic reading behind the last changes nothing.
        assert_eq!(clock.advance(SECOND, base), at);
        // A gap narrower than a second's slew is closed at once, either way.
        let free = at + SECOND;
        assert_eq!(clock.advance(4 * SECOND, free + 100), free + 100);
        assert_eq!(clock.advance(5 * SECOND, free + SECOND - 100), free + SECOND - 100);
    }

    /// The driver's clock starts at the wall clock, and a cluster time ahead is due that far
    /// ahead on the monotonic clock.
    #[test]
    fn the_drivers_clock_starts_at_the_wall_clock() {
        let mut clock = Clock::new();
        // Read here, not by `wall_ns`, which is what's checked.
        let wall = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()).unwrap();
        let gap = clock.now().abs_diff(wall);
        assert!(gap < SECOND, "{gap} ns from the wall clock");
        let ahead = Duration::from_millis(500);
        let now = clock.now();
        let due = clock.instant(now + crate::raft::nanos(ahead));
        let from_now = due.saturating_duration_since(Instant::now());
        assert!(from_now > ahead / 2 && from_now <= ahead, "due in {from_now:?}");
    }

    struct Nothing;

    impl Service for Nothing {
        fn on_message(&mut self, _: &mut node::Ctx, _: node::SessionId, _: &[u8]) {}
        fn snapshot(&self) -> node::SnapshotWriter {
            Box::new(|_| Ok(()))
        }
        fn restore(&mut self, _: &mut dyn io::Read) -> io::Result<()> {
            Ok(())
        }
    }

    /// A node that starts in doubt says so, and what it dropped: on the start that drops it, and
    /// on those after until the doubt ends. One not in doubt says nothing.
    #[test]
    fn a_start_in_doubt_is_a_fault() {
        let dir = tempfile::tempdir().unwrap();
        let reported = Arc::new(std::sync::Mutex::new(Vec::new()));
        let start = || {
            let unused = "127.0.0.1:1".parse().unwrap();
            let node = node::Config::new(NodeId(1), vec![Member::new(NodeId(1), "", "", "")]);
            let mut config = Config::new(node, 1, dir.path(), Vec::new(), unused, unused);
            config.on_fault = OnFault::new({
                let reported = reported.clone();
                move |fault| reported.lock().unwrap().push(fault.to_string())
            });
            drop(open_node(&config, Nothing).unwrap());
            std::mem::take(&mut *reported.lock().unwrap())
        };
        assert!(start().is_empty());
        std::fs::write(dir.path().join("log/00000000000000000001.log"), [0; 40]).unwrap();
        let fault = "log in doubt: kept no entries, dropped 40 bytes from byte 0 of segment 1, with no whole entry";
        assert_eq!(start(), [fault]);
        assert_eq!(start(), [fault]);
        std::fs::write(dir.path().join("log/doubt"), "").unwrap();
        assert_eq!(start(), ["log in doubt: damage was dropped"]);
        std::fs::remove_file(dir.path().join("log/doubt")).unwrap();
        assert!(start().is_empty());
    }

    /// The core of node 1 of `members`, its files in `dir`, dialling no one, and its queue.
    fn core(dir: &Path, members: u8) -> (Core<Nothing>, mpsc::Receiver<Input>) {
        let unused = "127.0.0.1:1".parse().unwrap();
        let members = (1..=members).map(|id| Member::new(NodeId(id), "", "", "")).collect();
        let mut node = node::Config::new(NodeId(1), members);
        (node.raft.election_timeout, node.raft.heartbeat) = (Duration::from_millis(100), Duration::from_millis(20));
        let config = Config::new(node, 1, dir, Vec::new(), unused, unused);
        let (node, storage, lock, clock) = open_node(&config, Nothing).unwrap();
        let (inputs, rx) = mpsc::channel(MAX_QUEUED_INPUTS);
        let core = Core {
            node,
            snapshots: storage.snapshots.clone(),
            storage: Some(storage),
            pipeline: Pipeline::default(),
            writing: None,
            fsync: config.log_fsync,
            written_inline: None,
            lock,
            inputs,
            clock,
            published: Instant::now(),
            hello: Hello { service_id: 1, node_id: Some(NodeId(1)), epoch: Arc::new(AtomicU64::new(0)) },
            peer_token: Arc::from(&[][..]),
            tls: tls::start(None, OnFault::default()).unwrap().0,
            peer_ids: false,
            contacts: Vec::new(),
            peers: HashMap::new(),
            dials: JoinSet::new(),
            peer_io: tokio::runtime::Handle::current(),
            conns: HashMap::new(),
            faults: OnFault::default(),
        };
        (core, rx)
    }

    /// Carries out what `core`'s node has to do until there's nothing left, its disk working.
    async fn settle(core: &mut Core<Nothing>) {
        loop {
            core.flush();
            let written = match core.writing.take() {
                Some(writing) => writing.await.unwrap(),
                None => match core.written_inline.take() {
                    Some(written) => written,
                    None => return,
                },
            };
            core.written(written).unwrap();
        }
    }

    /// Runs `core` on `input` until it sends a frame, to node 2 or connection 1, that `is_answer`,
    /// or stops: how it stopped, and whether it sent one.
    async fn answers(
        mut core: Core<Nothing>,
        rx: mpsc::Receiver<Input>,
        input: Input,
        is_answer: fn(&wire::Decoded<'_>) -> bool,
    ) -> (io::Result<()>, bool) {
        let (to_peer, mut peer_sent) = mpsc::channel(MAX_QUEUED_FRAMES);
        let idle = tokio::spawn(std::future::pending::<()>()).abort_handle();
        core.peers.insert(NodeId(2), (String::new(), to_peer, idle));
        let (to_client, mut client_sent) = mpsc::channel(MAX_QUEUED_FRAMES);
        core.conns.insert(1, to_client);
        core.inputs.try_send(input).unwrap();
        let (_clients, client_rx) = mpsc::channel(1);

        let answered = |frames: &[u8]| {
            let mut rest = frames;
            while let Some((message, used)) = codec::decode_frame(rest).unwrap() {
                if is_answer(&message) {
                    return true;
                }
                rest = &rest[used..];
            }
            false
        };
        let mut seen = false;
        let stop = async {
            while !seen {
                seen = tokio::select! {
                    Some(frame) = peer_sent.recv() => answered(&frame),
                    Some(frames) = client_sent.recv() => answered(&frames),
                };
            }
        };
        let run = core.run(rx, client_rx, stop, Duration::ZERO);
        let stopped = tokio::time::timeout(Duration::from_secs(10), run).await.expect("answers, or stops");
        // What it sent as it stopped.
        while let Ok(frame) = peer_sent.try_recv() {
            seen |= answered(&frame);
        }
        while let Ok(frames) = client_sent.try_recv() {
            seen |= answered(&frames);
        }
        (stopped, seen)
    }

    fn frame(message: &impl turbofan_sbe::Encode) -> Vec<u8> {
        let mut frame = Vec::new();
        codec::encode_frame(message, &mut frame).unwrap();
        frame
    }

    /// A follower whose disk fails to write or sync an append, or a vote, stops with the error,
    /// and never acknowledges the append or casts the vote. Started again, its disk working, it has
    /// what it acknowledged before and nothing of what failed, and answers the same request.
    #[tokio::test]
    async fn a_follower_whose_disk_fails_promises_nothing_and_stops() {
        let append = |index| {
            let entries = records(1, index..=index);
            let append = wire::AppendEntries {
                term: 1,
                leader: 2,
                prev_index: index - 1,
                prev_term: u64::from(index > 1),
                commit: 0,
                count: 1,
                last_index: index,
                read_round: 0,
                entries: &entries,
            };
            Input::Peer(NodeId(2), vec![frame(&append)])
        };
        // A handover's: granted though it has just heard from a leader.
        let vote = || {
            let (term, candidate, last_index, last_term) = (2, 2, 1, 1);
            let ask = wire::RequestVote { term, candidate, last_index, last_term, pre_vote: 0, round: 0, handover: 1 };
            Input::Peer(NodeId(2), vec![frame(&ask)])
        };
        let acked =
            |m: &wire::Decoded<'_>| matches!(m, wire::Decoded::AppendAck(m) if m.success() == 1 && m.index() == 2);
        let voted =
            |m: &wire::Decoded<'_>| matches!(m, wire::Decoded::Vote(m) if m.granted() == 1 && m.pre_vote() == 0);
        type Case<'a> = (&'a str, fn(&mut Storage), Fsync, &'a dyn Fn() -> Input, fn(&wire::Decoded<'_>) -> bool);
        let second = || append(2);
        let cases: [Case<'_>; 5] = [
            ("append's write", |s| s.log.fail_writes(), Fsync::EachBatch, &second, acked),
            // Written on the node's task.
            ("append's write, inline", |s| s.log.fail_writes(), Fsync::Never, &second, acked),
            ("append's sync", |s| s.log.fail_syncs(), Fsync::EachBatch, &second, acked),
            ("vote's write", |s| s.meta.fail_saves(false), Fsync::EachBatch, &vote, voted),
            ("vote's sync", |s| s.meta.fail_saves(true), Fsync::EachBatch, &vote, voted),
        ];
        for (what, fail, fsync, input, is_answer) in cases {
            let dir = tempfile::tempdir().unwrap();
            let (mut first, rx) = core(dir.path(), 3);
            first.handle(append(1)).unwrap();
            settle(&mut first).await;
            first.fsync = fsync;
            fail(first.storage.as_mut().expect("nothing being written"));
            let (stopped, answered) = answers(first, rx, input(), is_answer).await;
            assert!(stopped.is_err(), "{what} failed, and it went on");
            assert!(!answered, "{what} failed, and it answered");

            let (again, rx) = core(dir.path(), 3);
            assert_eq!(again.node.raft().last_index(), 1, "{what}: what it acknowledged, and no more");
            assert_eq!(again.node.raft().term(), 1, "{what}");
            let (stopped, answered) = answers(again, rx, input(), is_answer).await;
            assert!(stopped.is_ok(), "{what}, started again: {stopped:?}");
            assert!(answered, "{what}: answered, its disk working");
        }
    }

    /// A node alone in its cluster whose disk fails stops with the error, telling no client its
    /// session opened, nor an operator a snapshot was taken; started again, its disk working, it
    /// does as asked.
    #[tokio::test]
    async fn a_lone_leader_whose_disk_fails_answers_no_one_and_stops() {
        let connect = || Input::Client(1, vec![frame(&wire::Connect { credentials: b"" })]);
        let snapshot = || Input::Admin(1, vec![frame(&wire::SnapshotRequest { request_id: 1 })]);
        type Case<'a> = (&'a str, fn(&mut Core<Nothing>), &'a dyn Fn() -> Input, fn(&wire::Decoded<'_>) -> bool);
        let cases: [Case<'_>; 3] = [
            (
                "log's write",
                |c| c.storage.as_mut().unwrap().log.fail_writes(),
                &connect,
                |m| matches!(m, wire::Decoded::Opened(_)),
            ),
            (
                "log's sync",
                |c| c.storage.as_mut().unwrap().log.fail_syncs(),
                &connect,
                |m| matches!(m, wire::Decoded::Opened(_)),
            ),
            (
                "snapshot's save",
                |c| std::fs::remove_dir_all(&c.snapshots).unwrap(),
                &snapshot,
                |m| matches!(m, wire::Decoded::SnapshotTaken(_)),
            ),
        ];
        for (what, fail, input, is_answer) in cases {
            let dir = tempfile::tempdir().unwrap();
            for fails in [true, false] {
                let (mut core, rx) = core(dir.path(), 1);
                let due = core.node.next_deadline();
                core.node.on_tick(due);
                settle(&mut core).await;
                assert_eq!(core.node.raft().role(), Role::Leader);
                if fails {
                    fail(&mut core);
                }
                let (stopped, answered) = answers(core, rx, input(), is_answer).await;
                assert_eq!(stopped.is_err(), fails, "{what}: {stopped:?}");
                assert_eq!(answered, !fails, "{what}");
            }
        }
    }

    /// A leader held up for longer than an election timeout, a follower's ack queued meanwhile,
    /// still leads: it takes the ack before it checks it has a quorum. With none queued, it
    /// stands down.
    #[tokio::test]
    async fn a_leader_held_up_takes_the_acks_queued_before_it_ticks() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, mut rx) = core(dir.path(), 3);
        let from_2 = |message: &dyn Fn(&mut Vec<u8>)| {
            let mut frame = Vec::new();
            message(&mut frame);
            Input::Peer(NodeId(2), vec![frame])
        };
        let round = core.node.next_deadline();
        core.node.on_tick(round);
        for (term, pre_vote) in [(0, 1), (1, 0)] {
            let vote = wire::Vote { term, granted: 1, pre_vote, doubt: 0, round };
            core.handle(from_2(&|frame| codec::encode_frame(&vote, frame).unwrap())).unwrap();
        }
        assert_eq!(core.node.raft().role(), Role::Leader);

        let ack = wire::AppendAck {
            term: 1,
            success: 1,
            index: 0,
            snapshot_index: 0,
            protocol: 0,
            service_version: 0,
            prev_index: 0,
            read_round: 0,
            lease_window: 0,
        };
        // Past the deadline the clock was put forward to above, and an election timeout more.
        let held_up = Duration::from_millis(350);
        std::thread::sleep(held_up);
        core.inputs.try_send(from_2(&|frame| codec::encode_frame(&ack, frame).unwrap())).unwrap();
        core.tick(&mut rx).unwrap();
        assert_eq!(core.node.raft().role(), Role::Leader, "it had an ack waiting");
        std::thread::sleep(held_up);
        core.tick(&mut rx).unwrap();
        assert_eq!(core.node.raft().role(), Role::Follower, "it had none");
    }

    /// A node configured wrong doesn't serve: its error is returned.
    #[tokio::test]
    async fn serve_returns_why_it_cant_start() {
        let unused = "127.0.0.1:1".parse().unwrap();
        let mut config = Config::new(node::Config::new(NodeId(1), Vec::new()), 1, "unused", Vec::new(), unused, unused);
        config.admin_token = Some(vec![b'a'; MAX_TOKEN_BYTES + 1]);
        let served = tokio::time::timeout(Duration::from_secs(5), serve(config, Nothing)).await;
        assert_eq!(served.expect("returned at once").unwrap_err().kind(), io::ErrorKind::InvalidInput);
    }

    /// What a node with id 2 and the peer token `right` does with a connection to its peer listener
    /// that says `first`, then a frame that decodes: the node it takes it as, its frame handed on,
    /// or why it refuses it, the connection closed.
    async fn dialled_in(first: Vec<u8>) -> Result<NodeId, &'static str> {
        let (tls, _reloading) = tls::start(None, OnFault::default()).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let refused = Arc::new(Mutex::new(None));
        let faults = OnFault::new({
            let refused = refused.clone();
            move |fault| match fault {
                Fault::Refused { reason, .. } => *refused.lock().unwrap() = Some(*reason),
                fault => panic!("{fault}"),
            }
        });
        let hello = Hello { service_id: 7, node_id: Some(NodeId(2)), epoch: Arc::default() };
        let (inputs, mut received) = mpsc::channel(16);
        let token = Some(Arc::from(&b"right"[..]));
        let accepting = tokio::spawn(accept_peers(listener, hello, token, tls, false, inputs, faults));

        let mut conn = TcpStream::connect(addr).await.unwrap();
        // In one write: refused, it may be closed before a second.
        conn.write_all(&first.repeat(2)).await.unwrap();
        let outcome = async {
            tokio::select! {
                input = received.recv() => match input {
                    Some(Input::Peer(from, _)) => Ok(from),
                    _ => panic!("not a peer's input"),
                },
                closed = read_frame(&mut conn) => {
                    assert!(closed.is_err(), "a frame from a node that only reads");
                    assert!(received.try_recv().is_err(), "refused, but its frame was handed on");
                    Err(refused.lock().unwrap().take().expect("closed, so refused"))
                }
            }
        };
        let outcome = tokio::time::timeout(Duration::from_secs(5), outcome).await.expect("taken or refused");
        accepting.abort();
        outcome
    }

    /// A peer dialling in is taken only with the nodes' token, whole; and not as a client, nor as
    /// the node it dials.
    #[tokio::test]
    async fn a_peer_dialling_in_without_the_token_is_refused() {
        let hello = |id| Hello { service_id: 7, node_id: Some(NodeId(id)), epoch: Arc::default() };
        let peer = |id, token: &[u8]| dialled_in(hello(id).frame(wire::Role::Peer, token));
        assert_eq!(peer(1, b"right").await, Ok(NodeId(1)));
        for token in [&b""[..], b"wrong", b"righ", b"right!"] {
            assert_eq!(peer(1, token).await, Err("wrong peer token"), "{token:?}");
        }
        assert_eq!(peer(2, b"right").await, Err("this node's own id"));
        let client = dialled_in(hello(1).frame(wire::Role::Client, b"right")).await;
        assert_eq!(client, Err("not a peer's hello for this service"));
    }

    /// With `peer_ids`, a peer dialling in is taken only as the node its certificate names: one
    /// with node 1's, saying it's node 1, is; saying it's node 3, it's dropped, whatever it sends.
    /// The dialling side checks the node it dials, so a cluster test can't see this side's check.
    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn a_peer_dialling_in_is_taken_only_as_the_node_its_certificate_names() {
        use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, ExtendedKeyUsagePurpose, IsCa, KeyPair};
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str| dir.path().join(name);
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap();
        std::fs::write(file("ca.pem"), ca.pem()).unwrap();
        for id in [1, 2] {
            let key = KeyPair::generate().unwrap();
            let mut params = CertificateParams::new(["127.0.0.1".to_owned(), format!("node-{id}.turbofan")]).unwrap();
            params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth, ExtendedKeyUsagePurpose::ClientAuth];
            std::fs::write(file(&format!("node-{id}.pem")), params.signed_by(&key, &ca).unwrap().pem()).unwrap();
            std::fs::write(file(&format!("node-{id}.key")), key.serialize_pem()).unwrap();
        }
        let mut node_tls = NodeTls::new(file("node-2.pem"), file("node-2.key"), file("ca.pem"), file("ca.pem"));
        node_tls.peer_ids = true;
        let (current, _reloading) = tls::start(Some(node_tls), OnFault::default()).unwrap();
        let hello = |id| Hello { service_id: 7, node_id: Some(NodeId(id)), epoch: Arc::new(AtomicU64::new(0)) };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (inputs, mut received) = mpsc::channel(16);
        tokio::spawn(accept_peers(listener, hello(2), None, current, true, inputs, OnFault::default()));

        let dialler = tls::ClientTls::load(&file("ca.pem"), Some((&file("node-1.pem"), &file("node-1.key")))).unwrap();
        for (claims, taken) in [(1, true), (3, false)] {
            let mut conn = tls::connect(&addr, Some(&dialler), None).await.unwrap();
            let theirs = hello(claims).frame(wire::Role::Peer, b"");
            // After the hello, a frame that decodes: what a peer taken hands the node.
            write_frames(&mut conn, [&theirs[..], &theirs[..]]).await.unwrap();
            let input = tokio::time::timeout(Duration::from_secs(2), received.recv()).await;
            match input {
                Ok(Some(Input::Peer(from, _))) => assert!(taken, "taken as node {from}"),
                Err(_) => assert!(!taken, "node {claims} wasn't taken"),
                Ok(_) => panic!("not a peer's input"),
            }
            if !taken {
                let closed = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut conn)).await;
                assert!(closed.expect("dropped, not left open").is_err(), "a frame from a node that only reads");
            }
        }
    }
}
