//! A cluster with clients sending to it, faults of its own if asked, and checks as it runs.

mod tally;
#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tally::{History, Tally};
use turbofan::client::Event;
use turbofan::testing::{Builder, ClientId, Cluster, End, InFlight};
use turbofan::wire::Decoded;
use turbofan::{MAX_MEMBERS, NodeId, Role, codec};

/// Slow enough links, and a slow enough disk, to watch: a data centre's are a hundred times faster.
const NETWORK_LATENCY: Duration = Duration::from_millis(20);
const WRITE_LATENCY: Duration = Duration::from_millis(5);
const ELECTION_TIMEOUT: Duration = Duration::from_millis(200);
/// Few enough that compaction is seen, and a node down for a while is sent a snapshot.
const SNAPSHOT_EVERY_ENTRIES: u64 = 200;
const LOG_TAIL_ENTRIES: u64 = 50;

const CLIENTS: u32 = 3;
/// How often, in the cluster's time, clients send what's due and faults begin and end.
const TICK_MICROS: u64 = 5_000;
const SECOND_MICROS: u64 = 1_000_000;
/// The most a client sends a second.
const MAX_RATE: u32 = 100;
const MAX_LOSS_PERCENT: u32 = 50;
const MAX_JITTER_MILLIS: u32 = 50;
/// The entries of each node's log that [`Sim::state`] shows.
const SHOWN_ENTRIES: u64 = 24;

/// A run of the simulator.
#[derive(Debug)]
pub struct Sim {
    cluster: Cluster<Tally>,
    nodes: u32,
    clients: Vec<Sender>,
    /// What each client sends a second.
    rate: u32,
    loss_percent: u32,
    jitter_millis: u32,
    /// Faults begin of themselves.
    chaos: bool,
    /// The one going on, if one is, and when it ends, or the next begins.
    fault: Option<Fault>,
    fault_at: u64,
    rng: u64,
    next_tick: u64,
    history: Arc<Mutex<History>>,
}

/// A client, which sends 1, 2, 3 and so on, and is answered with each, once and in order.
#[derive(Debug)]
struct Sender {
    id: ClientId,
    /// What it has sent on its session, and had answered.
    sent: u64,
    answered: u64,
    /// Answered on the sessions it had before.
    before: u64,
    /// How much of a message is due, in millionths.
    due: u64,
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    Crashed(NodeId),
    Isolated(NodeId),
}

impl Sim {
    /// A cluster of `nodes`, as near as one can have, its first leader elected.
    #[must_use]
    pub fn new(seed: u32, nodes: u32) -> Self {
        let nodes = nodes.clamp(1, u32::try_from(MAX_MEMBERS).expect("a few"));
        let history = Arc::new(Mutex::new(History::default()));
        let shared = history.clone();
        let mut cluster = Builder::new(u8::try_from(nodes).expect("clamped"))
            .seed(u64::from(seed))
            .network_latency(NETWORK_LATENCY)
            .write_latency(WRITE_LATENCY)
            .configure(|config| {
                config.raft.election_timeout = ELECTION_TIMEOUT;
                config.raft.log_tail_entries = LOG_TAIL_ENTRIES;
                config.snapshot_every_entries = SNAPSHOT_EVERY_ENTRIES;
            })
            .build(move |_| Tally::new(shared.clone()));
        let clients = (0..CLIENTS).map(|_| Sender::new(&mut cluster, 0)).collect();
        let now = micros(cluster.now());
        Self {
            cluster,
            nodes,
            clients,
            rate: 10,
            loss_percent: 0,
            jitter_millis: 0,
            chaos: false,
            fault: None,
            fault_at: 0,
            rng: u64::from(seed),
            next_tick: now + TICK_MICROS,
            history,
        }
    }

    /// Runs for `duration` microseconds of the cluster's time: once for both is as twice for each.
    pub fn advance(&mut self, duration: u32) {
        let end = self.now() + u64::from(duration);
        while self.next_tick <= end {
            self.run_to(self.next_tick);
            self.next_tick += TICK_MICROS;
            self.tick();
        }
        self.run_to(end);
    }

    /// Does action `op`, as the page numbers them. One that makes no sense (a node there isn't, in
    /// a link someone changed) does nothing.
    ///
    /// 0, 1: node `a` crashes, or starts again. 2: node `a` is cut off from the others. 3: nodes `a`
    /// and `b` can't reach each other, or, if they can't, can. 4: every link is whole. 5: the leader
    /// hands over to another. 6: the leader takes a snapshot. 7: clients send `a` a second each. 8:
    /// `a` percent of messages between nodes are lost. 9: they take up to `a` milliseconds longer.
    /// 10: faults begin of themselves (1), or don't (0). 11: every link
    /// of node `a` is whole.
    pub fn act(&mut self, op: u32, a: u32, b: u32) {
        match op {
            0..=2 | 11 => {
                let Some(node) = self.node(a) else { return };
                match op {
                    0 => self.cluster.crash(node),
                    1 => self.cluster.restart(node),
                    2 => self.cluster.isolate(node),
                    _ => self.rejoin(node),
                }
            }
            3 => {
                let (Some(a), Some(b)) = (self.node(a), self.node(b)) else { return };
                if a != b {
                    self.cluster.set_cut(a, b, !self.cluster.is_cut(a, b));
                }
            }
            4 => self.cluster.heal(),
            5 => {
                self.cluster.transfer_leadership(None);
            }
            6 => {
                self.cluster.take_snapshot();
            }
            7 => self.rate = a.min(MAX_RATE),
            8 => self.loss_percent = a.min(MAX_LOSS_PERCENT),
            9 => self.jitter_millis = a.min(MAX_JITTER_MILLIS),
            10 => (self.chaos, self.fault_at) = (a != 0, if self.fault.is_some() { self.fault_at } else { self.now() }),
            _ => {}
        }
        let loss = u8::try_from(self.loss_percent).expect("a percentage");
        self.cluster.set_faults(loss, Duration::from_millis(u64::from(self.jitter_millis)));
    }

    fn node(&self, id: u32) -> Option<NodeId> {
        (1..=self.nodes).contains(&id).then(|| NodeId(u8::try_from(id).expect("a few nodes")))
    }

    fn now(&self) -> u64 {
        micros(self.cluster.now())
    }

    fn run_to(&mut self, at: u64) {
        self.cluster.run_for(Duration::from_micros(at - self.now()));
    }

    fn tick(&mut self) {
        for client in &mut self.clients {
            client.receive(&mut self.cluster);
            client.send(&mut self.cluster, self.rate);
        }
        if self.now() >= self.fault_at {
            if let Some(fault) = self.fault.take() {
                self.end(fault);
                self.fault_at = self.now() + 400_000 + self.below(800_000);
            } else if self.chaos {
                self.begin_fault();
                self.fault_at = self.now() + 500_000 + self.below(1_500_000);
            }
        }
    }

    /// The leader, half the time, or any node, crashes or is cut off: nothing this time if it's down,
    /// as someone made it.
    fn begin_fault(&mut self) {
        let any = 1 + u32::try_from(self.below(u64::from(self.nodes))).expect("a few nodes");
        let leader = if self.below(2) == 0 { self.cluster.leader() } else { None };
        let Some(node) = leader.or(self.node(any)) else { return };
        if self.cluster.raft(node).is_none() {
            return;
        }
        if self.below(2) == 0 {
            self.cluster.crash(node);
            self.fault = Some(Fault::Crashed(node));
        } else {
            self.cluster.isolate(node);
            self.fault = Some(Fault::Isolated(node));
        }
    }

    fn end(&mut self, fault: Fault) {
        match fault {
            Fault::Crashed(node) => self.cluster.restart(node),
            Fault::Isolated(node) => self.rejoin(node),
        }
    }

    /// Node `node` reaches every other again.
    fn rejoin(&mut self, node: NodeId) {
        for other in self.cluster.ids() {
            self.cluster.set_cut(node, other, false);
        }
    }

    /// A number under `n`, from the run's seed: SplitMix64.
    fn below(&mut self, n: u64) -> u64 {
        self.rng = self.rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    /// The cluster as the page draws it, as JSON. Times are in microseconds; an end of a message is
    /// a node's ID, or a client's number from 101, or 0 for an operator.
    #[must_use]
    pub fn state(&self) -> String {
        let mut out = String::new();
        self.write_state(&mut out).expect("a String takes what's written");
        out
    }

    fn write_state(&self, out: &mut String) -> std::fmt::Result {
        let checked = self.history.lock().expect("one thread").checked();
        write!(out, r#"{{"now":{},"chaos":{},"rate":{},"#, self.now(), self.chaos, self.rate)?;
        write!(out, r#""loss":{},"jitter":{},"#, self.loss_percent, self.jitter_millis)?;
        write!(out, r#""leader":{},"checked":{checked},"nodes":["#, self.cluster.leader().map_or(0, |id| id.0))?;
        for (i, id) in self.cluster.ids().into_iter().enumerate() {
            out.push_str(if i > 0 { "," } else { "" });
            self.write_node(out, id)?;
        }
        out.push_str(r#"],"clients":["#);
        for (i, client) in self.clients.iter().enumerate() {
            out.push_str(if i > 0 { "," } else { "" });
            let (sent, answered) = (client.before + client.sent, client.before + client.answered);
            write!(out, r#"{{"sent":{sent},"answered":{answered}}}"#)?;
        }
        out.push_str(r#"],"cuts":["#);
        let ids = self.cluster.ids();
        let pairs = ids.iter().flat_map(|&a| ids.iter().map(move |&b| (a, b)));
        for (i, (a, b)) in pairs.filter(|&(a, b)| a < b && self.cluster.is_cut(a, b)).enumerate() {
            write!(out, "{}[{a},{b}]", if i > 0 { "," } else { "" })?;
        }
        out.push_str(r#"],"messages":["#);
        let ends = |m: &InFlight<'_>| Some((self.end_number(m.from)?, self.end_number(m.to)?));
        let messages = self.cluster.in_flight().filter_map(|m| Some((ends(&m)?, m)));
        for (i, ((from, to), m)) in messages.enumerate() {
            let (sent, arrives) = (micros(m.sent), micros(m.arrives));
            write!(out, r#"{}{{"id":{},"from":{from},"to":{to},"#, if i > 0 { "," } else { "" }, m.id)?;
            write!(out, r#""sent":{sent},"arrives":{arrives},"lost":{},"kind":"{}"}}"#, m.lost, kind(m.frame))?;
        }
        out.push_str("]}");
        Ok(())
    }

    fn write_node(&self, out: &mut String, id: NodeId) -> std::fmt::Result {
        write!(out, r#"{{"id":{id},"#)?;
        if let (Some(raft), Some(service)) = (self.cluster.raft(id), self.cluster.service(id)) {
            let role = match raft.role() {
                Role::Leader => "leader",
                Role::Candidate | Role::PreCandidate => "candidate",
                _ => "follower",
            };
            write!(out, r#""role":"{role}","term":{},"commit":{},"#, raft.term(), raft.commit_index())?;
            write!(out, r#""snapshot":{},"applied":{},"#, raft.snapshot_index(), service.applied())?;
        } else {
            out.push_str(r#""role":"down","#);
        }
        out.push_str(r#""log":["#);
        for (i, e) in self.cluster.entries(id, SHOWN_ENTRIES).iter().enumerate() {
            write!(out, "{}[{},{},{}]", if i > 0 { "," } else { "" }, e.index, e.term, u8::from(e.durable))?;
        }
        out.push_str("]}");
        Ok(())
    }

    /// None for a client whose session closed, which another took over from.
    fn end_number(&self, end: End) -> Option<u32> {
        match end {
            End::Node(id) => Some(u32::from(id.0)),
            End::Client(id) => (101..).zip(&self.clients).find(|(_, c)| c.id == id).map(|(number, _)| number),
            End::Operator => Some(0),
        }
    }
}

impl Sender {
    fn new(cluster: &mut Cluster<Tally>, before: u64) -> Self {
        let id = cluster.connect(Vec::new()).expect("no credentials are short enough");
        Self { id, sent: 0, answered: 0, before, due: 0 }
    }

    fn receive(&mut self, cluster: &mut Cluster<Tally>) {
        for event in cluster.events(self.id) {
            match event {
                Event::Opened(_) => {}
                Event::Message(answer) => {
                    let n = tally::number(&answer);
                    assert_eq!(n, self.answered + 1, "a client is answered once for each message, in order");
                    assert!(n <= self.sent, "a client is answered what it sent");
                    self.answered = n;
                }
                // The cluster didn't hear it for longer than the session timeout. Time without a
                // leader doesn't count, so an outage alone, however long, doesn't close one.
                Event::Closed { .. } => *self = Self::new(cluster, self.before + self.answered),
                other => panic!("a client lost responses the cluster keeps: {other:?}"),
            }
        }
    }

    fn send(&mut self, cluster: &mut Cluster<Tally>, rate: u32) {
        self.due += u64::from(rate) * TICK_MICROS;
        while self.due >= SECOND_MICROS {
            self.due -= SECOND_MICROS;
            // Refused with too many waiting, the cluster without a leader for long: not sent, then.
            if cluster.send(self.id, (self.sent + 1).to_le_bytes()).is_ok() {
                self.sent += 1;
            }
        }
    }
}

/// What a message is, by the names the page's legend has.
fn kind(frame: &[u8]) -> &'static str {
    let (message, _) = codec::decode_frame(frame).expect("the cluster's own").expect("whole");
    match message {
        Decoded::AppendEntries(m) if m.count() == 0 => "heartbeat",
        Decoded::AppendEntries(_) => "append",
        Decoded::AppendAck(_) | Decoded::SnapshotAck(_) => "ack",
        Decoded::RequestVote(_) | Decoded::Vote(_) | Decoded::TimeoutNow(_) => "vote",
        Decoded::InstallSnapshot(_) => "snapshot",
        Decoded::Message(_) | Decoded::Egress(_) => "client",
        _ => "other",
    }
}

fn micros(at: Duration) -> u64 {
    u64::try_from(at.as_micros()).expect("under 584 years")
}
