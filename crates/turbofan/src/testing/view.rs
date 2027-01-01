//! A [`Cluster`] watched from outside, and its network made worse, for the website's simulator
//! (`crates/simulator`): hidden, so not part of the API.

use std::time::Duration;

use super::{ClientId, Cluster, Scheduled};
use crate::codec::Record;
use crate::node::{ConnId, Service};
use crate::raft::{self, NodeId, Raft};

/// One end of a message on its way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// A node.
    Node(NodeId),
    /// A client.
    Client(ClientId),
    /// An operator, whom [`Cluster::transfer_leadership`] and the like ask as.
    Operator,
}

/// A message on its way.
#[derive(Debug, Clone, Copy)]
pub struct InFlight<'a> {
    /// No other message of the cluster's has it.
    pub id: u64,
    /// Who sent it.
    pub from: End,
    /// Whom it's for.
    pub to: End,
    /// When it was sent, and when it arrives, in the cluster's time.
    pub sent: Duration,
    /// See [`InFlight::sent`].
    pub arrives: Duration,
    /// It won't arrive: dropped, or its link cut as it was sent.
    pub lost: bool,
    /// The message, as on the wire.
    pub frame: &'a [u8],
}

/// An entry of a node's log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    /// Its index.
    pub index: u64,
    /// Its term.
    pub term: u64,
    /// It's on the node's disk: it survives a crash.
    pub durable: bool,
}

/// What goes wrong between nodes, drawn from the cluster's seed.
pub(super) struct Faults {
    loss_percent: u8,
    jitter: u64,
    rng: u64,
}

impl Faults {
    pub(super) fn new(seed: u64) -> Self {
        Self { loss_percent: 0, jitter: 0, rng: seed }
    }

    /// Whether the next message is lost, and how late it is. Draws nothing for a fault that's off.
    pub(super) fn draw(&mut self) -> (bool, u64) {
        let lost = self.loss_percent > 0 && self.next() % 100 < u64::from(self.loss_percent);
        let late = if self.jitter > 0 { self.next() % (self.jitter + 1) } else { 0 };
        (lost, late)
    }

    /// SplitMix64.
    fn next(&mut self) -> u64 {
        self.rng = self.rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

impl<S: Service> Cluster<S> {
    /// From now on, `loss_percent` in a hundred of the messages between nodes are lost, and each of the
    /// others takes up to `jitter` longer, so they overtake each other. Clients' connections stay
    /// whole and in order, as TCP's do.
    ///
    /// # Panics
    ///
    /// If `loss_percent` is over 100.
    pub fn set_faults(&mut self, loss_percent: u8, jitter: Duration) {
        assert!(loss_percent <= 100, "a percentage");
        (self.faults.loss_percent, self.faults.jitter) = (loss_percent, raft::nanos(jitter));
    }

    /// Nodes `a` and `b` can't reach each other, or, if `cut` is false, can again.
    pub fn set_cut(&mut self, a: NodeId, b: NodeId, cut: bool) {
        for link in [(a, b), (b, a)] {
            if cut {
                self.cut.insert(link);
            } else {
                self.cut.remove(&link);
            }
        }
    }

    /// Whether nodes `a` and `b` can't reach each other.
    #[must_use]
    pub fn is_cut(&self, a: NodeId, b: NodeId) -> bool {
        self.cut.contains(&(a, b))
    }

    /// Node `id`'s Raft, unless the node is down.
    ///
    /// # Panics
    ///
    /// If there's no node `id`.
    #[must_use]
    pub fn raft(&self, id: NodeId) -> Option<&Raft> {
        self.node(id).map(crate::node::Node::raft)
    }

    /// The last entries of node `id`'s log, `most` at most, oldest first: what it has on disk, and,
    /// while it's up, what it has yet to write.
    ///
    /// # Panics
    ///
    /// If there's no node `id`.
    #[must_use]
    pub fn entries(&self, id: NodeId, most: u64) -> Vec<Entry> {
        let test_node = self.nodes.get(&id).expect("a member");
        let disk = &test_node.disk;
        let stored = |index: u64| {
            let bytes = disk.records.get(usize::try_from(index.checked_sub(disk.first)?).ok()?)?;
            Some(Record::decode(bytes).expect("written whole").expect("a record").0.term)
        };
        let raft = test_node.node.as_ref().map(crate::node::Node::raft);
        let last = raft.map_or(disk.first + crate::widen(disk.records.len()) - 1, Raft::last_index);
        let entry = |index| {
            let on_disk = stored(index);
            let term = raft.map_or(on_disk, |r| r.term_at(index))?;
            Some(Entry { index, term, durable: on_disk == Some(term) })
        };
        (last.saturating_sub(most) + 1..=last).filter_map(entry).collect()
    }

    /// The messages on their way, in the order they arrive.
    pub fn in_flight(&self) -> impl Iterator<Item = InFlight<'_>> {
        self.events.iter().filter_map(|(&(arrives, id), (sent, event))| {
            let (from, to, lost, frame) = match event {
                Scheduled::Deliver { from, to, frame } => (End::Node(*from), End::Node(*to), false, &frame[..]),
                Scheduled::Lost { from, to, frame } => (End::Node(*from), End::Node(*to), true, &frame[..]),
                Scheduled::ToNode { conn, frame } => {
                    let (node, other) = self.ends(*conn)?;
                    (other, node, false, &frame[..])
                }
                Scheduled::ToClient { conn, frame } => {
                    let (node, other) = self.ends(*conn)?;
                    (node, other, false, &frame[..])
                }
                Scheduled::Tick(_)
                | Scheduled::Written { .. }
                | Scheduled::Saved { .. }
                | Scheduled::Dial(_)
                | Scheduled::ClientTick(_) => return None,
            };
            let (sent, arrives) = (Duration::from_nanos(*sent), Duration::from_nanos(arrives));
            Some(InFlight { id, from, to, sent, arrives, lost, frame })
        })
    }

    /// Connection `conn`'s node, and who's at the other end, while it's up.
    fn ends(&self, conn: ConnId) -> Option<(End, End)> {
        let conn = self.conns.get(&conn).filter(|c| c.up)?;
        Some((End::Node(conn.node), conn.client.map_or(End::Operator, |c| End::Client(ClientId(c)))))
    }
}
