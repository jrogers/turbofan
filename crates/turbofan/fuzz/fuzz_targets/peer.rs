//! One node of three, sent whole, valid frames by its peers, and by a node that isn't one, that
//! say anything: any term, index, vote, ack, records or snapshot, as a peer with a bug or a damaged
//! disk may. Nothing may panic, or one such node stops all the others; and whatever it's told, a
//! node keeps its own word: its term never falls, it votes once in a term, and what it knows
//! committed it never replaces.
//!
//! Two things are taken as given. A record's entry is one this version knows: a node that can't
//! read a committed entry stops, for its state would be wrong if it went on. And a snapshot that
//! passes its checksum but doesn't restore stops the node, with an error.

#![no_main]

use std::collections::BTreeMap;
use std::io::{self, Read};
use std::sync::OnceLock;
use std::time::Duration;

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use turbofan::codec::{self, Record};
use turbofan::meta::Meta;
use turbofan::node::{self, ConnId, Node};
use turbofan::raft::{self, Member, NodeId, Persist, Role};
use turbofan::{Ctx, Service, SessionId, SnapshotWriter, snapshot, wire};
use turbofan_sbe::Encode;

const MS: u64 = 1_000_000;

/// A term or an index: near the node's own, or anything.
#[derive(Debug, Clone, Copy, Arbitrary)]
enum Num {
    Near(i8),
    Any(u64),
}

impl Num {
    fn of(self, own: u64) -> u64 {
        match self {
            Self::Near(by) => own.saturating_add_signed(i64::from(by % 8)),
            Self::Any(n) => n,
        }
    }
}

#[derive(Debug, Arbitrary)]
enum Entry {
    NewTerm,
    Open,
    Message { session: u8, client_seq: u8 },
    Close { session: u8 },
    TimersFired { at: u64 },
    Snapshot,
    Epoch { epoch: u64, promoted: bool },
    Proposal { id: u8 },
    Members(Vec<Addr>),
}

#[derive(Debug, Arbitrary)]
struct Addr {
    id: u8,
    learner: bool,
    /// Its address: this byte, over and over.
    byte: u8,
    len: u8,
}

#[derive(Debug, Arbitrary)]
enum Step {
    RequestVote {
        from: u8,
        term: Num,
        last_index: Num,
        last_term: Num,
        pre_vote: bool,
        handover: bool,
    },
    Vote {
        from: u8,
        term: Num,
        granted: bool,
        pre_vote: bool,
        doubt: bool,
    },
    /// Records from the one after `prev`, or from `skew` further, each of a term so much later than
    /// the one before.
    Append {
        from: u8,
        term: Num,
        prev: Num,
        prev_term: Option<Num>,
        commit: Num,
        skew: u8,
        first_term: Option<Num>,
        entries: Vec<(u8, Entry)>,
    },
    AppendAck {
        from: u8,
        term: Num,
        success: bool,
        index: Num,
        prev: Num,
        round: Num,
    },
    /// A part of one of [`snapshots`], changed or not.
    Install {
        from: u8,
        term: Num,
        which: u8,
        part: u8,
        index: Option<Num>,
        last_term: Option<Num>,
        offset: Option<u64>,
    },
    SnapshotAck {
        from: u8,
        term: Num,
        offset: Num,
        index: Num,
    },
    TimeoutNow {
        from: u8,
        term: Num,
    },
    Stop {
        from: u8,
        term: Num,
        index: Num,
    },
    /// A client of its own, for it to have entries to lead with.
    Connect,
    Tick {
        ms: u16,
    },
}

/// Answers, and schedules, so that its state is some of each kind.
#[derive(Debug, Default)]
struct Echo;

impl Service for Echo {
    fn on_message(&mut self, ctx: &mut Ctx, session: SessionId, payload: &[u8]) {
        ctx.schedule_timer(session.0, ctx.now().saturating_add(MS));
        ctx.propose(payload).expect("echoes a client payload");
        ctx.send(session, payload).expect("echoes a client payload");
    }
    fn snapshot(&self) -> SnapshotWriter {
        Box::new(|_| Ok(()))
    }
    fn restore(&mut self, _from: &mut dyn Read) -> io::Result<()> {
        Ok(())
    }
}

fn config(members: &[u8]) -> node::Config {
    let members = members.iter().map(|&id| Member::new(NodeId(id), format!("p{id}"), "c", "a")).collect();
    let mut config = node::Config::new(NodeId(1), members);
    config.raft.election_timeout = Duration::from_millis(150);
    config.raft.read_lease = Some(Duration::from_millis(100));
    // Small, so that records are read back from disk, and snapshots taken and shipped.
    config.raft.log_window_bytes = 256;
    config.raft.log_tail_entries = 4;
    config.session_timeout = Duration::from_millis(1000);
    config.snapshot_every_entries = 16;
    config.egress_ring_entries = 4;
    config
}

/// A node, and its disk.
struct Cluster {
    node: Node<Echo>,
    log: BTreeMap<u64, Vec<u8>>,
    meta: Meta,
    commit: u64,
    /// The snapshot arriving, and the latest.
    arriving: Vec<u8>,
    latest: (u64, Vec<u8>),
    taken: Vec<(raft::Snapshot, Vec<u8>)>,
}

impl Cluster {
    fn new(members: &[u8]) -> Self {
        let node = Node::new(config(members), Echo, Meta::default(), None, raft::Entries::default(), 0);
        let (meta, latest) = (Meta::default(), (0, Vec::new()));
        Self { node, log: BTreeMap::new(), meta, commit: 0, arriving: Vec::new(), latest, taken: Vec::new() }
    }

    fn persist(&mut self, persist: Persist) {
        match persist {
            Persist::Meta(meta) => {
                let was = self.meta;
                assert!(meta.term >= was.term, "its term fell: {was:?} to {meta:?}");
                assert!(meta.term > was.term || was.vote.is_none() || was.vote == meta.vote, "voted twice: {meta:?}");
                self.meta = meta;
            }
            Persist::Append(records) => {
                for record in codec::records(&records) {
                    let record = record.expect("whole records");
                    assert!(record.term <= self.meta.term, "an entry of a term not yet saved");
                    if let Some((&last, _)) = self.log.last_key_value() {
                        assert_eq!(record.index, last + 1, "the log continues");
                    }
                    let mut bytes = Vec::new();
                    record.encode_into(&mut bytes);
                    self.log.insert(record.index, bytes);
                }
            }
            Persist::TruncateFrom(index) => {
                assert!(index > self.commit, "a committed entry replaced");
                self.log.split_off(&index);
            }
            Persist::Compact { log, snapshot } => {
                self.log = self.log.split_off(&(log + 1));
                let (_, bytes) = self.taken.iter().find(|(s, _)| s.index == snapshot).expect("one it took");
                self.latest = (snapshot, bytes.clone());
            }
            Persist::SnapshotChunk { offset, bytes, .. } => {
                if offset == 0 {
                    self.arriving.clear();
                }
                assert_eq!(offset, self.arriving.len() as u64, "chunks continue");
                self.arriving.extend(bytes);
            }
            Persist::InstallSnapshot { snapshot, replace_log } => {
                assert!(snapshot.index > self.commit, "a snapshot of what it has");
                assert!(snapshot.term <= self.meta.term, "a snapshot of a term not yet saved");
                check_members(&snapshot.members);
                self.log = if replace_log { BTreeMap::new() } else { self.log.split_off(&(snapshot.index + 1)) };
                self.latest = (snapshot.index, std::mem::take(&mut self.arriving));
            }
            Persist::Trust => {}
        }
    }

    /// Carries out the outputs as the driver does, each batch durable at once. False once the node
    /// stops: a snapshot it can't restore.
    fn drive(&mut self) -> bool {
        loop {
            let out = self.node.take_outputs();
            let end = self.node.raft().log_end();
            let idle = out.persist.is_empty()
                && out.reads.is_empty()
                && out.snapshot_reads.is_empty()
                && out.save.is_none()
                && out.restore.is_none();
            for (_, frame) in out.peer_appends.iter().chain(&out.peer_sends) {
                let (_, used) = codec::decode_frame(frame).expect("a valid frame").expect("a whole one");
                assert_eq!(used, frame.len(), "one frame");
            }
            out.persist.into_iter().for_each(|p| self.persist(p));
            if let Some(index) = out.restore {
                assert_eq!(index, self.latest.0, "restores the latest snapshot");
                if self.node.restore(&mut &self.latest.1[..]).is_err() {
                    return false;
                }
            }
            for index in out.reads {
                let records: Vec<u8> = self.log.range(index..).take(4).flat_map(|(_, r)| r).copied().collect();
                self.node.on_read(&records);
            }
            for read in out.snapshot_reads {
                let from = usize::try_from(read.offset).unwrap();
                self.node.on_snapshot_read(read.index, read.offset, &self.latest.1[from..]);
            }
            if let Some(save) = out.save {
                let mut bytes = Vec::new();
                (save.writer)(&mut bytes).unwrap();
                check_members(&save.members);
                let (index, term, members, len) = (save.index, save.term, save.members, bytes.len() as u64);
                let snapshot = raft::Snapshot { index, term, len, checksum: 0, members };
                self.taken.push((snapshot.clone(), bytes));
                self.node.on_snapshot_saved(snapshot);
            }
            self.node.on_persisted(end, 0);
            let commit = self.node.raft().commit_index();
            assert!(commit >= self.commit, "its commit index fell");
            self.commit = commit;
            if idle {
                return true;
            }
        }
    }
}

/// What a snapshot is shipped with fits a message.
fn check_members(members: &[Member]) {
    for m in members {
        assert!([&m.peer, &m.client, &m.admin].iter().all(|a| a.len() <= 255), "addresses that don't fit: {m:?}");
    }
}

/// Snapshots a real node took, and one of each that isn't a node's state, as their files have them.
fn snapshots() -> &'static [(raft::Snapshot, Vec<u8>)] {
    static SNAPSHOTS: OnceLock<Vec<(raft::Snapshot, Vec<u8>)>> = OnceLock::new();
    SNAPSHOTS.get_or_init(|| {
        let mut lone = Cluster::new(&[1]);
        let mut now = lone.node.next_deadline();
        lone.node.on_tick(now);
        lone.drive();
        for conn in 0..40 {
            now += MS;
            send(&mut lone.node, conn, &wire::Connect { credentials: b"" }, now);
            lone.drive();
            // Each connection's session is the index its `SessionOpen` was logged at, the last.
            let session = lone.node.raft().last_index();
            send(&mut lone.node, conn, &wire::Message { session, client_seq: 1, payload: b"hello" }, now);
            lone.drive();
        }
        assert!(lone.taken.len() > 2, "it took snapshots");
        let dir = std::env::temp_dir().join(format!("turbofan-fuzz-peer-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut all = Vec::new();
        for (snapshot, bytes) in lone.taken {
            for body in [bytes, b"not a node's state".to_vec()] {
                let (members, written) = (config(&[1, 2, 3]).raft.members, body.clone());
                let writer: SnapshotWriter = Box::new(move |out| out.write_all(&written));
                let saved = snapshot::save(&dir, snapshot.index, snapshot.term, members, writer, false).unwrap();
                all.push((saved, body));
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
        all
    })
}

fn frame(message: &impl Encode) -> Vec<u8> {
    let mut frame = Vec::new();
    codec::encode_frame(message, &mut frame).unwrap();
    frame
}

fn send(node: &mut Node<Echo>, conn: u64, message: &impl Encode, now: u64) {
    node.on_client(ConnId::from(conn), &codec::decode_frame(&frame(message)).unwrap().unwrap().0, now);
}

fn payload(entry: &Entry, timestamp: u64) -> Vec<u8> {
    let mut out = Vec::new();
    match entry {
        Entry::NewTerm => wire::NewTerm { timestamp }.encode_into(&mut out),
        Entry::Open => wire::SessionOpen { timestamp, principal: b"" }.encode_into(&mut out),
        &Entry::Message { session, client_seq } => {
            let (session, client_seq) = (session.into(), client_seq.into());
            wire::SessionMessage { timestamp, session, client_seq, payload: b"hello" }.encode_into(&mut out)
        }
        &Entry::Close { session } => {
            let (session, reason) = (session.into(), turbofan::CloseReason::Client);
            wire::SessionClose { timestamp, session, reason }.encode_into(&mut out)
        }
        &Entry::TimersFired { at } => {
            wire::TimersFired { timestamp, through_at: at, through_id: u64::MAX }.encode_into(&mut out)
        }
        Entry::Snapshot => wire::Snapshot { timestamp, request_id: 1 }.encode_into(&mut out),
        &Entry::Epoch { epoch, promoted } => {
            wire::Epoch { timestamp, epoch, promoted: promoted.into() }.encode_into(&mut out)
        }
        &Entry::Proposal { id } => {
            wire::ServiceProposal { timestamp, id: id.into(), payload: b"hello" }.encode_into(&mut out)
        }
        Entry::Members(members) => {
            let addrs: Vec<Vec<u8>> = members.iter().map(|m| vec![m.byte; m.len.into()]).collect();
            let member: Vec<_> = members
                .iter()
                .zip(&addrs)
                .map(|(m, a)| wire::MembersMember { id: m.id, learner: m.learner.into(), peer: a, client: a, admin: a })
                .collect();
            wire::Members { timestamp, member: &member }.encode_into(&mut out)
        }
    }
    .unwrap();
    out
}

/// Has the node lead, with a snapshot, and peer 3 not heard from, so behind it. Returns the time.
fn lead(cluster: &mut Cluster) -> u64 {
    let hear = |cluster: &mut Cluster, message: Vec<u8>, now| {
        cluster.node.on_peer(NodeId(2), &codec::decode_frame(&message).unwrap().unwrap().0, now);
        assert!(cluster.drive());
    };
    let now = cluster.node.next_deadline();
    cluster.node.on_tick(now);
    cluster.drive();
    for pre_vote in [1, 0] {
        let term = cluster.node.raft().term();
        hear(cluster, frame(&wire::Vote { term, granted: 1, pre_vote, doubt: 0, round: now }), now);
    }
    assert_eq!(cluster.node.raft().role(), Role::Leader);
    for conn in 0..20 {
        let ack = wire::AppendAck {
            term: cluster.node.raft().term(),
            success: 1,
            index: cluster.node.raft().last_index(),
            snapshot_index: 0,
            protocol: u32::MAX,
            service_version: 0,
            prev_index: 0,
            read_round: 0,
            lease_window: 0,
        };
        hear(cluster, frame(&ack), now);
        send(&mut cluster.node, 1000 + conn, &wire::Connect { credentials: b"" }, now);
        cluster.drive();
    }
    assert!(cluster.node.raft().snapshot_index() > 0);
    now
}

fuzz_target!(|input: (bool, Vec<Step>)| {
    let (leads, steps) = input;
    let mut cluster = Cluster::new(&[1, 2, 3]);
    let (mut now, mut conn) = (if leads { lead(&mut cluster) } else { 0 }, 0);
    for step in steps {
        let raft = cluster.node.raft();
        let (own, last, commit) = (raft.term(), raft.last_index(), raft.commit_index());
        let leads = raft.role() == Role::Leader;
        // Node 4 isn't a member, to begin with.
        let peer = |from: u8| from % 3 + 2;
        let (from, message) = match step {
            Step::RequestVote { from, term, last_index, last_term, pre_vote, handover } => {
                let request = wire::RequestVote {
                    term: term.of(own),
                    candidate: peer(from),
                    last_index: last_index.of(last),
                    last_term: last_term.of(own),
                    pre_vote: pre_vote.into(),
                    round: now,
                    handover: handover.into(),
                };
                (from, frame(&request))
            }
            Step::Vote { from, term, granted, pre_vote, doubt } => {
                let (term, granted, pre_vote) = (term.of(own), granted.into(), pre_vote.into());
                (from, frame(&wire::Vote { term, granted, pre_vote, doubt: doubt.into(), round: now }))
            }
            Step::Append { from, term, prev, prev_term, commit: to, skew, first_term, entries } => {
                let (term, prev) = (term.of(own), prev.of(last));
                // The term the node has there, if it does, unless another is given.
                let held = cluster.node.raft().term_at(prev).unwrap_or(0);
                let prev_term = prev_term.map_or(held, |t| t.of(held));
                let mut at = first_term.map_or(term, |t| t.of(prev_term));
                let (mut bytes, mut count) = (Vec::new(), 0);
                for (later, entry) in &entries {
                    at = at.saturating_add(u64::from(later % 4));
                    let index = prev.saturating_add(1 + u64::from(skew % 8 / 7) + u64::from(count));
                    // Its checksum right, whatever it says: term and index 0 too, which can't be encoded.
                    Record { term: at.max(1), index: index.max(1), payload: &payload(entry, now) }
                        .encode_into(&mut bytes);
                    count += 1;
                }
                let append = wire::AppendEntries {
                    term,
                    leader: peer(from),
                    prev_index: prev,
                    prev_term,
                    commit: to.of(last),
                    count,
                    last_index: last,
                    read_round: 1,
                    entries: &bytes,
                };
                (from, frame(&append))
            }
            Step::AppendAck { from, term, success, index, prev, round } => {
                let ack = wire::AppendAck {
                    term: term.of(own),
                    success: success.into(),
                    index: index.of(last),
                    snapshot_index: 0,
                    protocol: u32::MAX,
                    service_version: 0,
                    prev_index: prev.of(last),
                    read_round: round.of(1),
                    lease_window: 150 * MS,
                };
                (from, frame(&ack))
            }
            Step::Install { from, term, which, part, index, last_term, offset } => {
                let (snapshot, bytes) = &snapshots()[usize::from(which) % snapshots().len()];
                let half = bytes.len() / 2;
                let (at, chunk) = [(0, &bytes[..]), (0, &bytes[..half]), (half, &bytes[half..])][usize::from(part % 3)];
                let member: Vec<_> = snapshot
                    .members
                    .iter()
                    .map(|m| wire::InstallSnapshotMember {
                        id: m.id.0,
                        learner: m.learner.into(),
                        peer: m.peer.as_bytes(),
                        client: m.client.as_bytes(),
                        admin: m.admin.as_bytes(),
                    })
                    .collect();
                let install = wire::InstallSnapshot {
                    term: term.of(own),
                    leader: peer(from),
                    last_index: index.map_or(snapshot.index, |i| i.of(snapshot.index)),
                    last_term: last_term.map_or(snapshot.term, |t| t.of(snapshot.term)),
                    offset: offset.unwrap_or(at as u64),
                    done: u8::from(at + chunk.len() == bytes.len()),
                    checksum: snapshot.checksum,
                    member: &member,
                    chunk,
                };
                (from, frame(&install))
            }
            Step::SnapshotAck { from, term, offset, index } => {
                let index = index.of(cluster.node.raft().snapshot_index());
                (from, frame(&wire::SnapshotAck { term: term.of(own), offset: offset.of(0), index }))
            }
            Step::TimeoutNow { from, term } => (from, frame(&wire::TimeoutNow { term: term.of(own) })),
            Step::Stop { from, term, index } => {
                (from, frame(&wire::Stop { term: term.of(own), index: index.of(commit) }))
            }
            Step::Connect => {
                conn += 1;
                send(&mut cluster.node, conn, &wire::Connect { credentials: b"" }, now);
                if !cluster.drive() {
                    return;
                }
                continue;
            }
            Step::Tick { ms } => {
                // Long enough to stand for election, or, leading, not so long as to stand down.
                now += u64::from(if leads { ms % 100 } else { ms % 1000 }) * MS;
                cluster.node.on_tick(now);
                if !cluster.drive() {
                    return;
                }
                continue;
            }
        };
        cluster.node.on_peer(NodeId(peer(from)), &codec::decode_frame(&message).unwrap().unwrap().0, now);
        if !cluster.drive() || cluster.node.stopped() {
            return;
        }
    }
});
