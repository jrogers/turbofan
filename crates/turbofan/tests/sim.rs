//! A deterministic simulation of a cluster and its clients. One seed drives every delay, drop,
//! partition and crash, and invariants are checked after every event. A failure names its
//! seed, and `SIM_SEED=<seed> cargo test --test sim` replays it exactly. `SIM_SEEDS=<n>` runs
//! more seeds, from `SIM_BASE`.
//!
//! Faults: peer messages delayed, reordered, dropped and duplicated; partitions; client connections
//! reset; nodes crashing now and then, the leader too with appends in flight, mostly the process
//! alone (each write it made reaching the disk whole) and sometimes the power, partway through
//! persisting (a prefix of the operations being written, and of their records, reaching the disk,
//! the next record torn, and each change to the log's directory since it was last synced, a
//! segment created, removed or renamed, undone or not), then restarting from what's on disk; through it all, a leader a quarter
//! of the time or more, for what one does under faults to be reached; nodes persisting as the driver
//! does, batches taken while one is written queued behind it and written together, and inputs
//! handled meanwhile; slow disks, what waits for a write late; disks whose writes and syncs fail, as
//! a full one's do, for up to a second, the node stopping at each and started again, its write made
//! in part, or whole but not synced, or its snapshot unsaved; what a process killed, or whose sync
//! failed, left in the page cache alone, which a power loss would take: a node started again must
//! make all it reads of its log, meta and snapshots durable before it relies on it, and by writing it again,
//! as after a failed sync the disk's older bytes may come back once it's read; and log records and snapshot files
//! rotting on disk; nodes paused, as a long garbage collection or a stalled VM pauses a process, the
//! leader often, then resumed to everything that reached them meanwhile, a leader by then perhaps
//! replaced without knowing it, its clock jumped, or with clients asking it, one of which has
//! meanwhile found the leader elected since, the others' frames taken first as it resumes;
//! clocks of each node's own, the wall clock off by
//! milliseconds or by half a second and stepped now and then, the monotonic clock fast or slow by
//! up to 200 parts per million, and on them cluster time, as the driver keeps it; a crash tearing a record with the rest of its append whole after it, as a disk
//! keeping a later page and losing an earlier does. A node that finds its disk damaged as it runs
//! stops, as the driver does, and is replaced: removed from the members, wiped, and started again
//! to join, as an operator would. On restart, a log is cut at a rotten or torn record, as the log
//! does, and the node doubts it; if that leaves no leader to replace a broken member with, the
//! operator ends the doubt of nodes that only lost power, as it does whenever there's been no
//! leader for a while (two voters, one in doubt, need three votes).
//!
//! A quarter of the seeds have every kind of fault on; the rest, each kind half the time
//! ([`swarm`]), for what one fault needs to go on uninterrupted to be reached. A failure names
//! the seed's faults.
//!
//! Each node's log, meta and snapshots are real files, as the driver writes them, the log in small
//! segments so they roll and compact. Nodes snapshot every few hundred entries and when an operator
//! asks, compacting their logs, so restarts recover from snapshots and lagging followers are sent
//! one. A snapshot is written some time after it's taken, the node applying more meanwhile, or lost
//! in a crash; every snapshot of an index must be the same bytes on every node. Nodes keep few or
//! no applied records in memory, per seed, so lagging followers and restarts read them back from
//! disk.
//!
//! Seven nodes run, three or five of them the first members (in some seeds, one). An operator adds and removes
//! members now and then, between three and seven of them, the leader among those removed and
//! removed ones among those added back, some as learners, the voters kept to three or more (in some seeds, two, or one:
//! which elects itself, its power often lost as it writes the term it leads). And hands the leadership over now and then. The nodes
//! start on an old version and are upgraded one by one, restarted on the new; the operator asks
//! to activate the new version until it's let, which mustn't be while any member is old. Once the
//! faults stop, it shuts the cluster down, and every member stops with the same snapshot; then
//! they're all started again.
//!
//! Then the cluster is lost, with the clients sending, and recovered as an operator would: by
//! promoting a learner, cut off for a while first (as one in another region is) or not at all, or
//! by restoring a copy of a snapshot taken a while before onto a node of its own. Each client
//! either carries on, every message and response once and in order as before, or closes its
//! session as `Diverged`, which it must exactly when the new cluster lacks some of what it saw:
//! then it opens another, as a gateway would. One client goes idle shortly before, so the new
//! cluster has all its messages, but perhaps not the notifications others' lost messages caused
//! it: it diverges by its responses alone.
//!
//! The service is an echo with timers, which notifies the first session of some of the others'
//! messages. Sessions close through the faults: a client closes its own, sending on behind the
//! close; the service closes one when asked (`k!`), messages behind; a client goes silent past
//! the session timeout (short, as each new leader restarts every session's clock), and some time
//! out through failovers. Each session is opened and closed once, given nothing once closed; a
//! client finds its session closed only as it asked, or timed out, and what it never saw applied
//! is what it sent behind the close. It opens another, as a gateway would. Clients send numbered
//! messages through failovers, and
//! must see every message applied once and in order, every response once and in order, every
//! timer fire once, and every message the service proposed applied once. And linearizably, across
//! clients: each `a<k>` says where in the log's order its message was applied, and a message is
//! applied after every message answered, any client's, before it was sent, each place in the order
//! answered for one message only. Cluster time never goes back, whichever leader logged an entry.
//!
//! Clients query too, never logged: each answer says
//! how far in the log's order the leader had applied. At least as far as any node had applied as
//! the query was sent, all of it committed by then (ReadIndex's promise, more than
//! linearizability's: every message answered before); and a message sent after an answer is applied
//! after it. A leader deposed without knowing it, paused or cut off, must not answer: in half the
//! seeds, not from a lease ([`turbofan::raft::Config::read_lease`]) either, with the nodes' clocks
//! drifting apart.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};
use std::io::{self, Read};
use std::time::Duration;

use turbofan::client::{self, Client};
use turbofan::codec::{self, Record};
use turbofan::driver::Slewed;
use turbofan::log::{DirChange, MAX_SEGMENT_BYTES, filler, is_filler};
use turbofan::meta::{Meta, MetaFile, OnDisk};
use turbofan::node::{self, ConnId, Node, SaveSnapshot};
use turbofan::pipeline::{Batch, Pipeline};
use turbofan::raft::{Election, Entries, MAX_MEMBERS, MAX_READ_BYTES, Member, NodeId, Persist, Role, Snapshot};
use turbofan::storage::{Simulated, Storage};
use turbofan::{CloseReason, Ctx, Service, SessionId, SnapshotWriter, driver, snapshot};

const MS: u64 = 1_000_000;
/// Marks an admin request's ID as a `SetRole`'s, to count its answer.
const ROLE_REQUEST: u64 = 1 << 63;
const FAULT_PHASE: u64 = 20_000 * MS;
/// A member crashes about this often, and the leader too: rarely enough that the cluster
/// mostly has one.
const CRASH_EVERY: u64 = 1000 * MS;
const CRASH_LEADER_EVERY: u64 = 3000 * MS;
const QUIET_PHASE: u64 = 10_000 * MS;
/// The last a leader is deposed ([`Sim::depose`]), into the quiet phase: its pause over before
/// the shutdown, at 3500 ms into it or later.
const DEPOSE_UNTIL: u64 = FAULT_PHASE + 2000 * MS;
/// After the cluster is recovered from its loss and the clients stop sending, for it to settle.
const DISASTER_QUIET: u64 = 3000 * MS;
const CLIENTS: usize = 3;
const SESSION_TIMEOUT: Duration = Duration::from_secs(1);
/// Far more events waiting than a run has: past it, messages multiply, each answered by more
/// than one, and the run would take the machine's memory.
const MAX_QUEUED_EVENTS: usize = 200_000;
/// Every this many messages, the echo service sets a timer.
const TIMER_EVERY: u64 = 7;
/// Every this many messages, the echo service proposes one of its own, which sends `p<k>`.
const PROPOSE_EVERY: u64 = 5;
const TIMER_SPACE: u64 = 1_000_000;
/// Every this many messages, the echo service notifies the first session of it, `n<k>`: a
/// response one session's message causes another, as an order's fill does.
const NOTIFY_EVERY: u64 = 11;
/// The admin's connection, which [`Sim::conns`] marks with this client index.
const ADMIN: usize = usize::MAX;
/// Wall time as the simulation begins, in nanoseconds: far enough from 0 for a clock behind.
const WALL: u64 = 1_000_000 * MS;

#[test]
fn simulate() {
    let seeds: Vec<u64> = match std::env::var("SIM_SEED") {
        Ok(seed) => vec![seed.parse().expect("SIM_SEED is a number")],
        Err(_) => {
            let n = std::env::var("SIM_SEEDS").map_or(16, |n| n.parse().expect("SIM_SEEDS is a number"));
            let base = std::env::var("SIM_BASE").map_or(0, |b| b.parse().expect("SIM_BASE is a number"));
            (base..base + n).collect()
        }
    };
    let mut covered = Coverage::default();
    let several = seeds.len() > 1;
    for seed in seeds {
        let result = std::panic::catch_unwind(|| Sim::new(seed).run());
        match result {
            Ok(coverage) => covered.add(&coverage),
            Err(panic) => {
                eprintln!("simulation failed: SIM_SEED={seed} (faults: {})", describe_swarm(swarm(seed)));
                std::panic::resume_unwind(panic);
            }
        }
    }
    // What a seed may by chance not get to, every run of several does.
    if several {
        assert!(covered.manual_snapshots > 0, "no manual snapshot was answered");
        assert!(covered.member_changes > 0, "the members never changed");
        assert!(covered.learners > 0, "no learner was ever a member");
        assert!(covered.role_changes > 0, "no member's role was ever changed");
        assert!(covered.transfers > 0, "the leadership was never handed over");
        assert!(covered.activations > 0, "a new version was never activated");
        assert!(covered.shutdowns > 0, "the cluster was never shut down");
        assert!(covered.torn > 0, "no crash tore an append");
        assert!(covered.torn_mid_batch > 0, "no crash tore an append with records whole after the tear");
        assert!(covered.rot_cut > 0, "no rotten record was cut from a log with records after it");
        assert!(covered.torn_resets > 0, "no crash interrupted a snapshot replacing the log");
        assert!(covered.segments_compacted > 0, "no log segment was compacted");
        assert!(covered.undone > 0, "no power loss undid a change to a log's directory");
        assert!(covered.stale_leaders > 0, "no paused leader resumed after another was elected");
        // A leader often enough, through the faults, for what one does under them to be reached.
        let led = covered.led_ns * 100 / covered.fault_ns;
        assert!(led >= 25, "the faults had a leader {led}% of the time");
        assert!(covered.promotions > 0, "a lost cluster was never recovered by promotion");
        assert!(covered.restores > 0, "a lost cluster was never restored from a snapshot");
        assert!(covered.diverged > 0, "no client's session diverged");
        assert!(covered.carried_on > 0, "no client carried on through a recovery");
        assert!(covered.lost_responses > 0, "no client's session diverged by its responses alone");
        assert!(covered.queries_answered > 0, "no query was answered");
        assert!(covered.deposed_queries > 0, "no query reached a deposed leader behind another node");
        assert!(covered.doubts_of_few > 0, "no node of fewer than three voters was in doubt");
        assert!(covered.lone_terms_torn > 0, "no voter alone lost its power writing the term it led");
        assert!(covered.writes_cut_short > 0, "no append failed partway");
        assert!(covered.syncs_failed > 0, "no sync failed");
        assert!(covered.snapshots_failed > 0, "no snapshot failed to save");
        assert!(covered.unsynced_metas > 0, "no node started again on a term it hadn't synced");
        assert!(covered.unsynced_snapshots > 0, "no node started again on a snapshot it hadn't synced");
        assert!(covered.unsynced_dirs > 0, "no node started again on a log's directory it hadn't synced");
        assert!(covered.evicted > 0, "no node started again on records a failed sync left");
        assert!(covered.failed_again > 0, "no node met a full disk again");
        assert!(covered.client_closes > 0, "no client closed its session");
        assert!(covered.service_closes > 0, "the service closed no session");
        assert!(covered.expiries > 0, "no session timed out");
        assert!(covered.closed_unapplied > 0, "no session closed with messages behind the close");
    }
}

/// What a seed got to do, of what it tries.
#[derive(Debug, Default)]
struct Coverage {
    manual_snapshots: u64,
    member_changes: u64,
    /// Changes of members made while a learner was one.
    learners: u64,
    /// Members made a learner or a voter in place.
    role_changes: u64,
    transfers: u64,
    activations: u64,
    shutdowns: u64,
    /// Appends a crash tore, the log's tail left partway through a record.
    torn: u64,
    /// Of them, those with whole records after the torn one.
    torn_mid_batch: u64,
    /// Logs cut at a rotten record on restart, with records after it.
    rot_cut: u64,
    /// Crashes installing a leader's snapshot in place of the log, before or partway through
    /// the reset.
    torn_resets: u64,
    /// Times a log's first segment was removed.
    segments_compacted: u64,
    /// Power losses that undid a change to a log's directory it hadn't synced.
    undone: u64,
    /// Leaders that resumed from a pause after another was elected.
    stale_leaders: u64,
    /// How long the fault phase ran, and had a leader.
    fault_ns: u64,
    led_ns: u64,
    /// Lost clusters recovered by promoting a learner, and by restoring a snapshot.
    promotions: u64,
    restores: u64,
    /// Clients that closed their sessions as `Diverged` on the recovered cluster, and that
    /// carried on with them.
    diverged: u64,
    carried_on: u64,
    /// Of those that diverged, ones whose cluster had all their messages, but not all the
    /// responses they saw.
    lost_responses: u64,
    queries_answered: u64,
    /// Queries that reached a leader deposed without knowing it, sent once another node had
    /// applied more than it had: one it answered alone would be stale.
    deposed_queries: u64,
    /// Doubts the operator ended of a node with fewer than three voters: one that needs a vote
    /// more than there are.
    doubts_of_few: u64,
    /// Power losses of a voter alone with learners as it wrote the term it led.
    lone_terms_torn: u64,
    /// Writes that failed: made in part, an append's record cut short, and whole but not synced.
    /// And snapshots that did.
    writes_cut_short: u64,
    syncs_failed: u64,
    snapshots_failed: u64,
    /// Saves of the meta, and snapshots, written but not synced, and logs opened with changes to their directory
    /// that weren't, or records a failed sync left in the page cache.
    unsynced_metas: u64,
    unsynced_snapshots: u64,
    unsynced_dirs: u64,
    evicted: u64,
    /// Nodes that, started again, failed again on the same full disk.
    failed_again: u64,
    /// Sessions closed by their clients, by the service, and timed out; and of those closed,
    /// ones with messages sent behind the close, never applied.
    client_closes: u64,
    service_closes: u64,
    expiries: u64,
    closed_unapplied: u64,
}

impl Coverage {
    fn add(&mut self, other: &Self) {
        self.manual_snapshots += other.manual_snapshots;
        self.member_changes += other.member_changes;
        self.learners += other.learners;
        self.role_changes += other.role_changes;
        self.transfers += other.transfers;
        self.activations += other.activations;
        self.shutdowns += other.shutdowns;
        self.torn += other.torn;
        self.torn_mid_batch += other.torn_mid_batch;
        self.rot_cut += other.rot_cut;
        self.torn_resets += other.torn_resets;
        self.segments_compacted += other.segments_compacted;
        self.undone += other.undone;
        self.stale_leaders += other.stale_leaders;
        self.fault_ns += other.fault_ns;
        self.led_ns += other.led_ns;
        self.promotions += other.promotions;
        self.restores += other.restores;
        self.diverged += other.diverged;
        self.carried_on += other.carried_on;
        self.lost_responses += other.lost_responses;
        self.queries_answered += other.queries_answered;
        self.deposed_queries += other.deposed_queries;
        self.doubts_of_few += other.doubts_of_few;
        self.lone_terms_torn += other.lone_terms_torn;
        self.writes_cut_short += other.writes_cut_short;
        self.syncs_failed += other.syncs_failed;
        self.snapshots_failed += other.snapshots_failed;
        self.unsynced_metas += other.unsynced_metas;
        self.unsynced_snapshots += other.unsynced_snapshots;
        self.unsynced_dirs += other.unsynced_dirs;
        self.evicted += other.evicted;
        self.failed_again += other.failed_again;
        self.client_closes += other.client_closes;
        self.service_closes += other.service_closes;
        self.expiries += other.expiries;
        self.closed_unapplied += other.closed_unapplied;
    }
}

/// Echoes `a<k>` for message `k`, every [`TIMER_EVERY`]th sets a timer that sends `t<k>`,
/// every [`PROPOSE_EVERY`]th proposes a message of its own that sends `p<k>`, and every
/// [`NOTIFY_EVERY`]th of another session's notifies the first session, `n<k>`.
/// Panics if a session's messages arrive other than once each, in order.
#[derive(Debug, Default)]
struct Echo {
    /// Sessions open: each opened once and closed once, and given nothing once closed.
    open: BTreeSet<SessionId>,
    /// Sessions the cluster timed out: the only ones a client may find closed unasked.
    timed_out: BTreeSet<SessionId>,
    last: BTreeMap<SessionId, u64>,
    /// Responses sent to each session: its last `egress_seq`, while it's open.
    responses: BTreeMap<SessionId, u64>,
    fired: u64,
    /// Messages applied, every session's: the last one's place in the log's order, which its
    /// `a<k>` response carries.
    applied: u64,
    /// Cluster time as of the last entry applied, which never goes back.
    now: u64,
    /// Messages applied as version 1, which only new code has.
    as_new: u64,
    /// The version this code has: 0 old, 1 new. Not state.
    version: u32,
}

/// The state, not which version of the code holds it.
impl PartialEq for Echo {
    fn eq(&self, other: &Self) -> bool {
        (&self.open, &self.timed_out, &self.last, &self.responses, self.fired, self.applied, self.now, self.as_new)
            == (
                &other.open,
                &other.timed_out,
                &other.last,
                &other.responses,
                other.fired,
                other.applied,
                other.now,
                other.as_new,
            )
    }
}

impl Service for Echo {
    /// Each client is its own principal: every reattach is checked against it.
    fn authenticate(&self, credentials: &[u8]) -> Option<Vec<u8>> {
        Some(credentials.to_vec())
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn on_activate(&mut self, _ctx: &mut Ctx, version: u32) {
        assert!(version <= self.version, "old code activated as version {version}");
    }

    fn on_session_open(&mut self, _ctx: &mut Ctx, session: SessionId, _principal: &[u8]) {
        assert!(self.open.insert(session), "session {session} opened twice");
    }

    fn on_session_close(&mut self, _ctx: &mut Ctx, session: SessionId, reason: CloseReason) {
        assert!(self.open.remove(&session), "session {session} closed, not open");
        if reason == CloseReason::Timeout {
            self.timed_out.insert(session);
        }
    }

    fn on_message(&mut self, ctx: &mut Ctx, session: SessionId, payload: &[u8]) {
        self.at(ctx);
        assert!(ctx.service_version() <= self.version, "old code run as version {}", ctx.service_version());
        self.as_new += u64::from(ctx.service_version() >= 1);
        assert!(self.open.contains(&session), "session {session}: a message applied once it closed");
        // `k!`: answered, then the session closed.
        let text = std::str::from_utf8(payload).unwrap();
        let close = text.ends_with('!');
        let k: u64 = text.trim_end_matches('!').parse().unwrap();
        let last = self.last.entry(session).or_default();
        assert_eq!(k, *last + 1, "session {session}: message {k} applied after {last}");
        *last = k;
        self.applied += 1;
        self.send(ctx, session, format!("a{k} {}", self.applied));
        if k.is_multiple_of(PROPOSE_EVERY) {
            ctx.propose(format!("{session} {k}").as_bytes()).unwrap();
        }
        if k.is_multiple_of(NOTIFY_EVERY)
            && let Some(&first) = self.last.keys().find(|s| self.open.contains(s))
            && first != session
        {
            self.send(ctx, first, format!("n{k}"));
        }
        if k.is_multiple_of(TIMER_EVERY) {
            ctx.schedule_timer(session.0 * TIMER_SPACE + k, ctx.now() + 30 * MS);
        }
        if close {
            ctx.close_session(session);
        }
    }

    fn on_proposal(&mut self, ctx: &mut Ctx, payload: &[u8]) {
        self.at(ctx);
        let text = std::str::from_utf8(payload).unwrap();
        let (session, k) = text.split_once(' ').unwrap();
        let session = SessionId(session.parse().unwrap());
        if self.open.contains(&session) {
            self.send(ctx, session, format!("p{k}"));
        }
    }

    /// How far in the log's order it has applied messages.
    fn on_query(&self, _session: SessionId, _query: &[u8]) -> Option<Vec<u8>> {
        Some(self.applied.to_string().into_bytes())
    }

    fn on_timer(&mut self, ctx: &mut Ctx, id: u64) {
        self.at(ctx);
        self.fired += 1;
        let session = SessionId(id / TIMER_SPACE);
        if self.open.contains(&session) {
            self.send(ctx, session, format!("t{}", id % TIMER_SPACE));
        }
    }

    /// The three counts and the time, the open sessions and those timed out (how many, then
    /// each), and each session's last message and responses, as words.
    fn snapshot(&self) -> SnapshotWriter {
        let (fired, applied, now, as_new) = (self.fired, self.applied, self.now, self.as_new);
        let open: Vec<u64> = self.open.iter().map(|s| s.0).collect();
        let timed_out: Vec<u64> = self.timed_out.iter().map(|s| s.0).collect();
        let sessions: BTreeSet<SessionId> = self.last.keys().chain(self.responses.keys()).copied().collect();
        let rows: Vec<[u64; 3]> = sessions
            .into_iter()
            .map(|s| [s.0, self.last.get(&s).copied().unwrap_or(0), self.responses.get(&s).copied().unwrap_or(0)])
            .collect();
        Box::new(move |out| {
            out.write_all(&fired.to_le_bytes())?;
            out.write_all(&applied.to_le_bytes())?;
            out.write_all(&now.to_le_bytes())?;
            out.write_all(&as_new.to_le_bytes())?;
            out.write_all(&(open.len() as u64).to_le_bytes())?;
            out.write_all(&(timed_out.len() as u64).to_le_bytes())?;
            for word in open.iter().chain(&timed_out).chain(rows.iter().flatten()) {
                out.write_all(&word.to_le_bytes())?;
            }
            Ok(())
        })
    }

    fn restore(&mut self, from: &mut dyn Read) -> io::Result<()> {
        let mut bytes = Vec::new();
        from.read_to_end(&mut bytes)?;
        let words: Vec<u64> = bytes.as_chunks::<8>().0.iter().map(|w| u64::from_le_bytes(*w)).collect();
        (self.fired, self.applied, self.now, self.as_new) = (words[0], words[1], words[2], words[3]);
        let open = 6 + usize::try_from(words[4]).unwrap();
        let timed_out = open + usize::try_from(words[5]).unwrap();
        self.open = words[6..open].iter().map(|&s| SessionId(s)).collect();
        self.timed_out = words[open..timed_out].iter().map(|&s| SessionId(s)).collect();
        let rows = words[timed_out..].as_chunks::<3>().0;
        self.last = rows.iter().filter(|r| r[1] > 0).map(|&[session, last, _]| (SessionId(session), last)).collect();
        self.responses = rows.iter().filter(|r| r[2] > 0).map(|&[session, _, n]| (SessionId(session), n)).collect();
        Ok(())
    }
}

impl Echo {
    /// Cluster time never goes back, whichever leader logged the entry and however its clock is off.
    fn at(&mut self, ctx: &Ctx) {
        assert!(ctx.now() >= self.now, "cluster time went back from {} to {}", self.now, ctx.now());
        self.now = ctx.now();
    }

    fn send(&mut self, ctx: &mut Ctx, session: SessionId, text: String) {
        *self.responses.entry(session).or_default() += 1;
        ctx.send(session, text.into_bytes()).unwrap();
    }
}

/// A kind of fault, on or off for a seed: swarm testing (Groce et al., ISSTA 2012). With every
/// kind on at once, what one needs to go on uninterrupted rarely does: a partition no crash cuts
/// short, a slow disk with nothing else going wrong.
#[derive(Clone, Copy, Debug)]
enum Fault {
    Drop,
    Duplicate,
    Late,
    Partition,
    Crash,
    CrashLeader,
    Power,
    SlowDisk,
    Reset,
    Pause,
    Depose,
    Clock,
    Rot,
    /// Not a fault but the operator's: changes of members leave two voters, not three, at least.
    TwoVoters,
    /// Clients close their sessions now and then, messages and queries in flight.
    ClientClose,
    /// Clients now and then ask the service to close their sessions, sending more behind.
    ServiceClose,
    /// A client goes silent for longer than the session timeout, and finds its session gone.
    Expire,
    /// As [`Fault::TwoVoters`], but one voter at least.
    OneVoter,
    /// Writes, syncs and snapshots fail now and then, for a while.
    DiskError,
}

const FAULTS: [Fault; 19] = [
    Fault::Drop,
    Fault::Duplicate,
    Fault::Late,
    Fault::Partition,
    Fault::Crash,
    Fault::CrashLeader,
    Fault::Power,
    Fault::SlowDisk,
    Fault::Reset,
    Fault::Pause,
    Fault::Depose,
    Fault::Clock,
    Fault::Rot,
    Fault::TwoVoters,
    Fault::ClientClose,
    Fault::ServiceClose,
    Fault::Expire,
    Fault::OneVoter,
    Fault::DiskError,
];

/// The faults a seed has on, as bits by [`Fault`]: every one in a quarter of the seeds, else each
/// one half the time. Drawn apart from the run's own randomness, so a seed with every fault on
/// runs as it would with no choice.
fn swarm(seed: u64) -> u32 {
    let mut rng = Rng(seed ^ 0x5357_4152_4d00);
    if rng.one_in(4) {
        return u32::MAX;
    }
    FAULTS.iter().filter(|_| rng.one_in(2)).fold(0, |bits, &f| bits | 1 << f as u32)
}

fn describe_swarm(bits: u32) -> String {
    if bits == u32::MAX {
        return "all".into();
    }
    let on: Vec<String> = FAULTS.iter().filter(|&&f| bits & 1 << f as u32 != 0).map(|f| format!("{f:?}")).collect();
    if on.is_empty() { "none".into() } else { on.join(", ") }
}

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// True one time in `n`.
    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[usize::try_from(self.below(from.len() as u64)).unwrap()]
    }
}

enum Event {
    Deliver {
        from: NodeId,
        to: NodeId,
        frame: turbofan::raft::Frame,
    },
    Tick(NodeId),
    Restart(NodeId),
    Partition,
    Heal,
    /// A node is paused: it takes nothing, its writes done or not, until it resumes.
    Pause,
    /// The leader, with clients asking it, is paused, and one of them finds the leader elected
    /// meanwhile: see [`Sim::depose`].
    Depose,
    /// A client of a deposed leader leaves it for the one elected meanwhile, once there is one.
    Escape(usize, NodeId),
    Resume(NodeId),
    Crash {
        leader: bool,
    },
    /// A node's wall clock steps.
    StepClock,
    ToNode {
        conn: ConnId,
        frame: Vec<u8>,
    },
    ToClient {
        conn: ConnId,
        frame: Vec<u8>,
    },
    Dial(usize),
    ClientTick(usize),
    ClientSend(usize),
    AdminRequest,
    ChangeMembers,
    TransferLeadership,
    /// A node is upgraded: restarted on the new version.
    Upgrade,
    /// The operator asks to switch to the new version.
    Activate,
    /// A snapshot file rots.
    Rot,
    /// The operator looks for a leader, and ends doubt if there's been none for a while.
    EndDoubt,
    /// A client closes its session.
    ClientClose,
    /// A client goes silent past the session timeout.
    Freeze,
    /// The operator replaces a node whose disk is damaged.
    Replace(NodeId),
    Shutdown,
    /// Every node is started again, after a shutdown.
    StartAll,
    /// The operator copies the newest snapshot off a member, to restore from.
    Backup,
    /// The standby, a learner, is cut off from the cluster: it falls behind.
    CutStandby,
    /// Every node but the standby is lost, for good.
    Lose,
    /// The operator promotes the standby, or restores the backup.
    Recover,
    /// An operator's request again, redirected or with no leader to send it to.
    AdminRetry {
        frame: Vec<u8>,
        tries: u32,
    },
    /// A node's write is done, unless it crashed since.
    Written {
        id: NodeId,
        incarnation: u64,
    },
    /// A node's snapshot is written, unless it crashed since.
    Saved {
        id: NodeId,
        incarnation: u64,
        save: SaveSnapshot,
    },
}

/// What a node has durably written, in real files written and read as the driver does: its log
/// by [`Log`], its meta by [`MetaFile`], its snapshots by [`snapshot`], all by [`Storage`]. Writes
/// aren't synced (crashes are modelled, not made), and `meta` and `log` are what was written, to
/// check the files against: a restart must recover exactly that, less a torn tail.
struct Disk {
    dir: tempfile::TempDir,
    /// What's in `dir`, while the node that opened it runs.
    files: Option<Storage>,
    segment_bytes: u64,
    /// The most bytes of a snapshot read at once.
    chunk: usize,
    meta: Meta,
    /// Where the snapshot files are.
    snapshots: std::path::PathBuf,
    /// The latest snapshot, as [`snapshot::load`] finds it.
    snapshot: Option<Snapshot>,
    /// The index of a snapshot of its that rotted, while its file is kept: once it's no longer the
    /// latest, the node may still be sending it to a follower.
    rotten: Option<u64>,
    /// The index of a record that rotted, while the log holds it.
    rotten_record: Option<u64>,
    /// The log doubts itself for a rotten last record it dropped, not only a torn write: it's
    /// damaged until it's trusted again.
    rot_doubt: bool,
    /// Power was lost partway through changing the log since it was opened: it may doubt itself.
    torn: bool,
    /// The index of `log[0]`: the log's first segment's.
    first: u64,
    /// The records from `first`.
    log: Vec<Vec<u8>>,
    /// The changes to the log's directory not yet synced when the power was lost, or the process
    /// was killed.
    unsynced: Vec<DirChange>,
    /// What the disk has of the meta file, as the last save synced, or opening it, left it.
    meta_on_disk: OnDisk,
    /// A snapshot was renamed into place, and the process killed before it synced that.
    snapshot_unsynced: bool,
    /// The log's last sync failed: the OS takes the records since [`Disk::synced_end`] for written.
    sync_failed: bool,
    /// The log's records before this index are synced: no power loss may take them.
    synced_end: u64,
}

impl Disk {
    fn new(segment_bytes: u64, chunk: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let snapshots = dir.path().join("snapshots");
        let (meta, snapshot, rotten, rotten_record) = (Meta::default(), None, None, None);
        Self {
            rot_doubt: false,
            torn: false,
            dir,
            files: None,
            segment_bytes,
            chunk,
            meta,
            snapshots,
            snapshot,
            rotten,
            rotten_record,
            first: 1,
            log: Vec::new(),
            unsynced: Vec::new(),
            meta_on_disk: [0; _],
            snapshot_unsynced: false,
            sync_failed: false,
            synced_end: 1,
        }
    }

    /// What [`driver::restore`] wrote in `dir`, as a node's disk: the snapshot, the meta, and no
    /// log yet.
    fn restored(dir: tempfile::TempDir, segment_bytes: u64, chunk: usize) -> Self {
        let snapshots = dir.path().join("snapshots");
        let (snapshot, _) = snapshot::load(&snapshots).unwrap().expect("restored");
        // Synced, by the driver.
        let meta_on_disk = meta_bytes(dir.path());
        let (_, meta) = MetaFile::open_simulated(&dir.path().join("meta"), meta_on_disk).unwrap();
        Self {
            rot_doubt: false,
            torn: false,
            dir,
            files: None,
            segment_bytes,
            chunk,
            meta,
            snapshots,
            snapshot: Some(snapshot),
            rotten: None,
            rotten_record: None,
            first: 1,
            log: Vec::new(),
            unsynced: Vec::new(),
            meta_on_disk,
            snapshot_unsynced: false,
            sync_failed: false,
            synced_end: 1,
        }
    }

    /// Opens it, as a restarted node does, closing it first if a crash left it open. Returns the
    /// latest snapshot with its bytes, the log's records, and whether the log cut away whole records
    /// after a rotten one; or the error that stops the node: damage.
    #[allow(clippy::type_complexity, reason = "the parts of a node's durable state")]
    fn open(&mut self, window: usize) -> io::Result<(Option<(Snapshot, impl Read + use<>)>, Entries, bool)> {
        self.close();
        let mut recovered = Vec::new();
        let doubted = self.dir.path().join("log/doubt").exists();
        let evicted = self.evicted();
        let last = self.first + self.log.len() as u64 - 1;
        let mut simulated = Simulated {
            segment_bytes: self.segment_bytes,
            log_changes: std::mem::take(&mut self.unsynced),
            meta_on_disk: self.meta_on_disk,
            snapshot_unsynced: self.snapshot_unsynced,
            chunk_bytes: self.chunk,
        };
        let opened = Storage::open_simulated(self.dir.path(), window, &mut simulated, |record| {
            record.encode_into(&mut recovered);
            if record.index == last
                && let Some((path, bytes)) = &evicted
            {
                std::fs::write(path, bytes).unwrap();
            }
        });
        let (storage, meta, snapshot, entries) = opened?;
        assert_eq!(snapshot.as_ref().map(|(s, _)| s), self.snapshot.as_ref(), "the latest snapshot is found");
        assert!(!simulated.snapshot_unsynced, "a power loss may take the snapshot the node goes on from");
        (self.snapshot_unsynced, self.sync_failed) = (false, false);
        let log = &storage.log;
        // The filler ahead of the records, which a crash leaves, isn't damage.
        let damaged = std::mem::take(&mut self.torn) || self.rotten_record.is_some();
        assert!(doubted || damaged || !log.in_doubt(), "a log neither torn nor rotten doubts itself");
        assert!(self.rotten_record.is_none() || log.in_doubt(), "a rotten record isn't taken for a write cut off");
        // Damage looks like a torn write: the log is cut there, with nothing said, and doubted.
        let mut cut = false;
        if let Some(rotten) = self.rotten_record.take() {
            let at = usize::try_from(rotten - self.first).unwrap();
            cut = at + 1 < self.log.len();
            self.log.truncate(at);
            self.rot_doubt = true;
        }
        assert!(recovered == self.log.concat(), "the log recovers what was written");
        let first = self.segments()[0].0;
        if first != self.first {
            // It ended before the snapshot, or disagreed with it: it goes on from it.
            assert_eq!(Some(first), self.snapshot.as_ref().map(|s| s.index + 1), "the log is reset to its snapshot");
            (self.log, self.first) = (Vec::new(), first);
        }
        assert_eq!(log.next_index(), self.first + self.log.len() as u64);
        assert!(log.is_synced(), "a power loss may take some of the log the node goes on from");
        let (end, path) = self.end();
        let (written, (segment, _)) = (std::fs::read(&path).unwrap(), self.segments().pop().unwrap());
        let records = self.log[usize::try_from(segment - self.first).unwrap()..].concat();
        assert!(written[..end.min(written.len())] == records, "the log it goes on from is written again");
        self.synced_end = log.next_index();
        assert_eq!(meta, self.meta, "the meta recovers what was written");
        self.meta_on_disk = storage.meta.on_disk().expect("simulated");
        assert!(
            self.meta_on_disk == meta_bytes(self.dir.path()),
            "a power loss may take the term and vote the node goes on from"
        );
        self.files = Some(storage);
        Ok((snapshot, entries, cut))
    }

    /// Closes the log and meta, as the process ends, keeping the changes to the log's directory it
    /// hadn't synced.
    fn close(&mut self) {
        if let Some(storage) = self.files.take() {
            self.unsynced.extend_from_slice(storage.log.unsynced());
        }
    }

    /// The log's last segment and its bytes on the disk, without the records a failed sync left
    /// in the page cache: what it reads as once the OS lets go of them. None if there are none.
    /// Not with a record rotten, which the records expected of the log go by.
    fn evicted(&self) -> Option<(std::path::PathBuf, Vec<u8>)> {
        let next = self.first + self.log.len() as u64;
        if !self.sync_failed || self.rotten_record.is_some() || self.synced_end >= next {
            return None;
        }
        let (segment, path) = self.segments().pop()?;
        // The segments before it were synced as they were closed.
        let kept = self.synced_end.clamp(segment, next);
        let at = |index: u64| usize::try_from(index - self.first).unwrap();
        let synced: usize = self.log[at(segment)..at(kept)].iter().map(Vec::len).sum();
        let mut bytes = std::fs::read(&path).unwrap();
        let len = bytes.len() - synced;
        bytes[synced..].copy_from_slice(filler(synced, len));
        Some((path, bytes))
    }

    /// As [`Disk::apply`], but of a save of the meta written and not synced, or a leader's snapshot
    /// renamed into place and not synced: the process was killed between, or the sync failed.
    fn apply_unsynced(&mut self, op: &Persist) -> io::Result<()> {
        if let Persist::InstallSnapshot { snapshot, .. } = op {
            snapshot::install(&self.snapshots, snapshot, false)?;
            (self.snapshot, self.snapshot_unsynced) = (Some(snapshot.clone()), true);
            return Ok(());
        }
        let on_disk = self.meta_on_disk;
        self.apply(op)?;
        self.meta_on_disk = on_disk;
        Ok(())
    }

    /// Carries out one operation of a write that fails or is cut off: a whole one is
    /// [`Disk::write`]'s.
    fn apply(&mut self, op: &Persist) -> io::Result<()> {
        self.files.as_mut().expect("open while its node runs").apply(op)?;
        self.applied(op);
        self.settle();
        Ok(())
    }

    /// Writes `batches` as the driver does, and syncs them. What's read back is what was written as
    /// of its batch, unless it's damaged.
    #[allow(clippy::type_complexity, reason = "the two kinds of read")]
    fn write(&mut self, batches: &[Batch]) -> io::Result<(Vec<Vec<u8>>, Vec<(u64, u64, Vec<u8>)>)> {
        let storage = self.files.as_mut().expect("open while its node runs");
        let (reads, chunks, captured) = storage.write(batches)?;
        assert!(captured.is_empty(), "no one captures");
        assert!(storage.log.is_synced(), "a power loss may take some of a write that's done");
        let (next_index, mut read) = (storage.log.next_index(), reads.iter());
        let mut froms = BTreeSet::new();
        for batch in batches {
            batch.persist.iter().for_each(|op| self.applied(op));
            for &from in batch.reads.iter().filter(|&&from| froms.insert(from)) {
                let records = read.next().expect("each index is read once");
                let at = usize::try_from(from - self.first).unwrap();
                let n = codec::records(records).count();
                assert!(*records == self.log[at..at + n].concat(), "the log reads back what was written");
            }
        }
        assert!(read.next().is_none(), "nothing else is read");
        self.settle();
        assert_eq!(next_index, self.first + self.log.len() as u64);
        self.synced_end = next_index;
        Ok((reads, chunks))
    }

    /// `op` is carried out: what should be on disk now, but for the segments compacted
    /// ([`Disk::settle`]).
    fn applied(&mut self, op: &Persist) {
        match op {
            Persist::Meta(meta) => self.meta = *meta,
            Persist::Append(records) => self.log.extend(codec::records(records).map(|r| r.unwrap()).map(encode)),
            Persist::Trust => self.rot_doubt = false,
            Persist::TruncateFrom(index) => {
                self.log.truncate(usize::try_from(index - self.first).unwrap());
                self.synced_end = self.synced_end.min(*index);
            }
            Persist::Compact { .. } | Persist::SnapshotChunk { .. } => {}
            Persist::InstallSnapshot { snapshot, replace_log } => {
                if *replace_log {
                    self.log.clear();
                    self.first = snapshot.index + 1;
                    self.synced_end = self.first;
                }
                self.snapshot = Some(snapshot.clone());
            }
        }
        // A record truncated away.
        let end = self.first + self.log.len() as u64;
        self.rotten_record = self.rotten_record.filter(|r| (self.first..end).contains(r));
    }

    /// After operations: the log starts at its first segment, those before compacted, and what
    /// rotted in them is gone.
    fn settle(&mut self) {
        self.meta_on_disk = self.files.as_ref().expect("open").meta.on_disk().expect("simulated");
        let first = self.segments()[0].0;
        self.log.drain(..usize::try_from(first - self.first).unwrap());
        self.first = first;
        self.rotten_record = self.rotten_record.filter(|&r| r >= first);
        self.keep_rot();
    }

    /// Power lost installing a leader's `snapshot` in place of the log: the snapshot reaches the
    /// disk, and some of the old log's newest segments are gone, perhaps none, perhaps all.
    fn tear_reset(&mut self, snapshot: &Snapshot, rng: &mut Rng) -> io::Result<()> {
        snapshot::install(&self.snapshots, snapshot, false)?;
        snapshot::remove_older(&self.snapshots, snapshot.index, 1).unwrap();
        self.snapshot = Some(snapshot.clone());
        self.lose_power();
        let segments = self.segments();
        let gone = usize::try_from(rng.below(segments.len() as u64 + 1)).unwrap();
        let kept = segments.len() - gone;
        for (_, path) in &segments[kept..] {
            std::fs::remove_file(path).unwrap();
        }
        if kept == 0 {
            (self.log, self.first) = (Vec::new(), 1);
        } else if let Some(&(first, _)) = segments.get(kept) {
            self.log.truncate(usize::try_from(first - self.first).unwrap());
        }
        self.keep_rot();
        let end = self.first + self.log.len() as u64;
        self.rotten_record = self.rotten_record.filter(|r| (self.first..end).contains(r));
        Ok(())
    }

    /// Power lost partway through appending `records`: the first `whole` reach the disk, and
    /// some of the next one's bytes after them; or, now and then, the disk keeping later pages
    /// and losing an earlier, the next one's with the rest of it garbage (every byte changed:
    /// zeros could match its own), and the ones after it whole. Or, as often as not, each of the
    /// write's sectors reaches it or doesn't ([`Disk::tear_sectors`]). Returns whether whole records
    /// followed garbage.
    fn tear(&mut self, records: &[Record<'_>], whole: usize, rng: &mut Rng) -> bool {
        let log = &mut self.files.as_mut().expect("open while its node runs").log;
        let bytes: Vec<u8> = records[..whole].iter().copied().flat_map(encode).collect();
        log.append(&bytes).unwrap();
        self.log.extend(records[..whole].iter().copied().map(encode));
        self.lose_power();
        // Not with a record rotten, which the records expected of the log go by.
        if self.rotten_record.is_none() && rng.one_in(2) {
            self.tear_sectors(&records[whole..], rng);
            return false;
        }
        let mut torn = encode(records[whole]);
        let cut = 1 + usize::try_from(rng.below(torn.len() as u64 - 1)).unwrap();
        let later = whole + 1 < records.len() && rng.one_in(2);
        if later {
            torn[cut..].iter_mut().for_each(|b| *b ^= 0xa5);
            torn.extend(records[whole + 1..].iter().copied().flat_map(encode));
        } else {
            torn.truncate(cut);
        }
        let (end, path) = self.end();
        let mut bytes = std::fs::read(&path).unwrap();
        // Over the filler after the records, if any.
        bytes.resize(bytes.len().max(end + torn.len()), 0);
        bytes[end..end + torn.len()].copy_from_slice(&torn);
        // The filler where the bytes cut off would be may match them by chance: then it's whole.
        if matches!(Record::decode(&bytes[end..]), Ok(Some(_))) {
            self.log.push(encode(records[whole]));
        }
        std::fs::write(&path, bytes).unwrap();
        later
    }

    /// A write of `records` fails: the first `whole` are written, and some of the next one's bytes
    /// after them, over the filler. The log mostly cuts those off, and then a restart mustn't doubt
    /// it; or the disk fails that too, and it may, as for a torn write.
    fn cut_short(&mut self, records: &[Record<'_>], whole: usize, rng: &mut Rng) {
        let log = &mut self.files.as_mut().expect("open while its node runs").log;
        let bytes: Vec<u8> = records[..whole].iter().copied().flat_map(encode).collect();
        log.append(&bytes).unwrap();
        self.log.extend(records[..whole].iter().copied().map(encode));
        self.close();
        let (end, path) = self.end();
        if !rng.one_in(3) {
            std::fs::OpenOptions::new().write(true).open(&path).unwrap().set_len(end as u64).unwrap();
            return;
        }
        self.torn = true;
        let next = encode(records[whole]);
        let cut = usize::try_from(rng.below(next.len() as u64)).unwrap();
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.resize(bytes.len().max(end + cut), 0);
        bytes[end..end + cut].copy_from_slice(&next[..cut]);
        // As in `tear`: the filler after it may match the rest.
        if matches!(Record::decode(&bytes[end..]), Ok(Some(_))) {
            self.log.push(next);
        }
        std::fs::write(&path, bytes).unwrap();
    }

    /// Power lost writing `records` over filler, some of their sectors reaching the disk: the log
    /// has what of them is whole up to the first that isn't.
    fn tear_sectors(&mut self, records: &[Record<'_>], rng: &mut Rng) {
        const SECTOR_BYTES: usize = 512;
        let written: Vec<u8> = records.iter().copied().flat_map(encode).collect();
        let (end, path) = self.end();
        let mut bytes = std::fs::read(&path).unwrap();
        let to = end + written.len();
        if bytes.len() < to {
            bytes.extend_from_slice(filler(bytes.len(), to - bytes.len()));
        }
        let mut at = end;
        while at < to {
            let next = to.min((at / SECTOR_BYTES + 1) * SECTOR_BYTES);
            if rng.one_in(2) {
                bytes[at..next].copy_from_slice(&written[at - end..next - end]);
            }
            at = next;
        }
        std::fs::write(&path, bytes).unwrap();
        let before = self.log.len();
        self.reread();
        assert!((before..=before + records.len()).contains(&self.log.len()), "what was written before is kept");
    }

    /// Where the records of the segment being appended to end, and its file.
    fn end(&self) -> (usize, std::path::PathBuf) {
        let (first, path) = self.segments().pop().unwrap();
        (self.log[usize::try_from(first - self.first).unwrap()..].iter().map(Vec::len).sum(), path)
    }

    /// The power is lost: the log and meta are closed, keeping the changes to the log's
    /// directory it hadn't synced.
    fn lose_power(&mut self) {
        self.torn = true;
        self.close();
    }

    /// Undoes, latest first, each change to the log's directory that the power was lost before
    /// it synced, or not, on its own. Returns whether any was. Not while a record is rotten,
    /// which the records expected of the log go by.
    fn undo(&mut self, rng: &mut Rng) -> bool {
        let changes = std::mem::take(&mut self.unsynced);
        if self.rotten_record.is_some() {
            return false;
        }
        let mut undone = false;
        for change in changes.iter().rev() {
            if !rng.one_in(2) {
                continue;
            }
            undone = true;
            match change {
                DirChange::Created(path) => drop(std::fs::remove_file(path)),
                DirChange::Removed(path, bytes) => std::fs::write(path, bytes).unwrap(),
                DirChange::Renamed { from, to, replaced } => {
                    if to.exists() {
                        std::fs::rename(to, from).unwrap();
                    }
                    std::fs::write(to, replaced).unwrap();
                }
            }
        }
        if undone {
            self.reread();
            let end = self.first + self.log.len() as u64;
            let covered = self.snapshot.as_ref().is_some_and(|s| s.index + 1 >= self.synced_end);
            assert!(
                end >= self.synced_end || covered,
                "the power lost before the log's directory was synced took records {end}..{} it had synced",
                self.synced_end
            );
        }
        undone
    }

    /// The records a restart finds once changes to the log's directory were undone, as the log
    /// reads them: from its first segment, each segment continuing the last, up to damage or a
    /// gap.
    fn reread(&mut self) {
        let segments = self.segments();
        self.first = segments.first().map_or(1, |&(first, _)| first);
        self.log.clear();
        for (first, path) in segments {
            if first != self.first + self.log.len() as u64 {
                break;
            }
            let bytes = std::fs::read(path).unwrap();
            let mut at = 0;
            while let Ok(Some((record, len))) = Record::decode(&bytes[at..])
                && record.index == self.first + self.log.len() as u64
            {
                self.log.push(bytes[at..at + len].to_vec());
                at += len;
            }
            if !is_filler(at, &bytes[at..]) {
                break;
            }
        }
    }

    /// The log's segment files, by their first index, oldest first.
    fn segments(&self) -> Vec<(u64, std::path::PathBuf)> {
        let mut segments: Vec<_> = std::fs::read_dir(self.dir.path().join("log"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter_map(|p| Some((p.to_str()?.strip_suffix(".log")?.rsplit('/').next()?.parse().ok()?, p.clone())))
            .collect();
        segments.sort();
        segments
    }

    /// The payload at `index`, if the log on disk has it.
    fn record(&self, index: u64) -> Option<&[u8]> {
        let bytes = self.log.get(usize::try_from(index.checked_sub(self.first)?).unwrap())?;
        Some(Record::decode(bytes).unwrap().unwrap().0.payload)
    }

    /// Whether the entry at `index` is durable here: in the log, or covered by the snapshot.
    fn has(&self, index: u64, payload: &[u8]) -> bool {
        self.snapshot.as_ref().is_some_and(|s| s.index >= index) || self.record(index) == Some(payload)
    }

    /// The bytes of the snapshot of `index`, from its file.
    fn snapshot_bytes(&self, index: u64) -> Vec<u8> {
        snapshot::read(&self.snapshots, index, 0, usize::MAX).unwrap()
    }

    /// The latest snapshot, and its bytes to restore from.
    fn load_snapshot(&self) -> io::Result<Option<(Snapshot, impl Read + use<>)>> {
        let loaded = snapshot::load(&self.snapshots)?;
        assert_eq!(loaded.as_ref().map(|(s, _)| s), self.snapshot.as_ref(), "the latest snapshot is found");
        Ok(loaded)
    }

    /// The file of the snapshot of `index`.
    fn snapshot_path(&self, index: u64) -> std::path::PathBuf {
        self.snapshots.join(format!("{index:020}.snapshot"))
    }

    /// Forgets a rotten snapshot once its file is removed.
    fn keep_rot(&mut self) {
        self.rotten = self.rotten.filter(|&r| self.snapshot_path(r).exists());
    }

    /// Flips a bit of the latest snapshot's file, as bit rot would.
    fn rot(&mut self, rng: &mut Rng) {
        let Some(snapshot) = &self.snapshot else { return };
        self.rotten = Some(snapshot.index);
        let path = self.snapshot_path(snapshot.index);
        let mut bytes = std::fs::read(&path).unwrap();
        let at = usize::try_from(rng.below(bytes.len() as u64)).unwrap();
        bytes[at] ^= 1 << rng.below(8);
        std::fs::write(&path, bytes).unwrap();
    }

    /// Flips a bit of a record in the log, as bit rot would.
    fn rot_record(&mut self, rng: &mut Rng) {
        if self.log.is_empty() {
            return;
        }
        // Often the last, which a restart takes for a torn write.
        let n = self.log.len() as u64;
        let index = self.first + if rng.one_in(2) { n - 1 } else { rng.below(n) };
        let (first, path) = self.segments().into_iter().rfind(|&(first, _)| first <= index).unwrap();
        let mut bytes = std::fs::read(&path).unwrap();
        let at: usize = self.log[usize::try_from(first - self.first).unwrap()..]
            [..usize::try_from(index - first).unwrap()]
            .iter()
            .map(Vec::len)
            .sum();
        let len = self.log[usize::try_from(index - self.first).unwrap()].len();
        bytes[at + usize::try_from(rng.below(len as u64)).unwrap()] ^= 1 << rng.below(8);
        std::fs::write(&path, bytes).unwrap();
        self.rotten_record = Some(index);
    }
}

fn encode(record: Record<'_>) -> Vec<u8> {
    let mut bytes = Vec::new();
    record.encode_into(&mut bytes);
    bytes
}

/// The meta file's bytes in `dir`, as a process reads them: zeros where it's not been written.
fn meta_bytes(dir: &std::path::Path) -> OnDisk {
    let written = std::fs::read(dir.join("meta")).unwrap();
    let mut bytes: OnDisk = [0; _];
    bytes[..written.len()].copy_from_slice(&written);
    bytes
}

struct SimNode {
    node: Option<Node<Echo>>,
    disk: Disk,
    /// Committed entries checked against `Sim::committed`.
    checked: u64,
    tick_at: Option<u64>,
    incarnation: u64,
    /// Runs the new version.
    upgraded: bool,
    /// It waits on its disk, a restore with what's being written, or it's paused: it takes no
    /// input until then, and what it sends goes no sooner.
    stalled_until: u64,
    /// Paused until then: it isn't crashed meanwhile, so it resumes.
    paused_until: u64,
    /// Paused, it takes its clients' frames first as it resumes, before its ticks and its peers'
    /// messages: a leader deposed meanwhile then hears from clients before it learns it.
    clients_first: bool,
    /// Its batches between taken and durable, by the driver's rules.
    pipeline: Pipeline,
    /// The batches being written, until `written_at`: not yet on disk.
    writing: Vec<Batch>,
    written_at: Option<u64>,
    /// Its disk's writes fail until then.
    full_until: u64,
    /// Its disk is damaged: it stopped, and stays down until it's replaced.
    broken: bool,
    /// When it last broke.
    broken_at: u64,
    /// Wiped and started again: it joins, rather than starting a cluster.
    wiped: bool,
    /// Lost with its cluster: it never starts again.
    lost: bool,
    /// Its clocks: the wall clock this far from the simulation's, which steps now and then as NTP
    /// steps it; the monotonic clock this many parts per million fast, since `started`; and the
    /// driver's cluster time on them.
    offset: i64,
    drift_ppm: i64,
    started: u64,
    clock: Slewed,
}

impl SimNode {
    fn new(disk: Disk) -> Self {
        let (checked, tick_at, incarnation, stalled_until) = (0, None, 0, 0);
        let (upgraded, broken, wiped) = (false, false, false);
        Self {
            node: None,
            disk,
            checked,
            tick_at,
            incarnation,
            upgraded,
            stalled_until,
            paused_until: 0,
            clients_first: false,
            pipeline: Pipeline::default(),
            writing: Vec::new(),
            written_at: None,
            full_until: 0,
            broken,
            broken_at: 0,
            wiped,
            lost: false,
            offset: 0,
            drift_ppm: 0,
            started: 0,
            clock: Slewed::new(WALL),
        }
    }
}

struct SimClient {
    client: Client,
    conn: Option<ConnId>,
    dialing: bool,
    tick_at: Option<u64>,
    sent: u64,
    /// The last `a<k>` response.
    answered: u64,
    /// For each message sent, from 1: the furthest in the log any client's message answered
    /// before it was sent had been applied, which it must be applied after.
    after: Vec<u64>,
    /// Every response: its last `egress_seq`.
    responses: u64,
    timers: BTreeSet<u64>,
    proposals: BTreeSet<u64>,
    /// What the node had of the session as it sent the last `Opened` the client read.
    opened_with: (u64, u64),
    /// Its session is the lost cluster's, and it hasn't opened it on the recovered one yet.
    of_lost: bool,
    /// Each query waiting, by ID: the furthest in the log's order any node had applied as it was
    /// sent, which its answer must reach.
    queries: BTreeMap<u64, u64>,
    /// The close it asked for, the only one it may get (or `NoSession`, reattaching once the
    /// close is applied): its own, the service's (sending `k!`), or the cluster's timing it out.
    asked: Option<CloseReason>,
    /// Silent until then, long enough for its session to time out: no ticks, sends or connection.
    frozen_until: u64,
    /// When it began, its session to be opened: a late one has had little time to send.
    since: u64,
}

/// A client connection: in order each way, like TCP.
struct Conn {
    client: usize,
    node: NodeId,
    up: bool,
    to_node_at: u64,
    to_client_at: u64,
    /// What the node had of the session as it sent each `Opened` still on its way: the last
    /// message applied, and the responses. It may apply more before the client reads it.
    opened: VecDeque<(u64, u64)>,
}

struct Sim {
    seed: u64,
    rng: Rng,
    /// The faults this seed has on: [`swarm`].
    swarm: u32,
    now: u64,
    queue: BinaryHeap<(Reverse<u64>, Reverse<u64>)>,
    events: BTreeMap<u64, Event>,
    next_event: u64,
    /// Every node, member or not.
    members: Vec<NodeId>,
    /// How many were the first members, from 1.
    initial: u8,
    nodes: BTreeMap<NodeId, SimNode>,
    clients: Vec<SimClient>,
    conns: BTreeMap<ConnId, Conn>,
    next_conn: ConnId,
    /// `cut[a][b]`: peer messages from a to b are lost.
    cut: [[bool; 8]; 8],
    faults: bool,
    /// The payload committed at each index, by whichever node saw it committed first, and the
    /// term it was committed in (that node's: the leader's).
    committed: Vec<Vec<u8>>,
    commit_terms: Vec<u64>,
    /// The furthest in the log's order an answered message was applied, of this cluster's (until
    /// it's lost), and which client's message each place answered was.
    answered: u64,
    answered_at: BTreeMap<u64, (usize, u64)>,
    /// The furthest in the log's order a query's answer said the leader had applied, of this
    /// cluster's: a message sent after it is applied after.
    queried: u64,
    leaders: BTreeMap<u64, NodeId>,
    crashes: u64,
    /// The bytes of every snapshot taken, by index: every node's must match.
    snapshots: BTreeMap<u64, Vec<u8>>,
    installs: u64,
    admin_requests: u64,
    admin_answers: u64,
    member_changes: u64,
    transfers: u64,
    /// The index the new version was activated at.
    activated: Option<u64>,
    stalls: u64,
    pauses: u64,
    steps: u64,
    rots: u64,
    broken: u64,
    /// When [`Event::EndDoubt`] last found a leader.
    led_at: u64,
    /// Nodes whose doubt the operator ended.
    overrides: u64,
    /// The log's faults this seed got to: [`Coverage::torn`] and the two after.
    covered: Coverage,
    /// The shutdown's index, once answered, and the members then; the nodes it stopped, with
    /// their snapshots' indices.
    shut_down: Option<(u64, Vec<NodeId>)>,
    stopped: Vec<(NodeId, u64)>,
    /// The members each stopped node knew when it stopped.
    stopped_members: BTreeMap<NodeId, Vec<NodeId>>,
    started_again: bool,
    /// Each admin connection's request, to send again if it's redirected.
    admin_frames: BTreeMap<ConnId, Vec<u8>>,
    /// Every node's [`Config::log_window_bytes`].
    window: usize,
    /// Every node's log segments close at this size: small, so they roll and compact often.
    segment_bytes: u64,
    /// How much of a snapshot a read returns: small, so a snapshot goes in many chunks.
    chunk: usize,
    reads: u64,
    /// Clients send until then.
    send_until: u64,
    /// The cluster's loss and recovery, once begun.
    disaster: Option<Disaster>,
}

/// How a lost cluster is recovered, and how far that's got.
struct Disaster {
    /// Restored from a snapshot's copy, onto `standby`; else `standby` is a learner, promoted.
    restore: bool,
    standby: NodeId,
    /// The lost cluster's epoch, which the new one mustn't have.
    old_epoch: u64,
    /// The copy of a snapshot, to restore from.
    backup: Option<(tempfile::TempDir, std::path::PathBuf)>,
    recovered: bool,
    /// What each session had as the recovered cluster began, by the lost one's log: what a
    /// client of the lost one is judged against, as it opens its session on the new one.
    began: BTreeMap<SessionId, (u64, u64)>,
    /// A client that stops sending, and when: shortly before the backup or the standby's cut, so
    /// the new cluster has its messages, but perhaps not the responses others' messages cause it.
    idle: (usize, u64),
}

/// Client `c`, its session `again` if it's the second it opened.
fn new_client(c: usize, again: bool) -> SimClient {
    let addrs: Vec<String> = (1..=7).map(|id| format!("n{id}")).collect();
    let name = if again { format!("client {c} again") } else { format!("client {c}") };
    SimClient {
        client: Client::new(&addrs, name, Duration::from_millis(500)).unwrap(),
        conn: None,
        dialing: false,
        tick_at: None,
        sent: 0,
        answered: 0,
        after: Vec::new(),
        responses: 0,
        timers: BTreeSet::new(),
        proposals: BTreeSet::new(),
        opened_with: (0, 0),
        of_lost: false,
        queries: BTreeMap::new(),
        asked: None,
        frozen_until: 0,
        since: 0,
    }
}

/// How many first members a seed has: three or five, or one, half the time where one voter is let,
/// which changes of members alone seldom get to.
fn first_members(seed: u64, rng: &mut Rng) -> u8 {
    let n = if rng.one_in(2) { 3 } else { 5 };
    let one = swarm(seed) & 1 << Fault::OneVoter as u32 != 0 && rng.one_in(2);
    if one { 1 } else { n }
}

impl Sim {
    fn new(seed: u64) -> Self {
        let mut rng = Rng(seed);
        let n = first_members(seed, &mut rng);
        let window = [0, 2048, usize::MAX][usize::try_from(rng.below(3)).unwrap()];
        let chunk = if rng.one_in(2) { 4096 } else { MAX_READ_BYTES };
        let segment_bytes = if rng.one_in(4) { MAX_SEGMENT_BYTES } else { 4096 << rng.below(4) };
        let members: Vec<NodeId> = (1..=7).map(NodeId).collect();
        let clients = (0..CLIENTS).map(|c| new_client(c, false)).collect();
        let mut sim = Self {
            seed,
            rng,
            swarm: swarm(seed),
            now: 0,
            queue: BinaryHeap::new(),
            events: BTreeMap::new(),
            next_event: 0,
            members: members.clone(),
            initial: n,
            nodes: BTreeMap::new(),
            clients,
            conns: BTreeMap::new(),
            next_conn: 1,
            cut: [[false; 8]; 8],
            faults: true,
            committed: Vec::new(),
            commit_terms: Vec::new(),
            answered: 0,
            answered_at: BTreeMap::new(),
            queried: 0,
            leaders: BTreeMap::new(),
            crashes: 0,
            snapshots: BTreeMap::new(),
            installs: 0,
            admin_requests: 0,
            admin_answers: 0,
            member_changes: 0,
            transfers: 0,
            activated: None,
            stalls: 0,
            pauses: 0,
            steps: 0,
            rots: 0,
            broken: 0,
            led_at: 0,
            overrides: 0,
            covered: Coverage::default(),
            admin_frames: BTreeMap::new(),
            shut_down: None,
            stopped: Vec::new(),
            stopped_members: BTreeMap::new(),
            started_again: false,
            window,
            segment_bytes,
            chunk,
            reads: 0,
            send_until: FAULT_PHASE + QUIET_PHASE / 2,
            disaster: None,
        };
        for id in members {
            let mut sim_node = SimNode::new(Disk::new(segment_bytes, chunk));
            sim_node.offset = sim.wall_error();
            sim_node.drift_ppm = i64::try_from(sim.rng.below(401)).unwrap() - 200;
            sim.nodes.insert(id, sim_node);
            sim.start(id);
        }
        for c in 0..CLIENTS {
            sim.dial_later(c);
            sim.schedule(10 * MS, Event::ClientSend(c));
        }
        sim.schedule_operator();
        sim
    }

    /// Whether `fault` is on for this seed.
    fn has(&self, fault: Fault) -> bool {
        self.swarm & 1 << fault as u32 != 0
    }

    /// Whether `fault` happens now: on for this seed, and the faults not over.
    fn fault(&self, fault: Fault) -> bool {
        self.faults && self.has(fault)
    }

    /// The faults and the operator's work, each of which goes on to schedule more.
    fn schedule_operator(&mut self) {
        self.schedule(1000 * MS, Event::Partition);
        self.schedule(1500 * MS, Event::Pause);
        self.schedule(2000 * MS, Event::Depose);
        self.schedule(CRASH_EVERY, Event::Crash { leader: false });
        self.schedule(CRASH_LEADER_EVERY, Event::Crash { leader: true });
        self.schedule(1700 * MS, Event::StepClock);
        self.schedule(2000 * MS, Event::AdminRequest);
        self.schedule(1500 * MS, Event::ChangeMembers);
        self.schedule(1200 * MS, Event::TransferLeadership);
        self.schedule(1000 * MS, Event::Upgrade);
        self.schedule(2000 * MS, Event::Activate);
        self.schedule(3000 * MS, Event::Rot);
        self.schedule(500 * MS, Event::EndDoubt);
        self.schedule(2000 * MS, Event::ClientClose);
        self.schedule(1000 * MS, Event::Freeze);
        // Late in the quiet phase: transfers and changes of members first, the clients still sending.
        let after = FAULT_PHASE + 3500 * MS + self.rng.below(1000 * MS);
        self.schedule(after, Event::Shutdown);
    }

    fn run(mut self) -> Coverage {
        self.run_until(FAULT_PHASE + QUIET_PHASE);
        self.check_end();
        let end = self.begin_disaster();
        self.run_until(end);
        self.check_end();
        self.covered.carried_on = CLIENTS as u64 - self.covered.diverged;
        let disaster = self.disaster.as_ref().unwrap();
        let how = if disaster.restore { "restored from a snapshot" } else { "promoted a learner" };
        let (diverged, by_responses) = (self.covered.diverged, self.covered.lost_responses);
        eprintln!(
            "seed {}: lost, {how}: {diverged} of {CLIENTS} clients diverged, {by_responses} by responses",
            self.seed
        );
        Coverage {
            manual_snapshots: self.admin_answers,
            member_changes: self.member_changes,
            transfers: self.transfers,
            activations: u64::from(self.activated.is_some()),
            shutdowns: u64::from(self.shut_down.is_some()),
            ..self.covered
        }
    }

    /// Runs the events until `end`, and then until every node has heard the last commit, which
    /// could be a heartbeat away.
    fn run_until(&mut self, end: u64) {
        while let Some((Reverse(at), Reverse(seq))) = self.queue.pop() {
            if at > end && (self.converged() || at > end + 1000 * MS) {
                self.queue.push((Reverse(at), Reverse(seq)));
                return;
            }
            if self.faults && at > FAULT_PHASE {
                self.end_faults();
            }
            if self.faults {
                self.covered.fault_ns += at - self.now;
                self.covered.led_ns += if self.leader().is_some() { at - self.now } else { 0 };
            }
            self.now = at;
            let event = self.events.remove(&seq).expect("each event is queued once");
            self.handle(event);
            self.check();
        }
    }

    fn handle(&mut self, event: Event) {
        let Some(event) = self.unless_stalled(event) else { return };
        match event {
            Event::Deliver { from, to, frame } => self.deliver(from, to, &frame),
            Event::Tick(id) => self.tick(id),
            Event::Restart(id) => self.start(id),
            Event::Partition => self.partition(),
            Event::Pause => self.pause(),
            Event::Depose => self.depose(),
            Event::Escape(c, from) => self.escape(c, from),
            Event::Crash { leader } => self.crash_some(leader),
            Event::StepClock => self.step_clock(),
            Event::Resume(id) => self.resume(id),
            Event::Heal => {
                self.cut = [[false; 8]; 8];
                if self.faults {
                    let after = 500 * MS + self.rng.below(3000 * MS);
                    self.schedule(after, Event::Partition);
                }
            }
            Event::ToNode { conn, frame } => self.deliver_to_node(conn, &frame),
            Event::ToClient { conn, frame } => self.deliver_to_client(conn, &frame),
            Event::Dial(c) => self.dial(c),
            Event::ClientTick(c) => self.client_tick(c),
            Event::ClientSend(c) => self.client_send(c),
            Event::AdminRequest => self.admin_request(),
            Event::ChangeMembers => self.change_members(),
            Event::Upgrade => self.upgrade(),
            Event::Activate => self.activate(),
            Event::Rot => self.rot(),
            Event::EndDoubt => self.end_doubt(),
            Event::ClientClose => self.client_close(),
            Event::Freeze => self.freeze(),
            Event::Replace(id) => self.replace(id),
            Event::AdminRetry { frame, tries } => {
                // Not a change of members, decided on the members then: the next is decided on
                // them as they are, and both landing could leave fewer than three voters.
                let decided = matches!(
                    codec::decode_frame(&frame).unwrap().unwrap().0,
                    turbofan::wire::Decoded::AddMember(_)
                        | turbofan::wire::Decoded::RemoveMember(_)
                        | turbofan::wire::Decoded::SetRole(_)
                );
                if self.disaster.is_some() || !decided {
                    self.admin_frame(frame, tries);
                }
            }
            Event::Shutdown => {
                let request_id = self.rng.next();
                self.admin(&turbofan::wire::Shutdown { request_id });
            }
            Event::StartAll => self.start_all(),
            Event::TransferLeadership => self.transfer_leadership(),
            Event::Backup => self.backup(),
            Event::CutStandby => self.cut_standby(),
            Event::Lose => self.lose(),
            Event::Recover => self.recover(),
            Event::Saved { id, incarnation, save } => self.saved(id, incarnation, save),
            Event::Written { id, incarnation } => {
                let sim_node = &self.nodes[&id];
                if sim_node.incarnation == incarnation && sim_node.node.is_some() {
                    self.written(id);
                }
            }
        }
    }

    /// A node crashes, now and then, by the clock: any member, or the leader, with its appends in
    /// flight, some followers getting them and some not.
    fn crash_some(&mut self, leader: bool) {
        if !self.fault(if leader { Fault::CrashLeader } else { Fault::Crash }) {
            return;
        }
        let id = if leader { self.leader() } else { Some(self.rng.pick(&self.members)) };
        if let Some(id) = id {
            self.crash_unless_paused(id);
        }
        let every = if leader { CRASH_LEADER_EVERY } else { CRASH_EVERY };
        let after = every / 2 + self.rng.below(every);
        self.schedule(after, Event::Crash { leader });
    }

    /// An operator asks the leader for a snapshot, on a connection of its own.
    fn admin_request(&mut self) {
        if self.now < FAULT_PHASE + QUIET_PHASE / 2 {
            let after = 1000 * MS + self.rng.below(3000 * MS);
            self.schedule(after, Event::AdminRequest);
        }
        self.admin_requests += 1;
        self.admin(&turbofan::wire::SnapshotRequest { request_id: self.admin_requests });
    }

    /// An operator adds a member, or removes one (the leader, perhaps), keeping three to seven,
    /// and three voters or more. Some it adds are learners; some changes make a learner a voter,
    /// or a voter a learner, in place.
    fn change_members(&mut self) {
        if self.now < FAULT_PHASE + QUIET_PHASE / 2 {
            let after = 500 * MS + self.rng.below(1000 * MS);
            self.schedule(after, Event::ChangeMembers);
        }
        let Some(leader) = self.leader() else { return };
        let raft = self.nodes[&leader].node.as_ref().unwrap().raft();
        let members: Vec<NodeId> = raft.members().iter().map(|m| m.id).collect();
        let learners: Vec<NodeId> = raft.members().iter().filter(|m| m.learner).map(|m| m.id).collect();
        self.covered.learners += u64::from(!learners.is_empty());
        let others: Vec<NodeId> = self.members.iter().copied().filter(|id| !members.contains(id)).collect();
        let voters = members.len() - learners.len();
        let request_id = self.rng.next() & !ROLE_REQUEST;
        // Fewer lose nothing safely: not while a disk is damaged, as one of them may be.
        let floor = if self.damaged() { 3 } else { self.least_voters() };
        // A voter alone mostly stays so, gaining and losing learners.
        let alone = voters == 1 && !self.rng.one_in(4);
        if !alone && self.rng.one_in(3) && (!learners.is_empty() || voters > floor) {
            let (id, learner) =
                if learners.is_empty() { (self.rng.pick(&members), true) } else { (self.rng.pick(&learners), false) };
            let request_id = request_id | ROLE_REQUEST;
            self.admin(&turbofan::wire::SetRole { request_id, id: id.0, learner: u8::from(learner) });
        } else if members.len() < MAX_MEMBERS && (voters <= floor || self.rng.one_in(2)) {
            let m = member(self.rng.pick(&others));
            let (peer, client, admin) = (m.peer.as_bytes(), m.client.as_bytes(), m.admin.as_bytes());
            let learner = u8::from(alone || self.rng.one_in(3));
            self.admin(&turbofan::wire::AddMember { request_id, id: m.id.0, learner, peer, client, admin });
        } else {
            let id = self.rng.pick(if voters <= floor { &learners } else { &members });
            self.admin(&turbofan::wire::RemoveMember { request_id, id: id.0 });
        }
    }

    /// The fewest voters changes of members leave, with no disk damaged.
    fn least_voters(&self) -> usize {
        if self.has(Fault::OneVoter) {
            1
        } else if self.has(Fault::TwoVoters) {
            2
        } else {
            3
        }
    }

    /// Sends `request` to the leader, on an admin connection of its own.
    fn admin(&mut self, request: &impl turbofan_sbe::Encode) {
        let mut frame = Vec::new();
        codec::encode_frame(request, &mut frame).unwrap();
        self.admin_frame(frame, 0);
    }

    /// Sends an operator's request to the leader, as [`turbofan::remote`] does: again,
    /// a while later, if there's none, a few times.
    fn admin_frame(&mut self, frame: Vec<u8>, tries: u32) {
        if let Some(until) = self.leader().map(|id| self.nodes[&id].stalled_until).filter(|&t| t > self.now) {
            self.schedule(until - self.now, Event::AdminRetry { frame, tries });
            return;
        }
        let Some(id) = self.leader() else {
            if tries < 20 {
                let after = 20 * MS + self.rng.below(100 * MS);
                self.schedule(after, Event::AdminRetry { frame, tries: tries + 1 });
            }
            return;
        };
        let conn = self.next_conn;
        self.next_conn += 1;
        self.conns.insert(
            conn,
            Conn { client: ADMIN, node: id, up: true, to_node_at: 0, to_client_at: 0, opened: VecDeque::new() },
        );
        self.admin_frames.insert(conn, frame.clone());
        let now = self.clock(id);
        let node = self.nodes.get_mut(&id).unwrap().node.as_mut().unwrap();
        node.on_admin(conn, &codec::decode_frame(&frame).unwrap().unwrap().0, now);
        self.flush(id);
    }

    /// The members, as the leader has them, if there's one.
    fn final_members(&self) -> Option<Vec<NodeId>> {
        let leader = self.nodes[&self.leader()?].node.as_ref()?;
        Some(leader.raft().members().iter().map(|m| m.id).collect())
    }

    /// How many of the leader's members are voters, or 0 if there's no leader.
    fn final_voters(&self) -> usize {
        let leader = self.leader().and_then(|id| self.nodes[&id].node.as_ref());
        leader.map_or(0, |n| n.raft().members().iter().filter(|m| !m.learner).count())
    }

    fn converged(&self) -> bool {
        let Some(members) = self.final_members() else { return false };
        let mut nodes = members.iter().filter_map(|id| self.nodes[id].node.as_ref());
        let first = nodes.next().map(|n| (n.raft().commit_index(), n.applied()));
        nodes.all(|n| Some((n.raft().commit_index(), n.applied())) == first)
    }

    fn leader(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .find(|(_, n)| n.node.as_ref().is_some_and(|n| n.raft().role() == Role::Leader))
            .map(|(&id, _)| id)
    }

    fn partition(&mut self) {
        if !self.fault(Fault::Partition) {
            return;
        }
        // Cut some nodes off from the rest, sometimes one way only.
        let isolated: Vec<NodeId> = self.members.iter().copied().filter(|_| self.rng.one_in(2)).collect();
        for &a in &self.members {
            for &b in &self.members {
                let one_way = self.rng.one_in(8);
                if isolated.contains(&a) != isolated.contains(&b) && (!one_way || a < b) {
                    self.cut[usize::from(a)][usize::from(b)] = true;
                }
            }
        }
        let after = 100 * MS + self.rng.below(2000 * MS);
        self.schedule(after, Event::Heal);
    }

    /// Takes a node's outputs, by the driver's rules ([`Pipeline`]): sends what goes at once,
    /// and starts a write if there's one to start.
    fn flush(&mut self, id: NodeId) {
        let sim_node = self.nodes.get_mut(&id).unwrap();
        let taken = sim_node.pipeline.take(sim_node.node.as_mut().unwrap());
        let contradicted = taken.elections.iter().find(|e| matches!(e, Election::Contradicted { .. }));
        assert_eq!(contradicted, None, "seed {}: node {id} was sent another entry than one committed", self.seed);
        for (to, frame) in taken.peer_appends.into_iter().chain(taken.peer_sends) {
            self.send_peer(id, to, frame);
        }
        for (conn, frame) in taken.client_sends {
            if let turbofan::wire::Decoded::Opened(m) = codec::decode_frame(&frame).unwrap().unwrap().0 {
                let service = self.nodes[&id].node.as_ref().unwrap().service();
                let session = SessionId(m.session());
                let mut had = (
                    service.last.get(&session).copied().unwrap_or(0),
                    service.responses.get(&session).copied().unwrap_or(0),
                );
                // A client of the lost cluster: what the new one had of its session as it began.
                let c = self.conns[&conn].client;
                if c != ADMIN && self.clients[c].of_lost {
                    let began = self.disaster.as_ref().and_then(|d| d.began.get(&session));
                    had = began.copied().unwrap_or(had);
                }
                self.conns.get_mut(&conn).unwrap().opened.push_back(had);
            }
            self.send_conn(conn, frame, false);
        }
        // A snapshot from the leader that replaced the log: what it covers is checked by its
        // bytes, and the disk's log, still to be replaced, may hold uncommitted entries there.
        // (One this node saved covers only what it had checked: it commits, then snapshots.)
        let sim_node = self.nodes.get_mut(&id).unwrap();
        sim_node.checked = sim_node.checked.max(sim_node.node.as_ref().unwrap().raft().snapshot_index());
        self.check_committed(id);
        if let Some(save) = taken.save {
            let incarnation = self.nodes[&id].incarnation;
            let after = if self.rng.one_in(4) { self.rng.below(500 * MS) } else { self.rng.below(20 * MS) };
            self.schedule(after, Event::Saved { id, incarnation, save });
        }
        if let Some(batches) = taken.write {
            // Mostly quick; now and then the disk is slow. Often as a voter alone writes the term it
            // already leads, for a learner to catch up with it meanwhile.
            let elects = self.fault(Fault::OneVoter) && batches.iter().any(|b| self.elects_alone(id, b));
            let slow = if elects { self.rng.one_in(2) } else { self.fault(Fault::SlowDisk) && self.rng.one_in(40) };
            let after = if slow {
                self.stalls += 1;
                5 * MS + self.rng.below(300 * MS)
            } else {
                self.rng.below(2 * MS)
            };
            let sim_node = self.nodes.get_mut(&id).unwrap();
            (sim_node.writing, sim_node.written_at) = (batches, Some(self.now + after));
            let incarnation = sim_node.incarnation;
            self.schedule(after, Event::Written { id, incarnation });
        }
        let sim_node = self.nodes.get_mut(&id).unwrap();
        if !sim_node.pipeline.takes_inputs() {
            let until = sim_node.written_at.expect("a restore waits on a write");
            sim_node.stalled_until = sim_node.stalled_until.max(until);
        }
        self.after_flush(id);
    }

    /// A node's write is done: the batches reach the disk, perhaps crashing partway, what they
    /// asked for is read, the node told, and what waited for them sent.
    fn written(&mut self, id: NodeId) {
        self.check_committed(id);
        let sim_node = self.nodes.get_mut(&id).unwrap();
        sim_node.written_at = None;
        let mut batches = std::mem::take(&mut sim_node.writing);
        for i in 0..batches.len() {
            // Often while a leader's snapshot replaces the log: rare, and where a crash does the
            // most harm.
            let resets =
                batches[i].persist.iter().any(|op| matches!(op, Persist::InstallSnapshot { replace_log: true, .. }));
            // And while a voter alone writes the term it already leads: learners mustn't have heard.
            let elects = self.elects_alone(id, &batches[i]);
            if self.fault(Fault::Power)
                && !batches[i].persist.is_empty()
                && self.rng.one_in(if resets || elects { 3 } else { 500 })
            {
                self.covered.lone_terms_torn += u64::from(elects);
                // Power lost: what it hadn't written yet, it's writing as it crashes.
                let rest = batches.split_off(i);
                if self.apply(id, &batches) {
                    self.nodes.get_mut(&id).unwrap().writing = rest;
                    self.crash(id, true);
                }
                return;
            }
            if !batches[i].persist.is_empty() && self.disk_fails(id, 300) {
                let ops: Vec<Persist> = batches.split_off(i).into_iter().flat_map(|b| b.persist).collect();
                if self.apply(id, &batches) {
                    self.fail_write(id, &ops);
                }
                return;
            }
        }
        let disk = &mut self.nodes.get_mut(&id).unwrap().disk;
        let first = disk.first;
        // Damaged, a snapshot to install or a record or snapshot it would send: it stops rather than
        // go on, or send it.
        let Ok((reads, chunks)) = disk.write(&batches) else {
            self.break_disk(id);
            return;
        };
        let compacted = batches.iter().flat_map(|b| &b.persist).any(|op| matches!(op, Persist::Compact { .. }));
        self.covered.segments_compacted +=
            u64::from(compacted && disk.first > first && disk.segment_bytes < MAX_SEGMENT_BYTES);
        batches.iter().flat_map(|b| &b.persist).for_each(|op| self.check_snapshot(id, op));
        self.reads += (reads.len() + chunks.len()) as u64;
        let sim_node = self.nodes.get_mut(&id).unwrap();
        let mut snapshot = None;
        if let Some(index) = sim_node.pipeline.restore() {
            // Just installed, and checked: it doesn't rot between.
            let (loaded, bytes) = sim_node.disk.load_snapshot().unwrap().expect("the installed snapshot");
            assert_eq!(loaded.index, index);
            snapshot = Some(bytes);
        }
        let from = snapshot.as_mut().map(|b| b as &mut dyn Read);
        let now = self.clock(id);
        let sim_node = self.nodes.get_mut(&id).unwrap();
        let node = sim_node.node.as_mut().unwrap();
        let sends = sim_node.pipeline.written(node, &reads, &chunks, from, now).unwrap();
        for (to, frame) in sends {
            self.send_peer(id, to, frame);
        }
        self.flush(id);
    }

    /// Carries out `batches`, before one that fails or is cut off, without syncing the log.
    /// Returns whether it did: else the disk is damaged, and the node stops.
    fn apply(&mut self, id: NodeId, batches: &[Batch]) -> bool {
        let disk = &mut self.nodes.get_mut(&id).unwrap().disk;
        let whole = batches.iter().flat_map(|b| &b.persist).all(|op| disk.apply(op).is_ok());
        if !whole {
            self.break_disk(id);
        }
        whole
    }

    /// Whether a write of node `id`'s fails: one time in `n`, and then every one for a while, as
    /// a full disk's do.
    fn disk_fails(&mut self, id: NodeId, n: u64) -> bool {
        if !self.fault(Fault::DiskError) {
            return false;
        }
        if self.now < self.nodes[&id].full_until {
            self.covered.failed_again += 1;
            return true;
        }
        let fails = self.rng.one_in(n);
        if fails {
            self.nodes.get_mut(&id).unwrap().full_until = self.now + self.rng.below(1000 * MS);
        }
        fails
    }

    /// Writing `ops` fails, or syncing them does, all written: the node stops, as the driver does,
    /// having told no one, and is started again. What was written is there, as the kernel has it.
    fn fail_write(&mut self, id: NodeId, ops: &[Persist]) {
        let whole = usize::try_from(self.rng.below(ops.len() as u64 + 1)).unwrap();
        let disk = &mut self.nodes.get_mut(&id).unwrap().disk;
        // Damaged, nothing after reaches it: a restart finds that.
        let written = ops[..whole].iter().all(|op| disk.apply(op).is_ok());
        match ops.get(whole) {
            None => {
                disk.sync_failed = written;
                self.covered.syncs_failed += 1;
            }
            // Written, and not synced.
            Some(op @ Persist::Meta(_)) if written => {
                disk.apply_unsynced(op).unwrap();
                self.covered.unsynced_metas += 1;
            }
            Some(op @ Persist::InstallSnapshot { .. }) if written => {
                self.covered.unsynced_snapshots += u64::from(disk.apply_unsynced(op).is_ok());
            }
            Some(Persist::Append(records)) if written => {
                let all: Vec<Record<'_>> = codec::records(records).map(Result::unwrap).collect();
                let some = usize::try_from(self.rng.below(all.len() as u64)).unwrap();
                disk.cut_short(&all, some, &mut self.rng);
                self.covered.writes_cut_short += 1;
            }
            Some(_) => {}
        }
        // Nothing's being written now: it stops, no more reaching the disk.
        self.crash(id, false);
    }

    /// Whether node `id` leads as the only voter, with learners, and `batch` has its term.
    fn elects_alone(&self, id: NodeId, batch: &Batch) -> bool {
        let raft = self.nodes[&id].node.as_ref().unwrap().raft();
        let voters = raft.members().iter().filter(|m| !m.learner).count();
        let term = batch.persist.iter().any(|op| matches!(op, Persist::Meta(_)));
        term && raft.role() == Role::Leader && voters == 1 && raft.members().len() > 1
    }

    /// A node that stopped is taken down, once its writes are done; otherwise its next tick is
    /// scheduled.
    fn after_flush(&mut self, id: NodeId) {
        if self.nodes[&id].node.as_ref().unwrap().stopped() && !self.nodes[&id].pipeline.writing() {
            self.stop(id);
            return;
        }
        // When its monotonic clock reaches the deadline, at its rate.
        let sim_node = &self.nodes[&id];
        let due = sim_node.clock.mono_at(sim_node.node.as_ref().unwrap().next_deadline());
        let after =
            i128::from(due.saturating_sub(self.mono(id))) * 1_000_000 / i128::from(1_000_000 + sim_node.drift_ppm);
        let deadline = self.now + u64::try_from(after).unwrap().max(1);
        let sim_node = self.nodes.get_mut(&id).unwrap();
        // Rounding through the drift moves the same deadline a nanosecond either way: a tick
        // already that close stands, or ticks pile up.
        if sim_node.tick_at.is_none_or(|at| deadline + 1000 < at) {
            sim_node.tick_at = Some(deadline);
            self.schedule(deadline - self.now, Event::Tick(id));
        }
    }

    /// A snapshot's writer runs now, while its node may have applied more since it was taken: it
    /// must write the state as it was.
    fn saved(&mut self, id: NodeId, incarnation: u64, save: SaveSnapshot) {
        let sim_node = &self.nodes[&id];
        if sim_node.incarnation != incarnation || sim_node.node.is_none() {
            return;
        }
        if self.disk_fails(id, 20) {
            if self.rng.one_in(2) {
                // Renamed into place, and that not synced.
                let disk = &mut self.nodes.get_mut(&id).unwrap().disk;
                let saved = snapshot::save(&disk.snapshots, save.index, save.term, save.members, save.writer, false);
                let saved = saved.unwrap();
                if disk.snapshot.as_ref().is_none_or(|s| s.index < saved.index) {
                    (disk.snapshot, disk.snapshot_unsynced) = (Some(saved), true);
                    self.covered.unsynced_snapshots += 1;
                }
                self.crash(id, false);
                return;
            }
            // Cut short, its temporary file left behind: the node stops, as the driver does.
            let writer: SnapshotWriter = Box::new(|out| {
                out.write_all(b"part")?;
                Err(io::ErrorKind::StorageFull.into())
            });
            let path = &self.nodes[&id].disk.snapshots;
            snapshot::save(path, save.index, save.term, save.members, writer, false).unwrap_err();
            self.covered.snapshots_failed += 1;
            self.crash(id, false);
            return;
        }
        let disk = &self.nodes[&id].disk;
        let path = &disk.snapshots;
        let snapshot = snapshot::save(path, save.index, save.term, save.members, save.writer, false).unwrap();
        let bytes = disk.snapshot_bytes(snapshot.index);
        self.check_snapshot_bytes(snapshot.index, &bytes);
        let sim_node = self.nodes.get_mut(&id).unwrap();
        // A newer one, from the leader, may have overtaken it: the node then ignores it.
        if sim_node.disk.snapshot.as_ref().is_none_or(|s| s.index < snapshot.index) {
            sim_node.disk.snapshot = Some(snapshot.clone());
        }
        sim_node.node.as_mut().unwrap().on_snapshot_saved(snapshot);
        self.flush(id);
    }

    /// Every node's snapshot of an index is the same bytes.
    fn check_snapshot(&mut self, id: NodeId, op: &Persist) {
        let Persist::InstallSnapshot { snapshot, .. } = op else { return };
        self.installs += 1;
        if !self.nodes[&id].disk.snapshot_path(snapshot.index).exists() {
            // A later one, in the same write, replaced it.
            return;
        }
        let bytes = self.nodes[&id].disk.snapshot_bytes(snapshot.index);
        self.check_snapshot_bytes(snapshot.index, &bytes);
    }

    fn check_snapshot_bytes(&mut self, index: u64, bytes: &[u8]) {
        let first = self.snapshots.entry(index).or_insert_with(|| bytes.to_vec());
        assert!(first == bytes, "seed {}: snapshots of {index} differ", self.seed);
    }

    fn send_peer(&mut self, from: NodeId, to: NodeId, frame: turbofan::raft::Frame) {
        if self.cut[usize::from(from)][usize::from(to)] || (self.fault(Fault::Drop) && self.rng.one_in(50)) {
            return;
        }
        let stall = self.stall(from);
        if self.fault(Fault::Duplicate) && self.rng.one_in(100) {
            let after = stall + MS + self.rng.below(5 * MS);
            self.schedule(after, Event::Deliver { from, to, frame: frame.clone() });
        }
        // Mostly prompt, now and then later than an election timeout: stale votes and appends.
        let after = if self.fault(Fault::Late) && self.rng.one_in(10) {
            self.rng.below(400 * MS)
        } else {
            MS / 2 + self.rng.below(5 * MS)
        };
        self.schedule(stall + after, Event::Deliver { from, to, frame });
    }

    /// How long a node has yet to wait on its disk.
    fn stall(&self, id: NodeId) -> u64 {
        self.nodes[&id].stalled_until.saturating_sub(self.now)
    }

    /// Sends on a client connection, in order; now and then the connection resets instead.
    fn send_conn(&mut self, conn: ConnId, frame: Vec<u8>, to_node: bool) {
        if !self.conns[&conn].up {
            return;
        }
        if self.fault(Fault::Reset) && self.rng.one_in(300) {
            self.reset(conn);
            return;
        }
        let stall = if to_node { 0 } else { self.stall(self.conns[&conn].node) };
        let delay = stall + MS / 2 + self.rng.below(3 * MS);
        let c = self.conns.get_mut(&conn).unwrap();
        let slot = if to_node { &mut c.to_node_at } else { &mut c.to_client_at };
        let at = (self.now + delay).max(*slot);
        *slot = at;
        let event = if to_node { Event::ToNode { conn, frame } } else { Event::ToClient { conn, frame } };
        self.schedule(at - self.now, event);
    }

    fn deliver_to_node(&mut self, conn: ConnId, frame: &[u8]) {
        let Conn { up, node: id, .. } = self.conns[&conn];
        if !up {
            return;
        }
        let now = self.clock(id);
        let message = codec::decode_frame(frame).unwrap().unwrap().0;
        // What its answer must reach, as the query was sent.
        let floor = match &message {
            turbofan::wire::Decoded::Query(m) => {
                self.clients[self.conns[&conn].client].queries.get(&m.query_id()).copied()
            }
            _ => None,
        };
        let node = self.nodes.get_mut(&id).unwrap().node.as_mut().expect("a crash resets its connections");
        let latest = self.leaders.keys().next_back().copied().unwrap_or(0);
        let deposed = node.raft().role() == Role::Leader
            && node.raft().term() < latest
            && floor.is_some_and(|f| node.service().applied < f);
        self.covered.deposed_queries += u64::from(deposed);
        node.on_client(conn, &message, now);
        self.flush(id);
    }

    fn deliver_to_client(&mut self, conn: ConnId, frame: &[u8]) {
        let Conn { up, client: c, .. } = self.conns[&conn];
        if !up {
            return;
        }
        if c == ADMIN {
            let (message, _) = codec::decode_frame(frame).unwrap().unwrap();
            self.admin_answers += u64::from(matches!(message, turbofan::wire::Decoded::SnapshotTaken(_)));
            if let turbofan::wire::Decoded::MembersChanged(m) = &message {
                self.member_changes += 1;
                self.covered.role_changes += u64::from(m.request_id() & ROLE_REQUEST != 0);
            }
            if let turbofan::wire::Decoded::Activation(m) = message
                && m.index() > 0
                && self.activated.is_none()
            {
                // Let only once every member runs the new version.
                let leader = self.conns[&conn].node;
                let members =
                    self.nodes[&leader].node.as_ref().map(|n| n.raft().members().iter().map(|m| m.id).collect());
                let members: Vec<NodeId> = members.or_else(|| self.stopped_members.get(&leader).cloned()).unwrap();
                let old: Vec<NodeId> = members.into_iter().filter(|id| !self.nodes[id].upgraded).collect();
                assert!(old.is_empty(), "seed {}: activated with {old:?} on the old version", self.seed);
                self.activated = Some(m.index());
            }
            if let turbofan::wire::Decoded::LeadershipTransferred(m) = message {
                self.transfers += u64::from(m.leader() != 0);
            }
            if let turbofan::wire::Decoded::ShutDown(m) = message
                && self.shut_down.is_none()
            {
                // The members as the leader that answered knew them, stopped by now or not.
                let leader = self.conns[&conn].node;
                let members =
                    self.nodes[&leader].node.as_ref().map(|n| n.raft().members().iter().map(|m| m.id).collect());
                let then = members.or_else(|| self.stopped_members.get(&leader).cloned()).expect("it was up");
                self.shut_down = Some((m.index(), then));
                self.schedule(300 * MS, Event::StartAll);
            }
            // The leader stepped down before it answered: ask the new one.
            if matches!(message, turbofan::wire::Decoded::Redirect(_))
                && let Some(frame) = self.admin_frames.remove(&conn)
            {
                self.schedule(MS, Event::AdminRetry { frame, tries: 0 });
            }
            return;
        }
        let message = codec::decode_frame(frame).unwrap().unwrap().0;
        if matches!(message, turbofan::wire::Decoded::Opened(_)) {
            self.clients[c].opened_with =
                self.conns.get_mut(&conn).unwrap().opened.pop_front().expect("recorded as sent");
        }
        self.clients[c].client.on_frame(frame).expect("the cluster's frames are whole");
        self.flush_client(c);
    }

    /// A client's tick: none while it's frozen, but one as it thaws.
    fn client_tick(&mut self, c: usize) {
        let thaw = self.clients[c].frozen_until;
        if self.now < thaw {
            self.clients[c].tick_at = Some(thaw);
            self.schedule(thaw - self.now, Event::ClientTick(c));
            return;
        }
        self.clients[c].tick_at = None;
        self.clients[c].client.on_tick(self.now);
        self.flush_client(c);
    }

    fn dial(&mut self, c: usize) {
        if self.now < self.clients[c].frozen_until {
            self.schedule(self.clients[c].frozen_until - self.now, Event::Dial(c));
            return;
        }
        self.clients[c].dialing = false;
        let target: NodeId = self.clients[c].client.target()[1..].parse().unwrap();
        if self.nodes[&target].node.is_none() {
            self.clients[c].client.on_disconnected();
            self.dial_later(c);
            return;
        }
        let conn = self.next_conn;
        self.next_conn += 1;
        self.conns.insert(
            conn,
            Conn { client: c, node: target, up: true, to_node_at: 0, to_client_at: 0, opened: VecDeque::new() },
        );
        self.clients[c].conn = Some(conn);
        self.clients[c].client.on_connected(self.now);
        self.flush_client(c);
    }

    fn dial_later(&mut self, c: usize) {
        if !self.clients[c].dialing {
            self.clients[c].dialing = true;
            // Sometimes straight back, while what it sent is still uncommitted: it resends that,
            // and the log gets it twice.
            let after = if self.rng.one_in(3) { self.rng.below(MS) } else { 5 * MS + self.rng.below(40 * MS) };
            self.schedule(after, Event::Dial(c));
        }
    }

    /// Both ends of a client connection see it drop.
    fn reset(&mut self, conn: ConnId) {
        let c = self.conns.get_mut(&conn).unwrap();
        if !c.up {
            return;
        }
        c.up = false;
        let (client, id) = (c.client, c.node);
        if client == ADMIN {
            return;
        }
        if let Some(node) = self.nodes.get_mut(&id).unwrap().node.as_mut() {
            node.on_disconnect(conn);
        }
        let sim_client = &mut self.clients[client];
        if sim_client.conn == Some(conn) {
            sim_client.conn = None;
            sim_client.client.on_disconnected();
            self.dial_later(client);
        }
    }

    fn client_send(&mut self, c: usize) {
        let idle = self.disaster.as_ref().is_some_and(|d| d.idle.0 == c && self.now > d.idle.1 && !d.recovered);
        if self.now > self.send_until || idle {
            if idle {
                // Again once it's recovered, on whichever session it then has.
                self.schedule(100 * MS, Event::ClientSend(c));
            }
            return;
        }
        if self.now < self.clients[c].frozen_until {
            self.schedule(self.clients[c].frozen_until - self.now, Event::ClientSend(c));
            return;
        }
        let k = self.clients[c].sent + 1;
        let close = self.fault(Fault::ServiceClose) && self.clients[c].asked.is_none() && self.rng.one_in(400);
        let payload = if close { format!("{k}!") } else { k.to_string() };
        match self.clients[c].client.send(payload.as_bytes()) {
            Ok(_) => {
                if close {
                    self.clients[c].asked = Some(CloseReason::Service);
                }
                self.clients[c].sent = k;
                self.clients[c].after.push(self.answered.max(self.queried));
            }
            Err(client::SendError::Full) => {}
            Err(error) => panic!("seed {}: client {c} can't send: {error}", self.seed),
        }
        if self.rng.one_in(2) {
            match self.clients[c].client.query(b"applied".to_vec()) {
                Ok(id) => {
                    let floor = self.applied_anywhere();
                    self.clients[c].queries.insert(id, floor);
                }
                Err(client::QueryError::Full) => {}
                Err(error) => panic!("seed {}: client {c} can't query: {error}", self.seed),
            }
        }
        self.flush_client(c);
        let after = MS + self.rng.below(15 * MS);
        self.schedule(after, Event::ClientSend(c));
    }

    /// Carries out a client's outputs and checks what it was told.
    fn flush_client(&mut self, c: usize) {
        let frames = self.clients[c].client.take_frames();
        if let Some(conn) = self.clients[c].conn {
            for frame in frames {
                self.send_conn(conn, frame, true);
            }
            if self.clients[c].client.take_reconnect().is_some() {
                self.reset_redirected(c, conn);
            }
        }
        while let Some(event) = self.clients[c].client.poll_event() {
            self.check_client_event(c, event);
        }
        while let Some(answer) = self.clients[c].client.poll_answer() {
            self.check_answer(c, answer);
        }
        let deadline = self.clients[c].client.next_deadline().max(self.now + 1);
        if self.clients[c].tick_at.is_none_or(|at| deadline < at) {
            self.clients[c].tick_at = Some(deadline);
            self.schedule(deadline - self.now, Event::ClientTick(c));
        }
    }

    /// A redirected client drops its connection, already pointed at the new target.
    fn reset_redirected(&mut self, c: usize, conn: ConnId) {
        let state = self.conns.get_mut(&conn).unwrap();
        state.up = false;
        let id = state.node;
        if let Some(node) = self.nodes.get_mut(&id).unwrap().node.as_mut() {
            node.on_disconnect(conn);
        }
        self.clients[c].conn = None;
        self.dial_later(c);
    }

    fn check_client_event(&mut self, c: usize, event: client::Event) {
        if let client::Event::Closed { reason: CloseReason::Diverged, unapplied, .. } = event {
            return self.diverged(c, unapplied);
        }
        if let client::Event::Closed { reason, unapplied, .. } = event {
            return self.closed(c, reason, unapplied);
        }
        // Thawed, its session still there: the leader's clock for it started late, at a failover.
        if matches!(event, client::Event::Opened(_))
            && self.clients[c].asked == Some(CloseReason::NoSession)
            && self.now >= self.clients[c].frozen_until
        {
            self.clients[c].asked = None;
        }
        let seed = self.seed;
        let sim_client = &mut self.clients[c];
        match event {
            client::Event::Opened(_) => self.carried_on(c),
            client::Event::Message(payload) => {
                sim_client.responses += 1;
                let text = String::from_utf8(payload).unwrap();
                let (k, at) = text[1..].split_once(' ').unwrap_or((&text[1..], ""));
                let k: u64 = k.parse().unwrap();
                if text.starts_with('a') {
                    // Linearizable: after every message answered, any client's, before it was sent.
                    let at: u64 = at.parse().unwrap();
                    let after = sim_client.after[usize::try_from(k - 1).unwrap()];
                    assert!(
                        at > after,
                        "seed {seed}: client {c}'s message {k} applied at {at}, sent once one at {after} was answered \
                         or queried"
                    );
                    let other = self.answered_at.insert(at, (c, k));
                    assert!(
                        other.is_none_or(|other| other == (c, k)),
                        "seed {seed}: client {c}'s message {k} answered as applied at {at}, as {other:?}'s was"
                    );
                    self.answered = self.answered.max(at);
                    assert_eq!(
                        k,
                        sim_client.answered + 1,
                        "seed {seed}: client {c} got {text} after a{}",
                        sim_client.answered
                    );
                    sim_client.answered = k;
                } else if !text.starts_with('n') {
                    let seen = if text.starts_with('p') { &mut sim_client.proposals } else { &mut sim_client.timers };
                    assert!(seen.insert(k), "seed {seed}: client {c} got {text} twice");
                }
            }
            event => panic!("seed {seed}: client {c}: {event:?}"),
        }
    }

    /// The furthest in the log's order any node has applied: all of it committed.
    fn applied_anywhere(&self) -> u64 {
        self.nodes.values().filter_map(|n| n.node.as_ref()).map(|n| n.service().applied).max().unwrap_or(0)
    }

    /// A query's answer reaches as far in the log as any node had applied as it was sent.
    fn check_answer(&mut self, c: usize, answer: client::Answer) {
        let seed = self.seed;
        let floor = self.clients[c].queries.remove(&answer.query).expect("a query it asked");
        match answer.answer {
            Ok(bytes) => {
                let at: u64 = String::from_utf8(bytes).unwrap().parse().unwrap();
                assert!(
                    at >= floor,
                    "seed {seed}: client {c}'s query answered as of {at}, sent once {floor} was applied"
                );
                self.queried = self.queried.max(at);
                self.covered.queries_answered += 1;
            }
            // A leader with too many waiting.
            Err(client::QueryError::Busy) => {}
            Err(error) => panic!("seed {seed}: client {c}'s query: {error}"),
        }
    }

    /// A client's session opened again on the recovered cluster: it had all the client saw of it,
    /// messages applied and responses, as it sent the `Opened`, or the client should have closed
    /// it as diverged. (Before, the node may since have crashed, or restarted behind what it said.)
    fn carried_on(&mut self, c: usize) {
        if !self.disaster.as_ref().is_some_and(|d| d.recovered) {
            return;
        }
        self.clients[c].of_lost = false;
        let (seed, client) = (self.seed, &self.clients[c]);
        let (applied, responses) = client.opened_with;
        assert!(
            applied >= client.client.applied() && responses >= client.responses,
            "seed {seed}: client {c} carried on, having seen {} applied and {} responses, the cluster {applied} and {responses}",
            client.client.applied(),
            client.responses,
        );
    }

    /// A client closed its session on the recovered cluster as `Diverged`: only if that cluster
    /// lacked some of what it saw as it sent the `Opened`, and counting what it never applied. A gateway then opens another.
    fn diverged(&mut self, c: usize, unapplied: usize) {
        let seed = self.seed;
        assert!(self.disaster.as_ref().is_some_and(|d| d.recovered), "seed {seed}: client {c} diverged");
        let conn = self.clients[c].conn.expect("told on its connection");
        let (had, responses) = self.clients[c].opened_with;
        let (sent, seen) = (self.clients[c].sent, self.clients[c].responses);
        // The client's own idea of what's applied is what it had: it let go of no more since.
        let applied = self.clients[c].client.applied();
        assert!(had < applied || responses < seen, "seed {seed}: client {c} diverged from a cluster with all it saw");
        if had >= applied {
            self.covered.lost_responses += 1;
        }
        assert_eq!(unapplied as u64, sent - had, "seed {seed}: client {c} sent {sent}, the cluster applied {had}");
        self.covered.diverged += 1;
        self.clients[c] = new_client(c, true);
        self.clients[c].since = self.now;
        // What's still to come on the old session's connection isn't the new one's.
        self.reset(conn);
        self.dial_later(c);
    }

    /// A client's session closed as it asked, or as `NoSession` reattaching once the close was
    /// applied; or the cluster timed it out: never otherwise. Asked by it or the service, what it
    /// never saw applied is what it sent behind the close. A gateway then opens another.
    fn closed(&mut self, c: usize, reason: CloseReason, unapplied: usize) {
        let (seed, sim_client) = (self.seed, &self.clients[c]);
        let asked = sim_client.asked;
        let session = sim_client.client.session().expect("closed, so opened");
        let timed_out =
            self.nodes.values().filter_map(|n| n.node.as_ref()).any(|n| n.service().timed_out.contains(&session));
        assert!(
            asked == Some(reason)
                || (asked.is_some() && reason == CloseReason::NoSession)
                || (timed_out && matches!(reason, CloseReason::Timeout | CloseReason::NoSession)),
            "seed {seed}: client {c}'s session {session} closed as {reason:?}, asked {asked:?}"
        );
        if asked == Some(reason) && reason != CloseReason::NoSession {
            let behind = sim_client.sent - sim_client.answered;
            assert_eq!(unapplied as u64, behind, "seed {seed}: client {c} sent {behind} unanswered");
        }
        match asked {
            Some(CloseReason::Client) => self.covered.client_closes += 1,
            Some(CloseReason::Service) => self.covered.service_closes += 1,
            _ => self.covered.expiries += u64::from(timed_out),
        }
        self.covered.closed_unapplied += u64::from(unapplied > 0);
        let conn = self.clients[c].conn;
        self.clients[c] = new_client(c, true);
        self.clients[c].since = self.now;
        if let Some(conn) = conn {
            self.reset(conn);
        }
        self.dial_later(c);
    }

    /// Now and then, through the faults, a client closes its session, messages and queries in
    /// flight, and goes on sending behind the close.
    fn client_close(&mut self) {
        if !self.fault(Fault::ClientClose) {
            return;
        }
        let after = 1000 * MS + self.rng.below(3000 * MS);
        self.schedule(after, Event::ClientClose);
        let c = usize::try_from(self.rng.below(CLIENTS as u64)).unwrap();
        if self.clients[c].asked.is_none() {
            self.clients[c].asked = Some(CloseReason::Client);
            self.clients[c].client.close();
            self.flush_client(c);
        }
    }

    /// Now and then, through the faults, a client goes silent for longer than the session
    /// timeout: when it reattaches, its session is gone, unless a failover restarted its clock.
    fn freeze(&mut self) {
        if !self.fault(Fault::Expire) {
            return;
        }
        let after = 4000 * MS + self.rng.below(4000 * MS);
        self.schedule(after, Event::Freeze);
        let c = usize::try_from(self.rng.below(CLIENTS as u64)).unwrap();
        if self.clients[c].asked.is_some() {
            return;
        }
        let timeout = u64::try_from(SESSION_TIMEOUT.as_nanos()).unwrap();
        // Longer than the timeout, from when its leader last heard from it.
        let length = timeout + 500 * MS + self.rng.below(500 * MS);
        self.clients[c].frozen_until = self.now + length;
        self.clients[c].asked = Some(CloseReason::NoSession);
        if let Some(conn) = self.clients[c].conn {
            self.reset(conn);
        }
    }

    /// Committed entries are the same on every node, and durable on a majority.
    fn check_committed(&mut self, id: NodeId) {
        loop {
            let sim_node = &self.nodes[&id];
            let raft = sim_node.node.as_ref().unwrap().raft();
            assert!(sim_node.checked <= raft.commit_index(), "seed {}: node {id}'s commit index went back", self.seed);
            if sim_node.checked == raft.commit_index() {
                return;
            }
            let index = sim_node.checked + 1;
            let Some(payload) = raft.entry(index).or_else(|| sim_node.disk.record(index)).map(<[u8]>::to_vec) else {
                // Restarted from, or sent, a snapshot: what it covers is checked by its bytes.
                assert!(index <= raft.snapshot_index(), "seed {}: node {id} lacks committed {index}", self.seed);
                self.nodes.get_mut(&id).unwrap().checked = raft.snapshot_index();
                continue;
            };
            let i = usize::try_from(index - 1).unwrap();
            if let Some(first) = self.committed.get(i) {
                assert_eq!(first, &payload, "seed {}: node {id} committed a different entry at {index}", self.seed);
            } else {
                assert_eq!(i, self.committed.len());
                // Committed by a majority of the voters of some config from the entry's on: as of
                // the entry, or as of now if they've changed since. A voter whose log dropped a
                // rotten last record counts, in doubt: the leader may count its ack from before,
                // and elections, needing a vote more for each voter in doubt, keep the entry.
                let majority = |members: &[Member]| {
                    let voters: Vec<&Member> = members.iter().filter(|m| !m.learner).collect();
                    let durable = voters
                        .iter()
                        .filter(|m| {
                            let disk = &self.nodes[&m.id].disk;
                            disk.has(index, &payload) || disk.rot_doubt
                        })
                        .count();
                    durable > voters.len() / 2
                };
                assert!(
                    majority(&raft.members_at(index)) || majority(raft.members()),
                    "seed {}: entry {index} committed but not durable on a majority",
                    self.seed
                );
                self.committed.push(payload);
                self.commit_terms.push(raft.term());
            }
            self.nodes.get_mut(&id).unwrap().checked = index;
        }
    }

    /// Node `id`'s monotonic clock, since it started: fast or slow by its drift.
    fn mono(&self, id: NodeId) -> u64 {
        let sim_node = &self.nodes[&id];
        let elapsed = i128::from(self.now - sim_node.started);
        u64::try_from(elapsed * i128::from(1_000_000 + sim_node.drift_ppm) / 1_000_000).unwrap()
    }

    /// The time node `id` is given, as the driver gives it: cluster time, on its own clocks.
    fn clock(&mut self, id: NodeId) -> u64 {
        let mono = self.mono(id);
        let sim_node = self.nodes.get_mut(&id).unwrap();
        let wall = WALL.saturating_add_signed(i64::try_from(self.now).unwrap() + sim_node.offset);
        sim_node.clock.advance(mono, wall)
    }

    /// How far a node's wall clock is from true time: mostly close, as NTP keeps it; now and then
    /// far out, half a second either way.
    fn wall_error(&mut self) -> i64 {
        let off = if self.rng.one_in(4) { 500 * MS } else { 20 * MS };
        i64::try_from(self.rng.below(2 * off)).unwrap() - i64::try_from(off).unwrap()
    }

    /// A node's wall clock steps, either way, to an error of its own: as NTP steps a clock it
    /// finds far out, or a VM resuming does.
    fn step_clock(&mut self) {
        if !self.fault(Fault::Clock) {
            return;
        }
        let id = self.rng.pick(&self.members.clone());
        let offset = self.wall_error();
        self.nodes.get_mut(&id).unwrap().offset = offset;
        self.steps += 1;
        let after = 1000 * MS + self.rng.below(3000 * MS);
        self.schedule(after, Event::StepClock);
    }

    fn deliver(&mut self, from: NodeId, to: NodeId, frame: &[u8]) {
        if self.nodes[&to].node.is_none() {
            return;
        }
        let now = self.clock(to);
        let node = self.nodes.get_mut(&to).unwrap().node.as_mut().unwrap();
        node.on_peer(from, &codec::decode_frame(frame).unwrap().unwrap().0, now);
        self.flush(to);
    }

    fn tick(&mut self, id: NodeId) {
        let now = self.clock(id);
        let sim_node = self.nodes.get_mut(&id).unwrap();
        sim_node.tick_at = None;
        let Some(node) = sim_node.node.as_mut() else { return };
        node.on_tick(now);
        self.flush(id);
    }

    /// Pauses a node, the leader half the time: mostly for longer than an election timeout.
    fn pause(&mut self) {
        if !self.fault(Fault::Pause) {
            return;
        }
        let up: Vec<NodeId> = self.members.iter().copied().filter(|id| self.nodes[id].node.is_some()).collect();
        let pick_leader = self.rng.one_in(2);
        let target = if pick_leader {
            // The leader, once there is one: often there's none, between a crash and an election.
            let Some(leader) = self.leader() else {
                self.schedule(50 * MS, Event::Pause);
                return;
            };
            Some(leader)
        } else {
            (!up.is_empty()).then(|| self.rng.pick(&up))
        };
        if let Some(id) = target {
            // A leader's for longer than an election timeout, for another to be elected meanwhile.
            let short = !pick_leader && self.rng.one_in(3);
            let length = if short { self.rng.below(150 * MS) } else { 300 * MS + self.rng.below(2000 * MS) };
            let sim_node = self.nodes.get_mut(&id).unwrap();
            sim_node.stalled_until = sim_node.stalled_until.max(self.now + length);
            sim_node.paused_until = self.now + length;
            sim_node.clients_first = false;
            self.pauses += 1;
            self.schedule(length, Event::Resume(id));
        }
        let after = 1000 * MS + self.rng.below(3000 * MS);
        self.schedule(after, Event::Pause);
    }

    /// The leader, once it has two clients attached or more, is paused for longer than an
    /// election, and takes their frames first as it resumes. Once another leads, one of them
    /// leaves it for that one; the others go on asking this one, and what they've seen answered
    /// outruns it. Not so long that they give up on it first. Into the quiet too, where a leader is
    /// elected and serves soon enough for that, till [`DEPOSE_UNTIL`]: resumed before the shutdown.
    fn depose(&mut self) {
        if self.now > DEPOSE_UNTIL || !self.has(Fault::Depose) {
            return;
        }
        let leader = self.leader();
        let attached: Vec<ConnId> =
            self.clients.iter().filter_map(|c| c.conn).filter(|conn| Some(self.conns[conn].node) == leader).collect();
        let (Some(id), 2..) = (leader, attached.len()) else {
            self.schedule(50 * MS, Event::Depose);
            return;
        };
        let length = 1000 * MS + self.rng.below(400 * MS);
        let sim_node = self.nodes.get_mut(&id).unwrap();
        sim_node.stalled_until = sim_node.stalled_until.max(self.now + length);
        sim_node.paused_until = self.now + length;
        sim_node.clients_first = true;
        self.pauses += 1;
        self.schedule(length, Event::Resume(id));
        let conn = self.rng.pick(&attached);
        self.schedule(300 * MS, Event::Escape(self.conns[&conn].client, id));
        let after = 2000 * MS + self.rng.below(3000 * MS);
        self.schedule(after, Event::Depose);
    }

    /// Client `c` leaves the paused leader `from` once another leads: its connection drops, and its
    /// dial back too (as one to a stalled VM's does), so it tries the next member.
    fn escape(&mut self, c: usize, from: NodeId) {
        if self.nodes[&from].paused_until <= self.now {
            return;
        }
        let Some(conn) = self.clients[c].conn.filter(|conn| self.conns[conn].node == from) else { return };
        let other = self.nodes.iter().any(|(&id, n)| id != from && n.node.as_ref().is_some_and(Node::is_ready));
        if !other {
            self.schedule(50 * MS, Event::Escape(c, from));
            return;
        }
        self.reset(conn);
        self.clients[c].client.on_disconnected();
    }

    /// A paused node resumes, before what waited for it: a leader, unless another has been elected.
    fn resume(&mut self, id: NodeId) {
        let Some(raft) = self.nodes[&id].node.as_ref().map(Node::raft) else { return };
        let newest = self.nodes.values().filter_map(|n| n.node.as_ref()).map(|n| n.raft().term()).max().unwrap();
        if raft.role() == Role::Leader && raft.term() < newest {
            self.covered.stale_leaders += 1;
        }
    }

    /// The event, unless it's for a node stalled on its disk or paused: it takes it after.
    fn unless_stalled(&mut self, event: Event) -> Option<Event> {
        let target = match &event {
            Event::Deliver { to, .. } => Some(*to),
            Event::Tick(id) | Event::Saved { id, .. } | Event::Written { id, .. } => Some(*id),
            Event::ToNode { conn, .. } => Some(self.conns[conn].node),
            _ => None,
        };
        if let Some(id) = target.filter(|id| self.nodes[id].stalled_until > self.now) {
            let sim_node = &self.nodes[&id];
            // A nanosecond behind what its clients sent, which keeps its order.
            let behind =
                sim_node.clients_first && sim_node.paused_until > self.now && !matches!(event, Event::ToNode { .. });
            self.schedule(sim_node.stalled_until - self.now + u64::from(behind), event);
            return None;
        }
        // Restoring a snapshot, it takes nothing but its write till that's done, as the driver
        // does: a pause that ends past the write's time lets both go at once, in any order.
        if let Some(id) = target.filter(|id| {
            let sim_node = &self.nodes[id];
            sim_node.node.is_some() && !sim_node.pipeline.takes_inputs() && !matches!(event, Event::Written { .. })
        }) {
            let written_at = self.nodes[&id].written_at.expect("a restore waits on a write");
            self.schedule(written_at.saturating_sub(self.now) + 1, event);
            return None;
        }
        Some(event)
    }

    /// The operator asks to switch to the new version, until it's let.
    fn activate(&mut self) {
        if self.activated.is_none() && self.now < FAULT_PHASE + QUIET_PHASE / 2 {
            let after = 500 * MS + self.rng.below(1500 * MS);
            self.schedule(after, Event::Activate);
        }
        let request_id = self.rng.next();
        self.admin(&turbofan::wire::Activate { request_id, protocol: 1, service_version: 1 });
    }

    /// The operator hands the leadership over: to the member most caught up, or a given one
    /// (perhaps not caught up, or not a member at all: refused).
    fn transfer_leadership(&mut self) {
        if self.now < FAULT_PHASE + QUIET_PHASE / 2 {
            let after = 1000 * MS + self.rng.below(2000 * MS);
            self.schedule(after, Event::TransferLeadership);
        }
        let members = self.final_members().unwrap_or_default();
        let to = match self.rng.below(4) {
            0 | 1 => 0,
            2 if !members.is_empty() => self.rng.pick(&members).0,
            _ => self.rng.pick(&self.members).0,
        };
        let request_id = self.rng.next();
        self.admin(&turbofan::wire::TransferLeadership { request_id, to });
    }

    /// Upgrades a node not yet upgraded, at random: restarted on the new version, if it's up.
    fn upgrade(&mut self) {
        let old: Vec<NodeId> = self.members.iter().copied().filter(|id| !self.nodes[id].upgraded).collect();
        // Not so late that a node restarted for it isn't back by the end.
        if old.is_empty() || self.now > FAULT_PHASE + QUIET_PHASE / 2 {
            return;
        }
        let id = self.rng.pick(&old);
        self.nodes.get_mut(&id).unwrap().upgraded = true;
        if self.nodes[&id].node.is_some() {
            self.crash(id, false);
        }
        let after = 1000 * MS + self.rng.below(1500 * MS);
        self.schedule(after, Event::Upgrade);
    }

    /// A node stopped in a shutdown: down, with its snapshot, until it's started again.
    fn stop(&mut self, id: NodeId) {
        let sim_node = self.nodes.get_mut(&id).unwrap();
        let members = sim_node.node.take().unwrap().raft().members().iter().map(|m| m.id).collect();
        self.stopped_members.insert(id, members);
        sim_node.incarnation += 1;
        let snapshot = sim_node.disk.snapshot.as_ref().map_or(0, |s| s.index);
        self.stopped.push((id, snapshot));
        // One that stopped late, its snapshot still being written when the rest restarted.
        if self.started_again {
            self.schedule(300 * MS, Event::Restart(id));
        }
        let conns: Vec<ConnId> = self.conns.iter().filter(|(_, c)| c.up && c.node == id).map(|(&k, _)| k).collect();
        for conn in conns {
            self.reset(conn);
        }
    }

    /// A paused node resumes, rather than crashing and restarting, which would end the pause.
    fn crash_unless_paused(&mut self, id: NodeId) {
        // Mostly the process alone; now and then the machine's power.
        if self.nodes[&id].paused_until <= self.now {
            let power = self.has(Fault::Power) && self.rng.one_in(4);
            self.crash(id, power);
        }
    }

    /// The process dies: with `power` lost, what it was writing is torn partway; else each write
    /// it had made reaches the disk whole, as the kernel has it, and the rest never was.
    fn crash(&mut self, id: NodeId, power: bool) {
        let sim_node = self.nodes.get_mut(&id).unwrap();
        if sim_node.node.take().is_none() {
            return;
        }
        let ops: Vec<Persist> = std::mem::take(&mut sim_node.writing).into_iter().flat_map(|b| b.persist).collect();
        if !ops.is_empty() && power {
            self.tear_writes(id, &ops);
        } else if !ops.is_empty() {
            let made = usize::try_from(self.rng.below(ops.len() as u64 + 1)).unwrap();
            let disk = &mut self.nodes.get_mut(&id).unwrap().disk;
            for (i, op) in ops[..made].iter().enumerate() {
                // Killed as it saved its term and vote, or a leader's snapshot, it may not have synced
                // them.
                let (meta, installs) = (matches!(op, Persist::Meta(_)), matches!(op, Persist::InstallSnapshot { .. }));
                let killed = i + 1 == made && (meta || installs) && self.rng.one_in(2);
                self.covered.unsynced_metas += u64::from(killed && meta);
                self.covered.unsynced_snapshots += u64::from(killed && installs);
                // The disk is damaged, and nothing after reaches it: a restart finds that.
                if if killed { disk.apply_unsynced(op) } else { disk.apply(op) }.is_err() {
                    break;
                }
            }
        }
        let sim_node = self.nodes.get_mut(&id).unwrap();
        self.crashes += 1;
        sim_node.incarnation += 1;
        // Sometimes straight back, in the same election.
        let after = if self.rng.one_in(3) { MS + self.rng.below(20 * MS) } else { 50 * MS + self.rng.below(500 * MS) };
        self.schedule(after, Event::Restart(id));
        let conns: Vec<ConnId> = self.conns.iter().filter(|(_, c)| c.up && c.node == id).map(|(&k, _)| k).collect();
        for conn in conns {
            self.reset(conn);
        }
    }

    /// A node finds its disk damaged and stops, as the driver does, until it's replaced.
    fn break_disk(&mut self, id: NodeId) {
        let sim_node = self.nodes.get_mut(&id).unwrap();
        sim_node.node = None;
        sim_node.incarnation += 1;
        if !sim_node.broken {
            (sim_node.broken, sim_node.broken_at) = (true, self.now);
            self.broken += 1;
            self.schedule(200 * MS, Event::Replace(id));
        }
        let conns: Vec<ConnId> = self.conns.iter().filter(|(_, c)| c.up && c.node == id).map(|(&k, _)| k).collect();
        for conn in conns {
            self.reset(conn);
        }
    }

    /// The operator replaces a node with a damaged disk: removes it from the members, and only once
    /// that's committed (with its vote forgotten, it mustn't vote again) wipes it and starts it
    /// again, to join like a new node.
    fn replace(&mut self, id: NodeId) {
        let Some(members) = self.final_members() else {
            self.override_doubt(self.nodes[&id].broken_at);
            self.schedule(200 * MS, Event::Replace(id));
            return;
        };
        if members.contains(&id) {
            let request_id = self.rng.next() & !ROLE_REQUEST;
            // Of three voters, one first added, as the guide has it, if there's room: removed
            // first, two would be left.
            let leader = self.nodes[&self.leader().unwrap()].node.as_ref().unwrap().raft();
            let voter = |m: &Member| !m.learner;
            let is_voter = leader.members().iter().any(|m| m.id == id && voter(m));
            let learner = leader.members().iter().find(|m| m.learner && m.id != id).map(|m| m.id);
            let up = |o: &NodeId| self.nodes[o].node.is_some() && !members.contains(o);
            let spare = self.members.iter().copied().find(up);
            if is_voter && leader.members().iter().filter(|m| voter(m)).count() <= 3 {
                if let Some(learner) = learner {
                    let request_id = request_id | ROLE_REQUEST;
                    self.admin(&turbofan::wire::SetRole { request_id, id: learner.0, learner: 0 });
                    self.schedule(500 * MS, Event::Replace(id));
                    return;
                } else if let Some(spare) = spare.filter(|_| members.len() < MAX_MEMBERS) {
                    let m = member(spare);
                    let (peer, client, admin) = (m.peer.as_bytes(), m.client.as_bytes(), m.admin.as_bytes());
                    self.admin(&turbofan::wire::AddMember { request_id, id: m.id.0, learner: 0, peer, client, admin });
                    self.schedule(500 * MS, Event::Replace(id));
                    return;
                }
            }
            self.admin(&turbofan::wire::RemoveMember { request_id, id: id.0 });
            self.schedule(500 * MS, Event::Replace(id));
            return;
        }
        // Removed in the leader's log isn't removed: a leader elected without that entry still
        // counts the node's vote, which a wiped node never gives.
        let leader = self.nodes[&self.leader().expect("a leader")].node.as_ref().unwrap().raft();
        if leader.config_index() > leader.commit_index() {
            self.schedule(200 * MS, Event::Replace(id));
            return;
        }
        let sim_node = self.nodes.get_mut(&id).unwrap();
        sim_node.disk = Disk::new(self.segment_bytes, self.chunk);
        (sim_node.broken, sim_node.wiped) = (false, true);
        self.start(id);
    }

    /// Whether a node's disk is damaged, found or not yet. Damage on a node that's left the members
    /// counts too: the leader's members may not be committed, and the node not gone.
    fn damaged(&self) -> bool {
        self.nodes
            .values()
            .any(|n| n.broken || n.disk.rotten.is_some() || n.disk.rotten_record.is_some() || n.disk.rot_doubt)
    }

    /// The operator, until the cluster is lost, ends doubt once there's been no leader for a while:
    /// after the shutdown too, once it's started again. A doubter of two voters a leader of its
    /// own term kept up stays in doubt, and once they restart neither can be elected (a nightly
    /// simulation's seed 460035268120104).
    fn end_doubt(&mut self) {
        if self.leader().is_some() {
            self.led_at = self.now;
        }
        if self.shut_down.is_none() || self.started_again {
            self.override_doubt(self.led_at);
        }
        if self.disaster.is_none() {
            self.schedule(500 * MS, Event::EndDoubt);
        }
    }

    /// Still no leader a while after `since` (a member broke, or the last leader was seen),
    /// perhaps because a member in doubt needs one vote more, or more votes than there are voters:
    /// the operator, knowing which nodes only lost power, ends their doubt, removing the `doubt`
    /// file and restarting them. Never one that dropped a rotten record.
    fn override_doubt(&mut self, since: u64) {
        if self.now < since + 3000 * MS {
            return;
        }
        let torn = |n: &SimNode| n.node.as_ref().is_some_and(|n| n.raft().in_doubt()) && !n.disk.rot_doubt;
        let ids: Vec<NodeId> = self.nodes.iter().filter(|(_, n)| torn(n)).map(|(&id, _)| id).collect();
        for id in ids {
            std::fs::remove_file(self.nodes[&id].disk.dir.path().join("log/doubt")).unwrap();
            self.overrides += 1;
            let raft = self.nodes[&id].node.as_ref().unwrap().raft();
            self.covered.doubts_of_few += u64::from(raft.members().iter().filter(|m| !m.learner).count() < 3);
            self.crash(id, false);
        }
    }

    /// Bit rot in a node's latest snapshot, which it finds when it next needs it.
    fn rot(&mut self) {
        if !self.fault(Fault::Rot) {
            return;
        }
        let after = 500 * MS + self.rng.below(1000 * MS);
        self.schedule(after, Event::Rot);
        // One node's disk damaged at a time, and of three voters or more: two of three lost at
        // once would lose what only they had, past what Raft tolerates. Of four, where changes
        // of members leave fewer: one under way may yet take a voter away.
        let least = if self.least_voters() < 3 { 4 } else { 3 };
        let Some(members) = self.final_members().filter(|_| self.final_voters() >= least) else { return };
        let damaged = self.damaged();
        // A snapshot, or a record of the log.
        let snapshot = self.rng.one_in(2);
        let candidates: Vec<NodeId> =
            members
                .iter()
                .copied()
                .filter(|id| {
                    if snapshot { self.nodes[id].disk.snapshot.is_some() } else { !self.nodes[id].disk.log.is_empty() }
                })
                .collect();
        if damaged || candidates.is_empty() {
            return;
        }
        let id = self.rng.pick(&candidates);
        let disk = &mut self.nodes.get_mut(&id).unwrap().disk;
        if snapshot {
            disk.rot(&mut self.rng);
        } else {
            disk.rot_record(&mut self.rng);
        }
        self.rots += u64::from(disk.rotten.is_some() || disk.rotten_record.is_some());
    }

    /// Power lost partway through writing `ops`: some prefix of them reaches the disk, the last
    /// perhaps only some of its records.
    fn tear_writes(&mut self, id: NodeId, ops: &[Persist]) {
        let mut whole = usize::try_from(self.rng.below(ops.len() as u64)).unwrap();
        // Often in a leader's snapshot replacing the log, as there.
        let reset = ops.iter().position(|op| matches!(op, Persist::InstallSnapshot { replace_log: true, .. }));
        if let Some(at) = reset.filter(|_| self.rng.below(2) == 0) {
            whole = at;
        }
        let disk = &mut self.nodes.get_mut(&id).unwrap().disk;
        for op in &ops[..whole] {
            // The disk is damaged, and nothing after reaches it: a restart finds that.
            if disk.apply(op).is_err() {
                return;
            }
        }
        match &ops[whole] {
            Persist::Append(records) => {
                let all: Vec<Record<'_>> = codec::records(records).map(Result::unwrap).collect();
                let some = usize::try_from(self.rng.below(all.len() as u64)).unwrap();
                self.covered.torn_mid_batch += u64::from(disk.tear(&all, some, &mut self.rng));
                self.covered.torn += 1;
            }
            Persist::InstallSnapshot { snapshot, replace_log: true } => {
                self.covered.torn_resets += u64::from(disk.tear_reset(snapshot, &mut self.rng).is_ok());
            }
            _ => {}
        }
        disk.lose_power();
        self.covered.undone += u64::from(disk.undo(&mut self.rng));
    }

    fn start(&mut self, id: NodeId) {
        let sim_node = self.nodes.get_mut(&id).unwrap();
        if sim_node.node.is_some() || sim_node.broken || sim_node.lost {
            return;
        }
        let members = if id.0 <= self.initial && !sim_node.wiped {
            (1..=self.initial).map(|id| member(NodeId(id))).collect()
        } else {
            Vec::new()
        };
        let mut config = node::Config::new(id, members);
        config.raft.election_timeout = Duration::from_millis(150);
        config.raft.seed = self.seed ^ (u64::from(id) << 32) ^ sim_node.incarnation;
        config.raft.log_window_bytes = self.window;
        // None, some, or more than a snapshot's interval.
        config.raft.log_tail_entries = [0, 50, 1000][usize::try_from(self.seed % 3).unwrap()];
        // Half the seeds read from a lease, a tenth under the election timeout: the clocks' drift is
        // far less.
        config.raft.read_lease = (self.seed / 3).is_multiple_of(2).then(|| Duration::from_millis(135));
        config.snapshot_every_entries = 300;
        // Short, for a session to time out under one leader, which restarts every session's clock:
        // short enough that some time out through failovers too, as a client's can.
        config.session_timeout = SESSION_TIMEOUT;
        // Covers a client's messages in flight, each with its response and some a timer's.
        config.egress_ring_entries = 2 * client::MAX_UNACKED;
        config.protocol = u32::from(sim_node.upgraded);
        let disk = &mut sim_node.disk;
        disk.close();
        self.covered.unsynced_dirs += u64::from(!disk.unsynced.is_empty());
        self.covered.evicted += u64::from(disk.evicted().is_some());
        // Its log or snapshot is damaged: it refuses to start.
        let (loaded, log) = match sim_node.disk.open(self.window) {
            Ok((loaded, log, cut)) => {
                self.covered.rot_cut += u64::from(cut);
                (loaded, log)
            }
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                self.break_disk(id);
                return;
            }
            Err(e) => panic!("seed {}: node {id} can't open its disk: {e}", self.seed),
        };
        let sim_node = self.nodes.get_mut(&id).unwrap();
        let snapshot = loaded.as_ref().map(|(s, _)| s.clone());
        let echo = Echo { version: u32::from(sim_node.upgraded), ..Echo::default() };
        // A process of its own: its clocks start again, cluster time at the wall clock.
        sim_node.started = self.now;
        sim_node.clock = Slewed::new(WALL.saturating_add_signed(i64::try_from(self.now).unwrap() + sim_node.offset));
        let now = self.clock(id);
        let sim_node = self.nodes.get_mut(&id).unwrap();
        let mut node = Node::new(config, echo, sim_node.disk.meta, snapshot, log, now);
        if let Some((_, mut bytes)) = loaded {
            node.restore(&mut bytes).unwrap();
        }
        sim_node.node = Some(node);
        sim_node.checked = 0;
        sim_node.tick_at = None;
        sim_node.stalled_until = 0;
        (sim_node.pipeline, sim_node.writing, sim_node.written_at) = (Pipeline::default(), Vec::new(), None);
        self.flush(id);
    }

    /// The cluster, settled, is about to be lost, with the clients sending again. Picks how
    /// it'll be recovered, and readies that: a learner to promote, made one if need be, on the
    /// new version; or a snapshot, copied off a member a while before the loss. Returns when
    /// the clients will have stopped and the recovered cluster settled.
    fn begin_disaster(&mut self) -> u64 {
        let leader = self.leader().expect("settled");
        let raft = self.nodes[&leader].node.as_ref().unwrap().raft();
        let old_epoch = self.nodes[&leader].node.as_ref().unwrap().epoch();
        let members: Vec<NodeId> = raft.members().iter().map(|m| m.id).collect();
        let learners: Vec<NodeId> = raft.members().iter().filter(|m| m.learner).map(|m| m.id).collect();
        let others: Vec<NodeId> = self.members.iter().copied().filter(|id| !members.contains(id)).collect();
        let restore = self.rng.one_in(2);
        let lose_after = 2000 * MS + self.rng.below(1000 * MS);
        // The one others' messages notify: once idle, what it's sent comes of theirs.
        let service = self.nodes[&leader].node.as_ref().unwrap().service();
        let first = service.last.keys().find(|s| service.open.contains(s)).copied();
        let idle_client = (0..CLIENTS).find(|&c| self.clients[c].client.session() == first).expect("a client is first");
        let mut idle_at = u64::MAX;
        let standby = if restore {
            let backup_at = 1000 * MS + self.rng.below(500 * MS);
            idle_at = self.now + backup_at - 600 * MS;
            self.schedule(backup_at - 500 * MS, Event::AdminRequest);
            self.schedule(backup_at, Event::Backup);
            self.rng.pick(&self.members)
        } else {
            let request_id = self.rng.next() & !ROLE_REQUEST;
            let standby = if let Some(&learner) = learners.first() {
                learner
            } else if let Some(&other) = others.first() {
                let m = member(other);
                let (peer, client, admin) = (m.peer.as_bytes(), m.client.as_bytes(), m.admin.as_bytes());
                let id = m.id.0;
                self.admin(&turbofan::wire::AddMember { request_id, id, learner: 1, peer, client, admin });
                other
            } else {
                let voter = *members.iter().find(|&&id| id != leader).expect("more than one member");
                self.admin(&turbofan::wire::SetRole { request_id, id: voter.0, learner: 1 });
                voter
            };
            // It takes over as the new version, whatever it ran: restarted on that.
            let sim_node = self.nodes.get_mut(&standby).unwrap();
            if !sim_node.upgraded {
                sim_node.upgraded = true;
                sim_node.node = None;
                sim_node.incarnation += 1;
                self.schedule(10 * MS, Event::Restart(standby));
            }
            // Cut off for a while before the loss, as a link to another region is, or not at all.
            if !self.rng.one_in(3) {
                let cut_at = 1000 * MS + self.rng.below(lose_after - 1000 * MS);
                idle_at = self.now + cut_at - 300 * MS - self.rng.below(300 * MS);
                self.schedule(cut_at, Event::CutStandby);
            }
            standby
        };
        self.schedule(lose_after, Event::Lose);
        let recover_after = lose_after + 500 * MS;
        self.schedule(recover_after, Event::Recover);
        let idle = (idle_client, idle_at);
        let began = BTreeMap::new();
        self.disaster = Some(Disaster { restore, standby, old_epoch, backup: None, recovered: false, began, idle });
        self.send_until = self.now + recover_after + 1500 * MS;
        // Their sends stopped with the run: they start again.
        for c in 0..CLIENTS {
            let after = MS + self.rng.below(15 * MS);
            self.schedule(after, Event::ClientSend(c));
        }
        self.send_until + DISASTER_QUIET
    }

    /// Every node is started again, after a shutdown.
    fn start_all(&mut self) {
        self.started_again = true;
        for id in self.members.clone() {
            self.start(id);
        }
    }

    /// The standby, a learner, is cut off from the cluster: it falls behind.
    fn cut_standby(&mut self) {
        let standby = self.disaster.as_ref().unwrap().standby;
        for row in &mut self.cut {
            row[usize::from(standby)] = true;
        }
    }

    /// The operator copies the newest snapshot off a member, as a backup does.
    fn backup(&mut self) {
        let members = self.final_members().expect("settled");
        let id = self.rng.pick(&members);
        let dir = &self.nodes[&id].disk.snapshots;
        let newest = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "snapshot"))
            .max()
            .expect("a member has snapshotted");
        let to = tempfile::tempdir().unwrap();
        let backup = to.path().join("backup.snapshot");
        std::fs::copy(newest, &backup).unwrap();
        self.disaster.as_mut().unwrap().backup = Some((to, backup));
    }

    /// Every node is lost but the standby, if it's a learner, and stays down: the operator
    /// fences the old cluster before recovering.
    fn lose(&mut self) {
        let disaster = self.disaster.as_ref().unwrap();
        let kept = (!disaster.restore).then_some(disaster.standby);
        for id in self.members.clone().into_iter().filter(|&id| Some(id) != kept) {
            let sim_node = self.nodes.get_mut(&id).unwrap();
            (sim_node.node, sim_node.lost) = (None, true);
            sim_node.incarnation += 1;
            let conns: Vec<ConnId> = self.conns.iter().filter(|(_, c)| c.up && c.node == id).map(|(&k, _)| k).collect();
            for conn in conns {
                self.reset(conn);
            }
        }
        self.cut = [[false; 8]; 8];
        // The new cluster's order is its own: it may have lost what the old one applied, and not
        // apply it in the same places. What was sent before is not held to what was answered.
        (self.answered, self.answered_at, self.queried) = (0, BTreeMap::new(), 0);
        for client in &mut self.clients {
            client.after.fill(0);
            client.queries.values_mut().for_each(|floor| *floor = 0);
        }
    }

    /// The operator recovers: promotes the standby, or restores the backup onto it, as a node
    /// of its own. The new cluster's history is its own from there: what the lost one committed
    /// after is no longer what its entries must match, and its terms and snapshots are new.
    fn recover(&mut self) {
        let seed = self.seed;
        let disaster = self.disaster.as_mut().unwrap();
        disaster.recovered = true;
        let id = disaster.standby;
        self.leaders.clear();
        self.snapshots.clear();
        if disaster.restore {
            let (_, backup) = disaster.backup.as_ref().expect("a backup was taken");
            let restored = tempfile::tempdir().unwrap();
            let unused = "127.0.0.1:1".parse().unwrap();
            let node = node::Config::new(id, vec![member(id)]);
            let config = driver::Config::new(node, 1, restored.path(), vec![(id, unused)], unused, unused);
            let (index, _) = driver::restore(backup, &config).unwrap();
            self.begin_at(index);
            let sim_node = self.nodes.get_mut(&id).unwrap();
            sim_node.disk = Disk::restored(restored, self.segment_bytes, self.chunk);
            (sim_node.lost, sim_node.broken, sim_node.wiped, sim_node.upgraded) = (false, false, false, true);
            self.committed.truncate(usize::try_from(index).unwrap());
            self.commit_terms.truncate(usize::try_from(index).unwrap());
            self.covered.restores += 1;
            self.start(id);
        } else {
            let node = self.nodes[&id].node.as_ref().unwrap_or_else(|| panic!("seed {seed}: the standby is down"));
            let learner = node.raft().members().iter().any(|m| m.id == id && m.learner);
            assert!(learner, "seed {seed}: the standby, {id}, isn't a learner");
            let commit = usize::try_from(node.raft().commit_index()).unwrap();
            // It cuts its log to what it knew committed as it takes over, then begins the new epoch.
            self.begin_at(node.raft().commit_index());
            self.committed.truncate(commit);
            self.commit_terms.truncate(commit);
            self.covered.promotions += 1;
            let conn = self.next_conn;
            self.next_conn += 1;
            self.conns.insert(
                conn,
                Conn { client: ADMIN, node: id, up: true, to_node_at: 0, to_client_at: 0, opened: VecDeque::new() },
            );
            let mut frame = Vec::new();
            codec::encode_frame(&turbofan::wire::Promote { request_id: self.rng.next() }, &mut frame).unwrap();
            let now = self.clock(id);
            let node = self.nodes.get_mut(&id).unwrap().node.as_mut().unwrap();
            node.on_admin(conn, &codec::decode_frame(&frame).unwrap().unwrap().0, now);
            self.flush(id);
        }
    }

    /// The recovered cluster begins after `index`, which the lost one committed: what each session
    /// had then, by the lost cluster's log replayed to there, and every client is the lost one's
    /// until it opens its session again.
    fn begin_at(&mut self, index: u64) {
        let to = usize::try_from(index).unwrap();
        assert!(to <= self.committed.len(), "seed {}: the recovered cluster begins at what was committed", self.seed);
        let config = node::Config::new(NodeId(1), Vec::new());
        let echo = Echo { version: 1, ..Echo::default() };
        let mut replayed = Node::new(config, echo, Meta::default(), None, Entries::default(), 0);
        for (i, payload) in self.committed[..to].iter().enumerate() {
            replayed.replay(u64::try_from(i).unwrap() + 1, payload).expect("the lost cluster's log replays");
        }
        let echo = replayed.service();
        let sessions: BTreeSet<SessionId> = echo.last.keys().chain(echo.responses.keys()).copied().collect();
        let began = sessions
            .into_iter()
            .map(|s| (s, (echo.last.get(&s).copied().unwrap_or(0), echo.responses.get(&s).copied().unwrap_or(0))))
            .collect();
        self.disaster.as_mut().unwrap().began = began;
        for client in &mut self.clients {
            client.of_lost = true;
        }
    }

    fn end_faults(&mut self) {
        self.faults = false;
        self.cut = [[false; 8]; 8];
        for id in self.members.clone() {
            self.start(id);
        }
    }

    fn schedule(&mut self, after: u64, event: Event) {
        let seq = self.next_event;
        self.next_event += 1;
        self.events.insert(seq, event);
        self.queue.push((Reverse(self.now + after), Reverse(seq)));
        assert!(self.queue.len() <= MAX_QUEUED_EVENTS, "seed {}: messages multiplying", self.seed);
    }

    /// Election safety: at most one leader per term, ever. Leader completeness: a new leader's
    /// log holds every entry committed in an earlier term. (Not one committed in a later term: a
    /// vote delivered late can elect a leader of a term the cluster has moved past.) A voter alone
    /// leads before its term is durable, and counts only once it is: till then no one has heard, and
    /// if it crashes, another may lead that term (a nightly simulation's seed 513130553050615).
    fn check(&mut self) {
        for (&id, sim_node) in &self.nodes {
            let Some(node) = &sim_node.node else { continue };
            let raft = node.raft();
            let durable = sim_node.disk.meta.term == raft.term();
            if raft.role() == Role::Leader && !durable {
                let voters = raft.members().iter().filter(|m| !m.learner).count();
                assert_eq!(voters, 1, "seed {}: {id} leads term {}, not durable", self.seed, raft.term());
            }
            if raft.role() == Role::Leader && durable {
                let new = !self.leaders.contains_key(&raft.term());
                let leader = *self.leaders.entry(raft.term()).or_insert(id);
                assert_eq!(leader, id, "seed {}: two leaders in term {}", self.seed, raft.term());
                // Only for a new leader: this walks the whole log.
                let committed =
                    self.committed.iter().zip(&self.commit_terms).enumerate().take(if new { usize::MAX } else { 0 });
                for (i, (payload, _)) in committed.filter(|&(_, (_, &t))| new && t < raft.term()) {
                    let index = i as u64 + 1;
                    if index <= raft.snapshot_index() {
                        continue;
                    }
                    assert_eq!(
                        raft.entry(index).or_else(|| sim_node.disk.record(index)),
                        Some(payload.as_slice()),
                        "seed {}: leader {id} of term {} lacks committed entry {index}",
                        self.seed,
                        raft.term()
                    );
                }
            }
            assert!(raft.commit_index() <= raft.last_index());
        }
    }

    /// Every client's messages answered and applied, its timers fired and proposals applied,
    /// once each.
    fn check_clients_end(&self) {
        let seed = self.seed;
        for (c, sim_client) in self.clients.iter().enumerate() {
            // A second session, opened after a recovery or a close, has had less time: a message
            // every 50 ms of it at least, a sixth of the rate it sends at.
            let least = if self.disaster.is_some() || sim_client.since > 0 { 10 } else { 100 };
            let least = least.min(self.send_until.saturating_sub(sim_client.since) / (50 * MS));
            assert!(sim_client.sent >= least, "seed {seed}: client {c} sent only {}", sim_client.sent);
            assert_eq!(sim_client.answered, sim_client.sent, "seed {seed}: client {c} unanswered");
            assert_eq!(sim_client.client.unacked(), 0);
            assert_eq!(sim_client.client.applied(), sim_client.sent, "seed {seed}: client {c} applied");
            let expected: BTreeSet<u64> = (1..=sim_client.sent).filter(|k| k.is_multiple_of(TIMER_EVERY)).collect();
            assert_eq!(sim_client.timers, expected, "seed {seed}: client {c} timers");
            let expected: BTreeSet<u64> = (1..=sim_client.sent).filter(|k| k.is_multiple_of(PROPOSE_EVERY)).collect();
            assert_eq!(sim_client.proposals, expected, "seed {seed}: client {c} proposals");
            assert_eq!(sim_client.queries.len(), 0, "seed {seed}: client {c}'s queries unanswered");
        }
    }

    /// After the faults stop: one leader, the same log and service state on every member, and
    /// every client's messages answered and timers fired, once each.
    fn check_end(&self) {
        let seed = self.seed;
        let up = self.nodes.values().filter(|n| !n.lost).map(|n| n.node.as_ref().expect("all up but the lost"));
        let leaders = up.filter(|n| n.raft().role() == Role::Leader);
        assert_eq!(leaders.count(), 1, "seed {seed}: not one leader after the faults stopped");
        let members = self.final_members().expect("a leader");
        let nodes: Vec<&Node<Echo>> = members.iter().map(|id| self.nodes[id].node.as_ref().unwrap()).collect();
        let disks: Vec<&Disk> = members.iter().map(|id| &self.nodes[id].disk).collect();
        let commit = nodes[0].raft().commit_index();
        assert_ne!(nodes[0].epoch(), 0, "seed {seed}: no epoch");
        if let Some(disaster) = &self.disaster {
            assert_ne!(nodes[0].epoch(), disaster.old_epoch, "seed {seed}: recovered with the lost cluster's epoch");
        }
        for (node, disk) in nodes.iter().zip(&disks) {
            assert_eq!(node.epoch(), nodes[0].epoch(), "seed {seed}: node {} of another epoch", node.raft().id());
            let (id, role, term, last) =
                (node.raft().id(), node.raft().role(), node.raft().term(), node.raft().last_index());
            let got = (node.raft().commit_index(), node.applied());
            assert_eq!(
                got,
                (commit, commit),
                "seed {seed}: node {id} ({role:?}, term {term}, last {last}) not caught up"
            );
            assert_eq!(node.service(), nodes[0].service(), "seed {seed}: services differ");
            for index in node.raft().snapshot_index() + 1..=commit {
                assert_eq!(
                    node.raft().entry(index).or_else(|| disk.record(index)),
                    Some(self.committed[usize::try_from(index - 1).unwrap()].as_slice())
                );
            }
        }
        self.check_clients_end();
        if let Some((index, then)) = self.shut_down.clone() {
            let stopped = then.iter().filter(|id| self.stopped.iter().any(|(s, _)| s == *id)).count();
            assert!(stopped * 2 > then.len(), "seed {seed}: of {then:?}, only {:?} stopped", self.stopped);
            for &(id, snapshot) in &self.stopped {
                assert!(snapshot >= index, "seed {seed}: node {id} stopped without the shutdown's snapshot");
            }
        }
        let sent: u64 = self.clients.iter().map(|c| c.sent).sum();
        eprintln!(
            "seed {seed}: members {members:?} after {} changes from {}, {} handovers, {} terms, {} crashes, {commit} committed, {sent} messages, {} snapshots, {} installed, {}/{} manual, {} reads (window {}, chunk {}), {} stalls, {} pauses, {} clock steps, a leader {}% of the faults, {} rots, {} broken, {} cut at rot, {} torn ({} mid-batch), {} overridden, {} segments compacted (of {} bytes)",
            self.member_changes,
            self.initial,
            self.transfers,
            self.leaders.len(),
            self.crashes,
            self.snapshots.len(),
            self.installs,
            self.admin_answers,
            self.admin_requests,
            self.reads,
            self.window,
            self.chunk,
            self.stalls,
            self.pauses,
            self.steps,
            self.covered.led_ns * 100 / self.covered.fault_ns.max(1),
            self.rots,
            self.broken,
            self.covered.rot_cut,
            self.covered.torn,
            self.covered.torn_mid_batch,
            self.overrides,
            self.covered.segments_compacted,
            self.segment_bytes
        );
    }
}

/// Node `id`'s addresses, which the simulation names rather than uses.
fn member(id: NodeId) -> Member {
    Member::new(id, format!("p{id}"), format!("n{id}"), format!("a{id}"))
}
