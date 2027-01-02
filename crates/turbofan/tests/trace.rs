//! Runs `raft/`'s nodes under faults, and records each run in the terms of `tla/Raft.tla`, for TLC
//! to check that the spec allows it (`tla/MCTrace.tla`, by `scripts/trace.sh`). With `cargo test`
//! alone, only that the runs reach what they're for.
//!
//! The nodes are bare [`Raft`]s, not `tests/sim.rs`'s: TLC takes runs of a few hundred steps and a
//! few dozen entries, which the simulation's are far past. Faults: messages lost, repeated and
//! reordered; a node cut off, a leader often, and still taking proposals; nodes crashing, and some losing the end of their log and doubting it; leaderships
//! handed over; and members added, removed and changing role. In half the runs a node keeps no
//! applied record in memory, and reads back from disk what a follower needs; in half, a node's
//! writes take a while, as the driver's do (`pipeline.rs`), and a crash may lose the end of them.
//! There are no snapshots or clients' reads.
//!
//! `TRACE_SEEDS=<n>` runs more seeds, from `TRACE_BASE`, and `TRACE_OUT=<file>` writes them.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use turbofan::NodeId;
use turbofan::codec::{self, Record};
use turbofan::meta::Meta;
use turbofan::raft::{Entries, Frame, LogEnd, Member, Persist, Raft, Role};
use turbofan::wire::Decoded;

/// As `MCTrace.cfg` has them: `Server`, and `Initial`.
const NODES: u8 = 5;
const INITIAL: u8 = 3;
/// Inputs a run has. Most make a step; those that change nothing and send nothing aren't recorded.
const INPUTS: u32 = 400;
/// The most messages in flight: past it, the oldest is lost.
const MAX_IN_FLIGHT: usize = 24;
/// The most entries a client proposes in a run.
const MAX_PROPOSED: u32 = 12;

#[test]
fn runs_are_recorded() {
    let var = |name: &str, default: u64| std::env::var(name).map_or(default, |v| v.parse().expect("a number"));
    let (base, seeds) = (var("TRACE_BASE", 0), var("TRACE_SEEDS", 50));
    let (mut runs, mut reached) = (Vec::new(), Reached::default());
    for seed in base..base + seeds {
        let mut run = Run::new(seed);
        for _ in 0..INPUTS {
            run.input();
        }
        reached.add(&run.reached);
        runs.push(format!("[seed |-> {seed}, steps |-> <<\n{}\n>>]", run.steps.join(",\n")));
    }
    println!("{reached:?}");
    if seeds >= 50 {
        let Reached { elections, commits, torn, truncated, changes, handovers, terms_taken, lost_own, lost_accepts } =
            reached;
        for (what, n) in [
            ("elections", elections),
            ("commits", commits),
            ("torn logs", torn),
            ("truncated logs", truncated),
            ("changes of members", changes),
            ("handovers", handovers),
            ("terms taken from a pre-vote's refusal", terms_taken),
            ("leaders' entries lost", lost_own),
            ("appends partly written", lost_accepts),
        ] {
            assert!(n > 0, "no {what} in {seeds} seeds");
        }
    }
    if let Ok(path) = std::env::var("TRACE_OUT") {
        let module = format!(
            "---- MODULE RaftRuns ----\nEXTENDS Naturals, Sequences\n\
             E(t) == [term |-> t, isConfig |-> FALSE, config |-> [voters |-> {{}}, learners |-> {{}}]]\n\
             M(t, v, l) == [term |-> t, isConfig |-> TRUE, config |-> [voters |-> v, learners |-> l]]\n\
             Runs == <<\n{}\n>>\n====\n",
            runs.join(",\n")
        );
        std::fs::write(path, module).expect("the runs are written");
    }
}

/// How often the runs reached what they're for.
#[derive(Debug, Default)]
struct Reached {
    elections: u32,
    commits: u32,
    torn: u32,
    truncated: u32,
    changes: u32,
    handovers: u32,
    terms_taken: u32,
    lost_own: u32,
    lost_accepts: u32,
}

impl Reached {
    fn add(&mut self, other: &Self) {
        self.elections += other.elections;
        self.commits += other.commits;
        self.torn += other.torn;
        self.truncated += other.truncated;
        self.changes += other.changes;
        self.handovers += other.handovers;
        self.terms_taken += other.terms_taken;
        self.lost_own += other.lost_own;
        self.lost_accepts += other.lost_accepts;
    }
}

/// xorshift64*: a seed replays its run.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let high = self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 33;
        usize::try_from(high).unwrap() % n
    }
}

/// A node, and what it has on disk.
struct Node {
    raft: Raft,
    /// Its term and vote in memory, and on disk.
    taken: Meta,
    meta: Meta,
    /// Its log's records, from index 1, encoded, each with its term.
    records: Vec<(u64, Vec<u8>)>,
    doubt: bool,
    /// What it's writing, in order: on disk once synced.
    writes: VecDeque<Write>,
}

/// What one step of a node has written, and waits for it.
struct Write {
    ops: Vec<Op>,
    end: LogEnd,
    /// Sent once it's durable.
    sends: Vec<(NodeId, Frame)>,
    /// The step, if it's recorded only once it's durable: not a leader's.
    step: Option<Step>,
}

impl Write {
    fn appends(&self) -> bool {
        self.ops.iter().any(|op| matches!(op, Op::Append(..)))
    }
}

/// The least a write is made of: a crash falls between two.
enum Op {
    Meta(Meta),
    TruncateFrom(u64),
    Append(u64, Vec<u8>),
    Trust,
}

/// A step, as it's recorded.
struct Step {
    input: Input,
    sent: Vec<String>,
    after: String,
}

struct Message {
    from: NodeId,
    to: NodeId,
    frame: Frame,
}

struct Run {
    rng: Rng,
    now: u64,
    /// `Config::log_window_bytes`.
    window: usize,
    /// Writes take a while.
    lag: bool,
    nodes: BTreeMap<NodeId, Node>,
    in_flight: Vec<Message>,
    /// A node cut off from the others.
    cut: Option<NodeId>,
    proposed: u32,
    /// Every entry appended, by index and term, as the spec has it.
    entries: BTreeMap<(u64, u64), String>,
    /// The term of each entry some node knows committed.
    committed: BTreeMap<u64, u64>,
    steps: Vec<String>,
    /// Each node, as last recorded.
    after: BTreeMap<NodeId, String>,
    /// The last index of each leader's log, as last recorded.
    proposed_to: BTreeMap<NodeId, usize>,
    reached: Reached,
}

/// What a node was given, as `MCTrace.tla`'s `Input` takes it.
enum Input {
    Message(String),
    TakeTerm {
        from: NodeId,
        term: u64,
    },
    Transfer {
        to: NodeId,
    },
    Crash,
    TornCrash,
    /// A leader's entries are durable, all but this many.
    Sync {
        left: usize,
    },
    LoseOwn,
    LoseAccept(String),
    None,
}

fn member(id: NodeId, learner: bool) -> Member {
    let mut member = Member::new(id, "p", "c", "a");
    member.learner = learner;
    member
}

fn start(id: NodeId, meta: Meta, records: &[(u64, Vec<u8>)], doubt: bool, window: usize, now: u64) -> Raft {
    let mut config = turbofan::NodeConfig::new(id, Vec::new()).raft;
    config.members =
        if id.0 <= INITIAL { (1..=INITIAL).map(|i| member(NodeId(i), false)).collect() } else { Vec::new() };
    config.election_timeout = Duration::from_millis(150);
    config.heartbeat = Duration::from_millis(50);
    config.seed = u64::from(id.0) ^ now;
    config.log_window_bytes = window;
    let mut log = Entries::from_records(&bytes(records), window);
    if doubt {
        log.doubt();
    }
    Raft::new(config, meta, None, log, now)
}

fn bytes(records: &[(u64, Vec<u8>)]) -> Vec<u8> {
    records.iter().flat_map(|(_, bytes)| bytes).copied().collect()
}

fn index(i: usize) -> u64 {
    u64::try_from(i).unwrap()
}

impl Node {
    fn apply(&mut self, op: Op) {
        match op {
            Op::Meta(meta) => self.meta = meta,
            Op::TruncateFrom(from) => self.records.truncate(usize::try_from(from).unwrap() - 1),
            Op::Append(term, record) => self.records.push((term, record)),
            Op::Trust => self.doubt = false,
        }
    }
}

impl Run {
    fn new(seed: u64) -> Self {
        let window = if seed % 2 == 0 { usize::MAX } else { 0 };
        let node = |id| {
            let raft = start(id, Meta::default(), &[], false, window, 0);
            (
                id,
                Node {
                    raft,
                    taken: Meta::default(),
                    meta: Meta::default(),
                    records: Vec::new(),
                    doubt: false,
                    writes: VecDeque::new(),
                },
            )
        };
        Self {
            rng: Rng((seed + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)),
            now: 0,
            window,
            lag: seed % 4 >= 2,
            nodes: (1..=NODES).map(NodeId).map(node).collect(),
            in_flight: Vec::new(),
            cut: None,
            proposed: 0,
            entries: BTreeMap::new(),
            committed: BTreeMap::new(),
            steps: Vec::new(),
            after: BTreeMap::new(),
            proposed_to: BTreeMap::new(),
            reached: Reached::default(),
        }
    }

    /// One input, to one node.
    fn input(&mut self) {
        self.now += 1_000;
        for id in (1..=NODES).map(NodeId) {
            // Many crashes come as a node writes.
            if !self.nodes[&id].writes.is_empty() && self.rng.below(4) == 0 {
                // An append written in parts is the rarest, so mostly then.
                let parts = self.nodes[&id].writes.iter().any(|w| w.step.is_some() && w.ops.len() > 1);
                if self.rng.below(if parts { 3 } else { 15 }) == 0 { self.crash(id, false) } else { self.sync(id) }
            }
        }
        let id = NodeId(u8::try_from(self.rng.below(usize::from(NODES))).unwrap() + 1);
        // Any that thinks it leads, a stale one too.
        let leaders = self.nodes.values().filter(|n| n.raft.role() == Role::Leader).map(|n| n.raft.id());
        let leaders: Vec<NodeId> = leaders.collect();
        let leader = (!leaders.is_empty()).then(|| leaders[self.rng.below(leaders.len())]);
        match (self.rng.below(100), leader) {
            (0..=71, _) if !self.in_flight.is_empty() => {
                // Mostly the oldest, so that something gets done.
                let i = if self.rng.below(3) > 0 { 0 } else { self.rng.below(self.in_flight.len()) };
                let Message { from, to, frame } = self.in_flight.remove(i);
                if self.rng.below(10) == 0 {
                    self.in_flight.push(Message { from, to, frame: Frame::clone(&frame) });
                }
                self.deliver(from, to, &frame);
            }
            (72..=75, _) if !self.in_flight.is_empty() => {
                let i = self.rng.below(self.in_flight.len());
                self.in_flight.remove(i);
            }
            (76..=85, Some(leader)) if self.proposed < MAX_PROPOSED => {
                self.proposed += 1;
                self.nodes.get_mut(&leader).unwrap().raft.propose(b"x");
                self.step(leader, Input::None);
            }
            (86..=89, Some(leader)) => self.change(leader, id),
            (90, Some(leader)) => {
                let node = self.nodes.get_mut(&leader).unwrap();
                if let Some(to) = node.raft.transfer_leadership(None) {
                    self.reached.handovers += 1;
                    self.step(leader, Input::Transfer { to });
                }
            }
            (91..=92, _) => self.crash(id, false),
            (93, _) => self.crash(id, true),
            (94..=95, _) => {
                // Half the time a leader, if there's one.
                let node = leader.filter(|_| self.rng.below(2) == 0).unwrap_or(id);
                self.cut = if self.cut.is_none() { Some(node) } else { None };
            }
            _ => self.tick(id),
        }
    }

    /// Time passes until `id` has something to do.
    fn tick(&mut self, id: NodeId) {
        let node = self.nodes.get_mut(&id).unwrap();
        self.now = self.now.max(node.raft.next_deadline());
        node.raft.on_tick(self.now);
        self.step(id, Input::None);
    }

    /// Adds `id`, removes it, or changes its role.
    fn change(&mut self, leader: NodeId, id: NodeId) {
        let learner = self.rng.below(2) == 0;
        let raft = &mut self.nodes.get_mut(&leader).unwrap().raft;
        if !raft.add_member(member(id, learner)) && !raft.set_role(id, learner) {
            raft.remove_member(id);
        }
        self.step(leader, Input::None);
    }

    /// Restarts `id` from what it has on disk: with `torn`, all it wrote, less the end of its log,
    /// which it doubts, and otherwise as far as its writes had got. Not if tearing would leave an
    /// entry committed on no node: no rule could bring it back (`Raft.tla`'s `Held`).
    fn crash(&mut self, id: NodeId, torn: bool) {
        if !torn {
            let input = self.lose_writes(id);
            self.restart(id, input);
            return;
        }
        while !self.nodes[&id].writes.is_empty() {
            self.sync(id);
        }
        let last = self.nodes[&id].records.len();
        if last == 0 {
            return;
        }
        let keep = self.rng.below(last);
        let held = self.committed.range(index(keep) + 1..).all(|(&i, &term)| {
            let at = usize::try_from(i).unwrap() - 1;
            self.nodes.iter().any(|(&other, n)| other != id && n.records.get(at).is_some_and(|r| r.0 == term))
        });
        if held {
            let node = self.nodes.get_mut(&id).unwrap();
            node.records.truncate(keep);
            node.doubt = true;
            self.reached.torn += 1;
            self.restart(id, Input::TornCrash);
        }
    }

    fn restart(&mut self, id: NodeId, input: Input) {
        let node = self.nodes.get_mut(&id).unwrap();
        node.taken = node.meta;
        node.raft = start(id, node.meta, &node.records, node.doubt, self.window, self.now);
        let after = self.after(id);
        self.record(id, Step { input, sent: Vec::new(), after });
    }

    /// `id`'s writes stop anywhere, and what waits for them never goes. What's durable of them is
    /// recorded; returns the crash.
    fn lose_writes(&mut self, id: NodeId) -> Input {
        let writes = std::mem::take(&mut self.nodes.get_mut(&id).unwrap().writes);
        let mut made = self.rng.below(writes.iter().map(|w| w.ops.len()).sum::<usize>() + 1);
        for write in writes {
            let (whole, some) = (made >= write.ops.len(), made > 0);
            let (leads, appended) = (write.step.is_none(), write.appends());
            let node = self.nodes.get_mut(&id).unwrap();
            for op in write.ops.into_iter().take(made) {
                made -= 1;
                node.apply(op);
            }
            match write.step {
                None if whole && !appended => {}
                _ if whole && leads => self.synced(id),
                Some(step) if whole => self.record(id, step),
                // What follows was behind it: lost, too.
                None => {
                    self.reached.lost_own += 1;
                    return Input::LoseOwn;
                }
                Some(Step { input: Input::Message(m), .. }) if some => {
                    self.reached.lost_accepts += 1;
                    return Input::LoseAccept(m);
                }
                Some(_) => {
                    assert!(!some, "only an append is more than one write");
                    return Input::Crash;
                }
            }
        }
        Input::Crash
    }

    /// What `id` is writing is durable.
    fn sync(&mut self, id: NodeId) {
        if !self.nodes[&id].writes.is_empty() {
            self.written(id);
            // What's durable may commit, and have more to send.
            self.step(id, Input::None);
        }
    }

    fn written(&mut self, id: NodeId) {
        for write in std::mem::take(&mut self.nodes.get_mut(&id).unwrap().writes) {
            let node = self.nodes.get_mut(&id).unwrap();
            let appended = write.appends();
            write.ops.into_iter().for_each(|op| node.apply(op));
            node.raft.on_persisted(write.end, self.now);
            match write.step {
                Some(step) => self.record(id, step),
                None if appended => self.synced(id),
                None => {}
            }
            self.send(id, write.sends);
        }
    }

    /// Records that entries `id` proposed as leader are durable, as far as its log on disk. It's as
    /// it last was: if it has stopped leading since, that's recorded after.
    fn synced(&mut self, id: NodeId) {
        let node = &self.nodes[&id];
        let left = self.proposed_to[&id] - node.records.len();
        let after = self.after[&id].clone();
        self.record(id, Step { input: Input::Sync { left }, sent: Vec::new(), after });
    }

    fn send(&mut self, from: NodeId, messages: Vec<(NodeId, Frame)>) {
        for (to, frame) in messages {
            if self.in_flight.len() == MAX_IN_FLIGHT {
                self.in_flight.remove(0);
            }
            self.in_flight.push(Message { from, to, frame });
        }
    }

    fn deliver(&mut self, from: NodeId, to: NodeId, frame: &[u8]) {
        if self.cut.is_some_and(|cut| cut == from || cut == to) {
            return;
        }
        let decoded = codec::decode_frame(frame).unwrap().unwrap().0;
        let raft = &mut self.nodes.get_mut(&to).unwrap().raft;
        let term = raft.term();
        raft.on_message(from, &decoded, self.now);
        let input = match &decoded {
            Decoded::Vote(m) if m.pre_vote() == 1 && m.term() > term && raft.term() == m.term() => {
                self.reached.terms_taken += 1;
                Input::TakeTerm { from, term: m.term() }
            }
            _ => self.message(from, to, &decoded).map_or(Input::None, Input::Message),
        };
        self.step(to, input);
    }

    /// Takes what `id` did: its appends go at once, and the rest once it and all before it is
    /// durable, as in `pipeline.rs`. A leader's step is recorded at once, another's once durable.
    fn step(&mut self, id: NodeId, input: Input) {
        let (mut ops, mut appends, mut sends) = (Vec::new(), Vec::new(), Vec::new());
        loop {
            let node = self.nodes.get_mut(&id).unwrap();
            let mut out = node.raft.take_outputs();
            appends.append(&mut out.appends);
            sends.append(&mut out.sends);
            ops.extend(self.persist(id, out.persist));
            let node = self.nodes.get_mut(&id).unwrap();
            self.reached.changes += u32::from(out.change_proposed.is_some());
            node.raft.on_applied(node.raft.commit_index());
            for &from in &out.reads {
                node.raft.on_read(&bytes(&node.records[usize::try_from(from).unwrap() - 1..]));
            }
            // A leader elected proposes an entry of its term, as `node/` does, but here not always at
            // once: until it does, it may hold what a quorum has of earlier terms, and not commit it.
            if out.became_leader {
                self.reached.elections += 1;
                if self.rng.below(2) == 0 {
                    node.raft.propose(b"n");
                }
            } else if out.reads.is_empty() {
                break;
            }
        }
        self.note_commits(id);
        let raft = &self.nodes[&id].raft;
        let (leads, end) = (raft.role() == Role::Leader, raft.log_end());
        let sent = appends.iter().chain(&sends);
        let sent = sent.filter_map(|(to, f)| self.message(id, *to, &codec::decode_frame(f).unwrap().unwrap().0));
        let step = Step { input, sent: sent.collect(), after: self.after(id) };
        // A sole voter leads before its term is durable, or the entry that left it the only one, its
        // appends waiting for that: here, that's at once.
        let alone = leads && ops.iter().any(|op| matches!(op, Op::Meta(_)));
        if alone {
            self.written(id);
        }
        let writes = &self.nodes[&id].writes;
        let waits = !ops.is_empty() || !writes.is_empty();
        let step = if leads || !waits {
            assert!(writes.iter().all(|w| w.step.is_none()), "elected, all it wrote before is durable");
            self.proposed_to.insert(id, usize::try_from(end.index).unwrap());
            self.record(id, step);
            None
        } else {
            Some(step)
        };
        self.send(id, appends);
        if !waits {
            self.send(id, sends);
            return;
        }
        self.nodes.get_mut(&id).unwrap().writes.push_back(Write { ops, end, sends, step });
        if !self.lag || alone {
            self.sync(id);
        }
    }

    /// What `id` has to write, in its least parts.
    fn persist(&mut self, id: NodeId, persist: Vec<Persist>) -> Vec<Op> {
        let mut ops = Vec::new();
        for op in persist {
            match op {
                Persist::Meta(meta) => {
                    self.nodes.get_mut(&id).unwrap().taken = meta;
                    ops.push(Op::Meta(meta));
                }
                Persist::TruncateFrom(from) => {
                    ops.push(Op::TruncateFrom(from));
                    self.reached.truncated += 1;
                }
                Persist::Append(bytes) => {
                    for record in codec::records(&bytes) {
                        let record = record.unwrap();
                        let mut encoded = Vec::new();
                        record.encode_into(&mut encoded);
                        note(&mut self.entries, &record);
                        ops.push(Op::Append(record.term, encoded));
                    }
                }
                Persist::Trust => ops.push(Op::Trust),
                other => panic!("there are no snapshots: {other:?}"),
            }
        }
        ops
    }

    fn note_commits(&mut self, id: NodeId) {
        let raft = &self.nodes[&id].raft;
        for i in 1..=raft.commit_index() {
            let term = raft.term_at(i).expect("what's committed is in the log");
            self.reached.commits += u32::from(self.committed.insert(i, term).is_none());
        }
    }

    /// `id`, as it is in memory.
    fn after(&self, id: NodeId) -> String {
        let Node { raft, taken, .. } = &self.nodes[&id];
        let log: Vec<&str> = (1..=raft.last_index()).map(|i| self.entry(i, raft.term_at(i).unwrap())).collect();
        let others = raft.progress().into_iter().filter(|(m, _)| m.id != id);
        let matched: Vec<String> = others.map(|(m, n)| format!("<<{}, {n}>>", m.id)).collect();
        format!(
            "[term |-> {}, vote |-> {}, role |-> \"{:?}\", log |-> <<{}>>, commit |-> {}, doubt |-> {}, matched |-> {{{}}}]",
            raft.term(),
            taken.vote.map_or(0, |v| v.0),
            raft.role(),
            log.join(", "),
            raft.commit_index(),
            tla_bool(raft.in_doubt()),
            matched.join(", "),
        )
    }

    fn record(&mut self, id: NodeId, step: Step) {
        let Step { input, sent, after } = step;
        // Nothing came of it.
        if matches!(input, Input::None) && sent.is_empty() && self.after.get(&id) == Some(&after) {
            return;
        }
        let input = match input {
            Input::Message(m) => format!("input |-> \"Message\", message |-> {m}"),
            Input::TakeTerm { from, term } => format!("input |-> \"TakeTerm\", from |-> {from}, term |-> {term}"),
            Input::Transfer { to } => format!("input |-> \"Transfer\", to |-> {to}"),
            Input::Crash => "input |-> \"Crash\"".to_owned(),
            Input::TornCrash => "input |-> \"TornCrash\"".to_owned(),
            Input::Sync { left } => format!("input |-> \"Sync\", left |-> {left}"),
            Input::LoseOwn => "input |-> \"LoseOwn\"".to_owned(),
            Input::LoseAccept(m) => format!("input |-> \"LoseAccept\", message |-> {m}"),
            Input::None => "input |-> \"None\"".to_owned(),
        };
        self.steps.push(format!("[node |-> {id}, {input}, sent |-> {{{}}}, after |-> {after}]", sent.join(", ")));
        self.after.insert(id, after);
    }

    fn entry(&self, index: u64, term: u64) -> &str {
        &self.entries[&(index, term)]
    }

    /// A message as the spec has it; none for one it doesn't have: a pre-vote's, or `TimeoutNow`,
    /// which it has as `handovers`.
    fn message(&self, from: NodeId, to: NodeId, message: &Decoded<'_>) -> Option<String> {
        let (fields, term) = match message {
            Decoded::RequestVote(m) if m.pre_vote() == 0 => {
                let handover = tla_bool(m.handover() == Some(1));
                let (term, index) = (m.last_term(), m.last_index());
                let fields = format!(
                    "type |-> \"RequestVote\", handover |-> {handover}, lastTerm |-> {term}, lastIndex |-> {index}"
                );
                (fields, m.term())
            }
            Decoded::Vote(m) if m.pre_vote() == 0 => {
                let (granted, doubt) = (tla_bool(m.granted() == 1), tla_bool(m.doubt() == Some(1)));
                (format!("type |-> \"Vote\", granted |-> {granted}, doubt |-> {doubt}"), m.term())
            }
            Decoded::AppendEntries(m) => {
                let records = codec::records(m.entries()).map(Result::unwrap);
                let entries: Vec<&str> = records.map(|r| self.entry(r.index, r.term)).collect();
                let fields = format!(
                    "type |-> \"AppendEntries\", prevIndex |-> {}, prevTerm |-> {}, entries |-> <<{}>>, commit |-> {}, \
                     round |-> {}",
                    m.prev_index(),
                    m.prev_term(),
                    entries.join(", "),
                    m.commit(),
                    m.read_round().unwrap()
                );
                (fields, m.term())
            }
            Decoded::AppendAck(m) => {
                let (success, index, round) = (tla_bool(m.success() == 1), m.index(), m.read_round().unwrap());
                let fields = format!(
                    "type |-> \"AppendAck\", success |-> {success}, index |-> {index}, round |-> {round}, lease |-> TRUE"
                );
                (fields, m.term())
            }
            _ => return None,
        };
        Some(format!("[{fields}, term |-> {term}, from |-> {from}, to |-> {to}]"))
    }
}

/// Notes `record` as the spec has it.
fn note(entries: &mut BTreeMap<(u64, u64), String>, record: &Record<'_>) {
    let term = record.term;
    let log = {
        let mut bytes = Vec::new();
        Record { term, index: 1, payload: record.payload }.encode_into(&mut bytes);
        Entries::from_records(&bytes, usize::MAX)
    };
    let entry = log.members().map_or_else(
        || format!("E({term})"),
        |members| {
            let ids = |learner| {
                let ids: Vec<String> =
                    members.iter().filter(|m| m.learner == learner).map(|m| m.id.to_string()).collect();
                ids.join(", ")
            };
            format!("M({term}, {{{}}}, {{{}}})", ids(false), ids(true))
        },
    );
    entries.insert((record.index, term), entry);
}

fn tla_bool(b: bool) -> &'static str {
    if b { "TRUE" } else { "FALSE" }
}
