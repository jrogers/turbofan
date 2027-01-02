# Architecture

An overview of how Turbofan fits together, for working on it. The README (and `turbofan-sbe`'s) says how to use
it, [WIRE.md](WIRE.md) how the wire protocol may change, and
[STYLE.md](STYLE.md) the house style. Paths are in
`crates/turbofan` unless they name another crate.

## The crates

```mermaid
flowchart LR
    sbe[turbofan-sbe<br/>SBE codegen and runtime]
    cluster[turbofan<br/>the framework]
    fuzz[turbofan/fuzz]
    simulator[turbofan-simulator<br/>the website's, WebAssembly]
    service[a service, in its own repository:<br/>an order book, say]

    sbe -- "build.rs: cluster.xml" --> cluster
    cluster --> fuzz
    cluster --> simulator
    cluster -. "dependency" .-> service
    sbe -. "its build.rs: its schema" .-> service
```

An arrow points from a crate to one that depends on it. `turbofan-sbe` generates codecs from SBE
schemas in a `build.rs`, and is also the runtime those codecs call. `turbofan` is the
reusable core: Raft, client sessions, the disk and the network. It knows nothing of what a
service does: a service's messages are opaque bytes to it. Services live in repositories of their
own, depending on both crates. Here, `examples/counter.rs` is a service small enough to read whole. The fuzz crate sits
outside the workspace, with a lock file of its own. `crates/simulator`, unpublished, is the website's
[simulator](https://jrogers.github.io/turbofan/simulator.html): the in-memory cluster (`testing`) as WebAssembly,
which builds without the driver and anything else on tokio.

## Layers

The cluster is built in layers, each tested on its own:

| Layer | Where | What it does |
|---|---|---|
| Wire | `schema/cluster.xml`, `codec.rs` | Every message between nodes, clients and operators, and every log entry, as SBE; frames (a `u32` length, then a message) and log records (length, checksum, term, index, payload). |
| Raft | `raft/`: `election`, `replication`, `membership`, `snapshots`, `entries`, `reads` | Sans-IO Raft over opaque records: pre-vote elections, replication, commit, membership changes, leadership transfer, snapshots sent to followers, reads confirmed without the log. |
| Node | `node/`: `sessions`, `ring`, `apply`, `queries`, `state`, `admin`, `service` | Raft plus what the log means: client sessions, de-duplication, egress rings, timers, the service's own proposals, queries, admin requests, all carried out on a `Service`. |
| Storage | `storage.rs`: `log.rs`, `meta.rs`, `snapshot.rs` | Opens what a node has on disk and carries out its writes, for the driver and the simulation both: the log in segment files, the term and vote in two alternating slots, snapshot files written whole or not at all. |
| Driver | `driver.rs` | Runs a `Node` on tokio: listeners for peers, clients and operators, the disk on blocking threads, the batch loop. |
| Capture | `capture.rs` | A node's snapshot and log from it to its commit index, made by the driver when asked; and replayed offline through a `Node` that isn't running Raft. |
| Client | `client.rs`, `remote.rs` | A sans-IO gateway session (`Client`) that finds the leader and keeps a session across failovers, run over TCP by `ClusterClient`; operators' requests. |
| Command line | `cli.rs` | `serve` and the operator commands, so a service's binary is one call to `run`. |
| Metrics | `metrics.rs` | What a node counts, published by the driver through the `metrics` facade. |

`raft/` replicates records and knows nothing of sessions or services; `node/` layers those on
top. Only the driver, `remote.rs` and `cli.rs` do IO.

## The core is sans-IO

`Raft`, `Node` and `Client` do no IO and read no clock. Every input comes with `now`, in
nanoseconds; outputs are taken back as plain data. For a `Node`:

- **In:** `on_peer`, `on_client` and `on_admin` (each decoded frame, with where it came from),
  `on_disconnect`, `on_tick` (when `next_deadline` falls due), `on_persisted` (the batch is
  durable), `on_read` (log records read back from disk), `on_snapshot_read`,
  `on_snapshot_saved`, and `restore` (from a snapshot file).
- **Out:** `take_outputs`: what to persist, in order; log records and snapshot chunks to read
  back; the leader's appends and frames for clients, to send at once; frames for peers, to send
  once the batch, and every one before it, is durable; a snapshot to write; the peers to dial;
  commit latencies.
- **And** `raft().log_end()`, noted as outputs are taken, to give `on_persisted`.

So every decision is in `raft/` and `node/`, tested without sockets, and simulated
(`tests/sim.rs`) by a harness that drives the same `Node` over a model network and real files.
How a driver carries out the outputs, what goes at once and what waits for which write, is in
`pipeline.rs`, and what a write does on disk in `storage.rs`; the driver and the simulation both run them. The driver decides only when to call
them, and does the IO.

The service sees only what the log gives it. Time is the leader's clock, recorded in each entry
(`Ctx::now`); a service mustn't use another clock, randomness, IO, or a hash map's iteration
order, since every node runs it over the same log and must reach the same state.

## At run time

```mermaid
flowchart TB
    subgraph listeners[Listener tasks]
        peerl[peer listener<br/>peer token, peer CA]
        clientl[client listener<br/>TLS, if configured]
        adminl[admin listener<br/>admin token, admin CA]
    end
    subgraph conns[One task per connection]
        framing[TLS handshake, read frames,<br/>check the hello]
    end
    subgraph core[The core task]
        driver[Core] <--> node[Node: Raft + sessions + Service]
    end
    dials[one task per peer dialled]
    blocking[blocking thread]
    snapthread[snapshot thread]
    disk[(log, meta, snapshots)]
    peers{{other nodes}}
    clients{{gateways, operators}}

    peers --> peerl
    clients --> clientl
    clients --> adminl
    listeners -- "spawn" --> conns
    conns -- "frames, over two bounded channels" --> driver
    driver -- "frames for each peer" --> dials
    dials --> peers
    driver -- "frames for each connection" --> conns
    driver -- "persist and sync, read back" --> blocking
    blocking --> disk
    driver -- "write a snapshot" --> snapthread
    snapthread --> disk
```

- **One task owns the node** and does everything in order. Connection tasks only frame bytes and
  check handshakes, and pass whole frames to it over bounded channels (`MAX_QUEUED_INPUTS`), one
  for clients and one for the rest. It takes up to `MAX_BATCH_INPUTS` at a time. They are tasks
  on the caller's tokio runtime; with `Config::spin` (`serve --spin`), on three threads of the
  driver's own, each a runtime that never sleeps: the node's task on one, the peers' connections
  on another, and the clients' and operators' on the third, a crossing between them no wake-up.
- **A backlogged leader holds clients back.** Once its proposals not yet committed come to
  `max_uncommitted_bytes`, the node takes nothing more from clients until they commit: their
  channel fills, their connection tasks wait, and TCP pushes back on them. Peers' acks still
  come in, so the backlog clears.
- **Peer connections go one way.** Each node dials every other to send to it, and reads what
  arrives on the connections dialled to it. A frame a slow or absent peer can't take is dropped:
  Raft sends it again.
- **The disk never blocks the node.** Batches are written and synced on a blocking thread, one
  write at a time. Meanwhile the node goes on with its inputs (acks commit, clients are answered),
  and the batches it gives are queued, to be written next, together, with one sync: that's the
  group commit. Their appends go in one write too: a leader gives a small batch nearly every
  turn, and hundreds of writes, a syscall each, once kept its own copy far behind its followers'. Only a restore from a snapshot waits for the disk.
- **Snapshots are taken off the apply path.** `Service::snapshot` returns a frozen copy, which a
  thread writes out while the node goes on applying; the sessions' egress rings are shared with it,
  in chunks (`node/ring.rs`), not copied. Members take turns, spread over `snapshot_every_entries`, so
  a commit needn't wait on disks all busy with one at once. The log is compacted once it's durable,
  but for a tail before it (`log_tail_entries`, 100,000 by default): a follower that's behind
  the snapshot but within the tail is sent the log, not the whole snapshot.

## One batch

Each time the core task wakes (input arrived, a deadline passed, or a write is done), it takes one
batch:

```mermaid
sequenceDiagram
    participant C as Connection tasks
    participant D as Core task
    participant N as Node
    participant B as Blocking thread
    participant P as Peers

    C->>D: frames
    D->>N: on_peer, on_client, on_admin (each with now)
    D->>N: take_outputs(), log_end()
    N-->>D: persist, reads, appends, sends
    D->>P: the leader's appends, at once
    D->>C: client and operator frames, at once
    Note over D: queues the batch behind the write under way, if one is
    D->>B: the batches queued: persist each in order, read records back, then one sync
    Note over D,N: inputs go on, and batches queue, meanwhile
    B-->>D: done
    D->>N: on_read, on_persisted(the last batch's log_end)
    Note over N: applies what's now committed,<br/>which may give more to persist
    D->>P: those batches' votes, acks, other frames
```

**The driver's one rule:** persist in order and make it durable, then call `on_persisted`, and
only then send to peers what that batch, and every one before it, gave. A vote or an ack never goes
out ahead of the state it promises. A leader's appends are the exception: they go out at once, so
followers write the records while the leader does. The leader counts itself towards a commit only
once its own copy is durable: `on_persisted` takes the log's end as it was when the batch was
taken, and counts it only if that entry is still there, not replaced by a new leader's since. A sole
voter's appends to its learners wait too until its term is durable: it elects itself, asking for no
votes, so its term may not be yet.
With the log's `Fsync::Never` (`--no-fsync`), durable means written, to the OS: it survives the
process, not the machine.

Clients are answered at once, not after the batch: they're only told what's committed, which a
quorum has durable, whatever this node's disk has yet.

A failed write or sync stops the node: its durable state is unknown. Restarted, it recovers from
what's on disk, once it has written again what may be only in the page cache (the vote, and the log's
last segment) and synced it: after a failed sync, Linux may take what it never wrote for written, and
a sync alone would then succeed and do nothing.

## A message's path

```mermaid
sequenceDiagram
    participant G as Gateway (Client)
    participant L as Leader
    participant F as Followers
    participant S as Service, on every node

    G->>L: Message (session, clientSeq)
    Note over L: drops a resend or a gap,<br/>proposes SessionMessage
    L->>F: AppendEntries
    F-->>L: AppendAck, once durable
    Note over L: a quorum has it: committed
    L->>F: commit index, on the next append
    L->>S: apply: on_message
    F->>S: apply: on_message
    S-->>L: ctx.send: an egress entry in the session's ring
    L->>G: Egress (egressSeq, appliedSeq)
```

Messages apply exactly once and in order, and responses arrive exactly once and in order, while a
session lasts:

- **Sessions are replicated.** Opening one is a `SessionOpen` entry, and its ID is that entry's
  index. The leader asks `Service::authenticate` before logging it, and logs the principal it
  returns, never the credentials.
- **De-duplication is replicated.** A session's last applied `clientSeq` is part of the state, so
  every node drops the same resends. The leader proposes each message once a term, in order, and at
  most `MAX_UNACKED` ahead of what's applied; a client keeps to the same window.
- **Responses are kept.** Each session's last `egress_ring_entries` responses are replicated, with
  their `egressSeq`. A client that reconnects after a failover reattaches with the last it saw, and
  the new leader replays the rest. It then resends what isn't applied yet.
- **Only the leader talks to clients.** A follower redirects a client to the leader. A new leader
  takes clients once its `NewTerm` entry has applied, and so everything before it too.
- **Liveness is the leader's.** Sessions not heard from within the session timeout are closed by
  a `SessionClose` entry. Timers fire as `TimersFired` entries, each up to the timers due through a
  deadline, and a service's own messages
  (`Ctx::propose`) as `ServiceProposal` entries, each applied once, even when the leaders either
  side of a failover both log it.

## A query's path

```mermaid
sequenceDiagram
    participant G as Gateway (Client)
    participant L as Leader
    participant F as Followers
    participant S as Service, on the leader

    G->>L: Query (session, queryId)
    Note over L: asks Raft to confirm a read:<br/>the next round
    L->>F: AppendEntries (readRound)
    F-->>L: AppendAck, echoing it
    Note over L: a quorum echoed it: still leads,<br/>reads at the commit index
    L->>S: once applied that far: on_query
    L->>G: QueryAnswer (queryId)
```

A query reads the state without logging anything (Raft's ReadIndex, `raft/reads.rs` and
`node/queries.rs`):

- **The leader confirms it still leads.** A read waits for a quorum to echo a round of appends
  started after it came in, and the leader to have committed an entry of its own term, so its
  commit index holds every write completed before. A leader deposed without knowing it can't get
  the echoes: a majority has moved to a later term. One round in flight at a time; the reads that
  come in meanwhile share the next, and appends of records carry the round anyway.
- **Or holds a lease** (`raft::Config::read_lease`, off by default), and answers at once. A voter
  that has heard a leader refuses any other candidate for an election timeout (Raft's leader
  stickiness), but one the leader handed over to, and says so on its acks. So once a quorum has
  acked a round started at `t`, no other leader is elected before `t` plus the lease, while no
  clock runs faster than another by more than the lease's margin under the election timeout.
  With a lease each heartbeat carries a round, to renew it. A handover gives it up for the term,
  and a change of members until a round after it.
- **Only the leader answers**, once it has applied up to that index. Nothing is logged, kept in
  a session's ring, or replayed: a query the leader drops (it stepped down, or the connection
  went) is asked again by its client, and answered once.
- **Every member of 0.9.0 or later.** A follower before it ignores the round, and confirms no
  read; a leader before it skips a query unanswered.

## Durability

| What | Where | How it survives a crash |
|---|---|---|
| The log | `log.rs` | Records in segment files named by their first index, synced once a batch by default (`Fsync::EachBatch`, group commit), over filler put ahead of them (noise that begins no record), so that a small sync needn't wait for the file to grow; the filler goes as a segment is closed, or the node stops, and what a crash leaves of it isn't damage. With `Fsync::Never` (`serve --no-fsync`), not: a crashed process loses nothing, and the other nodes' copies cover a machine lost; a majority losing power together may lose committed entries. It's still synced behind the writes, every 4 MiB, on a thread nothing waits for: else the OS lets unwritten data pile up, then stalls every write for seconds while it writes it out. On open, the log is truncated at its first damaged record (a torn write, or rot: they look the same), or a gap between segments, and doubted. Damage found as the node runs stops it, to be replaced. |
| Term and vote | `meta.rs` | Two fixed slots, written alternately and synced, each with a generation and a checksum: a torn write leaves the other whole. Opened, the latest is written and synced again: a node killed before its sync left it in the page cache alone. |
| Snapshots | `snapshot.rs` | Written to a temporary file, synced, renamed, then the directory synced: the old one or the new one, whole. A checksum covers the bytes and the members. |

The node keeps every entry's term in memory, and the records of the entries not yet applied and of
a window of the latest applied (`log_window_bytes`). A follower further behind gets records read
back from disk, or the latest snapshot, in chunks.

**Doubt.** A torn write over filler is told by the filler still in it: a disk writes a sector whole or
not at all, so a record with one of filler in it was never whole, nor synced, nor acknowledged, and
goes with no doubt. That trusts the disk to keep what it said it synced. Otherwise bit rot looks
like a torn write, so the records dropped from the damage on may have been acknowledged. The node then doubts its log, durably (a `doubt` file, which says where the log was cut and how far what was dropped went, for an
operator, and `inspect`), and its votes say so. An
election needs one vote more than a majority for each voter in doubt, so those not in doubt are a
majority, and include one that holds any committed entry, however much the others dropped. That may
be more votes than there are voters, and then no one is elected until an operator ends a doubt: every
voter's votes aren't enough, as the dropped tails may have added the only voter that still holds the
entry, which a candidate without that change doesn't ask. The doubt ends once the node holds an entry
or snapshot of a later term.

## Changing a running cluster

- **Members** change one at a time, through the log: a `Members` entry takes effect as it's
  appended. A new member catches up without a vote first. At most `MAX_MEMBERS` (7). A
  learner is a member that takes the log but never votes or stands, so commits, check-quorum
  and the snapshot quorum count voters only (`add-member --learner`, or `serve --learners`).
  `set-role` makes a learner a voter, or a voter a learner, in place, as one change: a learner
  catches up first, as a new member does.
- **The epoch** names the cluster: its first leader logs an `Epoch` entry, and every hello
  carries it as the node has applied it (0 for none yet). Peers that know different epochs don't
  talk, checked on every frame, so a connection outlives no change of epoch. **Promotion**
  (`promote`, to a learner whose leader is silent) makes the learner the one member of a new
  cluster, of a new epoch, from its log cut to its commit index, for a standby to take over a
  lost cluster. Each session carried over is marked with what it had as the epoch began, and a
  client of the old epoch reattaching is judged against that, so a lost response can't be made
  up for by one sent since.
- **Leadership transfer**: the leader sends the target no more of its log than it had when the
  transfer began, then `TimeoutNow` once the target has it all, so a rolling restart costs a
  quick election.
- **Versions.** Nodes advertise the highest protocol and service versions they support on every
  ack. An operator's `activate` logs an `Activated` entry once every member supports the versions,
  so behaviour changes at the same index on every node. [WIRE.md](WIRE.md)
  says which changes need this.
- **Shutdown** snapshots every member at the same index and stops them, so a restart loads the
  snapshot rather than replaying the log.

## Where things are decided

| To change | Look at |
|---|---|
| Elections, replication, commit, membership | `raft/` (`election.rs`, `replication.rs`, `membership.rs`), with a unit test in `raft/tests.rs` and a run of the simulator. |
| What an entry does, sessions, the service's API | `node/`: `Service` and `Ctx` in `service.rs`, `apply_entry` in `apply.rs`, sessions in `sessions.rs`. |
| A message on the wire or in the log | `schema/cluster.xml`, only as WIRE.md allows; never the generated code. |
| When the driver persists, reads and sends | `Core::run` and `Core::flush` in `driver.rs`. |
| Formats on disk | `codec.rs` (records), `log.rs`, `meta.rs`, `snapshot.rs`. |
| How a gateway finds the leader and resends | `client.rs`, and `ClusterClient` in `remote.rs`. |
| Reads without the log | `raft/reads.rs` (confirming a read), `node/queries.rs` (answering it), `Client::query`. |
| Settings | `raft::Config`, `node::Config` and `driver::Config`, their defaults in `node::Config::new` and `driver::Config::new`, and `serve`'s flags in `cli.rs`. |
| Limits | The `MAX_` constants in `codec.rs`, `raft/`, `node/`, `client.rs`, `remote.rs`, `log.rs` and `driver.rs`. |
| The generated codecs | `turbofan-sbe`'s `codegen/`; its checked-in test codecs are rewritten with `SBE_REGENERATE=1`. |

## Left out on purpose

- **Followers answering queries.** Only the leader answers one. A follower could, asking the
  leader for the index to read at, if followers took clients. Add it if a service needs it.
- **Several services per cluster.** Run one cluster per service.
- **Fewer hops between a client and the leader.** Of a quiet cluster's 53 µs a message, about 25
  are tasks waking each other: a connection's reader and writer are tasks of their own, at both
  ends, so a peer slow to read never stops one writing, nor one slow to write one reading. Fewer
  would cost that. A write that syncs, or a big one, is handed to a thread and back, so a write
  the disk holds up never holds up the node; a small one without fsync is written on the node's
  task, which took 11 µs off a message.

## How it's tested

| Test | Where | Finds |
|---|---|---|
| Unit tests | each module | Each rule, against the sans-IO `Raft`, `Node` and `Client`. |
| Deterministic simulation | `tests/sim.rs` | Lost, repeated or reordered messages, responses and timers, and one client's message applied before another's answered ahead of it, under delays, drops, partitions, crashes mid-batch, failed writes and syncs, and what they leave unsynced, nodes paused, clocks skewed and stepped, slow disks, rot, membership changes, transfers and rolling upgrades; replayable from `SIM_SEED`. |
| Model checking | `tla/Raft.tla` (`scripts/tla.sh`) | Every interleaving, not a sample, of three voters under Raft's own rules, through lost, repeated and reordered messages: to two terms, an entry each, and one crash that tears a log's tail. Checks one leader a term, log matching, leader completeness and that no index is committed twice; without the votes doubt costs, it finds a leader missing a committed entry. Five voters, two in doubt at once, is too large to search to the end (clean through depth 22 of it); one run of it, step by step (`MCDoubtTwoTrace`, under a second), shows a vote more for any doubt, not one for each, electing a leader missing a committed entry, and the rule refusing it. Another (`MCDoubtMembersTrace`), two of three voters in doubt after a change adding a fourth, which alone still holds it, shows every voter's votes electing a leader without the change, and the rule refusing that. Changes of members, every interleaving of them, on three servers (two voters and a third node to join, to two terms, two changes: adding, removing or changing the role of a voter or a learner, and one torn crash; `MCMembersThree`, 43 minutes): counting a learner's ack towards a commit, or its vote towards an election, or a sole voter in doubt electing itself, it finds a leader missing a committed entry. Four servers (`scripts/tla.sh membersSmall`, no crash) take days to finish; 21 hours of it found no violation. Wider ones of members (`MCMembers`, and `MCMembersSim`, a simulation) aren't yet shown to catch anything. Reads (`raft/reads.rs`): each answered at a state holding every write completed and every read answered before it came in. Answering before an entry of the leader's term commits, it finds a read missing a write (depth 22). Runs too deep for a search, step by step (`MCReadsTrace`, under a second), show a read missing a write without a voter refusing other candidates while a lease rests on it, or without the lease given up on a transfer, or counting the round in flight, and the rules refusing each. The lease's clocks are an order there: a voter stops refusing only once every lease resting on it has ended. Every interleaving of three voters, two terms and two entries is searched by rounds (`MCReads`, 40 minutes, no violation); a lease (`MCLease`) and a transfer (`MCTransfer`) are too large to search to the end (clean through depths 30 and 26 of them, 5 and 3 hours). Snapshots (`raft/snapshots.rs`): compacting a log, a leader sending its snapshot, installing it, and restarting from it, through a torn crash (`MCSnapshots`, every interleaving of three voters, two terms, two entries and two snapshots, 4.5 hours). Installing a snapshot by replacing a log that holds its last entry, which drops entries acked past it, or ending a doubt on a snapshot of a term no later than the restart's, it finds a leader missing a committed entry (depth 24). A crash that loses a write under way, a leader's entries others hold by then, or part of what an append has a follower write (`MCUnsynced`, every interleaving of three voters, two terms and an entry each, 14 minutes): counting a leader's own entries before they're durable, it finds a leader missing a committed entry (depth 15). Promotion and restore, which give up safety on purpose, aren't modelled: the spec says which properties survive them. Run by hand (hours, or days), after changing `raft/`. |
| Traces | `tests/trace.rs`, `tla/MCTrace.tla` (`scripts/trace.sh`) | Code that does what the spec doesn't allow: `raft/`'s nodes run under faults, and TLC follows each run with `Raft.tla`, step by step, through crashes, writes a crash cuts short, torn logs, a leader cut off, handovers and changes of members. Breaking a rule in the Rust (the doubt rule left out of winning, a learner's ack counted, an earlier term's entry committed by counting, a commit past what an append matched, a vote for an older log, a doubt ended too soon or before the entry that ends it is written, a leader counting entries it hasn't synced), it names a run the spec refuses. Not that a node does what it should, only nothing it shouldn't; and not yet reads or snapshots. Run by hand, after changing `raft/` or the spec. |
| Proofs | `veil/`, `aeneas/` (Lean, by hand) | What a bounded search can't reach. Veil, of abstractions of `Raft.tla`, for any number of servers: one leader a term and leader completeness, through single-server changes of members, torn crashes and the doubt rule together, however many logs tear (`Members`); that no index is committed with two entries, with fixed members (`Logs`); and that no node truncates what it knows committed, with fixed members (`Commits`). In them a leader's entries are durable at once: a crash losing one is only model-checked. Aeneas, of `raft/`'s own pure decisions (winning an election, granting a vote, the quorum's index, what may commit, renewing a lease, taking a record), translated from the Rust: each does as its rule in `Raft.tla` says. |
| A real cluster | `tests/cluster.rs` | Mistakes in the driver: three nodes over TCP and files, killed and restarted, joining and leaving, with tokens; and over TLS, refusing who has no certificate or the wrong one. `tests/spin.rs` runs one with `Config::spin`. |
| The command line | `tests/cli.rs` | Mistakes in `cli.rs`, and what only processes of their own show: the nodes run by `serve`, every operator's command against them by its exit status and output, stopped by signals, shut down, killed, restored and promoted. |
| Soak | `tests/soak.rs` | Messages lost, repeated or left unanswered by the driver, the client or TLS, with busy clients through failovers, partitions, paused leaders and faulted client links; ten minutes each night. |
| Jepsen | `jepsen/` (`scripts/aws-jepsen.sh`, `jepsen/docker.sh`), `examples/list_append.rs` | Histories that aren't strictly serializable, under partitions, packet faults, kills, pauses, clock faults, changes of members and writes lost unsynced. Run by hand. |
| Old versions | `tests/golden.rs` | A snapshot, data directory or frame a released version wrote that this one can't read. |
| Fuzzing | `fuzz/` (`scripts/fuzz.sh`) | Panics on what the network sends: frames and records (`decode`), and any sequence of client and admin steps against a node (`client`). And on a damaged data directory (`disk`): a node refuses it, or goes on only from what it had written. And on whole messages that say anything, from a peer with a bug (`peer`): a node keeps its term, its vote and what it knows committed. |
| Codecs | `turbofan-sbe/tests/sbe.rs` | Generated code that differs from what's checked in, or from real-logic's SBE codecs' bytes. |
| Benchmark | `benches/cluster.rs` | Throughput, and latency to p99.9, of three nodes over TCP and synced files, and of the core alone in memory; CI puts each run's in its summary. |

`scripts/check.sh` runs fmt, clippy (the fuzz crate's too), the tests (16 simulation seeds),
rustdoc, that no 0.x dependency's type is in the public API, `cargo deny` and `cargo semver-checks`.
CI runs the same on every push, in several jobs, and the tests on the oldest Rust supported, mutation
testing of what changed (`scripts/mutants.sh`) and the benchmark too. Each night it runs fresh
simulation seeds, the soak and the fuzz targets. `SIM_SEEDS=1000 cargo test -p turbofan
--release --test sim` runs more seeds.
