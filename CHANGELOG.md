# Changelog

Notable changes to the published crates, `turbofan` and `turbofan-sbe`, which are released
together at the same version. Before 1.0 a minor version (0.2.0) may break the API, and says how;
a patch version (0.1.1) doesn't.

## Unreleased

### Added

- `ClusterClient::connect_with`, which asks a function for the session's credentials each time it
  connects, for those that expire. `connect` sends the same ones at every failover, so once they've
  expired, or been rotated, the next closes the session. For a client doing its own IO,
  `client::Client::set_credentials`; and `testing::Cluster::set_credentials`, to test it.
- `ClusterClient::status`, a `watch` of whether the session is connected, and `client::Client`'s: a
  client wasn't told when it lost the cluster, only, by another `Event::Opened`, when it was back.
- `Ctx::index`, the log index of the entry a service is applying, to match its records to a capture;
  and `Ctx::with_index`, for its tests.
- `driver::Config::leadership`, a `watch` of the node's role, leader and term, for what runs beside
  it in its process.

## 0.15.9 (2027-01-02)

### Added

- `Election::Contradicted`, to `Config::on_fault`: a leader sent another entry than one this node knows
  is committed, and was refused.

### Fixed

- A peer's message that's well formed but that no working node would send no longer stops the nodes that
  get it, or has them forget a vote: one with a term, index or offset near the highest a `u64` holds, entries
  that contradict what's committed or go back to an earlier term than the snapshot's, a snapshot of a later
  term than its leader's, or a member's address that isn't UTF-8 and grew too long to send on.
- A node whose `meta` file is gone or damaged, with a log or a snapshot still there, no longer starts
  as if it had never voted: it could vote twice in a term, and two leaders be elected. Nor does one
  whose log starts after entries no snapshot holds, which panicked, or named no cause. Both are refused
  with an error that says what's missing, and `inspect` says so too. Replace the node.

## 0.15.8 (2027-01-02)

### Fixed

- The first message between two nodes since either started is no longer dropped, as it was once the
  cluster had an epoch. Between followers that's a request for a vote, so with four voters or more, the
  first election or `transfer-leadership` after a start, or a rolling restart, could fail, or take an
  election timeout longer.

## 0.15.7 (2027-01-01)

### Added

- `inspect --data <dir>`, on a service's command line: what a stopped node has on disk, changing
  nothing: its term and vote, snapshot, where its log ends, members, and damage, dropped or still to
  be. For a cluster that can't elect a leader, which `status` needs; the guide's *No leader, with
  logs in doubt* says how to choose the node to go on from.
- The `doubt` file says what was dropped from the log: where it was cut, how much went, and how far the
  whole entries in it reached. It was empty. Older versions read only whether it's there.
- `Fault::Doubt`, to `Config::on_fault`, as a node starts with its log in doubt.

### Fixed

- A node started again makes what it reads from its disk durable before it relies on it: its vote, its
  latest snapshot's name and its log's segments'. Killed between writing one and syncing it, it took
  it for durable from the page cache. Losing power after that, it could forget a vote it had repeated
  and vote for another in the same term, or lose a snapshot its log had been compacted to.
- A synced log's last segment, 64 MiB at most, is written again as a node starts. After a failed
  sync, Linux may take records that never reached the disk for written, and report the next sync a
  success: a node started again could acknowledge them, then lose them with the power.
- An append that fails partway, on a full disk, say, is cut off the log as the node stops. Left there,
  it could put the log in doubt on the next start, and nodes that filled up together might elect no
  leader.

## 0.15.6 (2026-12-31)

### Changed

- The code is 0.15.5's; its documentation is corrected. The guide's first service lists `tempfile`,
  without which it didn't build, and the README says what's now proved: one leader a term and leader
  completeness through damaged logs and changes of members together (#59).

## 0.15.5 (2026-12-30)

### Changed

- Licensed under MIT or Apache-2.0, at your option, not Apache-2.0 alone. `turbofan-sbe` is published
  without its tests, which use SBE's example schema, under Apache-2.0 only.

## 0.15.4 (2026-12-30)

### Fixed

- Voters in doubt could lose a committed entry. From three voters, every voter's votes elected a
  leader however many doubted; but the tails the doubters dropped may have held a change adding a
  voter, by then the only one to hold what was committed, which a candidate without the change
  didn't ask. With two of three or four voters in doubt, three of five or six, or four of seven, no
  one is elected now until an operator ends a doubt, as was already so with one in doubt of one or
  two (see the guide's *A log in doubt*). While nodes of both versions run, an older one still
  counts votes the old way. Found by working out what a proof needs (#59).

## 0.15.3 (2026-12-25)

### Changed

- A synced log is written over filler put ahead of it, 64 KiB at a time, so that a small batch's
  sync no longer waits for the filesystem to record that the file grew. On AWS `c9gd`, on ext4, with
  `--spin`, a synced message on its own takes 96 µs p50, not 129; at a steady 500,000 a second, 130
  and not 220, and p99.9 at a steady 100,000 is 209 µs, not 241. On EBS (gp3), one on its own takes
  0.93 ms, not 2.7. The most messages a second are the same. Of messages on their own, one in some
  560 puts more filler there: p99.9 is 178 µs, not 151, and p99 103, not 146.
- A crashed node's log may end in that filler, which 0.15.2 and before take for damage: going back to
  one, stop each node rather than kill it, one at a time (see `docs/WIRE.md`).
- A node that lost power partway through writing its log no longer doubts it when it starts, where it
  can tell the write was cut off by the filler left in it, as it mostly can: after a power cut, a
  cluster needs every voter back, or one of one or two voters an operator, more rarely (see the
  guide's *A log in doubt*).
- The guide no longer advises busy polling for a spinning node, for which it does nothing.

### Fixed

- A leader no longer sends a snapshot to a follower over and over, reading its disk all the while, when
  the records it was reading to find where the follower's log matches went into that snapshot. It did
  until the follower caught up, so with one that was down it went on, and couldn't finish a shutdown:
  it stayed up, telling the nodes started again to stop.

## 0.15.2 (2026-12-25)

### Changed

- A record not yet applied is found faster in the log in memory: with 0.15.1's blocks, under load it
  was often not in the latest, the only one tried before all of them were searched. On AWS `c9gd`,
  the most messages a second are 6% more than 0.15.1's with fsync and 3% more without: 3% and 5% more
  than 0.15.0's, and p99.9 at that load still about half of its.

## 0.15.1 (2026-12-25)

### Changed

- A snapshot no longer holds the node up while the log it covers is freed, up to 64 MiB of small
  records (`log_window_bytes`) one by one: they're kept, and freed, in blocks of 256 KiB. On AWS
  `c9gd`, at a steady 500,000 messages a second without fsync, p99.9 went from 1.2 ms to 0.19 with
  `--spin`; at full load, from 2.0 to 2.4 ms to 1.1 to 1.3, synced or not. The most messages a
  second are 1% more without fsync, and 2 to 3% fewer with it.
- The guide no longer advises busy polling (`net.core.busy_poll`) for a node that syncs its log and
  doesn't spin: at a steady rate it put p99.9 at 3.4 ms, not 0.27. If you set it, turn it off there,
  or run with `--spin`.

## 0.15.0 (2026-12-24)

### Changed

- Metrics are reported through `metrics` 0.25, from 0.24. Install a recorder built on 0.25
  (`metrics-exporter-prometheus` 0.19, say): one on 0.24 gets none of turbofan's metrics, with no
  error.

## 0.14.4 (2026-12-23)

### Changed

- The oldest Rust supported is 1.94, not 1.89.
- What semver covers, for 1.0 (#28): the API the docs show, with the `tls` and `testing` features;
  `testing`'s in-memory cluster no longer "may change before 1.0". Not the core and its storage
  (`raft`, `node`, `log`, `meta`, `pipeline`, `snapshot`, `codec`, `wire`): public for the
  simulation, the fuzz targets and the benchmark, and hidden from the docs, they may change in any
  release. What a service needs of them is re-exported at the crate's root, and that's covered.
  A driver of the sans-IO core of its own drives what may change; changes to these modules are no
  longer listed as breaking.
- A leader no longer walks every session each turn of its loop for the next to time out, which
  with 10,000 sessions took 10 µs a turn: only once one may have.
- Taking a snapshot no longer encodes the responses kept for every session on the node's task,
  which held it up for 6 ms with 100 sessions of 8192 responses each, and 84 ms with 1,000: they're
  shared with the thread that writes it. The snapshot's bytes are the same.
- The latency histograms are looked up once a batch, not three times an entry: with a Prometheus
  exporter, a leader's node task spends 24 ns an entry on them in a full batch, not 97.
- Members snapshot in turn, spread over `snapshot_every_entries`, not all at the same entry, when
  every node's disk was busy at once and commits waited for it. A node's first snapshot, or its
  next after an operator's, may come sooner than that many entries.
- A vote in a new term is durable in half the time, 4 ms and not 8 on a Mac's SSD: the term and the
  vote are saved together, in one sync. And a log not written since its last sync isn't synced.

### Fixed

- A cluster of one voter and learners: the voter, elected by its own vote alone, sent its first
  entries before its term was durable. Crashing just then, it could lead the same term again with
  other entries, and a learner that had the first ones kept them, its log no longer the voter's.
  They now wait for the term.
- A leader held up for longer than the election timeout (a paused machine, say) could stand down
  though its followers' acks had arrived meanwhile: it now takes what's queued before it checks.

## 0.14.3 (2026-12-04)

### Added

- `examples/lock.rs`: a lock service, as Chubby is: named locks held on a lease, renewed by
  asking again, queued for in turn, given up when the session closes, each grant with a fencing
  token higher than any before it. Its `client` takes requests typed a line at a time.

### Changed

- TLS (`tls`) is on aws-lc-rs, not ring, which rustls 0.23.48 deprecates for having no
  post-quantum key exchange: a node's and a client's key exchange is now the hybrid
  X25519MLKEM768 first, X25519 and the NIST curves after, for an older node or client, so a
  cluster upgrades a node at a time as before. Building with `tls` now needs a C compiler (and
  cmake on a target AWS-LC has no pregenerated bindings for). The throughput and latency over
  TLS are unchanged (an M3, and c6id on AWS).

## 0.14.2 (2026-11-28)

### Added

- `log::Log::unsynced`, of a log opened by `Log::open_simulated`: the changes to its directory
  (`log::DirChange`: segments created, removed or renamed) since it would last have been synced,
  which a simulated power loss may undo. The simulation undoes them, each or not, and checks that
  no power loss takes a record the log had synced; it fails on the compaction fixed below.

### Fixed

- Compacting the log removed its oldest segments without syncing the directory between them: a
  filesystem keeping a later removal through a crash but losing an earlier one would leave a gap,
  which the log opened as damage, cutting the records after it, which it had acknowledged, and
  doubting itself. Now each removal is synced before the next.
- A client's open session could be closed as `NoSession` by a leader that had redirected it and
  been elected again: it no longer knew the client's connection, which the client hadn't dropped
  yet, and answered a keepalive sent on it before the redirect was read. The client took that
  behind the redirect, ending the session and reporting its messages unapplied, though some could
  still commit: a caller resubmitting them had them applied twice. Now a `Client` takes nothing
  more on a connection it's leaving, redirected or given up on. Found reviewing what the
  simulation never reaches (`scripts/coverage.sh`).
- Of two voters, a leadership handover failed whenever anything was proposed during it, at the
  cost of an election: the leader logged the entry but replicated only as far as the handover
  began, then refused the target its vote for a log older than its own, and the target couldn't
  win without it. Now, as the Raft thesis has it, a leader handing over takes no proposals
  (`Raft::propose` returns `None`, `Node::is_ready` is false: clients and operators are
  redirected, to no leader, and timers wait) and starts no change of members, and a handover
  isn't started while a member is catching up. Given up on, the leader takes proposals again.

## 0.14.1 (2026-11-26)

### Added

- Read leases, opt in: `raft::Config::read_lease` (`serve --read-lease <ms>`). A leader answers a
  query at once, without a round trip to a quorum, while a quorum has acked one of its heartbeats
  within the lease, which each heartbeat now renews. It must be under the election timeout by a
  margin for the clocks: a tenth is plenty. Off by default, as before. The guide's *Queries*.
- A voter that has heard a leader within its election timeout refuses to vote for any other
  candidate (leader stickiness, the Raft thesis's §4.2.3), and doesn't take its term, as it already
  refused pre-votes; but one the leader handed over to, whose `RequestVote` now says so. A lease
  rests on this, and each ack says how long it holds (`AppendAck.leaseWindow`). With or without a
  lease, a node just started refuses votes for an election timeout, as it did pre-votes.

Nodes of 0.14 and this run side by side: a leader of this version grants itself no lease until a
quorum of the voters is of it too. A handover from a node of this version to one of 0.14 isn't
voted for by this version's followers, which hear the leader: unless the leader's own vote and the
0.14 voters' are a majority, it gives up, and the cluster elects once the leader stops. Upgrade the
leader last, or expect an election timeout's pause.

## 0.14.0 (2026-11-25)

### Breaking

- `raft::Outputs`, `node::Outputs` and `pipeline::Taken` have a new field, `elections`: a driver
  of its own builds them with it, or with `..Default::default()`. The wire and the log are
  unchanged: nodes of 0.13 and 0.14 run side by side.

### Added

- `Config::on_fault`, called with each `Fault` the node carries on through and said nothing of
  before, of those an operator may need to fix: a failed accept, TLS files that don't load, a peer
  it can't dial or write to, and a connection to its peer listener refused (and why), failing its
  handshake, or malformed. Faults alike are reported once a minute at most. Clients' connections
  aren't faults. And `Fault::Election`, each election the node begins (and why: its leader went
  quiet, or handed over), wins, or, leading, stands down from, having lost touch with a majority:
  `raft::Election`, in the new `elections` of the outputs. For a service to log; by default,
  nothing is called. The guide's *Faults* section.

### Fixed

- A voter in doubt could lose a committed entry. Two voters, one of them in doubt, elected a
  leader with both their votes, as every member's; but the tail the doubter dropped may have held
  a change adding a third, committed with that one's copy and the doubter's, and the third wasn't
  asked. Now every member's votes are enough only from three voters: below, a cluster with a voter
  in doubt waits for the voter its dropped tail added, or for an operator to end the doubt. Found
  by a nightly simulation: a three-node cluster replacing a node passes through two voters.

## 0.13.1 (2026-11-15)

### Fixed

- A `ClusterClient` whose caller hadn't read 4096 responses stopped carrying out its sends too:
  its task waited for room for the next response, so a caller that sends and reads on one task,
  as a gateway does, waited on its own send forever. It now stops reading the connection, as
  documented, and goes on taking sends (refusing them as `Full` once its unacknowledged messages
  reach the limit), handing responses on as they're read. Found by an OMS venue gateway handed
  10,000 live orders at once.

## 0.13.0 (2026-11-15)

### Breaking

- A leader of this version logs fired timers as `TimersFired` entries, which a node of an earlier
  version can't read and stops on; nothing yet holds them back until every member reads them. So
  a node of this version mustn't lead while a member of an earlier one remains: upgrade the
  leader last, or the whole cluster at once. The API is unchanged.

### Added

- `examples/matching.rs`: a matching engine, a service larger than the counter: limit and market
  orders on many symbols, stop orders, time in force, self-trade prevention and icebergs, with a
  client to type orders into (#32; the guide's first-service chapter).

- `serve --spin` (`driver::Config::spin`): the node on three threads of its own that never sleep,
  polling their sockets, the node on one, its peers' connections on another and its clients' on a
  third, for three cores held busy or not. On Linux, a fifth off a request on its own: on `c9gd`,
  a message 69 µs → 53 µs p50, a query 66 µs → 51 µs, synced 128 µs → 109 µs, over TLS 71 µs →
  55 µs, with 2 to 4% more messages and queries a second (#31; the guide's performance chapter).

### Changed

- Timers due fire many to a log entry, `TimersFired`, where each was an entry of its own,
  `TimerFired`: an entry fires, earliest first, those still due through the deadline it names, up
  to 2048 as it's logged, and the leader has at most four logged and not yet applied (#33). With
  a million due together, a leader had spent 87 ms logging them, 158 ms applying them in one go,
  and 33 ms on each pass of its loop until they had, long enough for a few million to lose it its
  leadership. Now they take 123 commits, each at most 3.3 ms applying them; a pass of the loop
  takes 0.1 ms logging the next, and 0.1 µs finding the next deadline (an Apple M4 Pro). A timer
  scheduled already due by another timer's callback fires with the next entry, not the same one.
  `TimerFired` entries are still applied. A node of an earlier version stops on a `TimersFired`
  entry: upgrade every node of a cluster before its leader is one of this version.
- Snapshots' timers load a third of the time, a million in 49 ms where they took 174 ms: built
  whole from the sorted list, where each was inserted.

- On macOS, nodes on one drive share its flushes: a log's sync `fsync`s its own file, then waits
  for one `F_FULLFSYNC` started after that, issued by whichever finds none running, where each
  issued its own and they ran one after another. On an Apple Mac, three nodes on one machine with
  fsync: a message on its own 11.9 ms → 7.0 ms p50, and 100,000 → 136,000 to 139,000 messages a
  second. Elsewhere a sync is still `fdatasync`.

### Fixed

- A snapshot sent to a follower is resent from what its latest acknowledgement said, not the most
  any acknowledgement said: one delayed past the follower's restart had stalled the transfer for
  good, and with a broken voter of three, nothing committed (#30).
- A restore is done once, however often outputs are taken while the write that restores is under
  way: a stop meanwhile had queued a second restore, and the node failed "a restore is waiting"
  (#29).

## 0.12.1 (2026-11-11)

### Changed

- Faster, with nothing to change in a service: over the network, on AWS, 20 to 77% more messages a
  second than 0.12.0 (`c9gd`, Graviton, 1.54 to 2.72 million; synced, 1.40 to 2.50 million), and
  18 to 41% more queries. The guide's figures are new.
  - A log entry's checksum is summed once, as it arrives from the network or the disk, where a
    follower summed it five times and a leader three.
  - A connection's responses from one batch are sent to its writer together, not one by one.
  - The node takes up to 256 inputs a batch, not 1024, so what arrives meanwhile, followers'
    acknowledgements among it, waits less. Sharing one machine's CPUs, a cluster does a few per
    cent fewer messages a second.
  - Without fsync, a batch of appends up to 4 KiB is written on the node's own task, not handed
    to a thread: a message on its own is about a sixth quicker.
  - `ClusterClient` takes up to 64 commands, or frames from the node, a turn, and writes what they
    make together: 8% more queries a second.
- The guide says to build a service for Graviton with `-C target-feature=+lse,+crc`, in its
  `.cargo/config.toml` for `aarch64-unknown-linux-gnu`: 8 to 10% more messages a second.

## 0.12.0 (2026-11-09)

### Breaking

- The log is synced once a batch, before it's acknowledged, by default: `Fsync::EachBatch` is
  `Fsync`'s default and `driver::Config::new`'s, and `serve`'s. `serve --no-fsync` (or
  `config.log_fsync = Fsync::Never`) keeps the old behaviour; `--fsync` is still taken, and does
  nothing more. Production is meant to be Linux on local NVMe, where a sync costs about a tenth of
  the throughput; the guide now says so. `BENCH_FSYNC` defaults to `1` to match.

### Fixed

- A new node's `meta` file is synced into its directory: a power cut could lose the file, the
  vote it held with it, and the node vote twice in a term.
- A new leader's truncation back into a closed log segment writes a new file, rather than the one
  a `capture` hard-linked, which changed the capture under its reader.
- A snapshot whose header's length is damaged is refused without reading the rest of the file
  into memory.
- A truncation or reset of the log syncs once, not twice.
- A connection that reattaches, or connects again, while the session it asked for opens takes
  the latest: the session opened isn't attached to it, which left another session attached to a
  connection that had moved on, and later dropped the connection's own.
- `Node::replay`, and so `replay`, gives the service's effects in the order they ran: a session
  the service closes runs its own `on_session_close` effects before the rest.
- A snapshot whose session has a `next_egress` of 0 is refused, not left to underflow on reattach.
- A TLS file changed while a node starts, after it loaded them and before it began rereading
  them, is loaded at the first reload, not missed until the files change again.
- On a listener taking plain TCP beside TLS, a connection that stalls within its first three
  bytes is peeked at with a backoff, up to 100 ms apart, not every millisecond until its hello's
  timeout.
- A client whose session diverged writes its `Close` before it lets the connection go, so the
  cluster closes the session at once rather than timing it out.
- `Client::close` (and `ClusterClient::close`) called while the session isn't open on a
  connection, mid-failover, closes it once it's open again, rather than being forgotten and the
  session carried on.
- `Client::new` refuses a keepalive of zero (`ClientConfigError::ZeroKeepalive`), which had the
  client spin and leave every member as silent.

## 0.11.0 (2026-11-09)

### Breaking

- The frames in `raft::Outputs` and `node::Outputs` (`appends`, `sends`, `peer_appends`,
  `peer_sends`) are `raft::Frame`, an `Arc<Vec<u8>>`, not a `Vec<u8>`: the leader encodes an
  append once for every peer at the same index and shares it. Only a driver of one's own over the
  sans-IO core sees them: write `&frame[..]` where it wrote `&frame`. The wire is unchanged.

### Added

- TLS turned on or off over a running cluster, a node at a time (#6): `NodeTls::plain`
  (`serve --tls-plain accept|dial`) takes plain TCP beside TLS on the peer and client listeners,
  told apart by how a connection begins, and with `Plain::Dialled` dials peers over plain TCP.
  Every node to `dial`, then to `accept`, then to TLS only, a restart each; off is the same
  backwards. `turbofan_plain_connections{listener}` counts the connections still plain. Not on
  the admin listener, nor with `peer_ids`.
- `testing::Cluster` changes its members and upgrades its nodes (#10): `add_member` (starting a
  node to join, IDs 1 to `MAX_MEMBERS`), `remove_member`, `set_role` and `members`; `upgrade`
  restarts a node on a newer service, and `activate` switches the cluster to its version. Its
  clients know every ID's address, as a gateway configured for the cluster's growth.
- `testing::Cluster` panics past `MAX_QUEUED_EVENTS` in flight: a bug whose messages each beget
  more than one fails the test at once, rather than growing them until it runs out of memory.
- `examples/echo.rs`, the benchmark's service as a binary, and `BENCH_CLUSTER=<addr,...>`, the
  benchmark driving a cluster of them elsewhere, its clients alone on its machine (#24):
  `BENCH_FSYNC=1` and `BENCH_TLS_CA=<pem>` say how the nodes run.

### Fixed

- A leader deposed without knowing it yet no longer closes a session it hasn't applied as
  `NoSession` when its client reattaches: it redirects the client, which finds the session
  elsewhere (#21).
- A connection's first frame, on every listener, is read up to `MAX_HELLO_BYTES`, not
  `MAX_FRAME_BYTES`: a stranger's connection, before its token is checked, can no longer make the
  node hold a megabyte.
- A peer whose host vanishes without closing (replaced at a new address behind its name, or its
  packets dropped) is given up on in seconds, not after the kernel's quarter of an hour: every
  connection probes an idle other end (TCP keepalive after 5 s), and on Linux gives up on what's
  unacknowledged after 10 s (`TCP_USER_TIMEOUT`). Accepted connections from such a host no longer
  pile up toward `MAX_OTHER_CONNECTIONS`.
- A client connection the driver dropped for reading too slowly is reported to the node once, not
  twice; and dials to peers no longer wanted are reaped, not kept until the node stops.

### Performance

- Less copied and allocated on a message's path (on the Mac, against 0.10.0, built with fat LTO
  as the benchmark now is: 8% more messages and queries a second over TCP, 15% for the core
  alone): an append encoded once for every peer at the same index; frames to a peer written through a buffer,
  not copied into a batch; a peer's frames handed to the node together, as a client's; what a
  quorum reaches found without allocating; an entry decoded only if its header says `Members`; and
  the entry being applied, and a callback's effects, kept in room reused from one to the next.
- On Linux, glibc's malloc costs a cluster a third to half of its throughput: the guide's
  performance chapter says to run a service on jemalloc or mimalloc, and with fat LTO, and has
  results from three AWS types beside the Mac's.

## 0.10.0 (2026-11-07)

The API made ready to freeze for 1.0 (#8): what may grow can, without breaking a caller.

### Breaking

- `wire` (the codecs generated from the cluster's schema) and `codec` (its framing) are no longer
  part of the API, hidden from the docs: a message or field added to the schema then breaks no
  one. `CloseReason` stays, at the crate root. `client::Client::on_frame` takes a frame's bytes,
  as read, and returns `Result<(), MalformedFrame>`: drop the connection on an error.
- Enums that may gain variants are `#[non_exhaustive]`, so a `match` on one needs a `_` arm:
  `client::Event`, `Reconnect`, `SendError`, `QueryError` and `ClientConfigError`; `Effect`;
  `Role`; and `CloseReason`, as is every enum `turbofan-sbe` generates (the crate the code is
  generated into matches its own as before). So are `Event::Closed` and `Event::Lost`, which may
  say more: a pattern on one ends in `..`.
- Structs that may gain fields are `#[non_exhaustive]`, so another crate can't build one with a
  struct expression: `Metrics`, `MemberStatus`, `client::Answer` and `PayloadTooLong`, which only
  the cluster makes, and `Member`, made with `Member::new(id, peer, client, admin)` (set
  `learner` after).
- `Metrics::publish` and `metrics::record_latency` are the driver's own.

## 0.9.0 (2026-11-07)

### Added

- Queries, answered without logging them (ReadIndex, #19): `ClusterClient::query` (and
  `Client::query`, `testing::Cluster::query`) asks, and `Service::on_query` answers from the
  state as applied, on the leader, once it has confirmed it still leads by a round trip to a
  quorum. A query is asked again of a new leader after a failover, and answered once. Every
  node must be of this version before a client queries: a node before it skips a query
  unanswered, and a voter before it doesn't echo the rounds that confirm one. Schema version 8:
  `Query`, `QueryAnswer` and `QueryRefused` for clients, and `readRound` on `AppendEntries` and
  `AppendAck`.
- `Role`, the type of `Metrics::role`, is exported, as `turbofan::Role`.

### Fixed

- A client whose session a leader deposed without knowing it yet reattached, from less of the
  session than the client had seen from the new leader, closed the session as `Diverged`, as
  if the cluster had been lost: telling the gateway its messages not yet applied never would
  be, when the cluster could still apply them. A cluster recovered from a loss has an epoch of
  its own, so the client now takes an `Opened` behind what it saw, of the epoch its session was
  opened in, for a stale node, and goes elsewhere.

### Breaking

- `testing::Cluster::node` is gone: it handed out the core's `Node`, which isn't part of the API.
  `Cluster::metrics` says what a test needs of a node, as its metrics endpoint does
  (`last_index`, `snapshot_index`, `role` and the rest), or `None` while it's down;
  `Cluster::service` is as it was.

## 0.8.0 (2026-11-07)

### Added

- Addresses may be host names: `serve --peers 1=oms-0.oms:7001,...`, and `add-member`'s. A node
  looks a name up each time it dials it, so a node that moves and keeps its name, as a
  Kubernetes StatefulSet's pod does, is found again. With a name among its own addresses,
  `serve --listen <ip>` says which interface its listeners bind (`0.0.0.0` for all of them): a
  name isn't bound to an interface the operator didn't name. `driver::Config::peer_listen`
  does the same for a service calling `serve` itself.
- `serve` stops on SIGTERM, as Kubernetes or systemd stops a process, or Ctrl-C, and a leader
  first hands its leadership to the member most caught up, as `transfer-leadership` does: the
  cluster is led again in a round trip, not after an election timeout. A leader killed by
  SIGTERM was gone at once. `driver::serve_until` takes the future that stops it, for a service
  calling it itself.

### Fixed

- A node told to stop by a shutdown, but short of the snapshot it was to stop with, stopped
  whenever it later got a snapshot that far: after the cluster had been started again, a member
  being added or a standby being caught up stopped partway, and a standby told to stop couldn't
  be promoted. It now forgets the stop in a new term.
- A follower sent a snapshot that didn't match the leader's checksum, damaged in the leader's
  file as it was read, say, stopped as if its own disk were damaged, until an operator replaced
  it. It now checks the checksum as the last chunk arrives, and asks for the snapshot again.
- A leader never caught up a follower whose log had lost entries it acknowledged (a damaged
  tail dropped on restart), and answered each refusal with the same append, as fast as they
  went back and forth. It now sends the follower its log again from where it refused.
- A node in doubt (its log dropped a damaged tail on restart) stopped doubting on an append
  reaching its leader's last index, though one sent before the restart, arriving late, says less
  than it had acknowledged: a leader could then count its earlier acknowledgement of entries it
  had lost, and commit an entry a majority didn't hold. It now trusts its log again only from an
  entry or snapshot of a later term.
- A leader answered each refusal of the appends in flight to a follower behind it, sending more
  than were answered, round after round, until it ran out of memory. A refusal now says which
  append it refuses (`AppendAck`'s `prevIndex`, schema version 7), and after one the leader
  probes with one append at a time, ignoring refusals of older ones. A refusal from an older
  node, without it, is answered as before.

### Breaking

- `turbofan-cluster` is now `turbofan`: depend on `turbofan` and `use turbofan::...` in place of
  `turbofan_cluster::...`; nothing else in the API changes for it. The sections below for 0.7.0
  and before name it as it was.
- `driver::Config::peer_addrs` holds `host:port` strings, not `SocketAddr`s. `Config::new`
  takes `SocketAddr`s as before.

## 0.7.0 (2026-11-05)

### Changed

- Every write is made on a thread again, as before 0.6.0, which wrote a few appends on the node's
  own task when the log didn't sync. A write the kernel held up there (Linux throttles writers
  when too much is waiting to be written back) held the node's heartbeats up with it, and one
  held past the election timeout was an election. A quiet cluster's message takes about 10 µs
  longer for it (p50 55 µs to 65 µs on the benchmark); a busy one's throughput is the same.

### Added

- A cluster in memory, for a service's tests: `turbofan_cluster::testing`, with the `testing`
  feature. Its nodes run in one thread, their logs and snapshots in memory, on a clock the test
  moves, with the same clients a gateway has: a failover takes milliseconds, and a run is the
  same every time. Its API may change before 1.0. See the guide's services chapter.

### Fixed

- A client of a lost cluster reattaching to a standby promoted, or to a cluster restored from a
  snapshot, is told what its session had as the new cluster began, and closes it as diverged if
  it saw more. It was told what the session had by the time it reattached, and the new cluster
  may have sent it responses of its own meanwhile (a timer, another session's notice) that made
  up the number of one it lost: the client carried on, missing a response and seeing another
  twice. Each session carried over into the new epoch is marked as it stood, in the snapshot's
  `SessionState` (schema version 6). And a learner promoted drops its log past its commit index,
  which the lost cluster may not have committed: it began from it as it was.
- A client whose session was still being opened when the leader stepped down is redirected to
  the new one. It was left waiting on a session that never opened, until its keepalives went
  unanswered, some seconds.

- A member being added votes once it has some of the log, though it doesn't yet have the entry
  that adds it, and so knows no members. It refused, and with voters in doubt, which take every
  member's vote, no election could be won: the cluster had no leader until a node was restarted
  with its `doubt` file deleted. A node with no members and no log still votes for no one.

### Breaking

- `wire::SessionState` has `carried_seq` and `carried_egress`: code building one sets them
  (`u64::MAX` for a session with none).

## 0.6.1 (2026-11-04)

### Fixed

- A snapshot being saved holds the node's data directory locked until it's written. `serve`
  stopped (its task aborted, say) left the thread saving it running, but let go of the lock: a
  node started again in the same process could then save its own beside it, one of them failing
  with `NotFound` and stopping its node. A process stopped can't, its threads going with it.

## 0.6.0 (2026-11-04)

### Added

- TLS without operators' certificates: `serve` without `--tls-admin-ca` (`NodeTls::admin_ca`
  `None`) encrypts the admin listener and has operators present no certificate, the admin token
  saying who they are, as a client's credentials do. The operators' commands take `--tls-ca`
  alone for it.
- Per-node identity: `serve --tls-peer-ids` (`NodeTls::peer_ids`) has each node's certificate name
  its node ID, as the DNS name `node-<id>.turbofan`, and takes a peer only as the node its
  certificate names: a node with another's certificate can't say it's that one, nor be sent its
  appends. Off by default; turn it on once every node's certificate names its ID.
- Certificates reloaded without a restart: a node rereads its TLS files every minute
  (`--tls-reload <secs>`, `NodeTls::reload_every`), and when they've changed and load, uses them
  for the connections after. Files that don't load are left until they do, counted in
  `turbofan_tls_reloads`.
- `ClusterClient::send_batch` (and `Client::send_batch`) sends many messages in one call, in
  order, all or none, returning their `client_seq`s; `ClusterClient::recv_many` takes the
  responses that have arrived, up to a limit. The benchmark's clients use them: its throughput
  run goes from about 870,000 messages a second to 970,000.

### Changed

- `ClusterClient` keeps one timer rather than making one a message, whose registering, under
  tokio's timer lock, held up several clients at once, and writes what queued together under one
  flush: the benchmark's throughput nearly doubles.
- Client connections over TLS, both ends, buffer what they write and read: each frame was a TLS
  record and a system call of its own, made holding the lock the connection's reader waited on.
  The benchmark's throughput over TLS is four times what it was, as it is without TLS.
- Without fsync, a node writes a few appends on its own task rather than handing them to a
  blocking thread, whose handing over and back took three times as long as the write: the
  benchmark's latency, 66 µs at p50 and 105 µs at p99, is 56 µs and about 85 µs.
- A client's connection hands the node the frames it has read whole together, up to 256, not one
  at a time: a busy node's connections queued for it, and many clients went slower than a few.
  The benchmark's throughput run, 8 clients of 256 in flight, goes from 940,000 messages a second
  to 1,045,000; 64 clients of 256, from 555,000 to 1,100,000.
- A frame is encoded into room made for it, not a buffer grown from empty four or five times:
  the benchmark's throughput goes from 1,040,000 messages a second to 1,110,000.

### Breaking

- `NodeTls::admin_ca` is an `Option`. `NodeTls::new` and `NodeTls::admin_only` are as they were.

## 0.5.0 (2026-11-04)

### Added

- Capture and replay: `capture --admin <addr>` (`Admin::capture`) has that node put its latest
  snapshot and its log from there to its commit index in `<data>/captures/`, mostly hard links;
  `replay --capture <dir> [--to <n>]` (`capture::replay`) restores the snapshot into the service
  and applies the entries, printing every effect, to reproduce a bug from production or compare
  two versions on real traffic. An older node doesn't answer `Capture`.
- TLS on the admin listener only: `serve` without `--tls-peer-ca` (`NodeTls::admin_only`) puts it
  there, and leaves peers and clients on plain TCP. Each node's own, so it can go on one node at a
  time.

### Breaking

- `AdminError` has `CaptureFailed`.
- `NodeTls::peer_ca` is an `Option`: none for TLS on the admin listener only. `NodeTls::new` is as
  it was.

## 0.4.0 (2026-11-04)

Once every node runs 0.4.0, switch protocol 1 on with `activate --protocol 1` (see the egress ring,
under Fixed).

### Breaking

- `wire::Opened` and `wire::Reattach` have an `epoch`, `wire::RequestVote` and `wire::Vote` a
  `round`, `wire::NodeState` an `epoch_since`, and `wire::Status` the
  `protocol` and `service_version` active: code building them sets them. `ClusterStatus` has them
  too, and is `#[non_exhaustive]`.

### Changed

- `activate` without `--protocol` or `--service` leaves that version as it is, from the leader's
  `status`, which shows them now. Before, one left out was 0, refused as a step back once higher.
- A log is truncated on open at its first damaged record, wherever it is, and at a gap between
  segments, the records and segments after it dropped, and doubted: the node catches up from the
  others. Before, only damage with nothing whole after it was truncated, and any other refused to
  start, for the node to be wiped and replaced. Bit rot of synced records is now taken the same
  way, which doubt keeps safe however much is dropped.
- Connections over plain TCP are buffered, as TLS already was: each frame was a system call to
  write and two to read. Throughput under load (the benchmark's 8 × 256) about triples, from
  155,000 messages a second to 455,000 on an M4 Mac mini, and is no longer below TLS's.

### Fixed

- `egress_ring_entries`, the responses each session keeps, was each node's own setting, though
  the ring is replicated state: members with different values replayed different responses to a
  client after a failover. Protocol 1 (`node::PROTOCOL`) logs the leader's in each `Activated`
  entry, and every node keeps that many; until `activate --protocol 1`, each its own, as before.
  `activate` leaves a version it isn't given as it is.
- An operator's request retried after it was made, its answer lost or its leader gone, was
  refused: a member change, say, though the members showed it. A change the members already show,
  committed, is answered `MembersChanged` at the latest change's index, by any leader; a transfer
  to the node that leads, with it; a promotion, as it was. So `add-member` of a member already
  in, with the same addresses and role, or `remove-member` of one that isn't, succeeds now.
- A power cut mid-batch could leave a log that wouldn't open: the disk may keep a later page of a
  write and lose an earlier one, leaving whole records after a torn one, which was taken for bit
  rot; and unsynced, a segment's tail lost and the next one kept, a gap. Both are truncated now,
  as above.
- A client reattaching after a recovery could be given another client's session. A session's
  ID is the index it opened at, and a cluster promoted from a standby or restored from a backup
  logs on from its own last index, so it may open a session under an ID the old cluster had
  given one after they split. `Opened` says the cluster's epoch, a `Reattach` names it back, and
  the snapshot keeps the index the epoch began at (schema version 5): a reattach naming another
  epoch, to a session opened since, is refused (`CloseReason::NoSession`). A client naming none
  (an older one), or a cluster whose snapshot an older node wrote, is taken as before.
- A pre-vote granted in an earlier round counted in a later one, so one delayed past an election
  timeout could let a node cut off from the leader win a pre-vote, then depose it. `RequestVote`
  names its round and `Vote` echoes it (schema version 5); a vote from an older node, without
  one, counts as before.
- Connections idle after their hello were kept for ever, and as many as came, so they could use
  up a node's file descriptors. A client connection silent for `session_timeout` is closed (its
  session is gone by then), and each listener keeps at most so many at once: `MAX_SESSIONS`
  clients, 256 peers, 256 operators. Peer and operator connections aren't timed out for being
  idle, so keep strangers off them with `peer_token`, `admin_token` or TLS.

## 0.3.0 (2026-11-04)

### Breaking

- `driver::Config`, `node::Config`, `raft::Config` and `tls::NodeTls` are `#[non_exhaustive]`,
  so that a new setting is no longer a breaking change. Outside the crate they can't be built
  field by field, nor with `..`: build them with `driver::Config::new`, `node::Config::new` and
  `tls::NodeTls::new`, which are new but for `node::Config`'s, then set what differs.

### Added

- Backup and restore. A snapshot copied off a node is a backup; `driver::restore` (`restore
  --from <file>` with `serve`'s flags) makes a data directory of it for one node, which `serve`
  runs as the one member of a new cluster, of a new epoch, to grow with `add-member`.
- `run_with`: `run` with a closure that changes each node's configuration before it serves, for
  the settings that are the service's to choose. `serve --election-timeout <ms> --heartbeat <ms>`
  apply over it, for an operator's network; a heartbeat not under half the timeout is refused.
- `node::Config::snapshots_kept` (`serve --keep-snapshots <n>`): the newest snapshots each node
  keeps on disk, for copying off it or restoring from. 1 by default, as before.
- `Client::is_closed`: the session is over.

### Fixed

- A follower that crashed installing a leader's snapshot in place of its log was stuck: after
  the snapshot was durable but before the log was reset, it kept a log disagreeing with the
  snapshot and rejected the leader's appends for ever; partway through the reset, its log had a
  gap and it wouldn't start. A log that disagrees with the snapshot is now reset on restart, and
  a reset removes the old segments, newest first, before it starts the new one.
- A client never noticed a leader that went silent (powered off, its link cut), waiting on the
  socket until TCP gave up, by when its session had timed out. Three keepalives unanswered, it
  now tries the next member.
- A session's responses kept for a reattach (`egress_ring_entries`) grew without bound once over
  the limit, from a node that kept more or the setting lowered, until the snapshot was too big
  to read.
- A learner could be promoted as soon as it started, before it had a chance to hear its leader.
- An operator's request sent again after its connection dropped is answered on the new one; a
  snapshot or shutdown was never answered, and a member change was refused though it went on.
  `Admin` goes back to its address after a failure, not on to the leader it was redirected to.
- `NodeId` parses from 1: `serve --id 0` was a voter no peer would talk to.
- `add-member --wait`, `transfer-leadership --to` and `activate`'s flags without a value are
  refused, not taken as absent.
- `ClusterClient` stops once its session is closed: `recv` returns `None`, as it says.
- A leader that removed itself counted its own snapshot towards an operator's snapshot quorum.
- An append whose records' terms fell, or passed the leader's, panicked a follower: it's now
  ignored as malformed.
- Heartbeats to a peer that had stopped acknowledging carried up to a megabyte of records each,
  queued for it while it was gone, up to gigabytes. Past what it may have in flight, they carry
  none.
- A client stops reading while it's blocked writing no longer: a leader slow to read disconnected
  it once its responses backed up. `ClusterClient` writes on a task of its own.
- Redirects back and forth, between nodes that disagree on the leader mid-election, are paced
  rather than followed in a tight loop, by `ClusterClient` and `Admin`.
- Accepting a connection that fails (out of file descriptors, say) is retried after a pause, not
  in a loop that holds a core.
- The directories a node creates are synced into their parents, and a connection that closes
  before its session opens is forgotten; one that opens a second session leaves the first. A
  snapshot file's length is checked without overflowing.

## 0.2.0 (2026-11-04)

### Breaking

- `CloseReason` has a new value, `Diverged`: a `match` on it without a wildcard needs an arm for it.

### Fixed

- A client that reattached to a promoted standby missing some of the session was stuck. Lost
  messages it had let go of once applied, so it couldn't resend them, and the cluster dropped
  every later one as out of order; lost responses made the cluster reuse their `egressSeq`, and
  the client dropped every later one as seen. It now closes the session, with `Event::Closed`
  and `CloseReason::Diverged`, counting what the new cluster never applied in `unapplied`.
  `Opened` carries the session's last `egressSeq` for it (schema version 4): from an older node,
  only lost messages are caught.

### Docs

- Examples on `Service`, `Ctx` and `ClusterClient`.

## 0.1.1 (2026-11-03)

Documentation only: the READMEs, guide and architecture overview no longer link to the OMS, whose
repository is private. The code is as in 0.1.0.

## 0.1.0 (2026-11-03)

The first release.

### `turbofan-cluster`

A Raft-replicated state machine framework: a deterministic `Service`, run on every node over the
same log, survives node failures without losing or repeating a message.

- **Services:** sessions with credentials and principals, timers, proposals of the service's own,
  snapshots written off the apply path, and `Ctx::new` for testing a service without a cluster.
- **Clients:** `ClusterClient` keeps a session open across failovers, with messages applied and
  responses delivered exactly once and in order; `client::Client` is the same without tokio.
- **Running a cluster:** a service binary's command line (`run`), or `driver::serve`; membership
  changes, learners, leadership transfer, promotion of a standby, versioned rolling upgrades
  (`activate`), shutdown, status, and metrics through the `metrics` facade.
- **Security:** admin and peer tokens, and TLS on every connection with the `tls` feature.
- **The guide:** from a first service to running a cluster in production, as
  `turbofan_cluster::guide`.

### `turbofan-sbe`

SBE codecs generated from message schemas in a `build.rs`, the runtime they call, and a
schemaless API for reading and writing fields one at a time.
