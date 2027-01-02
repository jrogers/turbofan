# Operations

A running cluster needs little: it elects its own leaders, snapshots on its own, and catches
restarted nodes up. This chapter covers what an operator does: looking at it, restarting nodes
one at a time, stopping it, and watching it. The commands go to any member's admin listener, as
in [Members][membership], with `TURBOFAN_ADMIN_TOKEN` set.

## Status

```sh
$ my-service status --admin 10.0.0.1:7201
leader 2, last index 1830412, commit index 1830412
protocol 1, service version 0
member 1 voter: matched 1830412, 0 behind
member 2 voter: matched 1830412, 0 behind
member 3 voter: matched 1830398, 14 behind
member 4 learner: matched 1790002, 40410 behind
```

It's the cluster as its leader knows it: the end of the leader's log, its commit index, the versions
active (see [Upgrades][upgrades]), and how far each member has the log. Without a leader there's no
answer: `inspect --data <dir>` says what a stopped node has on its disk (see [Members][membership]). Use it to tell that a node has caught up before relying on it: after
a restart, before restarting the next, before making a learner a voter.

## Snapshots

Each node snapshots on its own every `snapshot_every_entries` entries, not all at the same one. `snapshot` asks every node
for one now, at the same index, and answers once a quorum has it durable:

```sh
$ my-service snapshot --admin 10.0.0.1:7201
snapshot taken at index 1830413
```

A snapshot is what a restarting node loads, so a fresh one makes restarts quicker. It's also
where to look for the service's state at a known index: the latest is in each node's
`snapshots/` directory, and `serve --keep-snapshots <n>` keeps the newest `n` there, not just one.

## Backup and restore

A snapshot is a backup: one file of the whole state (the service's, its sessions and timers, the
members), checked against a checksum, and written whole or not at all. To take one, ask for it,
then copy the newest snapshot in any node's `snapshots/` directory off the machine, with whatever
you copy files with:

```sh
$ my-service snapshot --admin 10.0.0.1:7201
snapshot taken at index 1830413
$ ssh 10.0.0.1 'ls /var/lib/my-service/snapshots/*.snapshot | tail -1'
/var/lib/my-service/snapshots/00000000000001830413.snapshot
$ scp 10.0.0.1:/var/lib/my-service/snapshots/00000000000001830413.snapshot backups/
```

Copy the newest rather than the one named by the index: a node snapshots on its own too, and
then deletes the older one, unless `--keep-snapshots` keeps it. `snapshot` answers once a
quorum has it, so a node not among them may take a moment more: the index is in the file's name,
so wait until the newest's is the one you asked for or later. Any whole snapshot is a backup, just
an older one. Run this on a schedule; what's applied after the last backup is what a restore loses.
For a loss measured in milliseconds, keep a standby instead (see [Members][membership]).

With the cluster lost, `restore` makes a data directory from a backup, for one node, with
`serve`'s flags; `serve` then runs it, as the one member of a new cluster:

```sh
my-service restore --from backups/00000000000001830413.snapshot --id 1 --data /var/lib/my-service \
    --peers 1=10.0.0.1:7001 --clients 1=10.0.0.1:7101 --admin 1=10.0.0.1:7201
my-service serve --id 1 --data /var/lib/my-service \
    --peers 1=10.0.0.1:7001 --clients 1=10.0.0.1:7101 --admin 1=10.0.0.1:7201
```

It refuses a data directory that isn't empty. The new cluster has the snapshot's state, and a new
epoch, as a promoted standby does: the old cluster's nodes, if any come back, can't talk to it.
Grow it with `add-member`, each new node with an empty data directory. Sessions are in the
snapshot, so clients reattach; one that saw messages or responses from after it closes its
session (`CloseReason::Diverged`, see [Clients][clients]), to open another and ask the service
what it has.

## Capture and replay

Every node applies the same entries, in the same order, at the times logged in them, so the log
from a snapshot on replays offline to the same state and the same effects: to reproduce a bug
from production in a debugger, check a new version of the service against real traffic, or audit
what happened. `capture` has a node put its latest snapshot and its log after it, to its commit
index, in a directory of its data directory; any member answers, a learner too, of what it has.
Copy it off, then delete it on the node: its files are mostly hard links to the node's, so it
costs little until the node compacts its log, then holds what that would have freed.

```sh
$ my-service capture --admin 10.0.0.2:7201
captured the snapshot of 1830413 and the log to 1912870 in /var/lib/my-service/captures/1830413-1912870: copy it off the node
$ scp -r 10.0.0.2:/var/lib/my-service/captures/1830413-1912870 captures/
$ ssh 10.0.0.2 rm -r /var/lib/my-service/captures/1830413-1912870
```

`replay` restores a capture's snapshot into the binary's service and applies the entries, to
`--to <index>` or all of them, printing every effect the service makes, a line each: `<index>
send <session> <payload in hex>`, and likewise `schedule`, `cancel`, `close` and `propose`. Replay
with the version that ran, and with the new one, and compare:

```sh
my-service-old replay --capture captures/1830413-1912870 > old.txt
my-service replay --capture captures/1830413-1912870 > new.txt
diff old.txt new.txt
```

In a test, or under a debugger, `turbofan::capture::replay` does the same with a closure
for the effects, and returns the service, to look at its state. A capture starts at the node's
latest snapshot: to replay from further back, keep more (`serve --keep-snapshots`) and capture
before the next one. A newer version of the service must still read the old one's snapshots,
which a rolling upgrade asks of it anyway (see [Upgrades][upgrades]).

## Rolling restarts

To restart every node (for a new binary, a configuration change, or a new certificate), restart
them one at a time, so a majority is always up:

1. Restart a follower. Wait until `status` shows it caught up.
2. Repeat for each follower.
3. Hand the leadership over, then restart the old leader:

   ```sh
   my-service transfer-leadership --admin 10.0.0.1:7201 --to 3
   ```

   Without `--to`, it goes to the member most caught up. The leader sends the target the rest of
   its log, then tells it to stand for election at once, so the cluster is without a leader for
   a round trip rather than an election timeout. A leader stopped by SIGTERM (or Ctrl-C) does
   this itself, to the member most caught up, before it exits, so `kill` or a process manager's
   stop is enough. Only a leader killed outright (SIGKILL, a lost machine) costs an election
   timeout (300 ms to 600 ms by default) with no leader.

Clients carry on throughout: a `ClusterClient` follows the leader and resends what wasn't
applied. A release that changes what the service does, or what the nodes send each other, takes
an extra step: see [Upgrades][upgrades].

## Shutting down

```sh
$ my-service shutdown --admin 10.0.0.1:7201
snapshot taken at index 1830502: the members are stopping
```

Every member snapshots at the same index, then stops, and `serve` returns. A restart loads the
snapshot rather than replaying the log. Start the nodes again with the same command line: their
data directories say who the members are.

The shutdown doesn't wait for a member the leader hasn't heard from within an election timeout:
one that's down, cut off, or still starting. Such a member isn't told to stop, and runs on with
no leader to follow: stop it yourself. Started again with the others, it catches up from them.

## Metrics

A node reports through the [`metrics`](https://docs.rs/metrics) facade. Install a recorder in the
service's binary before `run` (a Prometheus exporter, say) to collect them; without one, or with one
built on another version of `metrics` than 0.25, they go nowhere. The main ones:

| Name | |
|---|---|
| `turbofan_role{role}` | 1 for this node's role (`leader`, `follower`, ...), 0 for the others. |
| `turbofan_leader`, `turbofan_term` | The leader's ID, 0 if none is known; the current term. |
| `turbofan_commit_index`, `turbofan_applied_index`, `turbofan_last_index` | How far the node has the log. |
| `turbofan_follower_lag_entries{peer}` | On the leader, how far behind each member is. |
| `turbofan_snapshot_age_seconds` | Since the node's latest snapshot. |
| `turbofan_sessions` | Client sessions open. |
| `turbofan_in_doubt` | 1 while the node doubts its log (see [Members][membership]). |
| `turbofan_plain_connections{listener}` | With `--tls-plain`, the connections taken on plain TCP beside TLS, on the `peer` or `client` listener (see [Running a cluster][running]). |
| `turbofan_persist_latency_seconds`, `turbofan_commit_latency_seconds`, `turbofan_apply_latency_seconds` | On the leader, how long its entries take to be durable on its own disk, committed, and applied and answered. |

The `turbofan::metrics` module's docs list them all. Worth an alert:

- **No leader**, or the leader changing often: `turbofan_leader` 0, or `turbofan_term` climbing.
  A node that can't reach the others stands for election over and over.
- **A follower falling behind**: `turbofan_follower_lag_entries` growing. A slow disk or network,
  or a node about to need a snapshot. Watch a standby learner's especially: it's what a
  promotion would lose.
- **A node in doubt**, for longer than it takes to catch up.
- **No snapshot for a long time**, on a busy cluster: the log is growing, and restarts slowing.
- **Latency**, from the histograms: commit latency is the cluster's, apply latency adds the
  service's.

Every node reports the same applied state, from when it started; scrape them all, and read the
leader's for the latencies.

## Who leads, in the node's process

A binary that runs more than the node (a health check, an endpoint that says where the leader is)
can watch the node's role, its leader and its term as they change, without a recorder or a request
to the cluster. Take the watch from the configuration before the node starts:

```rust
# use turbofan::driver::Config;
# async fn start(config: Config) {
let mut leadership = config.leadership();
tokio::spawn(async move {
    while leadership.changed().await.is_ok() {
        let now = *leadership.borrow_and_update();
        println!("term {}: {:?}, led by {:?}", now.term, now.role, now.leader);
    }
});
# }
```

With `run_with`, take it in `configure`, and read it with `borrow` from a thread of your own: the
node's runtime hasn't started yet. Once the node has stopped, it's a follower with no leader.

- **A new term is a change**, though the same node leads: it lost leadership and won it back, which
  the watch, having the latest only, may not have shown. Work that lasts as long as a node leads
  starts again with each term.
- **It's the node's own view, and may be out of date.** A leader cut off from the others says it
  leads until it stands down, an election timeout later, when they may have elected another. To make
  sure only one node does something, have the service grant a lease, as `examples/lock.rs` does.
- **Keep it out of the service**, whose state must be the same on every node.

## Faults

A node carries on through what goes wrong on the network, and says nothing of it. Those an
operator may need to fix, it hands to `Config::on_fault` (in `run_with`'s `configure`, for a
binary built on `run`): a listener that can't accept (out of file descriptors, say), TLS files
that don't load, a log in doubt as the node starts (see [Members][membership]), a peer it can't dial, and a connection to its peer listener refused (the wrong
token, another cluster, a certificate that doesn't name its node), failing its handshake, or
sending something malformed: a misconfigured node, or one of a version this one can't read. And
the elections it takes part in: it stands, having heard nothing from its leader (or been handed
leadership), wins, or, leading, stands down, having lost touch with a majority. Elections that
come often say the network, a disk or a pause (garbage collection, a starved VM) is holding
heartbeats up past the election timeout.

```rust
fn configure(config: &mut turbofan::driver::Config) {
    config.on_fault = turbofan::driver::OnFault::new(|fault| eprintln!("turbofan: {fault}"));
}
```

Faults alike (of a kind, from one address) are reported once a minute at most, elections each: a peer that's down
is dialled every second. It's called on the connection's task, so it mustn't block. A client's or
operator's connection that fails or is refused isn't a fault: a refused one is told why. Nor is
what stops the node: `serve` returns it.

[clients]: clients.md
[membership]: membership.md
[running]: running.md
[upgrades]: upgrades.md
