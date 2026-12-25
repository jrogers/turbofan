# Performance

## Where the time goes

A message's path through the cluster:

1. The client sends it to the leader.
2. The leader appends it to its log, and sends it to the followers at once, while it writes it to
   its own disk.
3. Each follower writes it, and acknowledges.
4. Once a majority, the leader among them, has it durable, it's committed: the leader applies it
   to the service, and sends the response.

So the latency of a message is a round trip from client to leader, plus the slower of the
leader's write and a round trip to the nearest follower and its write, plus the service's time to
apply it. The leader's `turbofan_persist_latency_seconds`, `turbofan_commit_latency_seconds` and
`turbofan_apply_latency_seconds` split it (see [Operations][operations]).

Throughput comes from batching. While a write is under way, the node goes on taking messages, and
writes everything that arrived meanwhile in one batch, with one sync if it syncs at all: group
commit. The busier the cluster, the bigger the batches.

## What to tune

- **Network.** The commit waits for a round trip to a follower, so put the voters close together:
  the same region, ideally the same data centre over separate power. A standby elsewhere is a
  learner, which commits don't wait for.
- **The NIC's interrupt moderation.** A NIC holds back its interrupts to take more packets in each,
  which costs a message on its own its wait. On EC2 (the `ena` driver: adaptive on receive, 20 µs,
  and 64 µs on send) a query on its own took a fixed 130 µs on `c9gd`; without moderation, 72 µs,
  and a message 73 µs, against 75. Each packet then interrupts, which costs CPU: messages a second
  were 3% more (synced, 10%), queries 5% fewer. Where a request's latency matters, turn it off on
  each node, at every boot (a systemd unit, say), for the NIC the cluster's traffic goes out of:

  ```sh
  sudo ethtool -C ens5 adaptive-rx off rx-usecs 0 tx-usecs 0   # its name: ip route get <a peer>
  ```

  Measure it with your load. `scripts/aws-bench.sh` does this by default (`NIC_COALESCE_OFF=0` leaves it).
- **Interrupts, pinning and busy polling, on Linux.** With moderation off, two more settings on
  every node, together. Busy polling (`sysctl net.core.busy_poll=50 net.core.busy_read=50`, in
  µs) has a thread waiting on its sockets poll the NIC for a while before it sleeps, rather than
  wait for an interrupt: a message or a query on its own takes about 8 µs less, a tenth. On its own
  it costs a tenth of the queries a second, its polling taking CPU the node needed; with the NIC's
  interrupts on one CPU (`irqbalance` stopped, `0` written to each `/proc/irq/*/smp_affinity_list`)
  and the node on the others (`taskset -c 1-7` on 8 vCPUs), it costs none. On one cluster of
  `c9gd` (fe7346b, two rounds each): 75 µs to 67 µs p50 a message on its own, p99 89 µs to 79 µs;
  2.79 to 2.92 million messages a second, synced 2.75 to 2.85 million; queries 4.66 million to
  4.73 million. Pinning alone gives the throughput but not the latency. `scripts/aws-bench.sh`
  pins by default, and busy polls only if asked (`BUSY_POLL=50`).

  Busy polling does nothing for a spinning node (below): the kernel polls the NIC only for a thread
  that waits on its sockets, and a spinning one never does. On one cluster of `c9gd` (two rounds
  each), a message on its own took the same with it as without, synced or not.

  **But leave busy polling off for a node that syncs its log, as by default, and doesn't spin**
  (below): between one message at a time and full load, it holds some up for milliseconds. On one
  cluster of `c9gd` (13e1e5d, two rounds each, pinned), synced, at a steady rate:

  | messages a second | busy polling | p50 | p99 | p99.9 |
  |---|---|---:|---:|---:|
  | 100,000 | 50 µs | 196–197 µs | 1.20–1.46 ms | 3.36–3.42 ms |
  | 100,000 | off | 207–208 µs | 250–252 µs | 267 µs |
  | 500,000 | 50 µs | 227 µs | 1.73–1.88 ms | 3.57–3.75 ms |
  | 500,000 | off | 237–238 µs | 290–291 µs | 340–342 µs |

  Off, a message on its own took 4 µs more (147 µs to 151 µs p50), and full load was 1 to 2% less.
  Not pinned, busy polling did the same to p99.9, though not to p99.

  With `--no-fsync`, not spinning, it's a trade (a41531f, three rounds each, pinned): off, a message
  on its own took 95 µs p50, not 88 to 90, and one of a steady million a second 119 to 120 µs, not
  110 to 112; but p99.9 at that million was 0.34 to 0.38 ms, not 1.0 to 2.9. At 100,000 and 500,000 a
  second p99.9 was the same either way, and so was full load. Have it on if the load is light and
  every microsecond counts, off if the slowest messages of a heavy one do.
- **Spinning, on Linux.** By default the node and its connections are tasks on tokio's threads,
  and a message crosses from one to another four times on the leader and twice on a follower,
  each a wake-up of a thread that was asleep. With `serve --spin` (`driver::Config::spin`) the node runs on three threads of
  its own that never sleep: the node on one (`turbofan-node`), its peers' connections on another
  (`turbofan-peer`), its clients' and operators' on the third (`turbofan-client`), each polling
  its sockets and its queue rather than waiting on them. On one cluster of `c9gd`, with moderation
  off, pinned and busy polling (at `80da5bb`, two rounds each), a message on its own took
  69 µs to 53 µs p50, a query 66 µs to 51 µs, a synced message 128 µs to 109 µs, a message over
  TLS 71 µs to 55 µs, a fifth off each but the synced; messages and queries a second, TLS and
  fsync too, were 2 to 4% more. The disk still writes on a thread that waits, as it must, and
  a sync's share doesn't change.

  The cost is three cores, busy or not: a spinning node shows 300% CPU idle. Give it them: with
  the interrupts on CPU 0 and the node on the others, as above, at least four (three spinning,
  and the disk's thread). Each thread may be pinned to a core of its own, by its name
  (`ps -L -o tid,comm -p <pid>`, then `taskset -p -c <cpu> <tid>`), though on a machine that
  runs nothing else the kernel keeps them apart anyway. Don't spin on a machine shared with other
  work, nor several nodes on one machine's cores, nor on macOS, whose `kqueue` sleeps even when
  told not to wait: there it spins slowly, and gains nothing. Fewer threads cost throughput: the
  node and its connections on one, a fifth of the messages a second and two fifths of the TLS
  queries', the one thread full; the node on one and every connection on another, an eighth of
  the TLS messages', that thread encrypting both the leader's appends and its replies.
- **fsync.** By default every batch waits for the disk: on a local NVMe drive a little, on
  network storage a lot. The log is written over filler put ahead of it, 64 KiB at a time, so that
  a small batch's sync needn't wait for the filesystem to record that the file grew: on `c9gd`, on
  ext4, 128 bytes and their sync took 17 µs p50 like that, and 49 as a file grew; a synced message on its own
  took 84 µs p50 spinning, not 117, and on EBS 0.93 ms, not 2.7 (one cluster, three rounds each). (A filesystem that
  never writes in place, as ZFS and Btrfs don't, gains nothing.) With `--no-fsync`, a write is the page cache's, and the follower's copy
  is the redundancy (see [Running a cluster][running]). Choose with the benchmark on your
  hardware. A write that syncs, or a big one, is made on a thread of its own, the node going on
  meanwhile, so a write the disk holds up (Linux throttles writers when too much is waiting to be
  written back) doesn't hold up the node's heartbeats, and with them the cluster's leader. Without
  fsync, a batch of appends up to 4 KiB is written on the node's own task, quicker than waking a
  thread for it; the log is synced behind the writes, every 4 MiB, so little is ever waiting.
- **The service.** Every message is applied on every node, one at a time, on the node's one task.
  A slow callback holds up everything after it. Keep callbacks to the state change and the
  responses; work that can wait goes in a proposal of its own, and work outside the state machine
  goes in the gateway.
- **Snapshots.** `snapshot` must be quick, since the node waits for it to return; the writing
  happens on another thread. A clone of a big state is a pause: persistent data structures, which
  share most of their memory with the live state, avoid it.
- **Clients in flight.** One client with one message in flight measures latency, not throughput.
  A gateway sends without waiting for each response, up to `client::MAX_UNACKED`, and several
  gateways keep the leader's batches full. With many to send at once, `send_batch` hands them to
  the client's task in one call, written together, rather than one each (see [Clients][clients]).
- **TLS** costs encryption on every connection, including the followers'. The benchmark measures
  it too.
- **The allocator, on Linux.** A message's path allocates buffers of a few kilobytes and frees
  them soon after, which glibc's malloc does slowly: on Linux it costs a third to half of the
  throughput (half the queries'), against jemalloc on the same machine. Run the service on
  jemalloc or mimalloc, preloaded (`LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2`, from
  Debian and Ubuntu's `libjemalloc2`) or linked (`#[global_allocator]`). macOS's own is as quick.
- **Read leases.** A query waits for a round trip to a quorum, to confirm the leader still
  leads. With `serve --read-lease <ms>` (`node.raft.read_lease`) it doesn't, while a quorum has
  acked a heartbeat within the lease: it costs a margin of trust in the clocks (see
  [Services][services]). On one cluster of `c9gd`, tuned as above but not spinning (at
  `0b05c67`, two rounds each, a lease of 270 ms), a query on its own took 67 µs to 28 µs p50, p99
  about 100 µs to 50 µs; queries a second, 8 × 256, 4.7 million to 5.0 million. Messages were
  unchanged. On the Mac below, over loopback, a query on its own took 39 µs to 15 µs.
- **The build.** `lto = "fat"` and `codegen-units = 1` in the service's `[profile.release]` give
  10 to 18% more throughput, for a slower build; the profile is the service's own, not inherited
  from turbofan's.
- **Graviton.** Rust's default for 64-bit Arm Linux calls a function for every atomic operation,
  and for the log's checksum instruction, in case the CPU lacks them. Every Graviton since the
  second has both, so build for them, in the service's `.cargo/config.toml`:

  ```toml
  [target.aarch64-unknown-linux-gnu]
  rustflags = ["-C", "target-feature=+lse,+crc"]
  ```

  On `c9gd` that's 8 to 10% more messages a second over the network. It applies only to that
  target, so x86 and Mac builds are unchanged: x86 has both inline already. A binary built this
  way stops with an illegal instruction on the first Graviton (`a1`). A `RUSTFLAGS` variable, if
  set, replaces these.

## The benchmark

```sh
cargo bench -p turbofan --bench cluster
cargo bench -p turbofan --bench cluster --features tls
```

It runs three nodes on one machine, over real TCP and files, with and without fsync (and with
`--features tls`, over TLS too). For each, one client with one message in flight, for latency,
then several clients with many in flight, for throughput: messages per second, and latency from
p50 to the maximum. Then, without fsync, which they don't touch, queries the same two ways: they
cost a round trip to a quorum but no write, so they're the reads a service can make without the
log. A second table splits the messages' time between persisted, committed and applied.
`BENCH_SECS` sets how long each run measures (10 s by default), and
`BENCH_THROUGHPUT=<clients>x<in flight>` the throughput run's shape (`8x256` by default).

The throughput run always has its 2,048 messages in flight, so its latency is mostly their queue:
at 3 million a second, 2,048 of them take about 680 µs. For what a message waits at a load the cluster
keeps up with, `BENCH_RATES=100000,500000,1000000` adds a run at each of those messages a second,
sent on a schedule and timed from when each was due. A run whose msgs/s falls short of its rate is
past what the cluster takes. `BENCH_SNAPSHOT_EVERY=<entries>` sets how often the nodes snapshot
(`node.snapshot_every_entries`), the benchmark's own and `examples/echo.rs`'s.

First come the messages' two runs on the core alone, `in memory`: the cluster a service's tests
use (`turbofan::testing`), its nodes and clients on one thread, no sockets or files, its network
and writes taking none of its time, timed by the wall's clock. That's what openraft's benchmark
measures, and the gap to the runs over TCP is what the driver costs: the system calls, the
loopback and the tasks' wake-ups. The in-memory cluster hands its nodes each input on its own,
where the driver hands them a batch, so it's measured with the same clients sending batches, not
with many clients sending one each.

Three nodes on one machine share its disk and CPUs, and talk over loopback, so the numbers are
for comparing changes and configurations, not a promise for a real cluster: measure your own.
CI runs it on every push, and its summary has each run's table.

To measure a real cluster, run the benchmark's service as nodes of their own (`examples/echo.rs`,
with `serve`'s usual flags), and the benchmark on another machine, driving them:

```sh
cargo build --release -p turbofan --example echo   # then, on each node's machine:
target/release/examples/echo serve --id 1 --data ./n1 --peers ... --clients ... --admin ... [--no-fsync]
# and on the clients' machine:
BENCH_CLUSTER=10.0.0.1:7101,10.0.0.2:7101,10.0.0.3:7101 cargo bench -p turbofan --bench cluster
```

`BENCH_FSYNC=0` says the nodes run with `--no-fsync`, and `BENCH_TLS_CA=<pem>` that they're over
TLS, signed by that CA. It runs only what the nodes are configured for, and not the second table,
which comes from the nodes' own metrics.

## Results

### On Linux servers

Three nodes on machines of their own, and the benchmark driving them from a fourth
(`BENCH_CLUSTER`), on three AWS types of 8 vCPUs with local NVMe instance storage, one cluster
placement group in us-east-1, Ubuntu 24.04, Rust 1.100.1, at commit `a03b0c1` (after 0.14.3), December
2026: fat LTO, nodes and clients on jemalloc (see the allocator, above), `c9gd` built for its CPU
(see Graviton, above), the NICs' interrupt moderation off, their interrupts on CPU 0 and the rest
pinned, busy polling (see above; not advised since for nodes like these, that don't spin), with
`scripts/aws-bench.sh` (`BUSY_POLL=50`, then its default). Each
figure is the median of three runs of 10 s, each on instances of its own. The nodes' logs on the
instance storage, except the EBS row, on the root volume (gp3).

| run, nodes apart | `c6id`, Xeon Ice Lake | `c8id`, Xeon Granite Rapids | `c9gd`, Graviton5 |
|---|---:|---:|---:|
| latency, 1 × 1 (p50) | 193 µs | 240 µs | 84 µs |
| throughput, 8 × 256 | 1,603,666 | 1,892,591 | 2,986,603 |
| query throughput | 2,785,756 | 3,215,356 | 4,710,190 |
| latency, fsync (p50) | 332 µs | 419 µs | 140 µs |
| throughput, fsync | 1,517,143 | 1,777,559 | 2,703,773 |
| throughput, TLS | 1,498,764 | 1,856,928 | 2,907,646 |
| throughput, TLS, fsync | 1,440,639 | 1,737,857 | 2,734,061 |
| throughput, fsync, EBS | 263,570 | 225,826 | 285,760 |

On AWS c9gd.2xlarge (Graviton5): every run, nodes apart, each figure the median of three, the same
runs as the first table's. The site's landing page shows these.

| run | clients × in flight | msgs/s | p50 | p99 | p99.9 |
|---|---|---:|---:|---:|---:|
| latency | 1 × 1 | 11,740 | 84 µs | 93 µs | 99 µs |
| throughput | 8 × 256 | 2,986,603 | 649 µs | 1.73 ms | 2.17 ms |
| query latency | 1 × 1 | 12,224 | 81 µs | 90 µs | 95 µs |
| query throughput | 8 × 256 | 4,710,190 | 426 µs | 665 µs | 795 µs |
| latency, fsync | 1 × 1 | 7,072 | 140 µs | 159 µs | 166 µs |
| throughput, fsync | 8 × 256 | 2,703,773 | 729 µs | 1.77 ms | 2.02 ms |
| latency, TLS | 1 × 1 | 11,873 | 83 µs | 92 µs | 98 µs |
| throughput, TLS | 8 × 256 | 2,907,646 | 667 µs | 1.75 ms | 2.24 ms |
| query latency, TLS | 1 × 1 | 12,185 | 81 µs | 93 µs | 99 µs |
| query throughput, TLS | 8 × 256 | 4,631,478 | 434 µs | 674 µs | 804 µs |
| latency, TLS, fsync | 1 × 1 | 6,956 | 142 µs | 161 µs | 168 µs |
| throughput, TLS, fsync | 8 × 256 | 2,734,061 | 705 µs | 1.81 ms | 2.11 ms |

With moderation on, and neither pinned nor busy polling (at `c4d1f5f`, three runs), a query on its
own took 130 µs (7,658 a second in each) and queries a second were 4,415,206; messages 2,717,578,
synced 2,502,024.

Throughput, messages and queries a second, varies by a few per cent from one run to the next. A
message on its own doesn't: it's a round trip over the network, client to leader and leader to
follower, and that depends on where the placement group lands. On `c9gd` its p50 was 74 to 85 µs
in the three runs, three zones (at `07ea8ba`, in three placements, 83 µs, 130 µs and 261 µs); on
`c8id`, 240 µs at the median, with a long tail (p99 740 µs). The Mac's 54 µs (below)
is over loopback.

A sync on the instances' NVMe drives takes about a tenth of a millisecond, where the Mac's
`F_FULLFSYNC` took milliseconds: fsync costs a tenth of the throughput or less, where on the Mac
it cost nine tenths. On `c9gd` it adds 56 µs to a message on its own, 140 µs against 84: the
leader's sync overlaps its round trip to a follower, but the follower's own sync is in it. On EBS,
network storage, a sync is a round trip of its own, some milliseconds: throughput with fsync falls
to a tenth, group commit still filling each sync. TLS costs a few per cent: its key exchange, now
post-quantum (see [Running a cluster][running]), is once a connection, and the connections last.

The same benchmark in one process on the clients' machine, the three nodes and the clients sharing
its 8 vCPUs, as on the Mac (12 cores, and at 0.15.3, below):

| run, one machine | `c6id` | `c8id` | `c9gd` | Mac mini, M4 Pro |
|---|---:|---:|---:|---:|
| throughput, in memory | 199,884 | 299,622 | 352,665 | 545,792 |
| latency, 1 × 1 (p50) | 53 µs | 49 µs | 30 µs | 54 µs |
| throughput, 8 × 256 | 768,697 | 1,178,951 | 1,491,758 | 1,080,746 |
| query throughput | 1,915,057 | 2,440,297 | 3,510,160 | 3,034,314 |
| latency, fsync (p50) | 197 µs | 204 µs | 84 µs | 7.99 ms |

The core alone, `in memory`, on one thread, follows each CPU's speed on one core: the newest Xeon
does five sixths of Graviton5's, Ice Lake over half. Over TCP Graviton5 passes the Mac,
Linux's loopback and wake-ups being cheaper than macOS's. With the clients on a machine of their
own, every type's nodes go faster: Granite Rapids' three fifths again, Ice Lake's and Graviton5's twice as
fast. Sharing
one machine's CPUs, the nodes take smaller batches at a cost (see `MAX_BATCH_INPUTS` in
`driver.rs`): at `c4d1f5f`, `c9gd` did a few per cent fewer messages a second on one machine than
at `07ea8ba`, and nearly twice as many apart.

On glibc's malloc and without LTO (`c6id`, at `ee40689`), the cluster did 699,316 messages a second
nodes apart, and 1,024,529 queries: the allocator and the build are half again the throughput, and
twice the queries'.

### On a Mac

On an Apple M4 Pro Mac mini: 12 cores, 24 GB, its internal SSD, macOS 27.3.1, Rust 1.101.0, at
commit `baf0991` (0.15.3), December 2026. Each figure is the median of three runs of 10 s,
`--features tls`.

| run | clients × in flight | msgs/s | p50 | p99 | p99.9 |
|---|---|---:|---:|---:|---:|
| latency, in memory | 1 × 1 | 465,388 | 2 µs | 2 µs | 5 µs |
| throughput, in memory | 8 × 256 | 545,792 | 3.59 ms | 6.60 ms | 6.70 ms |
| latency | 1 × 1 | 17,825 | 54 µs | 89 µs | 150 µs |
| throughput | 8 × 256 | 1,080,746 | 1.26 ms | 5.10 ms | 8.33 ms |
| query latency | 1 × 1 | 22,304 | 44 µs | 66 µs | 121 µs |
| query throughput | 8 × 256 | 3,034,314 | 660 µs | 1.05 ms | 1.24 ms |
| latency, fsync | 1 × 1 | 130 | 7.99 ms | 9.43 ms | 14.01 ms |
| throughput, fsync | 8 × 256 | 131,452 | 15.06 ms | 23.58 ms | 31.03 ms |
| latency, TLS | 1 × 1 | 16,565 | 59 µs | 93 µs | 157 µs |
| throughput, TLS | 8 × 256 | 1,089,431 | 1.26 ms | 5.35 ms | 8.30 ms |
| query latency, TLS | 1 × 1 | 22,625 | 43 µs | 68 µs | 128 µs |
| query throughput, TLS | 8 × 256 | 2,942,846 | 682 µs | 1.06 ms | 1.24 ms |
| latency, TLS, fsync | 1 × 1 | 128 | 7.99 ms | 10.81 ms | 14.53 ms |
| throughput, TLS, fsync | 8 × 256 | 129,852 | 15.44 ms | 24.03 ms | 30.63 ms |

Without fsync, a message is committed in tens of microseconds, and no one task is busy: the
throughput run is bound by its own window, 2,048 messages in flight over a round trip of about a
millisecond. More in flight goes faster (at `cf027a9`): 1,375,000 a second with 8 clients of 1,024
(`BENCH_THROUGHPUT=8x1024`), and 1,145,000 with 64 of 256. TLS costs little, its connections
buffered as plain TCP's are. With fsync, the disk is what limits it: on macOS a sync is
`F_FULLFSYNC`, which empties the drive's own cache, some milliseconds each, and its runs vary
the most from one to the next. Nodes on one drive share those flushes (after 0.12.1): each log
`fsync`s its own file, then waits for one flush started after that, rather than each flushing in
turn. Group commit is why throughput with fsync is still over 100,000 a
second: each sync covers every message that arrived during the one before. A Linux server's NVMe
drive syncs much faster (above); measure yours.

Snapshots take a third of the throughput without fsync. Each node snapshots every 100,000 entries,
about ten times a second here, and syncs it whatever `log_fsync` says: on macOS an `F_FULLFSYNC`,
during which a plain write to any other file on the drive waits, up to tens of milliseconds. With
snapshots off (at `a03b0c1`), 1.68 million a second at 8 × 256, p50 700 µs; its snapshots unsynced,
1.63 million ([#52][52]). Since `cfbe53b` the nodes snapshot in turn, not at the same entry, so that
one's disk, busy with its snapshot, isn't every one's. On one drive, as here, that's three flushes a
round stalling every node's writes rather than one: 9% of the throughput (1.18 million a second
before), p50 up from 1.0 ms to 1.2 ms, p99 down from 8.3 ms to 5.9 ms. Nodes on drives of their own
wait only for their own.

A query skips the write, so one on its own takes four fifths of a message's time, and with many in
flight they go more than twice as fast as messages: 3.0 million a second.

The core alone, the `in memory` runs: 465,388 messages a second one at a time, a commit through
all three nodes in 2 µs at p50, and 545,792 a second at 8 × 256, on its one thread (openraft's
benchmark, on a Mac: 33,000 one at a time, 3.5 million with 4,096 clients on several). So without
fsync, nearly all of a message's 54 µs on its own over TCP is the driver's and the loopback's,
not the core's. Here the throughput run in memory did 543,000 to 563,000 a
second, at p99 6.5 to 6.6 ms. At `a03b0c1` it settled in one of a few states, which its p99 showed:
about 480,000 a second at p99 10.3 ms, 520,000 at 8.5 ms, or 550,000 at 7.5 ms, the same
binary in any of them from one run to the next; the compiler moved it less (Rust 1.100.1 a few per
cent faster than 1.98.1, their runs alternated).

[52]: https://github.com/jrogers/turbofan/issues/52
[clients]: clients.md
[operations]: operations.md
[running]: running.md
[services]: services.md#queries
