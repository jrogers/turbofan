# Members

The members of a cluster change while it runs, one change at a time, through the log: adding a
node, removing one, or switching one between voter and learner. A cluster has at most
`MAX_MEMBERS` (7).

The commands here, and in [Operations][operations], are the service binary's own (`run` gives it
them), sent to any member's admin listener and passed on to the leader. Set
`TURBOFAN_ADMIN_TOKEN` for them as for the nodes, and over TLS give each `--tls-ca`, `--tls-cert`
and `--tls-key`. `Admin` is the same in code.

## Voters and learners

A **voter** votes in elections, may lead, and counts toward the majority that commits an entry.
A **learner** takes the log and snapshots, and applies them, but never votes or stands, and the
cluster's commits don't wait for it. A learner is a copy of the state that costs the cluster
nothing: a standby in another region, or a node catching up before it becomes a voter. It doesn't
answer clients' queries: only the leader does.

Three voters keep going with one down; five, with two. An even number buys nothing: four voters
need three for a majority, and so survive only one failure, as three do.

## Adding a node

Start the new node with `--join`. Its lists are then just where to find the cluster: its own
addresses, and at least one member's. Then ask the cluster to add it:

```sh
my-service serve --id 4 --data /var/lib/my-service --join \
    --peers   1=10.0.0.1:7001,4=10.0.0.4:7001 \
    --clients 1=10.0.0.1:7101,4=10.0.0.4:7101 \
    --admin   1=10.0.0.1:7201,4=10.0.0.4:7201
my-service add-member --admin 10.0.0.1:7201 --member 4=10.0.0.4:7001,10.0.0.4:7101,10.0.0.4:7201
```

`--member` gives its ID, then its peer, client and admin addresses. The leader sends it the log,
or its snapshot if it's far behind, and adds it once it has caught up, so the change never leaves
the cluster waiting on a voter that has nothing. `add-member` returns once the change is
committed, and waits up to two minutes for that. A voter that hasn't caught up within 100
election timeouts (30 s by default) isn't added: for a big state over a slow link, add it as a
learner, which nothing waits for, then make it a voter with `set-role` once it's caught up.

`add-member --learner` adds it as a learner instead. Nothing waits for a learner to catch up, so
`add-member` returns at once; `--wait <entries>` waits until it's within that many entries of the
leader's log, printing how far behind it is meanwhile.

## Removing a node

```sh
my-service remove-member --admin 10.0.0.1:7201 --id 4
```

Stop the node once that's answered. Removing the leader works: it steps down once the change
commits, and the others elect a new one. The last voter can't be removed.

## Changing a role

`set-role --id <n> --voter` makes a learner a voter, and `--learner` makes a voter a learner, in
place, without shipping it the log again. A learner made a voter catches up first, as a new
member does, but check `status` (see [Operations][operations]) that it's close before you count
on it.

## Replacing a node

A node whose disk is lost, or that finds damage as it runs (reading back a record or a snapshot
for a follower), is replaced, not repaired:
remove it, then add a new one with an empty data directory. In a three-node cluster, that leaves
two voters for a while, and no room for another failure: add first, then remove, if the cluster
has room for one more member.

A node also refuses to start if some of what it had is gone: its `meta` file is missing or damaged,
so it may have voted and not know it, or its log starts after entries that no snapshot holds. Replace
it too: don't delete or copy in files to get it to start.

## A log in doubt

A node that finds a damaged record in its log as it starts drops it, and everything after it:
it's a write that power cut off partway, never acknowledged. (A batch is one write, and the disk
may keep a later page of it and lose an earlier, so whole records can follow the damage; and
unsynced, a segment may lose its tail and the next one keep its records.) But bit rot looks the
same, and what's dropped may have been acknowledged. So, unless it can tell
the write was cut off (a synced log is written over filler, and some of it is left), the node doubts its log, durably (a
`doubt` file in its `log/` directory), and its votes say so, until a leader has caught it up. While any voter
doubts, an election needs a vote more than a majority for each voter in doubt, so that the voters
still include one that holds whatever was committed. The `turbofan_in_doubt` metric is 1 while a
node doubts.

Usually that passes unnoticed. But the votes needed may be more than there are voters, and then
there's no leader at all: with one in doubt of one or two voters, two of three or four, three of five
or six, or four of seven, as a power cut may leave them. (Every voter's votes wouldn't be enough: what
the nodes dropped may have added a voter, now the only one to hold what was committed since.) And in
a three-node cluster with one disk dead and another node in doubt, there's no leader, so the dead one
can't be removed. If you know a node in doubt only lost power, delete its `doubt` file, and restart
it. If you don't know, the next section says how to choose.

## No leader, with logs in doubt

With no leader, `status` has no one to answer it: look at each node instead. `turbofan_in_doubt` and
`turbofan_last_index` say which nodes doubt, and where their logs end now. `turbofan_commit_index`
doesn't help: a restarted node's is its snapshot's until a leader tells it more. Then:

1. Stop every node, and whatever restarts them, and copy each data directory somewhere safe. A node
   drops the damage as it starts, so one not yet restarted still has it: copy that one first.
2. Ask each what it has. `inspect` reads a stopped node's data directory, or a copy of it, and
   changes nothing:

   ```sh
   $ my-service inspect --data /var/lib/my-service
   term 7, voted for node 2
   snapshot: to entry 1830000 of term 6
   log: entry 1820001 of term 6 to entry 1830398 of term 7
   last entry: 1830398 of term 7
   member 1 voter: 10.0.0.1:7001
   member 2 voter: 10.0.0.2:7001
   member 3 voter: 10.0.0.3:7001
   in doubt: kept to entry 1830398 of term 7, dropped 4210 bytes from byte 918204 of segment 1820001, with whole entries up to 1830412
   ```

   `in doubt` is what the node dropped, a line each time, and is kept until the doubt ends.
   `damaged` is what it would drop if started. `whole entries up to` is how far the log went at
   least: here, 14 entries past what's left.
3. Compare the `last entry` of each: the higher term is further, and of one term, the higher index.
   If another node's log reaches as far as every dropped tail did, what was dropped is likely still
   there. If none does, entries in the tails may have been committed, and be lost. The highest
   `turbofan_commit_index` any node reported before the failure is a floor: a cluster that goes on
   from a log that ends before it has lost committed entries for certain.
4. Delete `log/doubt` on one node, of those in doubt the one whose log is furthest, then start them
   all. If they still elect no leader, stop them and do the same for the next furthest. One at a time,
   because each doubt left still guards against electing a node that lacks what was committed.
   A node whose log is `damaged` but not yet in doubt has no such file until it has started once.
5. Once there's a leader, the others catch up from it and their doubts end by themselves. Replace any
   node whose disk you don't trust.

Deleting `doubt` overrides what keeps committed entries safe: nothing tells a client that one it was
answered for is gone. If too little is left, [restore a backup][operations], or promote a standby.

## A standby that takes over

A learner in another region is a standby for the whole cluster: it has the state, and the
cluster's commits never wait for it. If the main cluster is lost, `promote` makes it the one
member of a new cluster, from its log as far as it knew it committed:

```sh
my-service promote --admin <the learner's admin address>
```

It's refused while the learner hears from a leader. But from another region a dead cluster and a
cut link look alike, and two clusters taking the same clients' orders would fill them twice, so
promotion is never automatic: fence the old cluster first (stop it, or cut it off from its
clients), then promote.

The new cluster has a new epoch, which every hello carries: the old cluster's nodes, if they come
back, can't talk to it. It grows with `add-member` as any cluster does. Sessions are replicated,
so clients reattach to it and resend what it hasn't applied. What the old cluster committed past
what the learner knew committed is lost: the learner drops any of its log past its commit index,
which the old cluster may not have committed, or may have committed other entries in place of.
Count it from the old leader's commit index and the learner's, from `status` before the loss,
or the metrics. A client whose messages or responses were among it closes its session,
`CloseReason::Diverged` (see [Clients][clients]), to open another and ask the service what it
has: judged by what its session had as the new cluster began, so a response the new cluster
sends since, before the client reattaches, doesn't make up for one it lost. Keep the learner
close: watch its lag.

[clients]: clients.md
[operations]: operations.md
