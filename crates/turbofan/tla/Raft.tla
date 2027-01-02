-------------------------------- MODULE Raft --------------------------------
(***************************************************************************)
(* Turbofan's Raft (`crates/turbofan/src/raft/`), for TLC to check every    *)
(* interleaving of a small cluster: the rules textbook Raft lacks, which    *)
(* the simulation only samples.                                             *)
(*                                                                          *)
(* Doubt (`election.rs`): a node whose log lost a torn tail on restart      *)
(* doubts until it appends an entry of a term after the one it restarted    *)
(* in; its votes say so, and an election needs a vote more than a majority  *)
(* for each voter in doubt, the candidate's own included, even if that's    *)
(* more than there are voters, and no one can win.                          *)
(*                                                                          *)
(* Members (`membership.rs`): single-server changes through the log, each   *)
(* taking effect as it's appended and undone if it's truncated; learners,   *)
(* whose votes and acks don't count; a change only once the leader has      *)
(* committed an entry of its term and the last change; a node standing      *)
(* even when it isn't among the members it knows, but not when it knows     *)
(* none, nor as a learner, unless a change it hasn't seen committed made it *)
(* one; a leader that removed itself leading until that's committed.        *)
(*                                                                          *)
(* Pre-vote, check-quorum and leadership transfer only hold elections back: *)
(* a node may start one here whenever it may stand at all, which allows     *)
(* every election they do and more, so what's safe here is safe with them.  *)
(* Likewise a leader may step down at any time. Messages are a set: one     *)
(* delivered is taken out, or left for another delivery, and any may be     *)
(* dropped; so each may be delivered any number of times, in any order, or  *)
(* never.                                                                   *)
(*                                                                          *)
(* A node's log is durable when it acks, as by default (it's synced once a  *)
(* batch). A crash keeps it, or tears a suffix off it and leaves the node   *)
(* in doubt: only while every committed entry is still held by some node    *)
(* (else no rule could bring it back, and the doubt rule promises nothing). *)
(*                                                                          *)
(* Writes (`pipeline.rs`), when `MaxLost` allows a crash to lose one: a     *)
(* node sends nothing till all it wrote before is durable, so what a crash  *)
(* loses no one heard of, and the input behind it is as if it never came;   *)
(* but for a leader's appends, which go at once. So a leader may lose its   *)
(* latest entries, which others hold by then, and doubts nothing for it: it *)
(* counts itself towards a commit only once they're durable (`unsynced`).   *)
(* And a follower may have written part of what an append has it write.     *)
(*                                                                          *)
(* Reads (`reads.rs`), when `Reads` allows them: a read waits at a leader   *)
(* for a quorum of voters to echo a round started after it came in, and an  *)
(* entry of the leader's term to commit, then is answered at its commit     *)
(* index. A lease answers at once: a voter that hears a leader refuses any  *)
(* candidate it wasn't handed over to (stickiness), and the lease a round   *)
(* earns ends before any of the voters that acked it stops refusing. Time   *)
(* is left out, and that order stands for the clocks: a voter forgets the   *)
(* leaders it heard (`Expire`) only once no lease rests on it, which is     *)
(* what `reads.rs` asks of the clocks' rates. A transfer gives the lease up *)
(* for the term, and a change of members until a round after it. Every      *)
(* voter is from 0.9.0 or later: an older one confirms no read.             *)
(*                                                                          *)
(* Snapshots (`snapshots.rs`), when `MaxSnapshots` allows them: a node      *)
(* snapshots a committed index and compacts its log for it, keeping a tail  *)
(* before it, though none from before its latest change of members by it; a *)
(* leader sends its snapshot to a member whose next entry it no longer      *)
(* holds; and a member installs one past its commit index, keeping the      *)
(* entries after it if it holds its last entry, else replacing its log. A   *)
(* log is kept whole here, but read only from the entry before its first    *)
(* (`first`), whose term the snapshot or the compaction keeps; what's       *)
(* before it is what the snapshot stands for, and the properties read       *)
(* through it. A restart starts from the snapshot, committed to it, and     *)
(* compacts again; a torn tail may take the log back past the snapshot's    *)
(* index, and it then starts after it (`Log::resume`).                      *)
(*                                                                          *)
(* Left out: sessions, services, the log window in memory (records only on  *)
(* disk are read back), versions, stopping and promotion.                   *)
(*                                                                          *)
(* Promotion (`Raft::promote`) and restore (`driver::restore`) give up      *)
(* safety on purpose, with the cluster lost: each starts a new cluster, of  *)
(* a new epoch the old one's nodes can't talk to, of one voter holding a    *)
(* prefix of what the old one committed (a learner's log cut to its commit  *)
(* index, or a snapshot). Within the new cluster every property here        *)
(* holds: it's a cluster of one voter that has committed that prefix, as    *)
(* one started from Init can. Across the two only the prefix survives. What *)
(* the old cluster committed after it is gone (leader completeness, and no  *)
(* committed entry truncated); its indices may be committed again with      *)
(* other entries (state machine safety, and log matching against the old    *)
(* nodes' logs); and the new cluster's terms are its own, so a term may     *)
(* have had a leader in each (election safety). That it begins as a prefix  *)
(* is what a client of the old cluster is judged against as it reattaches.  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Server,      \* every node that may ever be a member
    Initial,     \* the members a new cluster starts with, all voters
    MaxTerm,     \* bounds, for TLC
    MaxLog,
    MaxCrashes,
    MaxTorn,
    MaxChanges,
    Nil,
    \* [max: reads, rounds: a leader's in a term, leases: BOOLEAN, transfers]; none,
    \* `NoReads` (MCRaft.tla), adds no state.
    Reads,
    MaxSnapshots, \* snapshots taken, all nodes': none adds no state
    MaxLost       \* crashes that lose a write under way: none adds no state

ASSUME Initial \subseteq Server /\ Initial # {}

VARIABLES
    currentTerm, votedFor, role, log, commitIndex,
    votes,       \* a candidate's votes, from voters
    doubted,     \* those of them in doubt
    matchIndex,  \* a leader's: how much of its log each node is known to have
    nextIndex,   \* a leader's: where it sends each node its log from
    doubt,       \* durable: the log lost a torn tail and isn't trusted since
    doubtSince,  \* the term the node restarted in, in doubt
    msgs,
    \* History, for the invariants.
    elected,     \* <<term, leader>>
    committed,   \* [index, term, at]: an entry a leader committed in term `at`
    truncatedCommitted,
    crashes, torn, changes,
    \* Reads.
    round,       \* a leader's latest round, from 1 in its term
    readRound,   \* a leader's: the latest round each voter echoed
    leaseRound,  \* likewise, from those that promise to refuse other candidates
    leaseFrom,   \* a leader's first round that may earn a lease (Beyond: none)
    lease,       \* a leader's lease: the voters it rests on, while it holds one; else {}
    sticky,      \* a voter refusing candidates it wasn't handed over to
    heard,       \* the rounds <<leader, term, round>> a voter heard since it last wasn't sticky
    handovers,   \* <<term, target>>: a transfer's target may stand, handed over to, from term
    pending,     \* reads waiting at a leader
    answered,    \* reads answered
    readCount, transfers,
    \* Snapshots.
    first,       \* the log's first index: it's read from the entry before
    snap,        \* the index the latest snapshot covers to (0: none)
    snapshots,
    \* Writes under way.
    unsynced,    \* a leader's: how many of its latest entries aren't durable yet, and whether
                 \* the end of its doubt is among them
    lost

readVars == <<round, readRound, leaseRound, leaseFrom, lease, sticky, heard, handovers, pending,
              answered, readCount, transfers>>
\* What a leader's reads are, a term at a time.
leaderReadVars == <<round, readRound, leaseRound, leaseFrom, lease>>

snapVars == <<first, snap, snapshots>>

writeVars == <<unsynced, lost>>

raftVars == <<snapVars, writeVars, currentTerm, votedFor, role, log, commitIndex, votes, doubted, matchIndex, nextIndex,
              doubt, doubtSince, msgs, elected, committed, truncatedCommitted,
              crashes, torn, changes>>

vars == <<raftVars, readVars>>

-----------------------------------------------------------------------------
Max(S) == CHOOSE x \in S : \A y \in S : y <= x
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

NoMembers == [voters |-> {}, learners |-> {}]
Members(c) == c.voters \cup c.learners
Quorum(c) == Cardinality(c.voters) \div 2 + 1

\* A node's members before any `Members` entry: a new cluster's, or none for one joining.
Base(i) == IF i \in Initial THEN [voters |-> Initial, learners |-> {}] ELSE NoMembers

TermAt(l, n) == IF n = 0 THEN 0 ELSE l[n].term
LastTerm(l) == TermAt(l, Len(l))

ConfigIndices(l) == {k \in 1..Len(l) : l[k].isConfig}
ConfigIndex(l) == IF ConfigIndices(l) = {} THEN 0 ELSE Max(ConfigIndices(l))
ConfigAt(i, l, n) ==
    LET at == {k \in ConfigIndices(l) : k <= n}
    IN IF at = {} THEN Base(i) ELSE l[Max(at)].config
\* `Raft::members`: the latest `Members` entry's, in effect as it's appended.
Config(i) == ConfigAt(i, log[i], Len(log[i]))

\* `may_stand`: it knows members, and isn't a learner, unless a change it hasn't seen
\* committed made it one.
MayStand(i) ==
    LET c == Config(i)
        at == ConfigIndex(log[i])
        demoted == at > commitIndex[i] /\ i \in ConfigAt(i, log[i], at - 1).voters
    IN Members(c) # {} /\ (i \notin c.learners \/ demoted)

\* `won`: a majority, and one more for each voter in doubt. Every voter's votes aren't enough: the
\* voter a torn tail added, or the one it removed, may be the only other to hold what was
\* committed (`MCDoubtMembersTrace`).
Won(i) == Cardinality(votes[i]) >= Quorum(Config(i)) + Cardinality(doubted[i])

\* `can_change`: one change at a time, each committed, and an entry of this term committed.
CanChange(i) ==
    /\ ConfigIndex(log[i]) <= commitIndex[i]
    /\ commitIndex[i] > 0
    /\ log[i][commitIndex[i]].term = currentTerm[i]

\* One member added, as a voter or a learner; removed, leaving a voter; or its role changed.
NextConfigs(c) ==
    LET others == Server \ Members(c)
    IN {[voters |-> c.voters \cup {s}, learners |-> c.learners] : s \in others}
       \cup {[voters |-> c.voters, learners |-> c.learners \cup {s}] : s \in others}
       \cup {[voters |-> c.voters \ {s}, learners |-> c.learners \ {s}] :
                s \in {x \in Members(c) : c.voters \ {x} # {}}}
       \cup {[voters |-> c.voters \ {s}, learners |-> c.learners \cup {s}] :
                s \in IF Cardinality(c.voters) > 1 THEN c.voters ELSE {}}
       \cup {[voters |-> c.voters \cup {s}, learners |-> c.learners \ {s}] : s \in c.learners}

\* The first index of the run of entries of `n`'s term.
FirstOfTerm(l, n) == Min({k \in 1..n : \A x \in k..n : l[x].term = l[n].term})

\* Nothing of a node's is being written.
Durable == [n |-> 0, trust |-> FALSE]

Send(m) == msgs' = msgs \cup {m}

\* A handler's reply, into `rest`: the messages but the one it handled, or all of them if that
\* one's left to be delivered again.
Reply(rest, m) == msgs' = rest \cup {m}

\* `become_follower`, in `term`: a later one is written after all before it.
StepDownTo(i, term) ==
    /\ term > currentTerm[i] => unsynced[i] = Durable
    /\ currentTerm' = [currentTerm EXCEPT ![i] = term]
    /\ votedFor' = [votedFor EXCEPT ![i] = IF term > currentTerm[i] THEN Nil ELSE @]
    /\ role' = [role EXCEPT ![i] = "Follower"]
    /\ votes' = [votes EXCEPT ![i] = {}]
    /\ doubted' = [doubted EXCEPT ![i] = {}]

\* Past any round: `lease_from` once a transfer has begun, when none earns a lease.
Beyond == Reads.rounds + 1

\* `confirmed_round`: the latest round a quorum of the voters has echoed (`echoed`), this leader
\* among them if it votes.
QuorumRound(i, echoed) ==
    LET c == Config(i)
        got(v) == IF v = i THEN round[i] ELSE echoed[v]
    IN Max({r \in 0..round[i] : Cardinality({v \in c.voters : got(v) >= r}) >= Quorum(c)})

\* What a read must reflect: every write completed (committed) and every read answered before it.
Floor == Max({e.index : e \in committed} \cup {a.index : a \in answered} \cup {0})

-----------------------------------------------------------------------------
Init ==
    /\ currentTerm = [i \in Server |-> 0]
    /\ votedFor = [i \in Server |-> Nil]
    /\ role = [i \in Server |-> "Follower"]
    /\ log = [i \in Server |-> << >>]
    /\ commitIndex = [i \in Server |-> 0]
    /\ votes = [i \in Server |-> {}]
    /\ doubted = [i \in Server |-> {}]
    /\ matchIndex = [i \in Server |-> [j \in Server |-> 0]]
    /\ nextIndex = [i \in Server |-> [j \in Server |-> 1]]
    /\ doubt = [i \in Server |-> FALSE]
    /\ doubtSince = [i \in Server |-> 0]
    /\ msgs = {}
    /\ elected = {}
    /\ committed = {}
    /\ truncatedCommitted = FALSE
    /\ crashes = 0
    /\ torn = 0
    /\ changes = 0
    /\ round = [i \in Server |-> 0]
    /\ readRound = [i \in Server |-> [j \in Server |-> 0]]
    /\ leaseRound = [i \in Server |-> [j \in Server |-> 0]]
    /\ leaseFrom = [i \in Server |-> 0]
    /\ lease = [i \in Server |-> {}]
    \* `leader_seen_at` starts at the node's start: as if it had heard a leader.
    /\ sticky = [i \in Server |-> Reads.leases]
    /\ heard = [i \in Server |-> {}]
    /\ handovers = {}
    /\ pending = {}
    /\ answered = {}
    /\ readCount = 0
    /\ transfers = 0
    /\ first = [i \in Server |-> 1]
    /\ snap = [i \in Server |-> 0]
    /\ snapshots = 0
    /\ unsynced = [i \in Server |-> Durable]
    /\ lost = 0

\* `become_candidate`: its own vote counts if it's a voter, in doubt if it doubts. With
\* `handover`, its leader's transfer's target (`TimeoutNow`); else only once it has stopped
\* refusing candidates, an election timeout after it last heard a leader (`reset_election`).
StartElection(i, handover) ==
    /\ role[i] \in {"Follower", "Candidate"}
    /\ MayStand(i)
    /\ IF handover THEN <<currentTerm[i], i>> \in handovers ELSE ~sticky[i]
    /\ currentTerm[i] < MaxTerm
    /\ unsynced[i] = Durable
    /\ LET t == currentTerm[i] + 1
           own == IF i \in Config(i).voters THEN {i} ELSE {}
       IN /\ currentTerm' = [currentTerm EXCEPT ![i] = t]
          /\ votedFor' = [votedFor EXCEPT ![i] = i]
          /\ role' = [role EXCEPT ![i] = "Candidate"]
          /\ votes' = [votes EXCEPT ![i] = own]
          /\ doubted' = [doubted EXCEPT ![i] = IF doubt[i] THEN own ELSE {}]
          /\ msgs' = msgs \cup
                {[type |-> "RequestVote", term |-> t, from |-> i, to |-> j, handover |-> handover,
                  lastTerm |-> LastTerm(log[i]), lastIndex |-> Len(log[i])] : j \in Server \ {i}}
    /\ UNCHANGED <<snapVars, writeVars, log, commitIndex, matchIndex, nextIndex, doubt, doubtSince, elected, committed,
                   truncatedCommitted, crashes, torn, changes, readVars>>

\* `on_request_vote`'s vote: one that knows nothing doesn't vote; the vote says whether it doubts.
Vote(i, m, rest) ==
    LET newer == m.term > currentTerm[i]
        term == IF newer THEN m.term ELSE currentTerm[i]
        vote == IF newer THEN Nil ELSE votedFor[i]
        knows == Members(Config(i)) # {} \/ Len(log[i]) > 0
        upToDate == \/ m.lastTerm > LastTerm(log[i])
                    \/ m.lastTerm = LastTerm(log[i]) /\ m.lastIndex >= Len(log[i])
        grant == m.term = term /\ vote \in {Nil, m.from} /\ upToDate /\ knows
    IN /\ newer => unsynced[i] = Durable
       /\ currentTerm' = [currentTerm EXCEPT ![i] = term]
       /\ votedFor' = [votedFor EXCEPT ![i] = IF grant THEN m.from ELSE vote]
       /\ IF newer
          THEN /\ role' = [role EXCEPT ![i] = "Follower"]
               /\ votes' = [votes EXCEPT ![i] = {}]
               /\ doubted' = [doubted EXCEPT ![i] = {}]
          ELSE UNCHANGED <<role, votes, doubted>>
       /\ Reply(rest, [type |-> "Vote", term |-> term, granted |-> grant, doubt |-> doubt[i],
                       from |-> i, to |-> m.from])

\* `on_request_vote`: one that has heard a leader, and doesn't lead, refuses a candidate that
\* wasn't handed over to, its term not taken. A leader votes as ever: standing down, it no
\* longer answers from its lease.
HandleRequestVote(i, m, rest) ==
    /\ m.type = "RequestVote" /\ m.to = i
    /\ IF sticky[i] /\ role[i] # "Leader" /\ ~m.handover
       THEN /\ Reply(rest, [type |-> "Vote", term |-> currentTerm[i], granted |-> FALSE,
                            doubt |-> doubt[i], from |-> i, to |-> m.from])
            /\ UNCHANGED <<currentTerm, votedFor, role, votes, doubted>>
       ELSE Vote(i, m, rest)
    /\ UNCHANGED <<snapVars, writeVars, log, commitIndex, matchIndex, nextIndex, doubt, doubtSince, elected, committed,
                   truncatedCommitted, crashes, torn, changes, readVars>>

\* `on_vote`: a voter's vote, counted once, and as in doubt if it said so.
HandleVote(i, m, rest) ==
    /\ m.type = "Vote" /\ m.to = i
    /\ IF m.term > currentTerm[i] /\ ~m.granted
       THEN StepDownTo(i, m.term)
       ELSE /\ role[i] = "Candidate" /\ m.term = currentTerm[i] /\ m.granted
            /\ m.from \in Config(i).voters /\ m.from \notin votes[i]
            /\ votes' = [votes EXCEPT ![i] = @ \cup {m.from}]
            /\ doubted' = [doubted EXCEPT ![i] = IF m.doubt THEN @ \cup {m.from} ELSE @]
            /\ UNCHANGED <<currentTerm, votedFor, role>>
    /\ msgs' = rest
    /\ UNCHANGED <<snapVars, writeVars, log, commitIndex, matchIndex, nextIndex, doubt, doubtSince, elected, committed,
                   truncatedCommitted, crashes, torn, changes, readVars>>

\* Its reads begin again, with the term (`Reads::default`).
BecomeLeader(i) ==
    /\ role[i] = "Candidate"
    /\ Won(i)
    /\ role' = [role EXCEPT ![i] = "Leader"]
    /\ matchIndex' = [matchIndex EXCEPT ![i] = [j \in Server |-> 0]]
    /\ nextIndex' = [nextIndex EXCEPT ![i] = [j \in Server |-> Len(log[i]) + 1]]
    /\ elected' = elected \cup {<<currentTerm[i], i>>}
    /\ round' = [round EXCEPT ![i] = 0]
    /\ readRound' = [readRound EXCEPT ![i] = [j \in Server |-> 0]]
    /\ leaseRound' = [leaseRound EXCEPT ![i] = [j \in Server |-> 0]]
    /\ leaseFrom' = [leaseFrom EXCEPT ![i] = 0]
    /\ lease' = [lease EXCEPT ![i] = {}]
    /\ UNCHANGED <<snapVars, writeVars, currentTerm, votedFor, log, commitIndex, votes, doubted, doubt, doubtSince,
                   msgs, committed, truncatedCommitted, crashes, torn, changes,
                   sticky, heard, handovers, pending, answered, readCount, transfers>>

\* Check-quorum, a leader that removed itself, or any other reason.
StepDown(i) ==
    /\ role[i] = "Leader"
    /\ StepDownTo(i, currentTerm[i])
    /\ UNCHANGED <<snapVars, writeVars, log, commitIndex, matchIndex, nextIndex, doubt, doubtSince, msgs, elected, committed,
                   truncatedCommitted, crashes, torn, changes, readVars>>

\* The leader appends `entry`, which ends its doubt if its term is later (`trust`). It may send it
\* before it's durable.
AppendOwn(i, entry) ==
    LET trusts == doubt[i] /\ entry.term > doubtSince[i]
    IN /\ log' = [log EXCEPT ![i] = Append(@, entry)]
       /\ doubt' = [doubt EXCEPT ![i] = @ /\ ~trusts]
       /\ unsynced' = IF MaxLost = 0 THEN unsynced
                      ELSE [unsynced EXCEPT ![i] = [n |-> @.n + 1, trust |-> @.trust \/ trusts]]
       /\ UNCHANGED lost

\* `on_persisted`: its entries, or the first of them, are durable. The end of its doubt is written
\* with the first.
Sync(i) ==
    /\ \E n \in 0..(unsynced[i].n - 1) : unsynced' = [unsynced EXCEPT ![i] = [n |-> n, trust |-> FALSE]]
    /\ UNCHANGED <<snapVars, lost, currentTerm, votedFor, role, log, commitIndex, votes, doubted, matchIndex,
                   nextIndex, doubt, doubtSince, msgs, elected, committed, truncatedCommitted, crashes,
                   torn, changes, readVars>>

ClientRequest(i) ==
    /\ role[i] = "Leader"
    /\ Len(log[i]) < MaxLog
    /\ AppendOwn(i, [term |-> currentTerm[i], isConfig |-> FALSE, config |-> NoMembers])
    /\ UNCHANGED <<snapVars, currentTerm, votedFor, role, commitIndex, votes, doubted, matchIndex, nextIndex,
                   doubtSince, msgs, elected, committed, truncatedCommitted, crashes, torn, changes,
                   readVars>>

\* `peers_changed`: the lease is given up till a round started after the change earns one.
ChangeMembers(i) ==
    /\ role[i] = "Leader"
    /\ CanChange(i)
    /\ changes < MaxChanges
    /\ Len(log[i]) < MaxLog
    /\ \E c \in NextConfigs(Config(i)) :
          AppendOwn(i, [term |-> currentTerm[i], isConfig |-> TRUE, config |-> c])
    /\ changes' = changes + 1
    /\ lease' = [lease EXCEPT ![i] = {}]
    /\ leaseFrom' = [leaseFrom EXCEPT ![i] = IF @ = Beyond THEN @ ELSE round[i] + 1]
    /\ UNCHANGED <<snapVars, currentTerm, votedFor, role, commitIndex, votes, doubted, matchIndex, nextIndex,
                   doubtSince, msgs, elected, committed, truncatedCommitted, crashes, torn,
                   round, readRound, leaseRound, sticky, heard, handovers, pending, answered, readCount, transfers>>

\* `send_append`: to a member, its log from where it sends it that member, to its end; none, a
\* heartbeat, once the member has it all. Each carries the leader's latest round. From before
\* its log's first entry, its snapshot instead (`resume_snapshot`), whole: what it stands for,
\* the log to its index, is sent with it, for the properties.
AppendEntries(i, j) ==
    /\ role[i] = "Leader"
    /\ j \in Members(Config(i)) \ {i}
    /\ LET next == Min({nextIndex[i][j], Len(log[i]) + 1})
       IN IF next < first[i]
          THEN Send([type |-> "InstallSnapshot", term |-> currentTerm[i], from |-> i, to |-> j,
                     index |-> snap[i], lastTerm |-> TermAt(log[i], snap[i]),
                     entries |-> SubSeq(log[i], 1, snap[i]), round |-> 0])
          ELSE Send([type |-> "AppendEntries", term |-> currentTerm[i], from |-> i, to |-> j,
                     prevIndex |-> next - 1, prevTerm |-> TermAt(log[i], next - 1),
                     entries |-> SubSeq(log[i], next, Len(log[i])), commit |-> commitIndex[i],
                     round |-> round[i]])
    /\ UNCHANGED <<snapVars, writeVars, currentTerm, votedFor, role, log, commitIndex, votes, doubted, matchIndex,
                   nextIndex, doubt, doubtSince, elected, committed, truncatedCommitted, crashes,
                   torn, changes, readVars>>

\* `ack`: echoing the append's round, and promising to refuse other candidates (`leaseWindow`).
Ack(i, m, rest, term, success, index) ==
    Reply(rest, [type |-> "AppendAck", term |-> term, success |-> success, index |-> index,
                 from |-> i, to |-> m.from, round |-> m.round, lease |-> Reads.leases])

\* `on_append_entries` and `accept_records`: where the records are new, a conflicting suffix
\* truncated first; an appended record of a later term ends a doubt; and not the commit, nor
\* reaching the leader's last index. Records before the log's first are skipped (`take`): the
\* snapshot has them.
Accept(i, m, rest) ==
    LET l == log[i]
        ent == m.entries
        prev == m.prevIndex
        conflicts == {k \in 1..Len(ent) :
                        prev + k >= first[i] /\ (prev + k > Len(l) \/ l[prev + k].term # ent[k].term)}
        c == IF conflicts = {} THEN 0 ELSE Min(conflicts)
        newLog == IF c = 0 THEN l ELSE SubSeq(l, 1, prev + c - 1) \o SubSeq(ent, c, Len(ent))
        cut == c # 0 /\ prev + c <= Len(l)
        trusts == c # 0 /\ \E k \in c..Len(ent) : ent[k].term > doubtSince[i]
        matched == prev + Len(ent)
    IN /\ log' = [log EXCEPT ![i] = newLog]
       /\ truncatedCommitted' = (truncatedCommitted \/ (cut /\ prev + c <= commitIndex[i]))
       /\ doubt' = [doubt EXCEPT ![i] = @ /\ ~trusts]
       /\ commitIndex' = [commitIndex EXCEPT ![i] = Max({@, Min({m.commit, matched})})]
       /\ Ack(i, m, rest, m.term, TRUE, matched)

\* A leader of its term heard (`leader_seen_at`): it refuses other candidates till it `Expire`s.
Hear(i, m) ==
    /\ sticky' = [sticky EXCEPT ![i] = Reads.leases]
    /\ heard' = [heard EXCEPT ![i] = IF sticky'[i] THEN @ \cup {<<m.from, m.term, m.round>>} ELSE @]

HandleAppendEntries(i, m, rest) ==
    /\ m.type = "AppendEntries" /\ m.to = i
    /\ IF m.term < currentTerm[i]
       THEN /\ Ack(i, m, rest, currentTerm[i], FALSE, Len(log[i]) + 1)
            /\ UNCHANGED <<currentTerm, votedFor, role, votes, doubted, log, commitIndex,
                           doubt, truncatedCommitted, sticky, heard>>
       ELSE /\ Hear(i, m)
            /\ IF m.term > currentTerm[i] \/ role[i] # "Follower"
               THEN StepDownTo(i, m.term)
               ELSE UNCHANGED <<currentTerm, votedFor, role, votes, doubted>>
            /\ IF m.prevIndex > Len(log[i])
               THEN /\ Ack(i, m, rest, m.term, FALSE, Len(log[i]) + 1)
                    /\ UNCHANGED <<log, commitIndex, doubt, truncatedCommitted>>
               \* Before the entry before the log's first, the snapshot's: committed, so matching.
               ELSE IF m.prevIndex >= first[i] - 1 /\ TermAt(log[i], m.prevIndex) # m.prevTerm
               THEN /\ Ack(i, m, rest, m.term, FALSE,
                           Max({FirstOfTerm(log[i], m.prevIndex), commitIndex[i] + 1}))
                    /\ UNCHANGED <<log, commitIndex, doubt, truncatedCommitted>>
               ELSE Accept(i, m, rest)
    /\ UNCHANGED <<snapVars, writeVars, matchIndex, nextIndex, doubtSince, elected, committed, crashes, torn, changes,
                   leaderReadVars, handovers, pending, answered, readCount, transfers>>

\* `on_append_ack`: a refusal from no further than it had matched lowers it (the follower lost
\* entries it acked), and sends from where the follower said. One left unreceived stands for one
\* the code ignores. Its round counts, no further than the rounds started, towards confirming
\* reads, and towards a lease if it promised to refuse other candidates.
HandleAppendAck(i, m, rest) ==
    /\ m.type = "AppendAck" /\ m.to = i
    /\ IF m.term > currentTerm[i]
       THEN /\ StepDownTo(i, m.term)
            /\ UNCHANGED <<matchIndex, nextIndex, readRound, leaseRound>>
       ELSE /\ m.term = currentTerm[i] /\ role[i] = "Leader"
            /\ LET was == matchIndex[i][m.from]
                   now == IF m.success THEN Max({was, Min({m.index, Len(log[i])})})
                          ELSE IF m.index <= was THEN m.index - 1 ELSE was
                   next == IF m.success THEN Max({nextIndex[i][m.from], now + 1})
                           ELSE Max({now + 1, Min({m.index, Len(log[i]) + 1})})
               IN /\ matchIndex' = [matchIndex EXCEPT ![i][m.from] = now]
                  /\ nextIndex' = [nextIndex EXCEPT ![i][m.from] = next]
            /\ LET r == Min({m.round, round[i]})
               IN /\ readRound' = [readRound EXCEPT ![i][m.from] = Max({@, r})]
                  /\ leaseRound' = [leaseRound EXCEPT ![i][m.from] = IF m.lease THEN Max({@, r}) ELSE @]
            /\ UNCHANGED <<currentTerm, votedFor, role, votes, doubted>>
    /\ msgs' = rest
    /\ UNCHANGED <<snapVars, writeVars, log, commitIndex, doubt, doubtSince, elected, committed,
                   truncatedCommitted, crashes, torn, changes,
                   round, leaseFrom, lease, sticky, heard, handovers, pending, answered, readCount, transfers>>

\* `advance_commit`: the voters' matched, its own log if it's one, as far as it's durable; only an
\* entry of this term.
AdvanceCommit(i) ==
    /\ role[i] = "Leader"
    /\ LET c == Config(i)
           matched(v) == IF v = i THEN Len(log[i]) - unsynced[i].n ELSE matchIndex[i][v]
           held(n) == Cardinality({v \in c.voters : matched(v) >= n})
           n == Max({k \in 0..Len(log[i]) : held(k) >= Quorum(c)})
       IN /\ n > commitIndex[i]
          /\ log[i][n].term = currentTerm[i]
          /\ commitIndex' = [commitIndex EXCEPT ![i] = n]
          /\ committed' = committed \cup
                {[index |-> k, term |-> log[i][k].term, at |-> currentTerm[i]] : k \in 1..n}
    /\ UNCHANGED <<snapVars, writeVars, currentTerm, votedFor, role, log, votes, doubted, matchIndex, nextIndex, doubt,
                   doubtSince, msgs, elected, truncatedCommitted, crashes, torn, changes, readVars>>

\* `compact_point`: where a log is compacted to for a snapshot of `s`, keeping a tail before it
\* (`log_tail_entries`, any length): never before its first entry, nor before its latest change
\* of members by `s`, so the members before what's kept are the snapshot's.
CompactPoints(i, s) ==
    Max({first[i]} \cup {k \in first[i]..s : log[i][k].isConfig})..s

\* `Log::resume` and `Raft::new`: a log on disk that holds the snapshot's index (to `last`) is
\* compacted for it again; one that ends before it starts after it.
Reopen(i, last) ==
    IF last < snap[i] \/ snap[i] < first[i] THEN {snap[i] + 1}
    ELSE {to + 1 : to \in CompactPoints(i, snap[i])}

\* Restarted: the term, vote and log kept (to `last`), the rest lost; still in doubt if it was,
\* since now; its commit index the snapshot's. As if it had heard a leader (`leader_seen_at`
\* starts at the start): still refusing, if it was.
Restart(i, last) ==
    /\ sticky' = [sticky EXCEPT ![i] = Reads.leases]
    /\ role' = [role EXCEPT ![i] = "Follower"]
    /\ votes' = [votes EXCEPT ![i] = {}]
    /\ doubted' = [doubted EXCEPT ![i] = {}]
    /\ commitIndex' = [commitIndex EXCEPT ![i] = snap[i]]
    /\ \E f \in Reopen(i, last) : first' = [first EXCEPT ![i] = f]
    /\ matchIndex' = [matchIndex EXCEPT ![i] = [j \in Server |-> 0]]
    /\ nextIndex' = [nextIndex EXCEPT ![i] = [j \in Server |-> 1]]

\* All it wrote had reached the disk.
Crash(i) ==
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ unsynced' = [unsynced EXCEPT ![i] = Durable]
    /\ UNCHANGED lost
    /\ Restart(i, Len(log[i]))
    /\ doubtSince' = [doubtSince EXCEPT ![i] = IF doubt[i] THEN currentTerm[i] ELSE @]
    /\ UNCHANGED <<snap, snapshots, currentTerm, votedFor, log, doubt, msgs, elected, committed,
                   truncatedCommitted, torn, changes,
                   leaderReadVars, heard, handovers, pending, answered, readCount, transfers>>

\* Some node still holds every committed entry, with `i`'s log as `l`.
Held(i, l) ==
    \A e \in committed : \E s \in Server :
        LET h == IF s = i THEN l ELSE log[s]
        IN e.index <= Len(h) /\ h[e.index].term = e.term

\* A crash that tears a suffix off the log on disk, from its first entry on: the node restarts
\* in doubt. Torn past the snapshot's index, it restarts from the snapshot, which holds the rest.
TornCrash(i) ==
    /\ torn < MaxTorn
    /\ \E k \in (first[i] - 1)..(Len(log[i]) - 1) :
          LET l == SubSeq(log[i], 1, Max({k, snap[i]}))
          IN /\ Held(i, l) = TRUE \* Compared, else TLC branches on each node that holds each entry.
             /\ log' = [log EXCEPT ![i] = l]
             /\ Restart(i, k)
    /\ torn' = torn + 1
    /\ unsynced' = [unsynced EXCEPT ![i] = Durable]
    /\ UNCHANGED lost
    /\ doubt' = [doubt EXCEPT ![i] = TRUE]
    /\ doubtSince' = [doubtSince EXCEPT ![i] = currentTerm[i]]
    /\ UNCHANGED <<snap, snapshots, currentTerm, votedFor, msgs, elected, committed,
                   truncatedCommitted, crashes, changes,
                   leaderReadVars, heard, handovers, pending, answered, readCount, transfers>>

\* A crash that loses a leader's latest entries, or some of them, not yet durable: no doubt, for
\* it has told no one it has them. One whose doubt they ended may be back in it, and is if all are
\* lost.
LoseOwn(i) ==
    /\ lost < MaxLost
    /\ \E n \in (IF unsynced[i].trust THEN 0 ELSE 1)..unsynced[i].n :
          LET k == Len(log[i]) - n
          IN /\ k >= snap[i]
             /\ log' = [log EXCEPT ![i] = SubSeq(@, 1, k)]
             /\ Restart(i, k)
             /\ \E back \in (IF unsynced[i].trust THEN {TRUE, n = unsynced[i].n} ELSE {doubt[i]}) :
                   /\ doubt' = [doubt EXCEPT ![i] = back]
                   /\ doubtSince' = [doubtSince EXCEPT ![i] = IF back THEN currentTerm[i] ELSE @]
    /\ unsynced' = [unsynced EXCEPT ![i] = Durable]
    /\ lost' = lost + 1
    /\ UNCHANGED <<snap, snapshots, currentTerm, votedFor, msgs, elected, committed,
                   truncatedCommitted, crashes, torn, changes,
                   leaderReadVars, heard, handovers, pending, answered, readCount, transfers>>

\* A crash partway through writing what an append has a follower write (`Accept`):
\* the term, then the conflicting suffix truncated, then the records, the end of a doubt just after
\* the one that ends it. It never answers. (Having written the term alone is having refused the append, its answer lost.)
LoseAccept(i, m) ==
    LET l == log[i]
        ent == m.entries
        prev == m.prevIndex
        conflicts == {k \in 1..Len(ent) :
                        prev + k >= first[i] /\ (prev + k > Len(l) \/ l[prev + k].term # ent[k].term)}
        c == Min(conflicts)
    IN /\ lost < MaxLost
       /\ m.type = "AppendEntries" /\ m.to = i
       /\ m.term >= currentTerm[i]
       /\ m.term = currentTerm[i] => role[i] # "Leader"
       /\ unsynced[i] = Durable
       /\ prev <= Len(l)
       /\ prev >= first[i] - 1 => TermAt(l, prev) = m.prevTerm
       /\ conflicts # {}
       /\ \/ /\ UNCHANGED <<log, doubt>>
             /\ Restart(i, Len(l))
             /\ doubtSince' = [doubtSince EXCEPT ![i] = IF doubt[i] THEN m.term ELSE @]
          \/ \E k \in (c - 1)..Len(ent) :
                /\ log' = [log EXCEPT ![i] = SubSeq(l, 1, prev + c - 1) \o SubSeq(ent, c, k)]
                /\ Restart(i, prev + k)
                /\ \E still \in {doubt[i], doubt[i] /\ ~\E x \in c..k : ent[x].term > doubtSince[i]} :
                      /\ doubt' = [doubt EXCEPT ![i] = still]
                      /\ doubtSince' = [doubtSince EXCEPT ![i] = IF still THEN m.term ELSE @]
       /\ truncatedCommitted' = (truncatedCommitted \/ prev + c <= commitIndex[i])
       /\ currentTerm' = [currentTerm EXCEPT ![i] = m.term]
       /\ votedFor' = [votedFor EXCEPT ![i] = IF m.term > currentTerm[i] THEN Nil ELSE @]
       /\ lost' = lost + 1
       /\ UNCHANGED <<unsynced, snap, snapshots, msgs, elected, committed, crashes, torn, changes,
                      leaderReadVars, heard, handovers, pending, answered, readCount, transfers>>

\* A message lost.
Drop(m) ==
    /\ msgs' = msgs \ {m}
    /\ UNCHANGED <<snapVars, writeVars, currentTerm, votedFor, role, log, commitIndex, votes, doubted, matchIndex, nextIndex,
                   doubt, doubtSince, elected, committed, truncatedCommitted, crashes, torn, changes,
                   readVars>>

\* `read_index`: a read comes in at a leader, for the next round to confirm.
ReadArrive(i) ==
    /\ role[i] = "Leader"
    /\ readCount < Reads.max
    /\ readCount' = readCount + 1
    /\ pending' = pending \cup {[id |-> readCount, leader |-> i, term |-> currentTerm[i],
                                 need |-> round[i] + 1, floor |-> Floor]}
    /\ UNCHANGED <<raftVars, leaderReadVars, sticky, heard, handovers, answered, transfers>>

\* `start_read_round`: none in flight, for reads waiting or, with a lease, with a heartbeat. The
\* appends that carry it go after.
StartRound(i) ==
    /\ role[i] = "Leader"
    /\ round[i] < Reads.rounds
    /\ QuorumRound(i, readRound[i]) >= round[i]
    /\ \/ Reads.leases
       \/ \E r \in pending : r.leader = i /\ r.term = currentTerm[i] /\ r.need > round[i]
    /\ round' = [round EXCEPT ![i] = @ + 1]
    /\ UNCHANGED <<raftVars, readRound, leaseRound, leaseFrom, lease, sticky, heard, handovers,
                   pending, answered, readCount, transfers>>

\* `renew_lease`: its latest round, acked by a quorum of voters that promised, earns a lease,
\* resting on them. One that has stopped refusing since it heard the round did so an election
\* timeout after, and so after the lease's end: no lease rests on it.
RenewLease(i) ==
    /\ role[i] = "Leader"
    /\ Reads.leases
    /\ LET c == Config(i)
           r == QuorumRound(i, leaseRound[i])
           rests == {v \in c.voters :
                        \/ v = i
                        \/ leaseRound[i][v] >= r /\ <<i, currentTerm[i], r>> \in heard[v]}
       IN /\ r > 0 /\ r = round[i] /\ r >= leaseFrom[i]
          /\ Cardinality(rests) >= Quorum(c)
          /\ lease' = [lease EXCEPT ![i] = rests]
    /\ UNCHANGED <<raftVars, round, readRound, leaseRound, leaseFrom, sticky, heard, handovers,
                   pending, answered, readCount, transfers>>

\* The lease's time is up.
LeaseEnd(i) ==
    /\ lease[i] # {}
    /\ lease' = [lease EXCEPT ![i] = {}]
    /\ UNCHANGED <<raftVars, round, readRound, leaseRound, leaseFrom, sticky, heard, handovers,
                   pending, answered, readCount, transfers>>

\* An election timeout since it last heard a leader: it no longer refuses candidates. Only once
\* every lease resting on it has ended, which is what the lease asks of the clocks.
Expire(j) ==
    /\ sticky[j]
    /\ \A i \in Server : j \notin lease[i]
    /\ sticky' = [sticky EXCEPT ![j] = FALSE]
    /\ heard' = [heard EXCEPT ![j] = {}]
    /\ UNCHANGED <<raftVars, leaderReadVars, handovers, pending, answered, readCount, transfers>>

\* `release_reads`: once an entry of its term has committed, the reads its confirmed round
\* confirms, or with a lease every one, answered at its commit index.
ConfirmReads(i) ==
    /\ role[i] = "Leader"
    /\ commitIndex[i] > 0 /\ log[i][commitIndex[i]].term = currentTerm[i]
    /\ LET confirmed == IF lease[i] # {} THEN Beyond ELSE QuorumRound(i, readRound[i])
           ready == {r \in pending : r.leader = i /\ r.term = currentTerm[i] /\ r.need <= confirmed}
       IN /\ ready # {}
          /\ pending' = pending \ ready
          /\ answered' = answered \cup
                {[id |-> r.id, index |-> commitIndex[i], floor |-> r.floor] : r \in ready}
    /\ UNCHANGED <<raftVars, leaderReadVars, sticky, heard, handovers, readCount, transfers>>

\* `transfer_leadership`: its target may stand, handed over to (`TimeoutNow`, whether or not
\* it has caught up), and the lease is given up for the term.
Transfer(i, j) ==
    /\ role[i] = "Leader"
    /\ transfers < Reads.transfers
    /\ j \in Config(i).voters \ {i}
    /\ transfers' = transfers + 1
    /\ handovers' = handovers \cup {<<currentTerm[i], j>>}
    /\ lease' = [lease EXCEPT ![i] = {}]
    /\ leaseFrom' = [leaseFrom EXCEPT ![i] = Beyond]
    /\ UNCHANGED <<raftVars, round, readRound, leaseRound, sticky, heard, pending, answered,
                   readCount>>

\* `on_snapshot_saved`: a snapshot of a committed index, newer than its latest, compacts the
\* log for it. Its own entries durable first, as its record of it is written after them.
Compact(i) ==
    /\ unsynced[i] = Durable
    /\ UNCHANGED writeVars
    /\ snapshots < MaxSnapshots
    /\ \E s \in (snap[i] + 1)..commitIndex[i] : \E to \in CompactPoints(i, s) :
          /\ snap' = [snap EXCEPT ![i] = s]
          /\ first' = [first EXCEPT ![i] = to + 1]
    /\ snapshots' = snapshots + 1
    /\ UNCHANGED <<currentTerm, votedFor, role, log, commitIndex, votes, doubted, matchIndex,
                   nextIndex, doubt, doubtSince, msgs, elected, committed, truncatedCommitted,
                   crashes, torn, changes, readVars>>

\* `install`: past its commit index, the leader's snapshot replaces its log, or, if the log holds
\* the snapshot's last entry, the log to it, keeping what follows (it may have acked those). Its
\* last entry's term ends a doubt if later (`trust`). Replacing what it knew committed with
\* other entries counts as truncating it.
Install(i, m, rest) ==
    LET keeps == m.index <= Len(log[i]) /\ log[i][m.index].term = m.lastTerm
        c == commitIndex[i]
    IN /\ log' = [log EXCEPT ![i] = IF keeps THEN @ ELSE m.entries]
       /\ truncatedCommitted' =
             (truncatedCommitted \/ (~keeps /\ SubSeq(log[i], 1, c) # SubSeq(m.entries, 1, c)))
       /\ first' = [first EXCEPT ![i] = m.index + 1]
       /\ snap' = [snap EXCEPT ![i] = m.index]
       /\ commitIndex' = [commitIndex EXCEPT ![i] = m.index]
       /\ doubt' = [doubt EXCEPT ![i] = @ /\ ~(m.lastTerm > doubtSince[i])]
       /\ Ack(i, m, rest, m.term, TRUE, m.index)

\* `on_install_snapshot`: as an append is, but one it has committed already it acks.
HandleInstallSnapshot(i, m, rest) ==
    /\ m.type = "InstallSnapshot" /\ m.to = i
    /\ IF m.term < currentTerm[i]
       THEN /\ Ack(i, m, rest, currentTerm[i], FALSE, Len(log[i]) + 1)
            /\ UNCHANGED <<currentTerm, votedFor, role, votes, doubted, log, commitIndex,
                           doubt, truncatedCommitted, sticky, heard, first, snap>>
       ELSE /\ Hear(i, m)
            /\ IF m.term > currentTerm[i] \/ role[i] # "Follower"
               THEN StepDownTo(i, m.term)
               ELSE UNCHANGED <<currentTerm, votedFor, role, votes, doubted>>
            /\ IF m.index <= commitIndex[i]
               THEN /\ Ack(i, m, rest, m.term, TRUE, m.index)
                    /\ UNCHANGED <<log, commitIndex, doubt, truncatedCommitted, first, snap>>
               ELSE Install(i, m, rest)
    /\ UNCHANGED <<writeVars, snapshots, matchIndex, nextIndex, doubtSince, elected, committed, crashes, torn,
                   changes, leaderReadVars, handovers, pending, answered, readCount, transfers>>

Next ==
    \/ \E i \in Server :
          \/ \E handover \in BOOLEAN : StartElection(i, handover)
          \/ BecomeLeader(i) \/ StepDown(i)
          \/ ClientRequest(i) \/ ChangeMembers(i) \/ AdvanceCommit(i)
          \/ Crash(i) \/ TornCrash(i) \/ Sync(i) \/ LoseOwn(i)
          \/ \E j \in Server : AppendEntries(i, j) \/ Transfer(i, j)
          \/ ReadArrive(i) \/ StartRound(i) \/ RenewLease(i) \/ LeaseEnd(i) \/ Expire(i)
          \/ ConfirmReads(i) \/ Compact(i)
    \/ \E m \in msgs :
          \/ Drop(m) \/ LoseAccept(m.to, m)
          \/ \E again \in BOOLEAN :
                LET rest == IF again THEN msgs ELSE msgs \ {m}
                IN \/ HandleRequestVote(m.to, m, rest) \/ HandleVote(m.to, m, rest)
                   \/ HandleAppendEntries(m.to, m, rest) \/ HandleAppendAck(m.to, m, rest)
                   \/ HandleInstallSnapshot(m.to, m, rest)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* At most one leader a term.
ElectionSafety == \A a, b \in elected : a[1] = b[1] => a[2] = b[2]

\* Two logs with an entry of the same index and term are the same up to it.
LogMatching ==
    \A i, j \in Server : \A n \in 1..Len(log[i]) :
        (n <= Len(log[j]) /\ log[i][n].term = log[j][n].term)
            => SubSeq(log[i], 1, n) = SubSeq(log[j], 1, n)

\* A leader has every entry committed before its term.
LeaderCompleteness ==
    \A i \in Server : role[i] = "Leader" =>
        \A e \in committed : e.at < currentTerm[i] =>
            e.index <= Len(log[i]) /\ log[i][e.index].term = e.term

\* No index is committed with two different entries.
StateMachineSafety == \A a, b \in committed : a.index = b.index => a.term = b.term

\* No node truncates what it knows committed (`truncate_from`'s assertion). It and
\* CommitsAreCommitted are proved for any number of servers in `veil/Commits.lean`, without
\* snapshots or changes of members.
NoCommittedTruncated == ~truncatedCommitted

\* What a node takes as committed was: what it applies is the cluster's.
CommitsAreCommitted ==
    \A i \in Server : \A n \in 1..commitIndex[i] :
        n <= Len(log[i]) /\ \E e \in committed : e.index = n /\ e.term = log[i][n].term

\* Reads are linearizable: each reflects every write completed, and every read answered, before
\* it came in. (What it reflects was committed: CommitsAreCommitted.)
ReadsLinearizable == \A a \in answered : a.index >= a.floor

\* A node's snapshot is of what's committed, and its log is read from no earlier than it.
SnapshotsCommitted ==
    \A i \in Server :
        /\ first[i] - 1 <= snap[i] /\ snap[i] <= commitIndex[i] /\ snap[i] <= Len(log[i])
        /\ \A n \in 1..snap[i] : \E e \in committed : e.index = n /\ e.term = log[i][n].term
=============================================================================
