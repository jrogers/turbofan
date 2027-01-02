------------------------------ MODULE MCTrace ------------------------------
(* Checks that what the code did is what Raft.tla allows (#65). `tests/trace.rs` runs `raft/`'s *)
(* nodes under faults and writes each run as a module, RaftRuns: `Runs`, a sequence of runs, each *)
(* of steps. A step is one input to one node, with the messages it sent and its state after. TLC *)
(* looks for a behaviour of the spec that takes the same input, reaches the same state and has    *)
(* sent the same messages, step by step; a run it can't follow to its end is one the spec doesn't *)
(* allow. `scripts/trace.sh` runs both, and says which run stopped, and where.                    *)
(*                                                                                                *)
(* A step of the code may be several of the spec's: its input's (`Input`), then any of the node's *)
(* own that lead to the state recorded (`Own`). Messages are never taken out of `msgs`: one lost  *)
(* is one never delivered. An input may always be passed over, as if its message were lost: but   *)
(* then the node's state mustn't change, nor can it send a reply.                                 *)
(*                                                                                                *)
(* Four of the code's steps are looser than Raft.tla's. Each is one that the models proved for    *)
(* any number of servers take too (`veil/Members.lean`):                                          *)
(* * an append may carry any part of its leader's log, where the spec's goes from `nextIndex` to  *)
(*   its end: the code pipelines them (`Accept`, up to any index);                                *)
(* * and may go to a server being added, not a member yet (`Accept`, by any server);              *)
(* * a pre-vote's refusal teaches a node a later term, and the spec has no pre-votes (`TakeTerm`);*)
(* * a leader may commit less than a quorum holds, as when it forgets what a member removed and   *)
(*   added again had acked (`Commit`, of any entry of its term a quorum acked).                   *)
(*                                                                                                *)
(* What a node does before it's durable is recorded once it is, when its messages go, and never   *)
(* if a crash loses it: no one knew of it. But what it does as leader is recorded at once, as its *)
(* appends go at once, and then its entries' being durable (`Sync`).                              *)
(*                                                                                                *)
(* Not checked: that a node does what it should, only that it does nothing it shouldn't. Reads    *)
(* and snapshots aren't recorded.                                                                 *)
EXTENDS Raft, TLC, RaftRuns

VARIABLES
    run, \* which run
    at,  \* its steps followed
    own  \* the step's input is taken: what follows is the node's own

\* Voters refuse other candidates while they hear a leader, lease or no (`ballot`).
TraceReads == [max |-> 0, rounds |-> 0, leases |-> TRUE, transfers |-> 1000000]

Step == Runs[run].steps[at + 1]
Node == Step.node
After == Step.after

IsPrefix(a, b) == Len(a) <= Len(b) /\ SubSeq(b, 1, Len(a)) = a

-----------------------------------------------------------------------------
\* A later term, from a pre-vote's refusal: one its sender had.
TakeTerm(i, from, term) ==
    /\ term > currentTerm[i] /\ term <= currentTerm[from]
    /\ StepDownTo(i, term)
    /\ UNCHANGED <<snapVars, writeVars, log, commitIndex, matchIndex, nextIndex, doubt, doubtSince, msgs, elected,
                   committed, truncatedCommitted, crashes, torn, changes, readVars>>

\* `AdvanceCommit`, to `n`: an entry of its term that a quorum holds, if not the last one.
Commit(i, n) ==
    /\ role[i] = "Leader"
    /\ n > commitIndex[i] /\ n <= Len(log[i]) /\ log[i][n].term = currentTerm[i]
    /\ LET c == Config(i)
           matched(v) == IF v = i THEN Len(log[i]) - unsynced[i].n ELSE matchIndex[i][v]
       IN Cardinality({v \in c.voters : matched(v) >= n}) >= Quorum(c)
    /\ commitIndex' = [commitIndex EXCEPT ![i] = n]
    /\ committed' = committed \cup
          {[index |-> k, term |-> log[i][k].term, at |-> currentTerm[i]] : k \in 1..n}
    /\ UNCHANGED <<snapVars, writeVars, currentTerm, votedFor, role, log, votes, doubted, matchIndex, nextIndex, doubt,
                   doubtSince, msgs, elected, truncatedCommitted, crashes, torn, changes, readVars>>

Handle(i, m) ==
    /\ m \in msgs
    /\ \/ HandleRequestVote(i, m, msgs) \/ HandleVote(i, m, msgs)
       \/ HandleAppendEntries(i, m, msgs) \/ HandleAppendAck(i, m, msgs)

\* The step's input. A node may have stopped refusing candidates just before (`Expire`).
Input ==
    /\ ~own
    /\ \/ Expire(Node) /\ UNCHANGED own
       \/ /\ own' = TRUE
          /\ CASE Step.input = "Message" -> Handle(Node, Step.message) \/ UNCHANGED vars
               [] Step.input = "TakeTerm" -> TakeTerm(Node, Step.from, Step.term)
               [] Step.input = "Transfer" -> Transfer(Node, Step.to)
               [] Step.input = "Crash" -> Crash(Node)
               [] Step.input = "TornCrash" -> TornCrash(Node) /\ log'[Node] = After.log
               [] Step.input = "Sync" -> Sync(Node) /\ unsynced'[Node].n = Step.left
               [] Step.input = "LoseOwn" -> LoseOwn(Node)
               [] Step.input = "LoseAccept" -> Step.message \in msgs /\ LoseAccept(Node, Step.message)
               [] Step.input = "None" -> UNCHANGED vars
    /\ UNCHANGED <<run, at>>

\* The node's own steps, none past what's recorded.
Own ==
    /\ own
    /\ \/ currentTerm[Node] < After.term /\ \E handover \in BOOLEAN : StartElection(Node, handover)
       \/ BecomeLeader(Node) \/ StepDown(Node)
       \/ /\ Len(log[Node]) < Len(After.log)
          /\ IF After.log[Len(log[Node]) + 1].isConfig THEN ChangeMembers(Node) ELSE ClientRequest(Node)
          /\ IsPrefix(log'[Node], After.log)
       \/ Commit(Node, After.commit)
    /\ UNCHANGED <<run, at, own>>

\* The node is as recorded. A pre-candidate is one of the spec's followers, or a candidate that
\* gave up. A leader knows no more of what others hold than they've told it.
Same ==
    /\ currentTerm[Node] = After.term
    /\ votedFor[Node] = After.vote
    /\ role[Node] \in (IF After.role = "PreCandidate" THEN {"Follower", "Candidate"} ELSE {After.role})
    /\ log[Node] = After.log
    /\ commitIndex[Node] = After.commit
    /\ doubt[Node] = After.doubt
    /\ \A p \in After.matched : p[2] <= matchIndex[Node][p[1]]

\* An append a leader may send: any part of its log.
Append_(m) ==
    /\ role[Node] = "Leader" /\ m.term = currentTerm[Node]
    /\ m.prevIndex + Len(m.entries) <= Len(log[Node])
    /\ m.prevTerm = TermAt(log[Node], m.prevIndex)
    /\ m.entries = SubSeq(log[Node], m.prevIndex + 1, m.prevIndex + Len(m.entries))
    /\ m.commit <= commitIndex[Node]

\* The step is followed: the node is as recorded, and has sent what it did. Says how far the run
\* got, when that's further than before (one worker: `TLCGet`).
Followed ==
    /\ own
    /\ Same
    /\ \A m \in Step.sent : IF m.type = "AppendEntries" THEN Append_(m) ELSE m \in msgs
    /\ msgs' = msgs \cup Step.sent
    /\ at' = at + 1
    /\ own' = FALSE
    /\ UNCHANGED <<run, snapVars, writeVars, currentTerm, votedFor, role, log, commitIndex, votes, doubted, matchIndex,
                   nextIndex, doubt, doubtSince, elected, committed, truncatedCommitted, crashes, torn,
                   changes, readVars>>
    /\ TLCGet(run) < at + 1 => TLCSet(run, at + 1) /\ PrintT(<<"followed", Runs[run].seed, at + 1, Len(Runs[run].steps)>>)

TraceInit ==
    /\ Init
    /\ run \in 1..Len(Runs)
    /\ at = 0
    /\ own = FALSE
    /\ TLCSet(run, 0)

TraceNext == at < Len(Runs[run].steps) /\ (Input \/ Own \/ Followed)

TraceSpec == TraceInit /\ [][TraceNext]_<<vars, run, at, own>>

\* `nextIndex` is only where a leader would send from, which `Append_` leaves open.
View == <<run, at, own, currentTerm, votedFor, role, log, commitIndex, votes, doubted, matchIndex, doubt,
          doubtSince, unsynced, msgs, elected, committed, truncatedCommitted, sticky, handovers>>
=============================================================================
