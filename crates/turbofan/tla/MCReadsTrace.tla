--------------------------- MODULE MCReadsTrace ---------------------------
(* Runs of MCLease and MCTransfer, step by step, too deep for their searches (over 30        *)
(* steps): each shows a read rule refusing the run that would answer a read at a stale       *)
(* state. s1 leads term 1 and commits an entry; s2 or s3 leads term 2 and commits another;   *)
(* then a read comes in at s1, still leading term 1. `run` says which:                       *)
(*   "sticky":   s1's lease rests on s3, so s3 refuses s2's candidacy and the run ends.      *)
(*               Without stickiness s2 wins, and s1 answers from its lease at index 1.       *)
(*   "transfer": s1 hands over to s3, giving its lease up, so s1 can't answer the read.      *)
(*               Keeping the lease, it answers at index 1.                                   *)
(*   "inFlight": the read comes in while s1's round is in flight, acked by s3 before s3      *)
(*               voted for s2: it waits for the next round. Counting that one, it's answered *)
(*               at index 1.                                                                 *)
(* A refused run ends where the rule refuses it; a step that can't be taken otherwise stops  *)
(* the run short, and TLC reports a deadlock, with the step in `pc`. TLC takes all three.    *)
EXTENDS MCRaft

CONSTANTS s1, s2, s3

VARIABLES pc, run

\* The message of type `t` from `f` to `to`, delivered once.
Deliver(t, f, to) ==
    \E m \in msgs :
        /\ m.type = t /\ m.from = f /\ m.to = to
        /\ LET rest == msgs \ {m}
           IN \/ HandleRequestVote(to, m, rest) \/ HandleVote(to, m, rest)
              \/ HandleAppendEntries(to, m, rest) \/ HandleAppendAck(to, m, rest)

Lose(t, f, to) == \E m \in msgs : m.type = t /\ m.from = f /\ m.to = to /\ Drop(m)

Last == 34

\* A step, then the next; or the run's end, where a rule refuses it.
Go(A) == A /\ pc' = pc + 1
End == UNCHANGED vars /\ pc' = Last + 1
GoOrEnd(A) == IF ENABLED A THEN Go(A) ELSE End

Granted(f, to) == \E m \in msgs : m.type = "Vote" /\ m.from = f /\ m.to = to /\ m.granted

\* s1 leads term 1, s2 and s3 having its entry, and commits it.
Commit1 ==
    CASE pc = 1  -> Go(Expire(s1))
      [] pc = 2  -> Go(Expire(s3))
      [] pc = 3  -> Go(StartElection(s1, FALSE))           \* term 1
      [] pc = 4  -> Go(Deliver("RequestVote", s1, s3))
      [] pc = 5  -> Go(Deliver("Vote", s3, s1))
      [] pc = 6  -> Go(BecomeLeader(s1))
      [] pc = 7  -> Go(Lose("RequestVote", s1, s2))
      [] pc = 8  -> Go(ClientRequest(s1))
      [] pc = 9  -> Go(AppendEntries(s1, s2))
      [] pc = 10 -> Go(AppendEntries(s1, s3))
      [] pc = 11 -> Go(Deliver("AppendEntries", s1, s2))
      [] pc = 12 -> Go(Deliver("AppendEntries", s1, s3))
      [] pc = 13 -> Go(Deliver("AppendAck", s2, s1))
      [] pc = 14 -> Go(Deliver("AppendAck", s3, s1))
      [] pc = 15 -> Go(AdvanceCommit(s1))                  \* index 1
      [] pc = 16 -> Go(StartRound(s1))                     \* round 1
      [] pc = 17 -> Go(AppendEntries(s1, s3))
      [] pc = 18 -> Go(Deliver("AppendEntries", s1, s3))

\* Then s1's lease, resting on s1 and s3.
Lease1 ==
    CASE pc = 19 -> Go(Deliver("AppendAck", s3, s1))
      [] pc = 20 -> Go(RenewLease(s1))

\* `l` leads term 2, with `v`'s vote, and commits an entry; then the read comes in at s1.
Commit2(l, v, from) ==
    CASE pc = from     -> Go(Deliver("RequestVote", l, v))
      [] pc = from + 1 -> IF Granted(v, l) THEN Go(Deliver("Vote", v, l)) ELSE End
      [] pc = from + 2 -> Go(BecomeLeader(l))
      [] pc = from + 3 -> Go(Lose("RequestVote", l, s1))
      [] pc = from + 4 -> Go(ClientRequest(l))
      [] pc = from + 5 -> Go(AppendEntries(l, v))
      [] pc = from + 6 -> Go(Deliver("AppendEntries", l, v))
      [] pc = from + 7 -> Go(Deliver("AppendAck", v, l))
      [] pc = from + 8 -> Go(AdvanceCommit(l))             \* index 2
      [] pc = from + 9 -> Go(ReadArrive(s1))

Sticky ==
    IF pc <= 20 THEN IF pc <= 18 THEN Commit1 ELSE Lease1
    ELSE CASE pc = 21 -> Go(Expire(s2))
           [] pc = 22 -> Go(StartElection(s2, FALSE))      \* term 2
           [] pc \in 23..32 -> Commit2(s2, s3, 23)
           [] pc = 33 -> GoOrEnd(ConfirmReads(s1))
           [] pc = 34 -> End

Handover ==
    IF pc <= 20 THEN IF pc <= 18 THEN Commit1 ELSE Lease1
    ELSE CASE pc = 21 -> Go(Transfer(s1, s3))
           [] pc = 22 -> Go(StartElection(s3, TRUE))       \* term 2, handed over to
           [] pc \in 23..32 -> Commit2(s3, s2, 23)
           [] pc = 33 -> GoOrEnd(ConfirmReads(s1))
           [] pc = 34 -> End

\* s3 acks round 1, and stops refusing before s1 hears it: no lease.
InFlight ==
    IF pc <= 18 THEN Commit1
    ELSE CASE pc = 19 -> Go(Expire(s3))
           [] pc = 20 -> Go(Expire(s2))
           [] pc = 21 -> Go(StartElection(s2, FALSE))      \* term 2
           [] pc \in 22..31 -> Commit2(s2, s3, 22)
           [] pc = 32 -> Go(Deliver("AppendAck", s3, s1)) \* round 1, term 1
           [] pc = 33 -> GoOrEnd(ConfirmReads(s1))
           [] pc = 34 -> End

Step == CASE run = "sticky" -> Sticky [] run = "transfer" -> Handover [] run = "inFlight" -> InFlight

\* Each step in turn, then the end, which isn't a deadlock.
TraceNext ==
    IF pc > Last
    THEN UNCHANGED <<vars, pc, run>>
    ELSE Step /\ UNCHANGED run

TraceSpec ==
    Init /\ pc = 1 /\ run \in {"sticky", "transfer", "inFlight"} /\ [][TraceNext]_<<vars, pc, run>>
=============================================================================
