------------------------ MODULE MCDoubtMembersTrace ------------------------
(* One run, step by step, of two torn crashes after a change of members, too deep for a     *)
(* search (27 steps). s1 leads s1, s2 and s3, and commits an entry, then a change adding    *)
(* s4 on s1, s2 and s4; s1 and s2 tear their logs and doubt, so s4 alone still holds the    *)
(* change; s3, which never had it, stands among three voters and gets every vote. Three     *)
(* votes, two in doubt: the rule needs four, so s3 loses and the run ends. Capped at every  *)
(* voter, as it was until #59, s3 wins without the change, and LeaderCompleteness fails. A  *)
(* step that can no longer be taken stops the run short: TLC reports a deadlock, with the   *)
(* step in `pc`.                                                                            *)
EXTENDS MCRaft

CONSTANTS s1, s2, s3, s4

VARIABLE pc

\* The message of type `t` from `f` to `to`, delivered once.
Deliver(t, f, to) ==
    \E m \in msgs :
        /\ m.type = t /\ m.from = f /\ m.to = to
        /\ LET rest == msgs \ {m}
           IN \/ HandleRequestVote(to, m, rest) \/ HandleVote(to, m, rest)
              \/ HandleAppendEntries(to, m, rest) \/ HandleAppendAck(to, m, rest)

Last == 27

Step ==
    CASE pc = 1  -> StartElection(s1, FALSE)                    \* term 1
      [] pc = 2  -> Deliver("RequestVote", s1, s2)
      [] pc = 3  -> Deliver("Vote", s2, s1)
      [] pc = 4  -> BecomeLeader(s1)
      [] pc = 5  -> ClientRequest(s1)
      [] pc = 6  -> AppendEntries(s1, s2)
      [] pc = 7  -> AppendEntries(s1, s3)
      [] pc = 8  -> Deliver("AppendEntries", s1, s2)
      [] pc = 9  -> Deliver("AppendEntries", s1, s3)
      [] pc = 10 -> Deliver("AppendAck", s2, s1)
      [] pc = 11 -> AdvanceCommit(s1)                           \* on s1 and s2
      [] pc = 12 -> ChangeMembers(s1) /\ Config(s1)'.voters = {s1, s2, s3, s4}
      [] pc = 13 -> AppendEntries(s1, s2)
      [] pc = 14 -> AppendEntries(s1, s4)
      [] pc = 15 -> Deliver("AppendEntries", s1, s2)
      [] pc = 16 -> Deliver("AppendEntries", s1, s4)
      [] pc = 17 -> Deliver("AppendAck", s2, s1)
      [] pc = 18 -> Deliver("AppendAck", s4, s1)
      [] pc = 19 -> AdvanceCommit(s1)                           \* the change, on s1, s2 and s4
      [] pc = 20 -> TornCrash(s1)                               \* s2 and s4 still hold it
      [] pc = 21 -> TornCrash(s2)                               \* s4 does
      [] pc = 22 -> StartElection(s3, FALSE)                    \* term 2, of three voters
      [] pc = 23 -> Deliver("RequestVote", s3, s1)
      [] pc = 24 -> Deliver("RequestVote", s3, s2)
      [] pc = 25 -> Deliver("Vote", s1, s3)                     \* in doubt
      [] pc = 26 -> Deliver("Vote", s2, s3)                     \* in doubt
      [] pc = 27 -> IF Won(s3) THEN BecomeLeader(s3) ELSE UNCHANGED vars

\* Each step in turn, then the end, which isn't a deadlock.
TraceNext == IF pc > Last THEN UNCHANGED <<vars, pc>> ELSE Step /\ pc' = pc + 1

TraceSpec == Init /\ pc = 1 /\ [][TraceNext]_<<vars, pc>>
=============================================================================
