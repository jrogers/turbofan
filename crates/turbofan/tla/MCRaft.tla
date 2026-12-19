---------------------------- MODULE MCRaft ----------------------------
(* Raft, bounded for TLC: the servers interchangeable where they are, and at most MaxMsgs *)
(* messages in flight at once.                                                            *)
EXTENDS Raft, TLC

CONSTANT MaxMsgs

Symmetry == Permutations(Server)

\* The members a cluster starts with are interchangeable, not one that joins.
InitialSymmetry == Permutations(Initial)

Bounded == Cardinality(msgs) <= MaxMsgs

\* A search too big to finish, cut at a depth: the states of its first Depth steps (a model
\* may set its own: `Depth = 26`).
Depth == 30
Shallow == TLCGet("level") <= Depth

\* Reads: none; by rounds alone; by a lease, a round's; and a lease given up by a transfer.
NoReads == [max |-> 0, rounds |-> 0, leases |-> FALSE, transfers |-> 0]
RoundReads == [max |-> 1, rounds |-> 2, leases |-> FALSE, transfers |-> 0]
LeaseReads == [max |-> 1, rounds |-> 1, leases |-> TRUE, transfers |-> 0]
TransferReads == [max |-> 1, rounds |-> 1, leases |-> TRUE, transfers |-> 1]
=============================================================================
