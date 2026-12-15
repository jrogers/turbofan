module

public import Veil

/-!
`Elections.lean` with logs (#46): leader completeness, and so state machine safety (no index
committed with two entries), through torn crashes and the doubt rule.

A node's log is always a prefix of the log some leader had (log matching), so it is kept as that
leader's term, `src`, and a length; the log a leader of `T` has had, which only grows, is
`entry T I E` (index `I` holds an entry of term `E`). As in `Elections.lean`, each action allows
at least what its counterparts in `Raft.tla` do:
* `Accept` is `HandleAppendEntries` past its checks: a follower whose log agrees with the leader's
  at the message's last index keeps its log, and otherwise takes the leader's up to it (what
  truncating the conflict and appending gives, given log matching). It acks every index to there.
* `Commit` is `AdvanceCommit`: an entry of the leader's term that a quorum has acked; the entries
  before it are committed with it.
* `Crash` keeps the log. `TornCrash` cuts it, to any shorter length, while every committed entry
  is still held by some node (the fault model's limit: `Held`), and puts the node in doubt: what
  it acked from terms up to now (`doubtSince`) it may have lost. Doubt ends when it takes an
  entry of a later term. A vote cast in doubt is marked (`doubtVote`).
* `BecomeLeader` is `Won`'s doubt rule: a quorum whose votes are not in doubt (a majority and a
  vote more for each in doubt has one), or (`BecomeLeaderByAll`) every server's vote. The second
  is looser than the code, which also wants three voters or more; it is safe given `Held` and a
  fixed membership: a committed entry is held by some voter, and that voter, before voting for a
  candidate without it, held it again only from a later leader, whose own votes came the same
  way, down to a vote the up-to-date check refused (`cap_safe`, `regain`, `regain_req`).

Proving it: an entry its leader had acked is still held by the node, or can no longer be committed
(`lost`), or the node is in doubt about it (`acked_held`). `BecomeLeader` asserts its term's log is
empty, so that quorum intersection is proved once, not in each check. Some checks take cvc5
minutes. Past 42 clauses lean-smt crashes ("cannot translate Type"), so some are merged.
-/

veil module Logs

set_option veil.smt.trust false
-- The doubt rule's clauses take cvc5 more than the default minute.
set_option veil.smt.timeout 300

type server
type term
type index
type quorum
instantiate tot : TotalOrder term
instantiate itot : TotalOrder index

immutable relation member (S : server) (Q : quorum)
-- Term 0, and index 0: before any entry.
immutable individual zeroT : term
immutable individual zeroI : index

function currentTerm (S : server) : term
relation voted (S : server) (T : term) (C : server)
-- `S` voted in `T` (for someone).
relation votedIn (S : server) (T : term)
relation voteMsg (S : server) (C : server) (T : term)
relation elected (L : server) (T : term)
relation isCand (S : server)
relation isLeader (S : server)

-- The log of the leader of `T`, as it has grown: index `I` holds an entry of term `E`.
relation entry (T : term) (I : index) (E : term)
function leaderLen (T : term) : index
-- A node's log: the first `len` entries of `entry (src S)`; `lastTerm`, its last one's term.
function src (S : server) : term
function len (S : server) : index
function lastTerm (S : server) : term
-- A candidate's log when it stood in `T`, as its RequestVote says (`lastTerm`, `lastIndex`).
function reqSrc (C : server) (T : term) : term
function reqLen (C : server) (T : term) : index
function reqLast (C : server) (T : term) : term
-- `S` has acked the leader of `T`'s log up to `I`.
relation acked (S : server) (T : term) (I : index)
-- The leader of `T` committed its log up to `I`.
relation committed (T : term) (I : index)
-- Index `I` is committed in `T`; and `T`'s leader still leads.
relation cmt (T : term) (I : index)
relation leads (T : term)
-- Doubt: the log lost a torn tail, in a crash in `doubtSince`; and a vote that said so.
relation doubt (S : server)
function doubtSince (S : server) : term
relation doubtVote (S : server) (C : server) (T : term)

#gen_state

assumption [quorum_intersection] ∀ (Q1 Q2 : quorum), ∃ S, member S Q1 ∧ member S Q2
assumption [zeroT_least] ∀ (T : term), tot.le zeroT T
assumption [zeroI_least] ∀ (I : index), itot.le zeroI I

-- `S`'s log holds an entry of term `E` at `I`.
ghost relation holds (S : server) (I : index) (E : term) :=
  itot.le I (len S) ∧ entry (src S) I E
-- So did `C`'s log when it stood in `T`.
ghost relation reqHas (C : server) (T : term) (I : index) (E : term) :=
  itot.le I (reqLen C T) ∧ entry (reqSrc C T) I E
-- Index `I` of `T`'s log can never be committed: a quorum moved past `T` without acking it,
ghost relation dead (T : term) (I : index) :=
  ∃ Q, ∀ S, member S Q → (¬ tot.le (currentTerm S) T ∧ ¬ acked S T I)
-- or `T`'s leader no longer leads, and didn't commit it.
ghost relation frozen (T : term) (I : index) := ¬ leads T ∧ ¬ cmt T I
ghost relation lost (T : term) (I : index) := dead T I ∨ frozen T I
-- `S` can never vote for `C` in `T`.
ghost relation cantVote (S : server) (C : server) (T : term) :=
  (tot.le T (currentTerm S) ∧ T ≠ currentTerm S) ∨ (votedIn S T ∧ ¬ voted S T C)

after_init {
  currentTerm S := zeroT
  voted S T C := false
  votedIn S T := false
  cmt T I := false
  leads T := false
  voteMsg S C T := false
  elected L T := false
  isCand S := false
  isLeader S := false
  entry T I E := false
  leaderLen T := zeroI
  src S := zeroT
  len S := zeroI
  lastTerm S := zeroT
  reqSrc C T := zeroT
  reqLen C T := zeroI
  reqLast C T := zeroT
  doubtSince S := zeroT
  acked S T I := false
  committed T I := false
  doubt S := false
  doubtVote S C T := false
}

-- StartElection(i): a later term, its own vote in it, and its log in its RequestVote.
action StartElection (i : server) (t : term) {
  require tot.le (currentTerm i) t ∧ t ≠ currentTerm i
  require ¬ votedIn i t ∨ voted i t i
  -- A leader steps down first (`StepDown`).
  require ¬ isLeader i
  currentTerm i := t
  voted i t i := true
  votedIn i t := true
  voteMsg i i t := true
  doubtVote i i t := doubt i
  isCand i := true
  reqSrc i t := src i
  reqLen i t := len i
  reqLast i t := lastTerm i
}

-- A later term met in a message (`StepDownTo`).
action TakeTerm (i : server) (t : term) {
  require tot.le (currentTerm i) t ∧ t ≠ currentTerm i
  if isLeader i then
    leads (currentTerm i) := false
  currentTerm i := t
  isCand i := false
  isLeader i := false
}

-- Check-quorum, or any other reason to stop leading or standing.
action StepDown (i : server) {
  if isLeader i then
    leads (currentTerm i) := false
  isCand i := false
  isLeader i := false
}

-- Crash(i): the log kept; still in doubt if it was, since now.
action Crash (i : server) {
  if isLeader i then
    leads (currentTerm i) := false
  isCand i := false
  isLeader i := false
  if doubt i then
    doubtSince i := currentTerm i
}

-- TornCrash(i): the log cut to `k`, while every committed entry is still held by some node.
action TornCrash (i : server) (k : index) {
  require itot.le k (len i) ∧ k ≠ len i
  require ∀ T N, committed T N →
    (∃ S, S ≠ i ∧ holds S N T) ∨ (itot.le N k ∧ entry (src i) N T)
  let e :| (k = zeroI ∧ e = zeroT) ∨ (k ≠ zeroI ∧ entry (src i) k e)
  if isLeader i then
    leads (currentTerm i) := false
  len i := k
  lastTerm i := e
  isCand i := false
  isLeader i := false
  doubt i := true
  doubtSince i := currentTerm i
}

-- HandleRequestVote(i, m, rest), when it grants: to a candidate whose log is up to date.
action GrantVote (i : server) (c : server) (t : term) {
  require voteMsg c c t
  require tot.le (currentTerm i) t
  require ¬ votedIn i t ∨ voted i t c
  require (tot.le (lastTerm i) (reqLast c t) ∧ lastTerm i ≠ reqLast c t) ∨
    (lastTerm i = reqLast c t ∧ itot.le (len i) (reqLen c t))
  if t ≠ currentTerm i then
    if isLeader i then
      leads (currentTerm i) := false
    isCand i := false
    isLeader i := false
  currentTerm i := t
  voted i t c := true
  votedIn i t := true
  voteMsg i c t := true
  doubtVote i c t := doubt i
}

-- BecomeLeader(i), once it has `Won`: a majority, and a vote more for each in doubt, so the votes
-- not in doubt a majority; or (`BecomeLeaderByAll`) every voter's. Its log becomes the log of its
-- term's leader.
action BecomeLeader (i : server) (q : quorum) {
  require isCand i
  let t := currentTerm i
  require ∀ S, member S q → voteMsg S i t ∧ ¬ doubtVote S i t
  -- Proved once here (quorums intersect), not again in each invariant's check.
  assert ∀ I E, ¬ entry t I E
  elected i t := true
  leads t := true
  isCand i := false
  isLeader i := true
  entry t I E := decide $ itot.le I (len i) ∧ entry (src i) I E
  leaderLen t := len i
  acked i t I := decide $ I ≠ zeroI ∧ itot.le I (len i)
  src i := t
}

action BecomeLeaderByAll (i : server) {
  require isCand i
  let t := currentTerm i
  require ∀ S, voteMsg S i t
  -- Proved once here (quorums intersect), not again in each invariant's check.
  assert ∀ I E, ¬ entry t I E
  elected i t := true
  leads t := true
  isCand i := false
  isLeader i := true
  entry t I E := decide $ itot.le I (len i) ∧ entry (src i) I E
  leaderLen t := len i
  acked i t I := decide $ I ≠ zeroI ∧ itot.le I (len i)
  src i := t
}

-- ClientRequest(i) (or ChangeMembers): an entry of its term, at the next index.
action ClientRequest (i : server) (j : index) {
  require isLeader i
  require itot.le (len i) j ∧ len i ≠ j
  require ∀ K, itot.le (len i) K ∧ len i ≠ K → itot.le j K
  let t := currentTerm i
  entry t j t := true
  leaderLen t := j
  len i := j
  lastTerm i := t
  acked i t j := true
  if doubt i ∧ tot.le (doubtSince i) t ∧ doubtSince i ≠ t then
    doubt i := false
}

-- HandleAppendEntries(i, m, rest) when it accepts, from the leader of `t`, up to `m`.
action Accept (i : server) (t : term) (m : index) {
  require ∃ L, elected L t
  require tot.le (currentTerm i) t
  require m ≠ zeroI ∧ itot.le m (leaderLen t)
  let e :| entry t m e
  if ¬ (itot.le m (len i) ∧ entry (src i) m e) then
    src i := t
    len i := m
    lastTerm i := e
    if doubt i ∧ tot.le (doubtSince i) e ∧ doubtSince i ≠ e then
      doubt i := false
  if isLeader i then
    leads (currentTerm i) := false
  currentTerm i := t
  isCand i := false
  isLeader i := false
  acked i t I := decide $ acked i t I ∨ (I ≠ zeroI ∧ itot.le I m)
}

-- AdvanceCommit(i): an entry of its term that a quorum acked.
action Commit (i : server) (q : quorum) (n : index) {
  require isLeader i
  require entry (currentTerm i) n (currentTerm i)
  require ∀ S, member S q → acked S (currentTerm i) n
  committed (currentTerm i) n := true
  cmt (currentTerm i) I := decide $ cmt (currentTerm i) I ∨ (I ≠ zeroI ∧ itot.le I n)
}

-- LeaderCompleteness: a leader of a later term has every committed entry.
safety [LeaderCompleteness]
  committed T N ∧ elected L T2 ∧ tot.le T T2 ∧ T ≠ T2 ∧ itot.le J N ∧ entry T J E → entry T2 J E
-- StateMachineSafety: no index is committed with two entries.
safety [StateMachineSafety]
  committed T1 N1 ∧ committed T2 N2 ∧ itot.le J N1 ∧ itot.le J N2 ∧ entry T1 J E1 ∧ entry T2 J E2 →
  E1 = E2

-- Elections.
invariant [ElectionSafety] elected L1 T ∧ elected L2 T → L1 = L2
invariant [vote_once] voted S T C1 ∧ voted S T C2 → C1 = C2
invariant [voted_in] voted S T C → votedIn S T
invariant [msg_voted] voteMsg S C T → voted S T C
invariant [msg_requested] voteMsg S C T → voteMsg C C T
invariant [msg_term] voteMsg S C T → tot.le T (currentTerm S) ∧ T ≠ zeroT
invariant [elected_by_quorum] elected L T → ∃ Q, ∀ S, member S Q → voteMsg S L T
invariant [elected_stood] elected L T → voteMsg L L T

-- Roles.
invariant [doubt_vote] doubtVote S C T → voteMsg S C T

invariant [cand_req] isCand S →
  voteMsg S S (currentTerm S) ∧ src S = reqSrc S (currentTerm S) ∧
  len S = reqLen S (currentTerm S) ∧ lastTerm S = reqLast S (currentTerm S) ∧
  src S ≠ currentTerm S
-- and with a quorum's votes, its term's log is still empty (quorums intersect).
invariant [cand_not_elected] isCand S → ¬ elected S (currentTerm S) ∧
  ((∀ X, member X Q → voteMsg X S (currentTerm S)) → ¬ entry (currentTerm S) I E)
invariant [leader_leads] isLeader L → leads (currentTerm L)
invariant [leads_elected] leads T → ∃ L, elected L T
invariant [leads_leader] leads T ∧ elected L T → isLeader L ∧ currentTerm L = T
invariant [leader_log] isLeader S →
  elected S (currentTerm S) ∧ src S = currentTerm S ∧ len S = leaderLen (currentTerm S)

-- Leaders' logs.
invariant [entry_elected] entry T I E → ∃ L, elected L T
invariant [entry_index] entry T I E → I ≠ zeroI ∧ itot.le I (leaderLen T)
invariant [entry_term] entry T I E → tot.le E T ∧ E ≠ zeroT
invariant [entry_fun] entry T I E1 ∧ entry T I E2 → E1 = E2
invariant [entry_sorted] entry T I E1 ∧ entry T J E2 ∧ itot.le I J → tot.le E1 E2
invariant [entry_origin] entry T I E → entry E I E
invariant [entry_matching] entry T I E ∧ itot.le J I → (entry T J X ↔ entry E J X)

-- Nodes' logs, and candidates' as they stood.
invariant [log_last] len S ≠ zeroI → entry (src S) (len S) (lastTerm S)
invariant [log_empty] tot.le (src S) (currentTerm S) ∧ (len S = zeroI → lastTerm S = zeroT)
invariant [req_last] voteMsg C C T ∧ reqLen C T ≠ zeroI → entry (reqSrc C T) (reqLen C T) (reqLast C T)
invariant [req_empty] voteMsg C C T ∧ reqLen C T = zeroI → reqLast C T = zeroT
invariant [req_before] voteMsg C C T → tot.le (reqLast C T) T ∧ reqLast C T ≠ T

-- Acks and commits.
invariant [acked_index] acked S T I → I ≠ zeroI ∧ itot.le I (leaderLen T) ∧ tot.le T (currentTerm S)
invariant [leader_req] elected L T ∧ entry T I E ∧ E ≠ T → reqHas L T I E
invariant [req_leader] elected L T ∧ reqHas L T I E → entry T I E
invariant [acked_elected] acked S T I → ∃ L, elected L T
invariant [committed_cmt] (committed T N ∧ I ≠ zeroI ∧ itot.le I N → cmt T I) ∧
  (cmt T I → ∃ M, committed T M ∧ itot.le I M)
invariant [committed_acked] committed T N → entry T N T ∧ ∃ Q, ∀ S, member S Q → acked S T N

-- Why: an entry acked in its term is still held, unless it can never be committed; so is it in
-- the log of a candidate that node then voted for, and in the log of each later leader.
invariant [acked_held] acked S T I ∧ entry T I T →
  holds S I T ∨ lost T I ∨ (doubt S ∧ tot.le T (doubtSince S))
invariant [vote_had] voteMsg S C T2 ∧ acked S T I ∧ entry T I T ∧ tot.le T T2 ∧ T ≠ T2 →
  reqHas C T2 I T ∨ lost T I ∨ doubtVote S C T2
invariant [leader_had] elected L T2 ∧ tot.le T T2 ∧ T ≠ T2 ∧ entry T I T → entry T2 I T ∨ lost T I

-- Why every voter's votes are enough: a committed entry is always held by some node; and while a
-- candidate lacking it stands, by one that hasn't voted for it, or by a voter that can't. A
-- holder that voted for it held the entry only since, from a later leader: and that leader's
-- election had a voter that can't, or a voter that got the entry again from one later still.
invariant [committed_held] committed T N → ∃ S, holds S N T
invariant [cap_safe] committed T N ∧ tot.le T T2 ∧ T ≠ T2 ∧ voteMsg C C T2 ∧ ¬ reqHas C T2 N T →
  ∃ S, ¬ voteMsg S C T2 ∧ (holds S N T ∨ cantVote S C T2)
invariant [regain] holds S N T ∧ entry T N T ∧ voteMsg S C T2 ∧ tot.le T T2 ∧ T ≠ T2 ∧
  ¬ reqHas C T2 N T → lost T N ∨ ∃ S2, ¬ voteMsg S2 C T2 ∧ cantVote S2 C T2
invariant [regain_req] voteMsg L L T3 ∧ reqHas L T3 N T ∧ entry T N T ∧ voteMsg L C T2 ∧
  tot.le T T2 ∧ T ≠ T2 ∧ tot.le T2 T3 ∧ T2 ≠ T3 ∧ ¬ reqHas C T2 N T →
  lost T N ∨ ∃ S2, ¬ voteMsg S2 C T2 ∧ cantVote S2 C T2

#gen_spec

#check_invariants

-- Not vacuous: an entry can be committed (by a leader its own quorum, if quorums may be one node).
sat trace { }
sat trace {
  StartElection
  BecomeLeader
  ClientRequest
  Commit
  assert (∃ t n, committed t n)
}

end Logs
