module

public import Veil

/-!
`Logs.lean` with changes of members (#46, #59): election safety and leader completeness through
single-server changes, torn crashes and the doubt rule together, for any number of servers.

Doubt is as in `Logs.lean`: a torn crash cuts the log to any length, even the last copy of a
committed entry, and marks the node's votes until it takes an entry of a later term. An election
takes a quorum, of the candidate's configuration, of votes not in doubt (`Won`, by
`aeneas/Turbofan/Proofs.lean`'s `won_doubt_rule`). So each argument from a vote holds as it does
without torn crashes, and only what a node has acked (`acked_held`) needs to except a doubter.
Every voter's votes instead, some in doubt, wouldn't do: `tla/MCDoubtMembersTrace.tla`.

A configuration matters here only through its quorums: majorities of its voters. Learners'
votes and acks never count, so they need no modelling; that one may stand is allowed (more than
the code). Two configurations a change apart (`adj`: a voter added or removed, or a role
changed) have intersecting quorums, as does each with itself. The configuration in effect after
the first `I` entries of `T`'s leader's log is `cfgAt T I`: `c0`, the initial members', until a
`Members` entry. A node's configuration is its log's, at its length, in effect as appended.
`ChangeMembers` is a change once the leader has committed an entry of its term with the
configuration it has now (so the last change committed, too).

Why it's enough: two logs that both hold every entry committed in an earlier term have
configurations equal or a change apart, so their quorums intersect. A change needs a commit, in
its leader's term, of an entry with its parent configuration (`born_at`). So one log can't run
two changes past the other (the second's commit carries the first), and two sibling changes
can't both be in them: the later's commit would sit after the earlier's entry, in a log of terms
in order. `BecomeLeader` asserts both, then the lemmas its invariants need.
-/

-- Hand proofs below: lean-smt can't translate the state's `CanonicalField` types, so unfold them
-- first; `smt_leaf` hands a goal, its hypotheses pruned, to cvc5.
open Lean Elab Tactic in
elab "unfold_cf" : tactic => liftMetaTactic1 fun g => some <$> Veil.Synthesizer.unfoldCanonicalFields g
macro "smt_leaf" : tactic =>
  `(tactic| ((try simp only [Bool.not_eq_true] at *); unfold_cf; veil_intro_ho; veil_fol !; veil_smt))

veil module Members

set_option veil.smt.trust false
set_option synthInstance.maxHeartbeats 400000

type server
type term
type index
type quorum
type config
instantiate tot : TotalOrder term
instantiate itot : TotalOrder index

immutable relation member (S : server) (Q : quorum)
-- `Q` is a quorum of `C`; `C2` is a change from `C1`.
immutable relation qcfg (Q : quorum) (C : config)
immutable relation adj (C1 : config) (C2 : config)
immutable individual c0 : config
-- Term 0, and index 0: before any entry.
immutable individual zeroT : term
immutable individual zeroI : index

function currentTerm (S : server) : term
relation voted (S : server) (T : term) (C : server)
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
-- The leader of `T` has committed something.
relation hasCommit (T : term)
-- One such commit's index.
function cmtAt (T : term) : index
-- The configuration after the first `I` entries of the leader of `T`'s log.
function cfgAt (T : term) (I : index) : config
-- The leader of `T` committed up to `I` with a quorum of `C`.
relation cmtIn (T : term) (I : index) (C : config)
-- Its log's length then: `C` is the configuration there.
function cmtLen (T : term) (I : index) (C : config) : index
-- Each change's configuration: made by the leader of `bT C` at `bI C`, from `par C`, allowed by
-- its commit up to `wN C` (with `par C`).
relation born (C : config)
function par (C : config) : config
function bT (C : config) : term
function bI (C : config) : index
function wN (C : config) : index
-- Ghost: the least term after each with a leader, once there is one (`hasNext`), and its
-- leader, for arguments that take the first leader after a term.
relation hasNext (T : term)
function nextL (T : term) : term
function nextW (T : term) : server
-- Likewise the greatest term before each with a leader (`hasPrev`), and its leader.
relation hasPrev (T : term)
function prevL (T : term) : term
function prevW (T : term) : server
-- Doubt: the log lost a torn tail, in a crash in `doubtSince`; and a vote that said so.
relation doubt (S : server)
function doubtSince (S : server) : term
relation doubtVote (S : server) (C : server) (T : term)

#gen_state

assumption [quorum_intersection] ∀ (Q1 Q2 : quorum) (C1 C2 : config),
  qcfg Q1 C1 ∧ qcfg Q2 C2 ∧ (C1 = C2 ∨ adj C1 C2 ∨ adj C2 C1) → ∃ S, member S Q1 ∧ member S Q2
-- Each configuration has a voter, so a quorum.
assumption [quorum_exists] ∀ (C : config), ∃ Q, qcfg Q C
assumption [zeroT_least] ∀ (T : term), tot.le zeroT T
assumption [zeroI_least] ∀ (I : index), itot.le zeroI I

-- `S`'s log holds an entry of term `E` at `I`.
ghost relation holds (S : server) (I : index) (E : term) :=
  itot.le I (len S) ∧ entry (src S) I E
-- So did `C`'s log when it stood in `T`.
ghost relation reqHas (C : server) (T : term) (I : index) (E : term) :=
  itot.le I (reqLen C T) ∧ entry (reqSrc C T) I E
-- Each quorum of the configuration `T`'s leader has has a member past `T` that acked none of its
-- entries of `T`, and it has committed nothing: it can commit nothing, so change nothing.
ghost relation idle (T : term) :=
  ¬ hasCommit T ∧ ∀ Q, qcfg Q (cfgAt T (leaderLen T)) →
    ∃ S, member S Q ∧ ¬ tot.le (currentTerm S) T ∧ ∀ N, entry T N T → ¬ acked S T N
-- The leader of `T` can commit nothing new: a quorum of its configuration has moved past `T`; or
-- of the one before, without acking the change; or it is idle.
ghost relation fenced (T : term) :=
  (∃ Q, qcfg Q (cfgAt T (leaderLen T)) ∧ ∀ S, member S Q → ¬ tot.le (currentTerm S) T) ∨
  (born (cfgAt T (leaderLen T)) ∧ ∃ Q, qcfg Q (par (cfgAt T (leaderLen T))) ∧
    ∀ S, member S Q → ¬ tot.le (currentTerm S) T ∧ ¬ acked S T (bI (cfgAt T (leaderLen T)))) ∨
  idle T
-- Index `I` of `T`'s log can never be committed: as `fenced`, with those members not having acked
-- it (or, the parent's quorum, the change if it is before `I`).
ghost relation dead (T : term) (I : index) :=
  (∃ Q, qcfg Q (cfgAt T (leaderLen T)) ∧
    ∀ S, member S Q → ¬ tot.le (currentTerm S) T ∧ ¬ acked S T I) ∨
  (born (cfgAt T (leaderLen T)) ∧ ∃ Q, qcfg Q (par (cfgAt T (leaderLen T))) ∧
    ∀ S, member S Q → ¬ tot.le (currentTerm S) T ∧
      (itot.le I (bI (cfgAt T (leaderLen T))) → ¬ acked S T I) ∧
      (itot.le (bI (cfgAt T (leaderLen T))) I → ¬ acked S T (bI (cfgAt T (leaderLen T))))) ∨
  idle T

after_init {
  currentTerm S := zeroT
  voted S T C := false
  voteMsg S C T := false
  elected L T := false
  isCand S := false
  isLeader S := false
  entry T I E := false
  leaderLen T := zeroI
  src S := zeroT
  len S := zeroI
  lastTerm S := zeroT
  acked S T I := false
  committed T I := false
  hasCommit T := false
  cmtAt T := zeroI
  cfgAt T I := c0
  cmtIn T I C := false
  cmtLen T I C := zeroI
  born C := false
  par C := c0
  bT C := zeroT
  bI C := zeroI
  wN C := zeroI
  hasNext T := false
  nextL T := zeroT
  hasPrev T := false
  prevL T := zeroT
  doubt S := false
  doubtSince S := zeroT
  doubtVote S C T := false
}

-- StartElection(i): a later term, its own vote in it, and its log in its RequestVote.
action StartElection (i : server) (t : term) {
  require tot.le (currentTerm i) t ∧ t ≠ currentTerm i
  require ∀ C, voted i t C → C = i
  currentTerm i := t
  voted i t i := true
  voteMsg i i t := true
  doubtVote i i t := doubt i
  isCand i := true
  isLeader i := false
  reqSrc i t := src i
  reqLen i t := len i
  reqLast i t := lastTerm i
}

-- A later term met in a message (`StepDownTo`).
action TakeTerm (i : server) (t : term) {
  require tot.le (currentTerm i) t ∧ t ≠ currentTerm i
  currentTerm i := t
  isCand i := false
  isLeader i := false
}

-- Check-quorum, or any other reason to stop leading or standing.
action StepDown (i : server) {
  isCand i := false
  isLeader i := false
}

-- Crash(i): the log kept; still in doubt if it was, since now (`doubtSince` says nothing if not).
action Crash (i : server) {
  isCand i := false
  isLeader i := false
  doubtSince i := currentTerm i
}

-- TornCrash(i): the log cut to `k`.
action TornCrash (i : server) (k : index) {
  require itot.le k (len i) ∧ k ≠ len i
  let e :| (k = zeroI ∧ e = zeroT) ∨ (k ≠ zeroI ∧ entry (src i) k e)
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
  require ∀ C, voted i t C → C = c
  require (tot.le (lastTerm i) (reqLast c t) ∧ lastTerm i ≠ reqLast c t) ∨
    (lastTerm i = reqLast c t ∧ itot.le (len i) (reqLen c t))
  if t ≠ currentTerm i then
    isCand i := false
    isLeader i := false
  currentTerm i := t
  voted i t c := true
  voteMsg i c t := true
  doubtVote i c t := doubt i
}

-- BecomeLeader(i), with a quorum's votes; its log becomes the log of its term's leader.
action BecomeLeader (i : server) (q : quorum) {
  require isCand i
  require qcfg q (cfgAt (src i) (len i))
  require ∀ S, member S q → voteMsg S i (currentTerm i)
  require ∀ S, member S q → ¬ doubtVote S i (currentTerm i)
  let t := currentTerm i
  -- Asserted in the order they're proved, each from those before: this log, and any of a leader
  -- of this term, has each entry committed in an earlier one (leader completeness, of the state
  -- before this step); so this term has no leader yet (election safety).
  assert ∀ L T0 N J E, (L = i ∨ elected L t) ∧ committed T0 N ∧ tot.le T0 t ∧ T0 ≠ t ∧
    itot.le J N ∧ entry T0 J E → reqHas L t J E
  assert ∀ L, ¬ elected L t
  -- Lemma, proved once here: an earlier leader not yet fenced has the configuration this log has,
  -- or this log's is the one before it and no voter acked the change, or one a change apart and
  -- that leader committed nothing and no voter acked an entry of its term.
  assert ∀ T, (∃ L, elected L T) ∧ tot.le T t ∧ T ≠ t ∧ ¬ fenced T →
    cfgAt (src i) (len i) = cfgAt T (leaderLen T) ∨
    (born (cfgAt T (leaderLen T)) ∧ cfgAt (src i) (len i) = par (cfgAt T (leaderLen T)) ∧
      ∀ S, member S q → ¬ acked S T (bI (cfgAt T (leaderLen T)))) ∨
    (¬ hasCommit T ∧
      (adj (cfgAt (src i) (len i)) (cfgAt T (leaderLen T)) ∨
        adj (cfgAt T (leaderLen T)) (cfgAt (src i) (len i))) ∧
      ∀ S N, member S q ∧ entry T N T → ¬ acked S T N)
  -- And each entry of an earlier leader's own term this log lacks is dead.
  assert ∀ T I, (∃ L, elected L T) ∧ tot.le T t ∧ T ≠ t ∧ entry T I T ∧
      ¬ (itot.le I (len i) ∧ entry (src i) I T) → dead T I
  -- And a leader of a later term fences this one from the start: each quorum of this log's
  -- configuration has a node past it.
  assert (∃ L T2, elected L T2 ∧ tot.le t T2 ∧ t ≠ T2) →
    ∀ Q, qcfg Q (cfgAt (src i) (len i)) → ∃ S, member S Q ∧ ¬ tot.le (currentTerm S) t
  elected i t := true
  isCand i := false
  isLeader i := true
  entry t I E := decide $ itot.le I (len i) ∧ entry (src i) I E
  leaderLen t := len i
  cfgAt t I := cfgAt (src i) I
  acked i t I := decide $ I ≠ zeroI ∧ itot.le I (len i)
  src i := t
  nextW T := if tot.le T t ∧ T ≠ t ∧ (hasNext T → tot.le t (nextL T)) then i else nextW T
  nextL T := if tot.le T t ∧ T ≠ t ∧ (hasNext T → tot.le t (nextL T)) then t else nextL T
  hasNext T := decide $ hasNext T ∨ (tot.le T t ∧ T ≠ t)
  prevW T := if tot.le t T ∧ T ≠ t ∧ (hasPrev T → tot.le (prevL T) t) then i else prevW T
  prevL T := if tot.le t T ∧ T ≠ t ∧ (hasPrev T → tot.le (prevL T) t) then t else prevL T
  hasPrev T := decide $ hasPrev T ∨ (tot.le t T ∧ T ≠ t)
}

-- ClientRequest(i): an entry of its term, at the next index.
action ClientRequest (i : server) (j : index) {
  require isLeader i
  require itot.le (len i) j ∧ len i ≠ j
  require ∀ K, itot.le (len i) K ∧ len i ≠ K → itot.le j K
  let t := currentTerm i
  entry t j t := true
  cfgAt t j := cfgAt t (len i)
  leaderLen t := j
  len i := j
  lastTerm i := t
  acked i t j := true
  doubt i := decide $ doubt i ∧ ¬ (tot.le (doubtSince i) t ∧ doubtSince i ≠ t)
}

-- ChangeMembers(i): a `Members` entry, a change from what it has, in effect as appended.
action ChangeMembers (i : server) (j : index) (c : config) {
  require isLeader i
  require itot.le (len i) j ∧ len i ≠ j
  require ∀ K, itot.le (len i) K ∧ len i ≠ K → itot.le j K
  let t := currentTerm i
  require adj (cfgAt t (len i)) c
  -- Each change a configuration of its own (a version), so the one it has now is the last change's.
  require ∀ T I, cfgAt T I ≠ c
  let n :| cmtIn t n (cfgAt t (len i)) ∧ cfgAt t n = cfgAt t (len i)
  -- Lemma, proved once here: having committed in this configuration, the leader is fenced, and
  -- its entries dead, only by a quorum of it.
  assert fenced t →
    ∃ Q, qcfg Q (cfgAt t (len i)) ∧ ∀ S, member S Q → ¬ tot.le (currentTerm S) t
  assert ∀ I, entry t I t ∧ dead t I →
    ∃ Q, qcfg Q (cfgAt t (len i)) ∧ ∀ S, member S Q → ¬ tot.le (currentTerm S) t ∧ ¬ acked S t I
  born c := true
  par c := cfgAt t (len i)
  bT c := t
  bI c := j
  wN c := n
  entry t j t := true
  cfgAt t j := c
  leaderLen t := j
  len i := j
  lastTerm i := t
  acked i t j := true
  doubt i := decide $ doubt i ∧ ¬ (tot.le (doubtSince i) t ∧ doubtSince i ≠ t)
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
    doubt i := decide $ doubt i ∧ ¬ (tot.le (doubtSince i) e ∧ doubtSince i ≠ e)
  currentTerm i := t
  isCand i := false
  isLeader i := false
  acked i t I := decide $ acked i t I ∨ (I ≠ zeroI ∧ itot.le I m)
}

-- AdvanceCommit(i): an entry of its term that a quorum acked.
action Commit (i : server) (q : quorum) (n : index) {
  require isLeader i
  require entry (currentTerm i) n (currentTerm i)
  require qcfg q (cfgAt (currentTerm i) (len i))
  require ∀ S, member S q → acked S (currentTerm i) n
  committed (currentTerm i) n := true
  hasCommit (currentTerm i) := true
  cmtAt (currentTerm i) := n
  cmtIn (currentTerm i) n (cfgAt (currentTerm i) (len i)) := true
  cmtLen (currentTerm i) n (cfgAt (currentTerm i) (len i)) := len i
}

-- LeaderCompleteness: a leader of a later term has every committed entry.
invariant [LeaderCompleteness]
  committed T N ∧ elected L T2 ∧ tot.le T T2 ∧ T ≠ T2 ∧ itot.le J N ∧ entry T J E → entry T2 J E

-- Elections.
invariant [ElectionSafety] elected L1 T ∧ elected L2 T → L1 = L2
invariant [vote_once] voted S T C1 ∧ voted S T C2 → C1 = C2
invariant [msg_voted] voteMsg S C T → voted S T C
invariant [msg_requested] voteMsg S C T → voteMsg C C T
invariant [msg_term] voteMsg S C T → tot.le T (currentTerm S)
invariant [elected_by_quorum] elected L T →
  ∃ Q, qcfg Q (cfgAt (reqSrc L T) (reqLen L T)) ∧ ∀ S, member S Q → voteMsg S L T
invariant [elected_stood] elected L T → voteMsg L L T
invariant [term_past_zero] voteMsg S C T → T ≠ zeroT

-- Roles.
invariant [cand_req] isCand S →
  voteMsg S S (currentTerm S) ∧ src S = reqSrc S (currentTerm S) ∧
  len S = reqLen S (currentTerm S) ∧ lastTerm S = reqLast S (currentTerm S)
invariant [cand_not_elected] isCand S → ¬ elected S (currentTerm S)
invariant [leader_log] isLeader S →
  elected S (currentTerm S) ∧ src S = currentTerm S ∧ len S = leaderLen (currentTerm S)

-- Leaders' logs.
invariant [entry_elected] entry T I E → ∃ L, elected L T
invariant [entry_index] entry T I E → I ≠ zeroI ∧ itot.le I (leaderLen T)
invariant [entry_term] entry T I E → tot.le E T ∧ E ≠ zeroT
invariant [entry_fun] entry T I E1 ∧ entry T I E2 → E1 = E2
invariant [entry_sorted] entry T I E1 ∧ entry T J E2 ∧ itot.le I J → tot.le E1 E2
invariant [entry_full] elected L T ∧ I ≠ zeroI ∧ itot.le I (leaderLen T) → ∃ E, entry T I E
invariant [entry_origin] entry T I E → entry E I E
invariant [entry_matching] entry T I E ∧ itot.le J I → (entry T J X ↔ entry E J X)

-- Nodes' logs, and candidates' as they stood.
invariant [log_last] len S ≠ zeroI → entry (src S) (len S) (lastTerm S)
invariant [log_empty] len S = zeroI → lastTerm S = zeroT
invariant [log_src] tot.le (src S) (currentTerm S)
invariant [req_last] voteMsg C C T ∧ reqLen C T ≠ zeroI → entry (reqSrc C T) (reqLen C T) (reqLast C T)
invariant [req_empty] voteMsg C C T ∧ reqLen C T = zeroI → reqLast C T = zeroT
invariant [req_before] voteMsg C C T → tot.le (reqLast C T) T ∧ reqLast C T ≠ T

-- Acks and commits.
invariant [acked_index] acked S T I → I ≠ zeroI ∧ itot.le I (leaderLen T) ∧ tot.le T (currentTerm S)
invariant [acked_elected] acked S T I → ∃ L, elected L T
invariant [leader_acked] isLeader S ∧ I ≠ zeroI ∧ itot.le I (len S) → acked S (currentTerm S) I
invariant [acked_prefix] acked S T N ∧ I ≠ zeroI ∧ itot.le I N → acked S T I
invariant [committed_in] committed T N → ∃ C, cmtIn T N C
invariant [cmt_acked] cmtIn T N C →
  committed T N ∧ entry T N T ∧ ∃ Q, qcfg Q C ∧ ∀ S, member S Q → acked S T N

-- Configurations.
invariant [cfg_zero] cfgAt T zeroI = c0 ∧ ¬ born c0
invariant [cfg_matching] entry T I E ∧ itot.le J I → cfgAt T J = cfgAt E J
invariant [cfg_born] cfgAt T I ≠ c0 → born (cfgAt T I)
invariant [born_at] born C →
  cfgAt (bT C) (bI C) = C ∧ entry (bT C) (bI C) (bT C) ∧ adj (par C) C ∧
  cmtIn (bT C) (wN C) (par C) ∧ cfgAt (bT C) (wN C) = par C ∧
  itot.le (wN C) (bI C) ∧ wN C ≠ bI C
invariant [born_between] born C ∧ itot.le (wN C) J ∧ itot.le J (bI C) ∧ J ≠ bI C →
  cfgAt (bT C) J = par C
invariant [cfg_c0] (∃ L, elected L T) ∧ itot.le I (leaderLen T) ∧ cfgAt T I = c0 ∧
  itot.le J I → cfgAt T J = c0
-- In a leader's log, a configuration from its `Members` entry on.
invariant [cfg_from] (∃ L, elected L T) ∧ itot.le I (leaderLen T) ∧ cfgAt T I ≠ c0 →
  itot.le (bI (cfgAt T I)) I ∧ entry T (bI (cfgAt T I)) (bT (cfgAt T I)) ∧
  ∀ J, itot.le (bI (cfgAt T I)) J ∧ itot.le J I → cfgAt T J = cfgAt T I

invariant [has_commit] (committed T N → hasCommit T) ∧ (hasCommit T → committed T (cmtAt T))
invariant [cmt_cfg] cmtIn T N C →
  itot.le N (cmtLen T N C) ∧ itot.le (cmtLen T N C) (leaderLen T) ∧ cfgAt T (cmtLen T N C) = C

-- Why: an entry acked in its term is still held, unless it can never be committed; so is it in
-- the log of a candidate that node then voted for, and in the log of each later leader.
invariant [acked_held] acked S T I ∧ entry T I T →
  holds S I T ∨ dead T I ∨ (doubt S ∧ tot.le T (doubtSince S))
invariant [vote_had] voteMsg S C T2 ∧ acked S T I ∧ entry T I T ∧ tot.le T T2 ∧ T ≠ T2 →
  reqHas C T2 I T ∨ dead T I ∨ doubtVote S C T2
invariant [stale_fenced] elected L T ∧ elected L2 T2 ∧ tot.le T T2 ∧ T ≠ T2 → fenced T
invariant [leader_had] elected L T2 ∧ tot.le T T2 ∧ T ≠ T2 ∧ entry T I T → entry T2 I T ∨ dead T I

-- The first leader after a term (ghost).
invariant [next_elected] hasNext T → elected (nextW T) (nextL T) ∧ tot.le T (nextL T) ∧ T ≠ nextL T
invariant [next_least] elected L T2 ∧ tot.le T T2 ∧ T ≠ T2 → hasNext T ∧ tot.le (nextL T) T2

-- A leader's log is its request's up to the request's length, of its own term after.
invariant [req_src] voteMsg C C T → tot.le (reqSrc C T) T ∧ reqSrc C T ≠ T
invariant [leader_req] elected L T ∧ itot.le J (reqLen L T) →
  (entry T J E ↔ entry (reqSrc L T) J E) ∧ cfgAt T J = cfgAt (reqSrc L T) J
invariant [leader_own] elected L T ∧ entry T J E ∧ ¬ itot.le J (reqLen L T) → E = T

-- The last leader before a term (ghost).
invariant [prev_elected] hasPrev T → elected (prevW T) (prevL T) ∧ tot.le (prevL T) T ∧ prevL T ≠ T
invariant [prev_greatest] elected L T0 ∧ tot.le T0 T ∧ T0 ≠ T → hasPrev T ∧ tot.le T0 (prevL T)

-- Why: a log missing a committed entry misses one committed (no later) under a configuration
-- near its own, so a quorum that elects it meets a quorum that acked that entry.
-- `C1` is one whose own change the log has the commit before: else a deposed leader, changing its
-- members, could have as witness one several changes on from its own.
invariant [miss_near] (∃ L, elected L T) ∧ itot.le K (leaderLen T) ∧ committed T0 N ∧
    itot.le J N ∧ entry T0 J E ∧ ¬ (itot.le J K ∧ entry T J E) →
  ∃ T1 N1 C1, cmtIn T1 N1 C1 ∧ tot.le T1 T0 ∧ ¬ (itot.le N1 K ∧ entry T N1 T1) ∧
    (C1 = cfgAt T K ∨ adj C1 (cfgAt T K) ∨ adj (cfgAt T K) C1) ∧
    (born C1 → itot.le (wN C1) K ∧ entry T (wN C1) (bT C1))
invariant [doubt_vote] doubtVote S C T → voteMsg S C T

-- `#gen_spec` tries `BecomeLeader`'s asserts by itself, in vain (they're proved below), and the
-- build waits for it to give up.
set_option veil.smt.timeout 5
#gen_spec
set_option veil.smt.timeout 1200

-- `#check_invariants` (not run in the build) proves every check but the ones cvc5 leaves unknown
-- within the timeout with every invariant in hand. Given only the invariants an argument needs,
-- and split into cases in Lean, those go through: the proofs below.
prove_veil_invariant_goal ChangeMembers leader_had using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, h_leader_had, -, -, -, -, -, -, -, -, -⟩
  intro hlead hle hne hK hadj hfresh n hcmt hcfgn ha1 ha2 L T2 T I hel hle2 hne2 hent
  by_cases hT : st.currentTerm i = T
  · subst hT
    by_cases hI : j = I
    · subst hI
      clear ha2 h_leader_had
      smt_leaf
    · clear ha1 h_stale_fenced
      smt_leaf
  · have hc : ¬ c = st.cfgAt T (st.leaderLen T) := fun h => hfresh T _ h.symm
    simp [hT, hc] at hent ⊢
    simpa using h_leader_had L T2 T I hel hle2 hne2 hent

-- At `ChangeMembers`, of another term nothing in `dead` changes (the configuration is new); of
-- its own, the new entry is acked only by the leader, which voted in no later term, and an entry
-- dead before is dead now through the new configuration's parent (the lemma).
prove_veil_invariant_goal ChangeMembers vote_had using wp by
  rcases hinv with ⟨-, -, -, -, -, h_msg_term, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_vote_had, -, -, -, -, -, -, -, -, -, -⟩
  intro hlead hle hne hK hadj hfresh n hcmt hcfgn ha1 ha2
  intro S C T2 T I hv hack hent hle2 hne2
  by_cases hT : st.currentTerm i = T
  · subst hT
    simp at hack hent ⊢
    have hll : st.len i = st.leaderLen (st.currentTerm i) := (h_leader_log i hlead).2.2
    by_cases hIj : j = I
    · exfalso
      subst hIj
      by_cases hSi : i = S
      · subst hSi
        exact hne2 (TotalOrder.le_antisymm _ _ hle2 (h_msg_term _ _ _ hv))
      · have h2 := (h_acked_index _ _ _ (hack (fun h => absurd h hSi))).2.1
        rw [← hll] at h2
        exact hne (TotalOrder.le_antisymm _ _ hle h2)
    · have hack' := hack (fun _ => hIj)
      have hent' := hent hIj
      rcases h_vote_had S C T2 (st.currentTerm i) I hv hack' hent' hle2 hne2 with hreq | hdead | hdv
      · exact Or.inl ⟨hreq.1, fun _ => hreq.2⟩
      · obtain ⟨Q, hQ, hS⟩ := ha2 I hent' hdead
        have hIle : TotalOrder.le I (st.len i) := hll ▸ (h_entry_index _ _ _ hent').2
        refine Or.inr (Or.inl (Or.inr (Or.inl ⟨Q, hQ, fun S' hS' =>
          ⟨(hS S' hS').1, fun _ => ⟨fun _ => hIj, (hS S' hS').2⟩, fun hjI => ?_⟩⟩)))
        exact absurd (TotalOrder.le_antisymm _ _ hle (TotalOrder.le_trans _ _ _ hjI hIle)) hne
      · exact Or.inr (Or.inr hdv)
  · have hc : ¬ c = st.cfgAt T (st.leaderLen T) := fun h => hfresh T _ h.symm
    simp [hT, hc] at hack hent ⊢
    simpa using h_vote_had S C T2 T I hv hack hent hle2 hne2

-- At `BecomeLeader`, of its own term there are no entries before it; for the new leader, an
-- entry its log lacks is dead, its voters the quorum (the lemma); otherwise nothing changes.
prove_veil_invariant_goal BecomeLeader leader_had using wp by
  rcases hinv with ⟨-, -, -, -, -, h_msg_term, -, -, -, -, -, -, h_entry_elected, h_entry_index, h_entry_term, -, -, -, -, -, -, -, h_log_src, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_leader_had, -, -, -, -, -, -, -, -⟩
  intro hcand hq hvotes hund hcompL hnone ha1 ha2 ha3 L T2 T I hel hle2 hne2 hent
  have hcomp := fun T0 N J E => hcompL i T0 N J E (Or.inl rfl)
  by_cases hT : st.currentTerm i = T
  · exfalso
    subst hT
    simp at hent
    have h1 := (h_entry_term _ _ _ hent.2).1
    have h2 := TotalOrder.le_antisymm _ _ (h_log_src i) h1
    rw [h2] at hent
    obtain ⟨L', hL'⟩ := h_entry_elected _ _ _ hent.2
    simp [hnone L'] at hL'
  by_cases hT2 : st.currentTerm i = T2
  · subst hT2
    simp [hT] at hel hent ⊢
    obtain ⟨x, hx⟩ := h_entry_elected _ _ _ hent
    have past : ∀ S, th.member S q = true → ¬ TotalOrder.le (st.currentTerm S) T := fun S hS h =>
      hne2 (TotalOrder.le_antisymm _ _ hle2
        (TotalOrder.le_trans _ _ _ (h_msg_term _ _ _ (hvotes S hS)) h))
    have h2 := ha2 T I x hx hle2 hne2 hent
    clear hcomp ha1 ha2 ha3 h_leader_had h_entry_term h_log_src h_entry_index h_acked_index h_msg_term
      h_entry_elected hcand hel hnone hvotes
    veil_intro_ho
    veil_fol !
    veil_smt
  · simp [hT, hT2] at hel hent ⊢
    simpa using h_leader_had L T2 T I hel hle2 hne2 hent

-- And so `stale_fenced`: of its own term, by the third lemma, as nothing of it was committed or
-- acked; of an earlier term, its voters the quorum; otherwise nothing changes.
prove_veil_invariant_goal BecomeLeader stale_fenced using wp by
  rcases hinv with ⟨-, -, -, -, -, h_msg_term, -, -, -, -, -, -, h_entry_elected, -, h_entry_term, -, -, -, -, -, -, -, h_log_src, -, -, -, -, -, -, -, h_committed_in, h_cmt_acked, -, -, -, -, -, -, -, h_has_commit, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -, -⟩
  intro hcand hq hvotes hund hcompL hnone ha1 ha2 ha3 L T L2 T2 hel hel2 hle2 hne2
  have hcomp := fun T0 N J E => hcompL i T0 N J E (Or.inl rfl)
  by_cases hT : st.currentTerm i = T
  · subst hT
    simp at hel hel2 ⊢
    clear hcomp ha1 ha2 h_stale_fenced h_msg_term hcand hvotes hel hq
    veil_intro_ho
    veil_fol !
    veil_smt
  by_cases hT2 : st.currentTerm i = T2
  · subst hT2
    simp [hT] at hel hel2 ⊢
    have past : ∀ S, th.member S q = true → ¬ TotalOrder.le (st.currentTerm S) T := fun S hS h =>
      hne2 (TotalOrder.le_antisymm _ _ hle2
        (TotalOrder.le_trans _ _ _ (h_msg_term _ _ _ (hvotes S hS)) h))
    have h1 := ha1 T L hel hle2 hne2
    clear hcomp ha1 ha2 ha3 h_stale_fenced h_msg_term h_entry_elected h_has_commit h_cmt_acked h_committed_in
      h_log_src h_entry_term hcand hel2 hnone hvotes
    veil_intro_ho
    veil_fol !
    veil_smt
  · simp [hT, hT2] at hel hel2 ⊢
    simpa using h_stale_fenced L T L2 T2 hel hel2 hle2 hne2

-- cvc5 leaves these unknown within the timeout: split by hand, each case for it, the invariants it
-- needs kept. At `Accept`, an ack by the acceptor or another; at `ChangeMembers`, of its term
-- or another (whose configuration the change can't be).
prove_veil_invariant_goal Accept acked_held using wp by
  rcases hinv with ⟨-, h_ElectionSafety, -, -, -, -, -, -, -, -, -, -, -, h_entry_index, h_entry_term, h_entry_fun, -, -, -, h_entry_matching, -, -, h_log_src, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, -, -, h_leader_had, -, -, -, -, -, -, -, -⟩
  intro x hx hle hm hmle e he
  split_ifs with hc
  · intro S T I hack hent
    by_cases hS : i = S
    · subst hS
      smt_leaf
    · smt_leaf
  · intro S T I hack hent
    by_cases hS : i = S
    · subst hS
      smt_leaf
    · smt_leaf

prove_veil_invariant_goal ChangeMembers acked_held using wp by
  rcases hinv with ⟨-, h_ElectionSafety, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, h_entry_term, -, -, -, -, -, -, -, h_log_src, -, -, -, h_acked_index, -, -, -, -, -, -, h_cfg_matching, -, -, -, -, -, -, -, h_acked_held, -, -, h_leader_had, -, -, -, -, -, -, -, -, -⟩
  intro hlead hle hne hK hadj hfresh n hcmt hcfgn ha1 ha2
  intro S T I hack hent
  by_cases hT : st.currentTerm i = T
  · subst hT
    clear ha1
    smt_leaf
  · have hc : ¬ c = st.cfgAt T (st.leaderLen T) := fun h => hfresh T _ h.symm
    clear ha1 ha2
    smt_leaf

prove_veil_invariant_goal ChangeMembers stale_fenced using wp by
  rcases hinv with ⟨-, h_ElectionSafety, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -, -⟩
  intro hlead hle hne hK hadj hfresh n hcmt hcfgn ha1 ha2
  intro L T L2 T2 hel hel2 hle2 hne2
  by_cases hT : st.currentTerm i = T
  · subst hT
    clear ha2
    smt_leaf
  · have hc : ¬ c = st.cfgAt T (st.leaderLen T) := fun h => hfresh T _ h.symm
    clear ha1 ha2
    smt_leaf

prove_veil_invariant_goal StartElection stale_fenced using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

-- At `ClientRequest`, the new entry is dead if a later term has a leader: its term is fenced,
-- and no one past it acked the new index.
prove_veil_invariant_goal ClientRequest leader_had using wp by
  rcases hinv with ⟨-, h_ElectionSafety, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, h_leader_had, -, -, -, -, -, -, -, -⟩
  intro hl hle hne hmin L T2 T I hel hle2 hne2 hent
  by_cases hT : st.currentTerm i = T
  · subst hT
    by_cases hI : j = I
    · subst hI
      clear h_leader_had
      smt_leaf
    · clear h_stale_fenced
      smt_leaf
  · clear h_stale_fenced
    smt_leaf

-- `miss_near`, where the entries, commits or leaders change.
-- A client's entry is past the end of its leader's log, which every commit is within. cvc5 proves
-- it from these invariants, but not, in time, with all of them in hand.
prove_veil_invariant_goal ClientRequest miss_near using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_committed_in, -, -, -, -, -, -, -, -, -, h_cmt_cfg, -, -, -, -, -, -, -, -, -, -, -, h_miss_near, -⟩
  veil_intro_ho
  veil_fol !
  veil_smt

-- At `ChangeMembers`, only the leader's log, up to its new entry, needs a new witness. Before
-- the entry it had one, `C1`'s, of a later term, as this leader has each commit up to its own
-- (`LeaderCompleteness`). That later leader has this one's commit `n`, under the configuration
-- `c` changes; `C1` is that one, as otherwise `C1`'s change came after `n`, yet by a leader this
-- log has a commit of, so by this one, which has made none since.
prove_veil_invariant_goal ChangeMembers miss_near using wp by
  rcases hinv with ⟨h_LeaderCompleteness, -, -, -, -, -, -, -, -, -, -, h_leader_log, h_entry_elected, h_entry_index, h_entry_term, -, h_entry_sorted, -, -, -, -, -, -, -, -, -, -, -, -, -, h_committed_in, h_cmt_acked, -, h_cfg_matching, h_cfg_born, h_born_at, -, h_cfg_c0, h_cfg_from, -, h_cmt_cfg, -, -, -, -, -, -, -, -, -, -, -, h_miss_near, -⟩
  intro hlead hle hne hnext hadj hfresh n hcmt hcfgn _ _ T K T0 N J E x hx hK hcom hJN hE hmiss
  obtain ⟨hel, -, hlen⟩ := h_leader_log i hlead
  simp only [hlen] at hle hne hnext hadj hcmt hcfgn
  generalize st.currentTerm i = t at *
  have hlt : ∀ I, TotalOrder.le I (st.leaderLen t) → ¬ j = I := fun I h e =>
    hne (TotalOrder.le_antisymm _ _ hle (e ▸ h))
  have hNT0 : TotalOrder.le N (st.leaderLen T0) := by
    obtain ⟨C, hC⟩ := h_committed_in T0 N hcom
    exact TotalOrder.le_trans _ _ _ (h_cmt_cfg _ _ _ hC).1 (h_cmt_cfg _ _ _ hC).2.1
  have hE' : st.entry T0 J E = true := hE fun h1 h2 =>
    absurd h2 (hlt J (h1 ▸ TotalOrder.le_trans _ _ _ hJN hNT0))
  have hnc : ∀ T1 N1 C1, st.cmtIn T1 N1 C1 = true → ¬ c = C1 := fun T1 N1 C1 h e =>
    hfresh _ _ ((h_cmt_cfg _ _ _ h).2.2.trans e.symm)
  by_cases hTK : t = T ∧ j = K
  case neg =>
    have hK' : TotalOrder.le K (st.leaderLen T) := by
      by_cases h : t = T
      · rw [ite_eq_left h] at hK
        subst h
        rcases TotalOrder.le_total K (st.leaderLen t) with h1 | h1
        · exact h1
        · by_cases h2 : st.leaderLen t = K
          · rw [h2]; exact TotalOrder.le_refl _
          · exact absurd ⟨rfl, TotalOrder.le_antisymm _ _ (hnext K h1 h2) hK⟩ hTK
      · rw [ite_eq_right h] at hK; exact hK
    obtain ⟨T1, N1, C1, a, b, m, hnear, hb⟩ :=
      h_miss_near T K T0 N J E x hx hK' hcom hJN hE' fun h => (hmiss h).2
    refine ⟨T1, N1, C1, a, b, fun h => ⟨fun h1 h2 => ?_, m h⟩, ?_, fun hb' => ?_⟩
    · exact absurd h2 (hlt N1 (h1 ▸ TotalOrder.le_trans _ _ _ h hK'))
    · simpa only [ite_eq_right hTK] using hnear
    · have h1 := hnc _ _ _ a
      simp only [ite_eq_right h1]
      exact ⟨(hb (hb' h1)).1, fun _ => (hb (hb' h1)).2⟩
  obtain ⟨rfl, rfl⟩ := hTK
  obtain ⟨T1, N1, C1, a, b, m, -, hb⟩ :=
    h_miss_near t (st.leaderLen t) T0 N J E x hx (TotalOrder.le_refl _) hcom hJN hE'
      fun h => (hmiss (TotalOrder.le_trans _ _ _ h hle)).2
  obtain ⟨hc1, he1, -⟩ := h_cmt_acked _ _ _ a
  have ht : ¬ TotalOrder.le T1 t := by
    intro h
    have h1 : st.entry t N1 T1 = true := by
      by_cases h2 : T1 = t
      · rw [h2] at he1 ⊢; exact he1
      · exact h_LeaderCompleteness T1 N1 i t N1 T1 hc1 hel h h2 (TotalOrder.le_refl _) he1
    have h3 := m (h_entry_index _ _ _ h1).2
    rw [h1] at h3; cases h3
  have hC1 : C1 = st.cfgAt t (st.leaderLen t) := by
    apply Classical.byContradiction
    intro hCc
    obtain ⟨hNM, hMT, hCM⟩ := h_cmt_cfg _ _ _ a
    obtain ⟨hcn, hen, -⟩ := h_cmt_acked _ _ _ hcmt
    obtain ⟨L, hL⟩ := h_entry_elected _ _ _ he1
    have hnT : st.entry T1 n t = true := h_LeaderCompleteness t n L T1 n t hcn hL
      ((TotalOrder.le_total t T1).resolve_right ht) (fun h => ht (h ▸ TotalOrder.le_refl _))
      (TotalOrder.le_refl _) hen
    have hnM : TotalOrder.le n (st.cmtLen T1 N1 C1) := by
      rcases TotalOrder.le_total n N1 with h | h
      · exact TotalOrder.le_trans _ _ _ h hNM
      · exact absurd (h_entry_sorted _ _ _ _ _ he1 hnT h) ht
    have hcfgT : st.cfgAt T1 n = st.cfgAt t (st.leaderLen t) :=
      (h_cfg_matching _ _ _ _ hnT (TotalOrder.le_refl _)).trans hcfgn
    have h0 : ¬ C1 = th.c0 := fun h =>
      hCc (h.trans ((h_cfg_c0 T1 _ n L hL hMT (hCM.trans h) hnM).symm.trans hcfgT))
    have hbC := h_cfg_born T1 _ (by rw [hCM]; exact h0)
    have hfr := h_cfg_from T1 _ L hL hMT (by rw [hCM]; exact h0)
    rw [hCM] at hbC hfr
    obtain ⟨hIM, hIe, hconst⟩ := hfr
    rcases TotalOrder.le_total (st.bI C1) n with h | h
    · exact hCc ((hconst n h hnM).symm.trans hcfgT)
    have hbt : st.bT C1 = t := TotalOrder.le_antisymm _ _ (h_entry_term _ _ _ (hb hbC).2).1
      (h_entry_sorted _ _ _ _ _ hnT hIe h)
    obtain ⟨hcI, heI, -⟩ := h_born_at C1 hbC
    rw [hbt] at hcI heI
    have hIl := (h_entry_index _ _ _ heI).2
    by_cases hc0 : st.cfgAt t (st.leaderLen t) = th.c0
    · exact h0 (hcI.symm.trans (h_cfg_c0 t _ _ i hel (TotalOrder.le_refl _) hc0 hIl))
    · have h1 := (h_cfg_from t n i hel (h_entry_index _ _ _ hen).2 (by rw [hcfgn]; exact hc0)).1
      rw [hcfgn] at h1
      exact hCc (hcI.symm.trans ((h_cfg_from t _ i hel (TotalOrder.le_refl _) hc0).2.2 _
        (TotalOrder.le_trans _ _ _ h1 h) hIl))
  refine ⟨T1, N1, C1, a, b, fun _ => ⟨fun _ _ h => ht (h ▸ TotalOrder.le_refl _), ?_⟩, ?_,
    fun hb' => ?_⟩
  · cases h : st.entry t N1 T1 with
    | false => rfl
    | true => exact absurd (h_entry_term _ _ _ h).1 ht
  · rw [ite_eq_left ⟨rfl, rfl⟩, hC1]; exact Or.inr (Or.inl hadj)
  · have h1 := hnc _ _ _ a
    simp only [ite_eq_right h1]
    exact ⟨TotalOrder.le_trans _ _ _ (hb (hb' h1)).1 hle, fun _ => (hb (hb' h1)).2⟩

-- At `Commit`, an older commit has the witness it had. For the new one, of term `t` at `n`: say a
-- log misses it and has no witness. Then it isn't near the leader's configuration (or the new
-- commit is one), holds each older commit of a term up to `t`, as the leader's log does, and has
-- no entry of a later term, whose leader would have `n` (`leader_had`). So each of the two logs
-- holds the commit before the other's last change, and those changes, by their terms and
-- indices, are the same, or one is of the other's configuration (`near`).
prove_veil_invariant_goal Commit miss_near using wp by
  rcases hinv with ⟨h_LeaderCompleteness, -, -, -, -, -, -, -, -, -, -, h_leader_log, h_entry_elected, h_entry_index, h_entry_term, -, h_entry_sorted, -, h_entry_origin, h_entry_matching, -, -, -, -, -, -, -, -, -, h_acked_prefix, -, h_cmt_acked, h_cfg_zero, h_cfg_matching, h_cfg_born, h_born_at, h_born_between, h_cfg_c0, h_cfg_from, -, -, -, -, -, h_leader_had, -, -, -, -, -, -, -, h_miss_near, -⟩
  intro hlead hent hq hack T K T0 N J E x hx hK hcom hJN hE hmiss
  obtain ⟨hel, -, hlen⟩ := h_leader_log i hlead
  rw [hlen] at hq ⊢
  generalize st.currentTerm i = t at *
  by_cases hnew : t = T0 ∧ n = N
  case neg =>
    obtain ⟨T1, N1, C1, h1, h2⟩ :=
      h_miss_near T K T0 N J E x hx hK (hcom fun a b => hnew ⟨a, b⟩) hJN hE hmiss
    exact ⟨T1, N1, C1, fun _ => h1, h2⟩
  obtain ⟨rfl, rfl⟩ := hnew
  apply Classical.byContradiction
  intro hno
  have hmn : TotalOrder.le n K → st.entry T n t = false := by
    intro hnK
    cases h : st.entry T n t with
    | false => rfl
    | true =>
      have h1 := hmiss (TotalOrder.le_trans _ _ _ hJN hnK)
      rw [h_entry_matching T n t J E h hJN, hE] at h1
      exact h1
  -- Each older commit, of a term up to `t`, is in both logs.
  have hold : ∀ T1 N1 C1, st.cmtIn T1 N1 C1 = true → TotalOrder.le T1 t →
      (TotalOrder.le N1 K ∧ st.entry T N1 T1 = true) ∧ st.entry t N1 T1 = true := by
    intro T1 N1 C1 hc hle
    obtain ⟨hc, he, -⟩ := h_cmt_acked T1 N1 C1 hc
    constructor
    · apply Classical.byContradiction
      intro h
      obtain ⟨T2, N2, C2, a, b, c⟩ := h_miss_near T K T1 N1 N1 T1 x hx hK hc
        (TotalOrder.le_refl _) he (fun hNK => by
          cases h' : st.entry T N1 T1 with
          | false => rfl
          | true => exact absurd ⟨hNK, h'⟩ h)
      exact hno ⟨T2, N2, C2, fun _ => a, TotalOrder.le_trans _ _ _ b hle, c⟩
    · by_cases h : T1 = t
      · rw [h] at he ⊢; exact he
      · exact h_LeaderCompleteness T1 N1 i t N1 T1 hc hel hle h (TotalOrder.le_refl _) he
  have hfar : ¬ (st.cfgAt t (st.leaderLen t) = st.cfgAt T K ∨
      th.adj (st.cfgAt t (st.leaderLen t)) (st.cfgAt T K) = true ∨
      th.adj (st.cfgAt T K) (st.cfgAt t (st.leaderLen t)) = true) := fun h =>
    hno ⟨t, n, _, fun h' => absurd rfl (h' rfl rfl), TotalOrder.le_refl _, hmn, h, fun hb => by
      have h0 : ¬ st.cfgAt t (st.leaderLen t) = th.c0 := fun h0 => by
        rw [h0, (h_cfg_zero t).2] at hb; cases hb
      have he := (h_cfg_from t _ i hel (TotalOrder.le_refl _) h0).2.1
      exact (hold _ _ _ (h_born_at _ hb).2.2.2.1 (h_entry_term _ _ _ he).1).1⟩
  -- The new commit's entry isn't dead: a quorum acked it.
  have hterm : ∀ I X, TotalOrder.le I K → st.entry T I X = true → TotalOrder.le X t := by
    intro I X hIK hIX
    apply Classical.byContradiction
    intro hn
    have hI := h_entry_origin T I X hIX
    obtain ⟨L, hL⟩ := h_entry_elected X I X hI
    have hnX : st.entry X n t = true := by
      rcases h_leader_had L X t n hL ((TotalOrder.le_total t X).resolve_right hn)
        (fun h => hn (h ▸ TotalOrder.le_refl _)) hent with h | ⟨Q, hQ, hS⟩ | ⟨hb, Q, hQ, hS⟩ | ⟨-, hS⟩
      · exact h
      · obtain ⟨S, h1, h2⟩ := has.1 q Q _ _ hq hQ (Or.inl rfl)
        have h3 := (hS S h2).2
        rw [hack S h1] at h3; cases h3
      · obtain ⟨-, hbe, hadj, -⟩ := h_born_at _ hb
        obtain ⟨S, h1, h2⟩ := has.1 q Q _ _ hq hQ (Or.inr (Or.inr hadj))
        obtain ⟨-, h3, h4⟩ := hS S h2
        rcases TotalOrder.le_total n (st.bI (st.cfgAt t (st.leaderLen t))) with h | h
        · have h5 := h3 h
          rw [hack S h1] at h5; cases h5
        · have h5 := h4 h
          rw [h_acked_prefix S t n _ (hack S h1) (h_entry_index _ _ _ hbe).1 h] at h5; cases h5
      · obtain ⟨S, h1, -, h3⟩ := hS q hq
        have h4 := h3 n hent
        rw [hack S h1] at h4; cases h4
    rcases TotalOrder.le_total n I with h | h
    · have h1 := hmn (TotalOrder.le_trans _ _ _ h hIK)
      rw [h_entry_matching T I X n t hIX h, hnX] at h1; cases h1
    · exact hn (h_entry_sorted X I X n t hI hnX h)
  -- Two logs, each with the commit before the other's last change: `F`'s is the earlier.
  have near : ∀ P KP xP F Q KQ xQ G, st.elected xP P = true → TotalOrder.le KP (st.leaderLen P) →
      st.cfgAt P KP = F → ¬ F = th.c0 → st.elected xQ Q = true →
      TotalOrder.le KQ (st.leaderLen Q) → st.cfgAt Q KQ = G → ¬ G = th.c0 →
      TotalOrder.le (st.wN G) KP → st.entry P (st.wN G) (st.bT G) = true →
      st.entry Q (st.wN F) (st.bT F) = true → TotalOrder.le (st.wN F) (st.wN G) →
      F = G ∨ th.adj F G = true ∨ th.adj G F = true := by
    intro P KP xP F Q KQ xQ G hP hKP hF hF0 hQ hKQ hG hG0 hGK hPG hQF hle
    have hbF := h_cfg_born P KP (by rw [hF]; exact hF0)
    have hbG := h_cfg_born Q KQ (by rw [hG]; exact hG0)
    have hfF := h_cfg_from P KP xP hP hKP (by rw [hF]; exact hF0)
    have hfG := h_cfg_from Q KQ xQ hQ hKQ (by rw [hG]; exact hG0)
    rw [hF] at hbF hfF
    rw [hG] at hbG hfG
    obtain ⟨-, hPF, hFrom⟩ := hfF
    obtain ⟨-, hQG, -⟩ := hfG
    obtain ⟨hcF, -, haF, -, -, -, -⟩ := h_born_at F hbF
    obtain ⟨hcG, -, haG, -, hwG, hlG, hnG⟩ := h_born_at G hbG
    rcases TotalOrder.le_total (st.bI F) (st.wN G) with h | h
    · have h1 := hFrom _ h hGK
      rw [h_cfg_matching P _ _ _ hPG (TotalOrder.le_refl _), hwG] at h1
      rw [h1] at haG; exact Or.inr (Or.inl haG)
    by_cases hT : st.bT F = st.bT G
    · rcases TotalOrder.le_total (st.bI F) (st.bI G) with h' | h'
      · by_cases hI : st.bI F = st.bI G
        · rw [hT, hI, hcG] at hcF; exact Or.inl hcF.symm
        · have h1 := h_born_between G _ hbG h h' hI
          rw [← hT, hcF] at h1
          rw [← h1] at haG; exact Or.inr (Or.inl haG)
      · by_cases hI : st.bI G = st.bI F
        · rw [hT, ← hI, hcG] at hcF; exact Or.inl hcF.symm
        · have h1 := h_born_between F _ hbF (TotalOrder.le_trans _ _ _ hle hlG) h' hI
          rw [hT, hcG] at h1
          rw [← h1] at haF; exact Or.inr (Or.inr haF)
    · exfalso
      have h1 := h_entry_sorted P _ _ _ _ hPG hPF h
      rcases TotalOrder.le_total (st.wN F) (st.bI G) with h' | h'
      · exact hT (TotalOrder.le_antisymm _ _ (h_entry_sorted Q _ _ _ _ hQF hQG h') h1)
      · exact hnG (TotalOrder.le_antisymm _ _ hlG (TotalOrder.le_trans _ _ _ h' hle))
  have hlt := TotalOrder.le_refl (st.leaderLen t)
  by_cases hC : st.cfgAt t (st.leaderLen t) = th.c0
  · by_cases hD : st.cfgAt T K = th.c0
    · exact hfar (Or.inl (hC.trans hD.symm))
    obtain ⟨hDK, hDe, -⟩ := h_cfg_from T K x hx hK hD
    obtain ⟨-, -, haD, hwD, hpD, -, -⟩ := h_born_at _ (h_cfg_born T K hD)
    have h1 := (hold _ _ _ hwD (hterm _ _ hDK hDe)).2
    have h2 := h_cfg_c0 t _ (st.wN (st.cfgAt T K)) i hel hlt hC (h_entry_index _ _ _ h1).2
    rw [h_cfg_matching t _ _ _ h1 (TotalOrder.le_refl _), hpD] at h2
    rw [h2, ← hC] at haD
    exact hfar (Or.inr (Or.inl haD))
  obtain ⟨-, hCe, -⟩ := h_cfg_from t _ i hel hlt hC
  obtain ⟨-, -, haC, hwC, hpC, -, -⟩ := h_born_at _ (h_cfg_born t _ hC)
  obtain ⟨⟨hCK, hCT⟩, -⟩ := hold _ _ _ hwC (h_entry_term _ _ _ hCe).1
  by_cases hD : st.cfgAt T K = th.c0
  · have h2 := h_cfg_c0 T K _ x hx hK hD hCK
    rw [h_cfg_matching T _ _ _ hCT (TotalOrder.le_refl _), hpC] at h2
    rw [h2, ← hD] at haC
    exact hfar (Or.inr (Or.inr haC))
  obtain ⟨hDK, hDe, -⟩ := h_cfg_from T K x hx hK hD
  obtain ⟨-, -, -, hwD, -, -, -⟩ := h_born_at _ (h_cfg_born T K hD)
  have hDt := (hold _ _ _ hwD (hterm _ _ hDK hDe)).2
  rcases TotalOrder.le_total (st.wN (st.cfgAt t (st.leaderLen t))) (st.wN (st.cfgAt T K)) with h | h
  · exact hfar (near t _ i _ T K x _ hel hlt rfl hC hx hK rfl hD (h_entry_index _ _ _ hDt).2 hDt hCT h)
  · rcases near T K x _ t _ i _ hx hK rfl hD hel hlt rfl hC hCK hCT hDt h with h | h | h
    · exact hfar (Or.inl h.symm)
    · exact hfar (Or.inr (Or.inr h))
    · exact hfar (Or.inr (Or.inl h))

-- At `BecomeLeader`, the new leader's log is the first of the entries of its source term's, so
-- what it misses has the witness it had there; or it is empty, as the start of any log is.
prove_veil_invariant_goal BecomeLeader miss_near using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, h_entry_elected, h_entry_index, -, -, -, -, -, -, h_log_last, -, -, -, -, -, -, -, -, -, h_committed_in, h_cmt_acked, h_cfg_zero, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_miss_near, -⟩
  intro hcand hq hvotes hund hcomp hnone _ _ _ T K T0 N J E x hx hK hcom hJN hE hmiss
  have hT0 : ¬ st.currentTerm i = T0 := by
    intro h
    obtain ⟨C, hC⟩ := h_committed_in T0 N hcom
    obtain ⟨L, hL⟩ := h_entry_elected _ _ _ (h_cmt_acked _ _ _ hC).2.1
    rw [← h, hnone L] at hL; cases hL
  rw [ite_eq_right hT0] at hE
  by_cases hT : st.currentTerm i = T
  case neg =>
    simp only [ite_eq_right hT] at hK hmiss ⊢
    obtain ⟨T1, N1, C1, a, b, m, hnear⟩ :=
      h_miss_near T K T0 N J E x (hx fun _ => hT) hK hcom hJN hE fun h => by simpa using hmiss h
    exact ⟨T1, N1, C1, a, b, fun h => by simp [m h], hnear⟩
  simp only [ite_eq_left hT] at hK hmiss ⊢
  by_cases h0 : st.len i = th.zeroI
  · have hK0 : K = th.zeroI := TotalOrder.le_antisymm _ _ (h0 ▸ hK) (has.2.2.2 K)
    obtain ⟨L, hL⟩ := h_entry_elected _ _ _ hE
    have hpos : ∀ T1 I X, st.entry T1 I X = true → ¬ TotalOrder.le I th.zeroI := fun T1 I X h h' =>
      (h_entry_index _ _ _ h).1 (TotalOrder.le_antisymm _ _ h' (has.2.2.2 I))
    obtain ⟨T1, N1, C1, a, b, -, hnear, hb⟩ :=
      h_miss_near T0 th.zeroI T0 N J E L hL (has.2.2.2 _) hcom hJN hE fun h => absurd h (hpos _ _ _ hE)
    subst hK0
    rw [(h_cfg_zero T0).1] at hnear
    rw [(h_cfg_zero (st.src i)).1]
    refine ⟨T1, N1, C1, a, b, fun h => absurd h (hpos _ _ _ (h_cmt_acked _ _ _ a).2.1), hnear, fun h => ?_⟩
    exact absurd (hb h).1 (hpos _ _ _ (hb h).2)
  have hl := h_log_last i h0
  obtain ⟨L, hL⟩ := h_entry_elected _ _ _ hl
  obtain ⟨T1, N1, C1, a, b, m, hnear, hb⟩ :=
    h_miss_near (st.src i) K T0 N J E L hL (TotalOrder.le_trans _ _ _ hK (h_entry_index _ _ _ hl).2)
      hcom hJN hE fun h => by
        cases h' : st.entry (st.src i) J E with
        | false => rfl
        | true => exact absurd ⟨TotalOrder.le_trans _ _ _ h hK, h'⟩ (hmiss h)
  refine ⟨T1, N1, C1, a, b, fun h h' => ?_, hnear, fun h =>
    ⟨(hb h).1, TotalOrder.le_trans _ _ _ (hb h).1 hK, (hb h).2⟩⟩
  rw [m h] at h'; cases h'.2

-- At the steps that only raise a term or grant a vote, few invariants matter.
prove_veil_invariant_goal TakeTerm vote_had using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_vote_had, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal TakeTerm stale_fenced using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal GrantVote stale_fenced using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal GrantVote leader_had using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_leader_had, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal GrantVote vote_had using wp by
  rcases hinv with ⟨-, -, -, -, h_msg_requested, -, -, -, -, -, -, -, h_entry_elected, h_entry_index, h_entry_term, -, h_entry_sorted, -, h_entry_origin, h_entry_matching, h_log_last, h_log_empty, -, h_req_last, h_req_empty, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, h_vote_had, -, h_leader_had, -, -, -, -, -, -, -, -⟩
  smt_leaf

-- At `ClientRequest`, only the leader acks the new entry: it isn't past its own term, so what was
-- dead still is, and it voted in no later one.
prove_veil_invariant_goal ClientRequest vote_had using wp by
  rcases hinv with ⟨-, -, -, -, -, h_msg_term, -, -, -, -, -, h_leader_log, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_vote_had, -, -, -, -, -, -, -, -, -, -⟩
  intro hl hle hne _ S C T2 T I hv ha he hT hTT
  obtain ⟨-, -, hlen⟩ := h_leader_log i hl
  have hj : ∀ N, st.currentTerm i = T → TotalOrder.le N (st.leaderLen T) → ¬ j = N := by
    intro N h h1 h2
    subst h h2
    exact hne (TotalOrder.le_antisymm _ _ hle (hlen ▸ h1))
  have ha : st.acked S T I = true := ha fun h1 h2 _ => by
    subst h1 h2
    exact hTT (TotalOrder.le_antisymm _ _ hT (h_msg_term _ _ _ hv))
  have he : st.entry T I T = true := he fun h1 h2 _ => hj I h1 (h_acked_index _ _ _ ha).2.1 h2
  have hcfg : ∀ {_ : Decidable (st.currentTerm i = T)}
      {_ : Decidable (st.currentTerm i = T ∧ j = if st.currentTerm i = T then j else st.leaderLen T)},
      (if st.currentTerm i = T ∧ j = if st.currentTerm i = T then j else st.leaderLen T then
        st.cfgAt (st.currentTerm i) (st.len i)
      else st.cfgAt T (if st.currentTerm i = T then j else st.leaderLen T)) =
      st.cfgAt T (st.leaderLen T) := by
    intro _ _
    by_cases h : st.currentTerm i = T
    · subst h; simp [hlen]
    · simp [h]
  have hpast : ∀ S' N, ¬ TotalOrder.le (st.currentTerm S') T → i = S' → st.currentTerm i = T → ¬ j = N :=
    fun S' N h h1 h2 => absurd (h1 ▸ h2 ▸ TotalOrder.le_refl _) h
  rw [hcfg]
  rcases h_vote_had S C T2 T I hv ha he hT hTT with ⟨h1, h2⟩ | (⟨Q, hQ, h⟩ | ⟨hb, Q, hQ, h⟩ | ⟨hc, h⟩) | h
  · exact Or.inl ⟨h1, fun _ => h2⟩
  · exact Or.inr (Or.inl (Or.inl ⟨Q, hQ, fun S' m => ⟨(h S' m).1, hpast S' I (h S' m).1, (h S' m).2⟩⟩))
  · exact Or.inr (Or.inl (Or.inr (Or.inl ⟨hb, Q, hQ, fun S' m => ⟨(h S' m).1,
      fun g => ⟨hpast S' _ (h S' m).1, (h S' m).2.1 g⟩,
      fun g => ⟨hpast S' _ (h S' m).1, (h S' m).2.2 g⟩⟩⟩)))
  · refine Or.inr (Or.inl (Or.inr (Or.inr ⟨hc, fun Q hQ => ?_⟩)))
    obtain ⟨S', m, hp, ha'⟩ := h Q hQ
    refine ⟨S', m, hp, fun N hN => ⟨hpast S' N hp, ?_⟩⟩
    by_cases hx : st.acked S' T N = true
    · exact absurd (ha' N (hN fun h1 h2 _ => hj N h1 (h_acked_index _ _ _ hx).2.1 h2)) (by simp [hx])
    · simpa using hx
  · exact Or.inr (Or.inr h)

-- `BecomeLeader`'s assert. A leader already of the term has each entry committed before
-- (`LeaderCompleteness`), so its request had. The candidate: say its log misses one. Then it
-- misses one committed near its own configuration (`miss_near`), so one of its voters acked that
-- entry, and voted for a log without it, so it's dead (`vote_had`), as no committed entry is.
-- `BecomeLeader`'s lemmas (its `assert`s). The first: an earlier leader not fenced is the last
-- of all, so its log, like this one, has each entry committed before; their configurations are
-- then near, and its voters fence it. The third likewise of the first leader after this term,
-- its log at its request's length. The second, by contradiction: the last leader before this
-- term has the entry, and each entry committed before; no voter acked it, so it is dead.
prove_veil_invariant_goal BecomeLeader doesNotThrow using wp by
  rcases hinv with ⟨h_LeaderCompleteness, -, h_vote_once, h_msg_voted, -, h_msg_term, h_elected_by_quorum, h_elected_stood, -, h_cand_req, h_cand_not_elected, -, h_entry_elected, h_entry_index, h_entry_term, h_entry_fun, h_entry_sorted, h_entry_full, h_entry_origin, h_entry_matching, h_log_last, h_log_empty, h_log_src, h_req_last, h_req_empty, h_req_before, h_acked_index, -, -, h_acked_prefix, h_committed_in, h_cmt_acked, h_cfg_zero, h_cfg_matching, h_cfg_born, h_born_at, h_born_between, h_cfg_c0, h_cfg_from, h_has_commit, h_cmt_cfg, -, h_vote_had, h_stale_fenced, h_leader_had, h_next_elected, h_next_least, h_req_src, h_leader_req, h_leader_own, h_prev_elected, h_prev_greatest, h_miss_near, -⟩
  intro hcand hq hvotes hund
  -- No voter was in doubt.
  replace h_vote_had := fun S C T2 T I hv ha he hl hn (hd : st.doubtVote S C T2 = false) =>
    (h_vote_had S C T2 T I hv ha he hl hn).imp_right fun h => h.resolve_right (by simp [hd])
  -- A committed entry isn't dead: a quorum of its leader's configuration acked it, or of the one
  -- before, and then the change is no earlier.
  have live : ∀ T N C, st.cmtIn T N C = true →
      ¬ ((∃ Q, th.qcfg Q (st.cfgAt T (st.leaderLen T)) = true ∧ ∀ S, th.member S Q = true →
          ¬ TotalOrder.le (st.currentTerm S) T ∧ st.acked S T N = false) ∨
        (st.born (st.cfgAt T (st.leaderLen T)) = true ∧
          ∃ Q, th.qcfg Q (st.par (st.cfgAt T (st.leaderLen T))) = true ∧ ∀ S, th.member S Q = true →
            ¬ TotalOrder.le (st.currentTerm S) T ∧
            (TotalOrder.le N (st.bI (st.cfgAt T (st.leaderLen T))) → st.acked S T N = false) ∧
            (TotalOrder.le (st.bI (st.cfgAt T (st.leaderLen T))) N →
              st.acked S T (st.bI (st.cfgAt T (st.leaderLen T))) = false)) ∨
        st.hasCommit T = false ∧ ∀ Q, th.qcfg Q (st.cfgAt T (st.leaderLen T)) = true →
          ∃ S, th.member S Q = true ∧ ¬ TotalOrder.le (st.currentTerm S) T ∧
            ∀ M, st.entry T M T = true → st.acked S T M = false) := by
    intro T N C hc hdead
    obtain ⟨hcom, hent, Q1, hQ1, hack⟩ := h_cmt_acked T N C hc
    obtain ⟨hNM, hML, hCM⟩ := h_cmt_cfg T N C hc
    obtain ⟨L, hL⟩ := h_entry_elected _ _ _ hent
    have hrefl := TotalOrder.le_refl (st.leaderLen T)
    have key : C = st.cfgAt T (st.leaderLen T) ∨
        (TotalOrder.le N (st.bI (st.cfgAt T (st.leaderLen T))) ∧
          th.adj (st.par (st.cfgAt T (st.leaderLen T))) (st.cfgAt T (st.leaderLen T)) = true ∧
          ∃ Q, th.qcfg Q (st.par (st.cfgAt T (st.leaderLen T))) = true ∧
            ∀ S, th.member S Q = true → st.acked S T N = true) := by
      by_cases h0 : st.cfgAt T (st.leaderLen T) = th.c0
      · exact Or.inl (hCM.symm.trans ((h_cfg_c0 T _ _ L hL hrefl h0 hML).trans h0.symm))
      obtain ⟨hIL, hIe, hconst⟩ := h_cfg_from T _ L hL hrefl h0
      rcases TotalOrder.le_total (st.bI (st.cfgAt T (st.leaderLen T))) (st.cmtLen T N C) with h | h
      · exact Or.inl (hCM.symm.trans (hconst _ h hML))
      have hNI := TotalOrder.le_trans _ _ _ hNM h
      have hbT : st.bT (st.cfgAt T (st.leaderLen T)) = T := TotalOrder.le_antisymm _ _
        (h_entry_term _ _ _ hIe).1 (h_entry_sorted _ _ _ _ _ hent hIe hNI)
      have hb := h_cfg_born T _ h0
      obtain ⟨-, -, hadj, hw, -, -, -⟩ := h_born_at _ hb
      by_cases hMI : st.cmtLen T N C = st.bI (st.cfgAt T (st.leaderLen T))
      · exact Or.inl (hCM.symm.trans (hconst _ (hMI ▸ TotalOrder.le_refl _) hML))
      refine Or.inr ⟨hNI, hadj, ?_⟩
      rcases TotalOrder.le_total (st.wN (st.cfgAt T (st.leaderLen T))) (st.cmtLen T N C) with h' | h'
      · have h1 := h_born_between _ _ hb h' h hMI
        rw [hbT, hCM] at h1
        rw [← h1]
        exact ⟨Q1, hQ1, hack⟩
      · obtain ⟨-, -, Qw, hQw, hackw⟩ := h_cmt_acked _ _ _ hw
        rw [hbT] at hackw
        exact ⟨Qw, hQw, fun S hS => h_acked_prefix S T _ N (hackw S hS) (h_entry_index _ _ _ hent).1
          (TotalOrder.le_trans _ _ _ hNM h')⟩
    rcases hdead with ⟨Q, hQ, hS⟩ | ⟨hb, Q, hQ, hS⟩ | ⟨h, -⟩
    · rcases key with h | ⟨-, hadj, Q', hQ', hack'⟩
      · obtain ⟨S, h1, h2⟩ := has.1 Q1 Q _ _ hQ1 hQ (Or.inl h)
        have h3 := (hS S h2).2
        rw [hack S h1] at h3; cases h3
      · obtain ⟨S, h1, h2⟩ := has.1 Q' Q _ _ hQ' hQ (Or.inr (Or.inl hadj))
        have h3 := (hS S h2).2
        rw [hack' S h1] at h3; cases h3
    · rcases key with h | ⟨hNI, -, Q', hQ', hack'⟩
      · obtain ⟨-, hbe, hadj, -⟩ := h_born_at _ hb
        rw [h] at hQ1
        obtain ⟨S, h1, h2⟩ := has.1 Q1 Q _ _ hQ1 hQ (Or.inr (Or.inr hadj))
        obtain ⟨-, h3, h4⟩ := hS S h2
        rcases TotalOrder.le_total N (st.bI (st.cfgAt T (st.leaderLen T))) with h' | h'
        · have h5 := h3 h'
          rw [hack S h1] at h5; cases h5
        · have h5 := h4 h'
          rw [h_acked_prefix S T N _ (hack S h1) (h_entry_index _ _ _ hbe).1 h'] at h5; cases h5
      · obtain ⟨S, h1, h2⟩ := has.1 Q' Q _ _ hQ' hQ (Or.inl rfl)
        have h3 := (hS S h2).2.1 hNI
        rw [hack' S h1] at h3; cases h3
    · rw [(h_has_commit T N).1 hcom] at h; cases h
  have hcompL : ∀ L T0 N J E, L = i ∨ st.elected L (st.currentTerm i) = true →
      st.committed T0 N = true → TotalOrder.le T0 (st.currentTerm i) → ¬ T0 = st.currentTerm i →
      TotalOrder.le J N → st.entry T0 J E = true →
      TotalOrder.le J (st.reqLen L (st.currentTerm i)) ∧ st.entry (st.reqSrc L (st.currentTerm i)) J E = true := by
    intro L T0 N J E hL hcom hle hne hJN hE
    apply Classical.byContradiction
    intro hmiss
    rcases hL with rfl | hel
    case inr =>
      have h1 := h_LeaderCompleteness T0 N L _ J E hcom hel hle hne hJN hE
      by_cases h2 : TotalOrder.le J (st.reqLen L (st.currentTerm i))
      · rw [(h_leader_req L _ J E hel h2).1] at h1
        exact hmiss ⟨h2, h1⟩
      · have h3 := (h_entry_term _ _ _ hE).1
        rw [h_leader_own L _ J E hel h1 h2] at h3
        exact hne (TotalOrder.le_antisymm _ _ hle h3)
    replace hmiss : TotalOrder.le J (st.reqLen L (st.currentTerm L)) →
        st.entry (st.reqSrc L (st.currentTerm L)) J E = false := fun h => by
      simpa using fun h' => hmiss ⟨h, h'⟩
    obtain ⟨-, hsrc, hlen, -⟩ := h_cand_req L hcand
    rw [← hsrc, ← hlen] at hmiss
    have wit : ∃ T1 N1 C1, st.cmtIn T1 N1 C1 = true ∧ TotalOrder.le T1 T0 ∧
        (TotalOrder.le N1 (st.len L) → st.entry (st.src L) N1 T1 = false) ∧
        (C1 = st.cfgAt (st.src L) (st.len L) ∨ th.adj C1 (st.cfgAt (st.src L) (st.len L)) = true ∨
          th.adj (st.cfgAt (st.src L) (st.len L)) C1 = true) := by
      by_cases h0 : st.len L = th.zeroI
      · have hpos : ∀ T1 I X, st.entry T1 I X = true → ¬ TotalOrder.le I th.zeroI := fun T1 I X h h' =>
          (h_entry_index _ _ _ h).1 (TotalOrder.le_antisymm _ _ h' (has.2.2.2 I))
        obtain ⟨x, hx⟩ := h_entry_elected _ _ _ hE
        obtain ⟨T1, N1, C1, a, b, -, hnear, -⟩ := h_miss_near T0 th.zeroI T0 N J E x hx (has.2.2.2 _)
          hcom hJN hE fun h => absurd h (hpos _ _ _ hE)
        rw [(h_cfg_zero T0).1] at hnear
        rw [h0, (h_cfg_zero (st.src L)).1]
        exact ⟨T1, N1, C1, a, b, fun h => absurd h (hpos _ _ _ (h_cmt_acked _ _ _ a).2.1), hnear⟩
      · have hl := h_log_last L h0
        obtain ⟨x, hx⟩ := h_entry_elected _ _ _ hl
        obtain ⟨T1, N1, C1, a, b, m, hnear, -⟩ :=
          h_miss_near (st.src L) _ T0 N J E x hx (h_entry_index _ _ _ hl).2 hcom hJN hE hmiss
        exact ⟨T1, N1, C1, a, b, m, hnear⟩
    obtain ⟨T1, N1, C1, a, b, m, hnear⟩ := wit
    obtain ⟨-, hent, Q1, hQ1, hack⟩ := h_cmt_acked _ _ _ a
    obtain ⟨S, h1, h2⟩ := has.1 Q1 q _ _ hQ1 hq hnear
    have hlt := TotalOrder.le_trans _ _ _ b hle
    rcases h_vote_had S L _ T1 N1 (hvotes S h2) (hack S h1) hent hlt
      (fun h => hne (TotalOrder.le_antisymm _ _ hle (h ▸ b))) (hund S h2) with h | h
    · rw [← hsrc, ← hlen] at h
      rw [m h.1] at h; cases h.2
    · exact live T1 N1 C1 a h
  -- Election safety: another leader's log had each entry committed before too, so the two
  -- configurations are near, and a voter is in both quorums.
  have hnone : ∀ L, ¬ st.elected L (st.currentTerm i) = true := by
    intro L hel
    obtain ⟨hvi, hsrc, hlen, -⟩ := h_cand_req i hcand
    have hcne := h_cand_not_elected i hcand
    rw [hsrc, hlen] at hq
    generalize st.currentTerm i = t at *
    have hlog : ∀ R, st.voteMsg R R t = true →
        ¬ st.cfgAt (st.reqSrc R t) (st.reqLen R t) = th.c0 ∨ ¬ st.reqLen R t = th.zeroI →
        ∃ x, st.elected x (st.reqSrc R t) = true ∧
          TotalOrder.le (st.reqLen R t) (st.leaderLen (st.reqSrc R t)) := by
      intro R hR h
      have h0 : ¬ st.reqLen R t = th.zeroI := fun h' =>
        h.elim (fun h => h (by rw [h']; exact (h_cfg_zero _).1)) fun h => h h'
      have he := h_req_last R t hR h0
      obtain ⟨x, hx⟩ := h_entry_elected _ _ _ he
      exact ⟨x, hx, (h_entry_index _ _ _ he).2⟩
    -- The commit before either log's last change is in both.
    have hboth : ∀ R R', st.voteMsg R R t = true → R' = i ∨ st.elected R' t = true →
        ¬ st.cfgAt (st.reqSrc R t) (st.reqLen R t) = th.c0 →
        TotalOrder.le (st.wN (st.cfgAt (st.reqSrc R t) (st.reqLen R t))) (st.reqLen R' t) ∧
        st.entry (st.reqSrc R' t) (st.wN (st.cfgAt (st.reqSrc R t) (st.reqLen R t)))
          (st.bT (st.cfgAt (st.reqSrc R t) (st.reqLen R t))) = true := by
      intro R R' hR hR' h0
      obtain ⟨x, hx, hl⟩ := hlog R hR (Or.inl h0)
      have he := (h_entry_term _ _ _ (h_cfg_from _ _ x hx hl h0).2.1).1
      obtain ⟨hs, hsne⟩ := h_req_src R t hR
      obtain ⟨hc, hce, -⟩ := h_cmt_acked _ _ _ (h_born_at _ (h_cfg_born _ _ h0)).2.2.2.1
      exact hcompL R' _ _ _ _ hR' hc (TotalOrder.le_trans _ _ _ he hs)
        (fun h => hsne (TotalOrder.le_antisymm _ _ hs (by rw [h] at he; exact he))) (TotalOrder.le_refl _) hce
    -- Two logs, each with the commit before the other's last change: `F`'s is the earlier.
    have near : ∀ P KP xP F Q KQ xQ G, st.elected xP P = true → TotalOrder.le KP (st.leaderLen P) →
        st.cfgAt P KP = F → ¬ F = th.c0 → st.elected xQ Q = true →
        TotalOrder.le KQ (st.leaderLen Q) → st.cfgAt Q KQ = G → ¬ G = th.c0 →
        TotalOrder.le (st.wN G) KP → st.entry P (st.wN G) (st.bT G) = true →
        st.entry Q (st.wN F) (st.bT F) = true → TotalOrder.le (st.wN F) (st.wN G) →
        F = G ∨ th.adj F G = true ∨ th.adj G F = true := by
      intro P KP xP F Q KQ xQ G hP hKP hF hF0 hQ hKQ hG hG0 hGK hPG hQF hle
      have hbF := h_cfg_born P KP (by rw [hF]; exact hF0)
      have hbG := h_cfg_born Q KQ (by rw [hG]; exact hG0)
      have hfF := h_cfg_from P KP xP hP hKP (by rw [hF]; exact hF0)
      have hfG := h_cfg_from Q KQ xQ hQ hKQ (by rw [hG]; exact hG0)
      rw [hF] at hbF hfF
      rw [hG] at hbG hfG
      obtain ⟨-, hPF, hFrom⟩ := hfF
      obtain ⟨-, hQG, -⟩ := hfG
      obtain ⟨hcF, -, haF, -, -, -, -⟩ := h_born_at F hbF
      obtain ⟨hcG, -, haG, -, hwG, hlG, hnG⟩ := h_born_at G hbG
      rcases TotalOrder.le_total (st.bI F) (st.wN G) with h | h
      · have h1 := hFrom _ h hGK
        rw [h_cfg_matching P _ _ _ hPG (TotalOrder.le_refl _), hwG] at h1
        rw [h1] at haG; exact Or.inr (Or.inl haG)
      by_cases hT : st.bT F = st.bT G
      · rcases TotalOrder.le_total (st.bI F) (st.bI G) with h' | h'
        · by_cases hI : st.bI F = st.bI G
          · rw [hT, hI, hcG] at hcF; exact Or.inl hcF.symm
          · have h1 := h_born_between G _ hbG h h' hI
            rw [← hT, hcF] at h1
            rw [← h1] at haG; exact Or.inr (Or.inl haG)
        · by_cases hI : st.bI G = st.bI F
          · rw [hT, ← hI, hcG] at hcF; exact Or.inl hcF.symm
          · have h1 := h_born_between F _ hbF (TotalOrder.le_trans _ _ _ hle hlG) h' hI
            rw [hT, hcG] at h1
            rw [← h1] at haF; exact Or.inr (Or.inr haF)
      · exfalso
        have h1 := h_entry_sorted P _ _ _ _ hPG hPF h
        rcases TotalOrder.le_total (st.wN F) (st.bI G) with h' | h'
        · exact hT (TotalOrder.le_antisymm _ _ (h_entry_sorted Q _ _ _ _ hQF hQG h') h1)
        · exact hnG (TotalOrder.le_antisymm _ _ hlG (TotalOrder.le_trans _ _ _ h' hle))
    -- From the initial configuration, the other's change is its first.
    have first : ∀ R R', st.voteMsg R R t = true → st.voteMsg R' R' t = true →
        R' = i ∨ st.elected R' t = true →
        ¬ st.cfgAt (st.reqSrc R t) (st.reqLen R t) = th.c0 →
        st.cfgAt (st.reqSrc R' t) (st.reqLen R' t) = th.c0 →
        th.adj (st.cfgAt (st.reqSrc R' t) (st.reqLen R' t))
          (st.cfgAt (st.reqSrc R t) (st.reqLen R t)) = true := by
      intro R R' hR hR' hor h0 h0'
      obtain ⟨hle, he⟩ := hboth R R' hR hor h0
      obtain ⟨-, -, hadj, -, hpar, -, -⟩ := h_born_at _ (h_cfg_born _ _ h0)
      obtain ⟨x, hx, hl⟩ := hlog R' hR' (Or.inr fun h => (h_entry_index _ _ _ he).1
        (TotalOrder.le_antisymm _ _ (h ▸ hle) (has.2.2.2 _)))
      have h2 := h_cfg_c0 _ _ _ x hx hl h0' hle
      rw [h_cfg_matching _ _ _ _ he (TotalOrder.le_refl _), hpar] at h2
      rw [h2, ← h0'] at hadj
      exact hadj
    have hvL := h_elected_stood L t hel
    have hn : st.cfgAt (st.reqSrc i t) (st.reqLen i t) = st.cfgAt (st.reqSrc L t) (st.reqLen L t) ∨
        th.adj (st.cfgAt (st.reqSrc i t) (st.reqLen i t)) (st.cfgAt (st.reqSrc L t) (st.reqLen L t)) = true ∨
        th.adj (st.cfgAt (st.reqSrc L t) (st.reqLen L t)) (st.cfgAt (st.reqSrc i t) (st.reqLen i t)) = true := by
      by_cases hC : st.cfgAt (st.reqSrc i t) (st.reqLen i t) = th.c0
      · by_cases hD : st.cfgAt (st.reqSrc L t) (st.reqLen L t) = th.c0
        · exact Or.inl (hC.trans hD.symm)
        · exact Or.inr (Or.inl (first L i hvL hvi (Or.inl rfl) hD hC))
      by_cases hD : st.cfgAt (st.reqSrc L t) (st.reqLen L t) = th.c0
      · exact Or.inr (Or.inr (first i L hvi hvL (Or.inr hel) hC hD))
      obtain ⟨x, hx, hxl⟩ := hlog i hvi (Or.inl hC)
      obtain ⟨y, hy, hyl⟩ := hlog L hvL (Or.inl hD)
      obtain ⟨hDi, hDe⟩ := hboth L i hvL (Or.inl rfl) hD
      obtain ⟨hCL, hCe⟩ := hboth i L hvi (Or.inr hel) hC
      rcases TotalOrder.le_total (st.wN (st.cfgAt (st.reqSrc i t) (st.reqLen i t)))
          (st.wN (st.cfgAt (st.reqSrc L t) (st.reqLen L t))) with h | h
      · exact near _ _ x _ _ _ y _ hx hxl rfl hC hy hyl rfl hD hDi hDe hCe h
      · rcases near _ _ y _ _ _ x _ hy hyl rfl hD hx hxl rfl hC hCL hCe hDe h with h | h | h
        · exact Or.inl h.symm
        · exact Or.inr (Or.inr h)
        · exact Or.inr (Or.inl h)
    obtain ⟨Q', hQ', hv'⟩ := h_elected_by_quorum L t hel
    obtain ⟨S, h1, h2⟩ := has.1 q Q' _ _ hq hQ' hn
    have h3 := h_vote_once _ _ _ _ (h_msg_voted _ _ _ (hvotes S h1)) (h_msg_voted _ _ _ (hv' S h2))
    rw [h3, hel] at hcne; cases hcne
  rw [ite_eq_left hcompL, ite_eq_left hnone]
  have hcomp := fun T0 N J E => hcompL i T0 N J E (Or.inl rfl)
  clear hcompL
  have hcomp0 : ∀ T0 N J E, st.committed T0 N = true → TotalOrder.le T0 (st.currentTerm i) →
      ¬ T0 = st.currentTerm i → TotalOrder.le J N → st.entry T0 J E = true →
      TotalOrder.le J (st.len i) ∧ st.entry (st.src i) J E = true := by
    intro T0 N J E a b c d e
    obtain ⟨-, hs, hl, -⟩ := h_cand_req i hcand
    have h := hcomp T0 N J E a b c d e
    rw [← hs, ← hl] at h
    exact h
  split_ifs with h1 h2
  · intro L2 T2 hel2 hle2 hne2 Q hQ hQt
    exfalso
    obtain ⟨hn, -⟩ := h_next_least L2 T2 (st.currentTerm i) hel2 hle2 hne2
    obtain ⟨hel', hle', hne'⟩ := h_next_elected _ hn
    have NoMid : ∀ L0 T0, st.elected L0 T0 = true → TotalOrder.le (st.currentTerm i) T0 →
        TotalOrder.le (st.nextL (st.currentTerm i)) T0 := by
      intro L0 T0 h h'
      by_cases h0 : st.currentTerm i = T0
      · subst h0; simp [hnone L0] at h
      · exact (h_next_least L0 T0 _ h h' h0).2
    obtain ⟨Q', hQ', hv'⟩ := h_elected_by_quorum _ _ hel'
    have past' : ∀ S, th.member S Q' = true → ¬ TotalOrder.le (st.currentTerm S) (st.currentTerm i) :=
      fun S hS h => hne' (TotalOrder.le_antisymm _ _ hle'
        (TotalOrder.le_trans _ _ _ (h_msg_term _ _ _ (hv' S hS)) h))
    have F2' : ∀ T0 N J E, st.committed T0 N = true → TotalOrder.le T0 (st.currentTerm i) →
        ¬ T0 = st.currentTerm i → TotalOrder.le J N → st.entry T0 J E = true →
        TotalOrder.le J (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) ∧
        st.entry (st.reqSrc (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) J E = true := by
      intro T0 N J E hc h0 h0' hJ hE
      have hlt : TotalOrder.le T0 (st.nextL (st.currentTerm i)) := TotalOrder.le_trans _ _ _ h0 hle'
      have hne0 : ¬ T0 = st.nextL (st.currentTerm i) := fun h =>
        hne' (TotalOrder.le_antisymm _ _ hle' (h ▸ h0))
      have hE' := h_LeaderCompleteness T0 N _ _ J E hc hel' hlt hne0 hJ hE
      have hK : TotalOrder.le J (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) := by
        by_contra hK
        have := h_leader_own _ _ J E hel' hE' hK
        have hET := (h_entry_term _ _ _ hE).1
        rw [this] at hET
        exact hne0 (TotalOrder.le_antisymm _ _ hlt hET)
      refine ⟨hK, ?_⟩
      rw [← (h_leader_req _ _ J E hel' hK).1]
      exact hE'
    -- In the first later leader's own log, at its request's length.
    have hK : TotalOrder.le (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) (st.leaderLen (st.nextL (st.currentTerm i))) := by
      by_cases h0 : (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) = th.zeroI
      · rw [h0]; exact has.2.2.2 _
      · have hl := h_req_last _ _ (h_elected_stood _ _ hel') h0
        rw [← (h_leader_req _ _ _ _ hel' (TotalOrder.le_refl _)).1] at hl
        exact (h_entry_index _ _ _ hl).2
    have G2 : ∀ T0 N J E, st.committed T0 N = true → TotalOrder.le T0 (st.currentTerm i) →
        ¬ T0 = st.currentTerm i → TotalOrder.le J N → st.entry T0 J E = true →
        TotalOrder.le J (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) ∧ st.entry (st.nextL (st.currentTerm i)) J E = true := by
      intro T0 N J E a b c d e
      obtain ⟨h1', h2'⟩ := F2' T0 N J E a b c d e
      exact ⟨h1', (h_leader_req _ _ J E hel' h1').1 ▸ h2'⟩
    have G3 : ∀ J E, TotalOrder.le J (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) → st.entry (st.nextL (st.currentTerm i)) J E = true →
        TotalOrder.le E (st.currentTerm i) ∧ ¬ E = st.currentTerm i := by
      intro J E hJ hE
      rw [(h_leader_req _ _ J E hel' hJ).1] at hE
      have hr := h_req_src _ _ (h_elected_stood _ _ hel')
      obtain ⟨L0, hL0⟩ := h_entry_elected _ _ _ hE
      have hER := (h_entry_term _ _ _ hE).1
      have hRT : ¬ TotalOrder.le (st.currentTerm i) (st.reqSrc (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) := fun h =>
        hr.2 (TotalOrder.le_antisymm _ _ hr.1 (NoMid L0 _ hL0 h))
      rcases TotalOrder.le_total (st.reqSrc (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) (st.currentTerm i) with h | h
      · exact ⟨TotalOrder.le_trans _ _ _ hER h, fun hE' => hRT (hE' ▸ hER)⟩
      · exact absurd h hRT
    have hcfg : st.cfgAt (st.nextL (st.currentTerm i)) (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) = st.cfgAt (st.reqSrc (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) := (h_leader_req _ _ _ (st.currentTerm i) hel' (TotalOrder.le_refl _)).2
    have near : st.cfgAt (st.src i) (st.len i) = st.cfgAt (st.nextL (st.currentTerm i)) (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i))) ∨
        th.adj (st.cfgAt (st.src i) (st.len i)) (st.cfgAt (st.nextL (st.currentTerm i)) (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i)))) = true ∨
        th.adj (st.cfgAt (st.nextL (st.currentTerm i)) (st.reqLen (st.nextW (st.currentTerm i)) (st.nextL (st.currentTerm i)))) (st.cfgAt (st.src i) (st.len i)) = true := by
      clear h_vote_once h_msg_voted h_cand_not_elected h_miss_near
      clear h1 hQt past' hv' hQ' hQ Q Q' h_stale_fenced h_leader_had h_vote_had h_LeaderCompleteness hcomp h_prev_elected h_prev_greatest
        F2' NoMid hcfg h_leader_req h_leader_own h_req_src h_next_elected h_next_least h_elected_by_quorum
        h_req_last h_req_empty h_req_before h_elected_stood
      simp only [Bool.not_eq_true] at *
      unfold_cf
      veil_intro_ho
      veil_fol !
      veil_smt
    rw [hcfg] at near
    obtain ⟨S, hS1, hS2⟩ := has.1 _ _ _ _ hQ hQ' near
    exact past' S hS2 (hQt S hS1)
  · exfalso; apply h2
    intro T I hL hle hne hent hmiss
    obtain ⟨L, hL⟩ := hL
    apply Classical.byContradiction
    intro hnd
    simp only [Bool.not_eq_true] at hnd
    have lT := TotalOrder.le_refl (st.leaderLen T)
    obtain ⟨hvi, hs, hl, -⟩ := h_cand_req i hcand
    have hsT := h_req_src i _ hvi
    rw [← hs] at hsT
    generalize hF : st.cfgAt T (st.leaderLen T) = F at hnd
    generalize hD : st.cfgAt (st.src i) (st.len i) = D at hq
    have past : ∀ S, th.member S q = true → ¬ TotalOrder.le (st.currentTerm S) T := fun S hS h =>
      hne (TotalOrder.le_antisymm _ _ hle (TotalOrder.le_trans _ _ _ (h_msg_term _ _ _ (hvotes S hS)) h))
    -- No voter acked the entry, nor any of `T`'s own that this log lacks.
    have na : ∀ S, th.member S q = true → st.acked S T I = false := by
      intro S hS
      cases ha : st.acked S T I with
      | false => rfl
      | true =>
        have h := h_vote_had S i _ T I (hvotes S hS) ha hent hle hne (hund S hS)
        rw [← hs, ← hl, hF] at h
        exact (h.elim hmiss hnd).elim
    have qa : ∀ S N, th.member S q = true → st.entry T N T = true → st.acked S T N = true →
        TotalOrder.le N (st.len i) ∧ st.entry (st.src i) N T = true := by
      intro S N hS he ha
      rcases TotalOrder.le_total I N with hIN | hNI
      · have h := h_acked_prefix S T N I ha (h_entry_index _ _ _ hent).1 hIN
        rw [na S hS] at h; cases h
      have pre : ∀ S' J, ¬ J = th.zeroI → TotalOrder.le J I → st.acked S' T J = false →
          st.acked S' T I = false := by
        intro S' J hJ hJI h
        cases h' : st.acked S' T I with
        | false => rfl
        | true => rw [h_acked_prefix S' T I J h' hJ hJI] at h; cases h
      have h := h_vote_had S i _ T N (hvotes S hS) ha he hle hne (hund S hS)
      rw [← hs, ← hl, hF] at h
      have hN0 := (h_entry_index _ _ _ he).1
      rcases h with h | ⟨Q, hQ, h⟩ | ⟨hb, Q, hQ, h⟩ | h
      · exact h
      · exact (hnd (Or.inl ⟨Q, hQ, fun S' hS' => ⟨(h S' hS').1, pre S' N hN0 hNI (h S' hS').2⟩⟩)).elim
      · refine (hnd (Or.inr (Or.inl ⟨hb, Q, hQ, fun S' hS' => ?_⟩))).elim
        obtain ⟨h1, h2, h3⟩ := h S' hS'
        have hb0 := (h_entry_index _ _ _ (h_born_at _ hb).2.1).1
        rcases TotalOrder.le_total N (st.bI F) with h4 | h4
        · refine ⟨h1, fun _ => pre S' N hN0 hNI (h2 h4), fun _ => ?_⟩
          cases h' : st.acked S' T (st.bI F) with
          | false => rfl
          | true =>
            have h5 := h2 h4
            rw [h_acked_prefix S' T _ N h' hN0 h4] at h5; cases h5
        · exact ⟨h1, fun _ => pre S' _ hb0 (TotalOrder.le_trans _ _ _ h4 hNI) (h3 h4), fun _ => h3 h4⟩
      · exact (hnd (Or.inr (Or.inr h))).elim
    -- This log has each commit of a term up to `T`.
    have hcm : ∀ T1 N1 C1, st.cmtIn T1 N1 C1 = true → TotalOrder.le T1 T →
        TotalOrder.le N1 (st.len i) ∧ st.entry (st.src i) N1 T1 = true := by
      intro T1 N1 C1 h h'
      obtain ⟨hc, he, -⟩ := h_cmt_acked _ _ _ h
      exact hcomp0 T1 N1 N1 T1 hc (TotalOrder.le_trans _ _ _ h' hle)
        (fun e => hne (TotalOrder.le_antisymm _ _ hle (e ▸ h'))) (TotalOrder.le_refl _) he
    have hlog : ∀ N X, st.entry (st.src i) N X = true → TotalOrder.le N (st.len i) →
        ∃ x, st.elected x (st.src i) = true ∧ TotalOrder.le (st.len i) (st.leaderLen (st.src i)) := by
      intro N X he hN
      have h0 : ¬ st.len i = th.zeroI := fun h =>
        (h_entry_index _ _ _ he).1 (TotalOrder.le_antisymm _ _ (h ▸ hN) (has.2.2.2 N))
      obtain ⟨x, hx⟩ := h_entry_elected _ _ _ he
      exact ⟨x, hx, (h_entry_index _ _ _ (h_log_last i h0)).2⟩
    -- Its configuration's change is of a term up to `T`: a later leader had the entry, so a
    -- commit of its own after it, which this log would have, and the entry with it.
    have hchg : ¬ D = th.c0 → st.born D = true ∧ TotalOrder.le (st.bI D) (st.len i) ∧
        st.entry (st.src i) (st.bI D) (st.bT D) = true ∧
        (∀ J, TotalOrder.le (st.bI D) J → TotalOrder.le J (st.len i) → st.cfgAt (st.src i) J = D) ∧
        TotalOrder.le (st.bT D) T := by
      intro h0
      have hl0 : ¬ st.len i = th.zeroI := fun h => h0 (by rw [← hD, h]; exact (h_cfg_zero _).1)
      have hll := h_log_last i hl0
      obtain ⟨x, hx, hxl⟩ := hlog _ _ hll (TotalOrder.le_refl _)
      have hb := h_cfg_born (st.src i) (st.len i) (by rw [hD]; exact h0)
      have hfr := h_cfg_from _ _ x hx hxl (by rw [hD]; exact h0)
      rw [hD] at hb hfr
      obtain ⟨h1, h2, h3⟩ := hfr
      refine ⟨hb, h1, h2, h3, ?_⟩
      apply Classical.byContradiction
      intro hn
      obtain ⟨hc, he, -⟩ := h_cmt_acked _ _ _ (h_born_at _ hb).2.2.2.1
      obtain ⟨y, hy⟩ := h_entry_elected _ _ _ he
      have hds := (h_entry_term _ _ _ h2).1
      have h4 := hcomp0 _ _ _ _ hc (TotalOrder.le_trans _ _ _ hds hsT.1)
        (fun e => hsT.2 (TotalOrder.le_antisymm _ _ hsT.1 (by rw [e] at hds; exact hds)))
        (TotalOrder.le_refl _) he
      have h5 := h_leader_had y _ T I hy ((TotalOrder.le_total T (st.bT D)).resolve_right hn)
        (fun e => hn (e ▸ TotalOrder.le_refl _)) hent
      rw [hF] at h5
      have h6 := h5.resolve_right hnd
      rcases TotalOrder.le_total I (st.wN D) with h | h
      · refine hmiss ⟨TotalOrder.le_trans _ _ _ h h4.1, ?_⟩
        rw [h_entry_matching _ _ _ I T h4.2 h]; exact h6
      · exact hn (h_entry_sorted _ _ _ _ _ he h6 h)
    by_cases hM : ∃ M, TotalOrder.le M (st.len i) ∧ st.entry (st.src i) M T = true
    · -- It has an entry of `T`'s own: from one on, both logs start in this configuration.
      have hM' : ∃ M, TotalOrder.le M (st.len i) ∧ st.entry (st.src i) M T = true ∧
          ∀ J, TotalOrder.le M J → TotalOrder.le J (st.len i) → st.cfgAt (st.src i) J = D := by
        obtain ⟨M, h1, h2⟩ := hM
        by_cases h0 : D = th.c0
        · obtain ⟨x, hx, hxl⟩ := hlog _ _ h2 h1
          exact ⟨M, h1, h2, fun J _ hJ =>
            (h_cfg_c0 _ _ J x hx hxl (hD.trans h0) hJ).trans h0.symm⟩
        obtain ⟨-, h3, h4, h5, h6⟩ := hchg h0
        rcases TotalOrder.le_total (st.bI D) M with h | h
        · exact ⟨M, h1, h2, fun J hJ => h5 J (TotalOrder.le_trans _ _ _ h hJ)⟩
        · have h7 := TotalOrder.le_antisymm _ _ h6 (h_entry_sorted _ _ _ _ _ h2 h4 h)
          rw [h7] at h4
          exact ⟨st.bI D, h3, h4, h5⟩
      obtain ⟨M, hMl, hMe, hMc⟩ := hM'
      have hMT := h_entry_origin _ _ _ hMe
      have hMD : st.cfgAt T M = D :=
        (h_cfg_matching _ _ _ M hMe (TotalOrder.le_refl _)).symm.trans (hMc M (TotalOrder.le_refl _) hMl)
      have hMLT := (h_entry_index _ _ _ hMT).2
      by_cases hFD : F = D
      · exact hnd (Or.inl ⟨q, hFD ▸ hq, fun S hS => ⟨past S hS, na S hS⟩⟩)
      have hF0 : ¬ F = th.c0 := fun h =>
        hFD (h.trans ((h_cfg_c0 T _ M L hL lT (hF.trans h) hMLT).symm.trans hMD))
      have hb := h_cfg_born T (st.leaderLen T) (by rw [hF]; exact hF0)
      have hfr := h_cfg_from T _ L hL lT (by rw [hF]; exact hF0)
      rw [hF] at hb hfr
      obtain ⟨hFI, hFe, hFc⟩ := hfr
      have hMF : TotalOrder.le M (st.bI F) := (TotalOrder.le_total M (st.bI F)).resolve_right fun h =>
        hFD ((hFc M h hMLT).symm.trans hMD)
      have hbT : st.bT F = T := TotalOrder.le_antisymm _ _ (h_entry_term _ _ _ hFe).1
        (h_entry_sorted _ _ _ _ _ hMT hFe hMF)
      obtain ⟨hcF, -, -, hw, hwc, -, -⟩ := h_born_at F hb
      rw [hbT] at hcF hw hwc hFe
      have hpar : st.par F = D := by
        rcases TotalOrder.le_total (st.wN F) M with h | h
        · have h1 := h_born_between F M hb h hMF fun e => hFD (by rw [← hcF, ← e]; exact hMD)
          rw [hbT] at h1
          exact h1.symm.trans hMD
        · obtain ⟨h1, h2⟩ := hcm _ _ _ hw (TotalOrder.le_refl _)
          exact hwc.symm.trans ((h_cfg_matching _ _ _ _ h2 (TotalOrder.le_refl _)).symm.trans (hMc _ h h1))
      refine hnd (Or.inr (Or.inl ⟨hb, q, hpar ▸ hq, fun S hS => ⟨past S hS, fun _ => na S hS, fun _ => ?_⟩⟩))
      cases ha : st.acked S T (st.bI F) with
      | false => rfl
      | true =>
        obtain ⟨h1, h2⟩ := qa S _ hS hFe ha
        exact (hFD (hcF.symm.trans
          ((h_cfg_matching _ _ _ _ h2 (TotalOrder.le_refl _)).symm.trans (hMc _ hMF h1)))).elim
    -- It has none, so `T` committed nothing, and no voter acked an entry of its own: it is idle,
    -- as the two configurations are near.
    -- Two logs, each with the commit before the other's last change: `F`'s is the earlier.
    have near : ∀ P KP xP F Q KQ xQ G, st.elected xP P = true → TotalOrder.le KP (st.leaderLen P) →
        st.cfgAt P KP = F → ¬ F = th.c0 → st.elected xQ Q = true →
        TotalOrder.le KQ (st.leaderLen Q) → st.cfgAt Q KQ = G → ¬ G = th.c0 →
        TotalOrder.le (st.wN G) KP → st.entry P (st.wN G) (st.bT G) = true →
        st.entry Q (st.wN F) (st.bT F) = true → TotalOrder.le (st.wN F) (st.wN G) →
        F = G ∨ th.adj F G = true ∨ th.adj G F = true := by
      intro P KP xP F Q KQ xQ G hP hKP hF hF0 hQ hKQ hG hG0 hGK hPG hQF hle
      have hbF := h_cfg_born P KP (by rw [hF]; exact hF0)
      have hbG := h_cfg_born Q KQ (by rw [hG]; exact hG0)
      have hfF := h_cfg_from P KP xP hP hKP (by rw [hF]; exact hF0)
      have hfG := h_cfg_from Q KQ xQ hQ hKQ (by rw [hG]; exact hG0)
      rw [hF] at hbF hfF
      rw [hG] at hbG hfG
      obtain ⟨-, hPF, hFrom⟩ := hfF
      obtain ⟨-, hQG, -⟩ := hfG
      obtain ⟨hcF, -, haF, -, -, -, -⟩ := h_born_at F hbF
      obtain ⟨hcG, -, haG, -, hwG, hlG, hnG⟩ := h_born_at G hbG
      rcases TotalOrder.le_total (st.bI F) (st.wN G) with h | h
      · have h1 := hFrom _ h hGK
        rw [h_cfg_matching P _ _ _ hPG (TotalOrder.le_refl _), hwG] at h1
        rw [h1] at haG; exact Or.inr (Or.inl haG)
      by_cases hT : st.bT F = st.bT G
      · rcases TotalOrder.le_total (st.bI F) (st.bI G) with h' | h'
        · by_cases hI : st.bI F = st.bI G
          · rw [hT, hI, hcG] at hcF; exact Or.inl hcF.symm
          · have h1 := h_born_between G _ hbG h h' hI
            rw [← hT, hcF] at h1
            rw [← h1] at haG; exact Or.inr (Or.inl haG)
        · by_cases hI : st.bI G = st.bI F
          · rw [hT, ← hI, hcG] at hcF; exact Or.inl hcF.symm
          · have h1 := h_born_between F _ hbF (TotalOrder.le_trans _ _ _ hle hlG) h' hI
            rw [hT, hcG] at h1
            rw [← h1] at haF; exact Or.inr (Or.inr haF)
      · exfalso
        have h1 := h_entry_sorted P _ _ _ _ hPG hPF h
        rcases TotalOrder.le_total (st.wN F) (st.bI G) with h' | h'
        · exact hT (TotalOrder.le_antisymm _ _ (h_entry_sorted Q _ _ _ _ hQF hQG h') h1)
        · exact hnG (TotalOrder.le_antisymm _ _ hlG (TotalOrder.le_trans _ _ _ h' hle))
    have hnear : D = F ∨ th.adj D F = true ∨ th.adj F D = true := by
      have hTD : ¬ D = th.c0 → st.entry T (st.wN D) (st.bT D) = true := by
        intro h0
        obtain ⟨hb, -, -, -, h1⟩ := hchg h0
        obtain ⟨hc, he, -⟩ := h_cmt_acked _ _ _ (h_born_at _ hb).2.2.2.1
        by_cases h : st.bT D = T
        · rw [h] at he ⊢; exact he
        · exact h_LeaderCompleteness _ _ L T _ _ hc hL h1 h (TotalOrder.le_refl _) he
      have hiF : ¬ F = th.c0 → st.born F = true ∧
          TotalOrder.le (st.wN F) (st.len i) ∧ st.entry (st.src i) (st.wN F) (st.bT F) = true := by
        intro h0
        have hb := h_cfg_born T (st.leaderLen T) (by rw [hF]; exact h0)
        have hfr := h_cfg_from T _ L hL lT (by rw [hF]; exact h0)
        rw [hF] at hb hfr
        exact ⟨hb, hcm _ _ _ (h_born_at _ hb).2.2.2.1 (h_entry_term _ _ _ hfr.2.1).1⟩
      by_cases hD0 : D = th.c0
      · by_cases hF0 : F = th.c0
        · exact Or.inl (hD0.trans hF0.symm)
        obtain ⟨hb, h1, h2⟩ := hiF hF0
        obtain ⟨x, hx, hxl⟩ := hlog _ _ h2 h1
        have h3 := h_cfg_c0 _ _ _ x hx hxl (hD.trans hD0) h1
        obtain ⟨-, -, hadj, -, hwc, -, -⟩ := h_born_at _ hb
        rw [h_cfg_matching _ _ _ _ h2 (TotalOrder.le_refl _), hwc] at h3
        rw [h3, ← hD0] at hadj
        exact Or.inr (Or.inl hadj)
      obtain ⟨hbD, h1, h2, -, -⟩ := hchg hD0
      have h3 := hTD hD0
      by_cases hF0 : F = th.c0
      · have h4 := h_cfg_c0 T _ _ L hL lT (hF.trans hF0) (h_entry_index _ _ _ h3).2
        obtain ⟨-, -, hadj, -, hwc, -, -⟩ := h_born_at _ hbD
        rw [h_cfg_matching _ _ _ _ h3 (TotalOrder.le_refl _), hwc] at h4
        rw [h4, ← hF0] at hadj
        exact Or.inr (Or.inr hadj)
      obtain ⟨-, h4, h5⟩ := hiF hF0
      obtain ⟨x, hx, hxl⟩ := hlog _ _ h2 h1
      rcases TotalOrder.le_total (st.wN D) (st.wN F) with h | h
      · exact near _ _ x _ T _ L _ hx hxl hD hD0 hL lT hF hF0 h4 h5 h3 h
      · rcases near T _ L _ _ _ x _ hL lT hF hF0 hx hxl hD hD0 (h_entry_index _ _ _ h3).2 h3 h5 h with h | h | h
        · exact Or.inl h.symm
        · exact Or.inr (Or.inr h)
        · exact Or.inr (Or.inl h)
    refine hnd (Or.inr (Or.inr ⟨?_, fun Q hQ => ?_⟩))
    · cases h : st.hasCommit T with
      | false => rfl
      | true =>
        obtain ⟨C, hC⟩ := h_committed_in _ _ ((h_has_commit T th.zeroI).2 h)
        exact (hM ⟨_, hcm _ _ _ hC (TotalOrder.le_refl _)⟩).elim
    · obtain ⟨S, h1, h2⟩ := has.1 q Q _ _ hq hQ hnear
      refine ⟨S, h2, past S h1, fun M he => ?_⟩
      cases ha : st.acked S T M with
      | false => rfl
      | true => exact (hM ⟨M, qa S M h1 he ha⟩).elim
  · exfalso; apply h1
    intro T hL hle hne hnf
    obtain ⟨L, hL⟩ := hL
    have F1 : ∀ L2 T2, st.elected L2 T2 = true → TotalOrder.le T2 T := by
      intro L2 T2 h
      rcases TotalOrder.le_total T2 T with h' | h'
      · exact h'
      · by_cases hTT : T = T2
        · subst hTT; exact TotalOrder.le_refl _
        · have hf := h_stale_fenced L T L2 T2 hL h h' hTT
          simp only [Bool.not_eq_true] at hf hnf
          exact absurd hf hnf
    have F2 : ∀ T0 N J E, st.committed T0 N = true → TotalOrder.le T0 (st.currentTerm i) →
        ¬ T0 = st.currentTerm i → TotalOrder.le J N → st.entry T0 J E = true → st.entry T J E = true := by
      intro T0 N J E hc h0 h0' hJ hE
      obtain ⟨C, hC⟩ := h_committed_in T0 N hc
      obtain ⟨L0, hL0⟩ := h_entry_elected _ _ _ (h_cmt_acked _ _ _ hC).2.1
      by_cases hT0 : T0 = T
      · subst hT0; exact hE
      · exact h_LeaderCompleteness T0 N L T J E hc hL (F1 L0 T0 hL0) hT0 hJ hE
    simp only [Bool.not_eq_true] at *
    clear h_vote_once h_msg_voted h_cand_not_elected h_miss_near
    clear h1 h_leader_had h_stale_fenced h_LeaderCompleteness hcomp h_next_elected h_next_least h_req_src h_leader_req h_leader_own h_elected_by_quorum h_elected_stood h_req_last h_req_empty h_req_before h_prev_elected h_prev_greatest
    unfold_cf
    veil_intro_ho
    veil_fol !
    veil_smt

-- What cvc5 proves given only what each needs. A term raised, a vote or a crash that keeps the log
-- leaves each node what it had; and an ack is of no later term than its node's, so than its doubt.
prove_veil_invariant_goal Crash acked_held using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, -, -, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal StartElection acked_held using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, -, -, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal TakeTerm acked_held using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, -, -, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal GrantVote acked_held using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, -, -, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal StartElection vote_had using wp by
  rcases hinv with ⟨-, -, -, -, h_msg_requested, h_msg_term, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, h_vote_had, -, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal StartElection leader_had using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_leader_had, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal TakeTerm leader_had using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_leader_had, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal GrantVote miss_near using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_miss_near, -⟩
  smt_leaf

prove_veil_invariant_goal Accept vote_had using wp by
  rcases hinv with ⟨-, -, -, -, -, h_msg_term, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_vote_had, -, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal Accept leader_had using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_leader_had, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal Accept stale_fenced using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal Accept miss_near using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_miss_near, -⟩
  smt_leaf

-- At `BecomeLeader`, its term had no entries, so nothing of it was acked and no log was from it.
prove_veil_invariant_goal BecomeLeader acked_held using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, h_entry_elected, h_entry_index, h_entry_term, -, -, -, -, -, -, -, h_log_src, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, -, -, -, -, -, -, -, -, -, -, -, -⟩
  intro hcand hq hvotes hund hcompL hnone ha1 ha2 ha3
  clear hcompL ha1 ha2 ha3 hvotes hund hq
  smt_leaf

prove_veil_invariant_goal BecomeLeader vote_had using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, h_entry_elected, h_entry_index, h_entry_term, -, -, -, -, -, -, -, h_log_src, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_vote_had, -, -, -, -, -, -, -, -, -, -, -⟩
  intro hcand hq hvotes hund hcompL hnone ha1 ha2 ha3
  clear hcompL ha1 ha2 ha3 hvotes hund hq
  smt_leaf

-- At `ClientRequest`, which may end the leader's doubt, it holds what it acked in earlier terms as
-- its log, a later leader's, does (`leader_had`).
prove_veil_invariant_goal ClientRequest acked_held using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, -, -, h_leader_had, -, -, -, -, -, -, -, -, -⟩
  intro hl hle hne hmin S T I hack hent
  by_cases hS : i = S
  · subst hS
    clear h_acked_held
    by_cases hT : st.currentTerm i = T
    · subst hT
      clear h_leader_had
      smt_leaf
    · smt_leaf
  · clear h_leader_had
    smt_leaf

prove_veil_invariant_goal ClientRequest stale_fenced using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal Commit acked_held using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, -, -, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal Commit vote_had using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_vote_had, -, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal Commit stale_fenced using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

-- At `Commit`, the quorum's acks: an entry they acked isn't dead, so each later leader had it.
prove_veil_invariant_goal Commit LeaderCompleteness using wp by
  rcases hinv with ⟨h_LeaderCompleteness, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, h_entry_matching, -, -, -, -, -, -, -, -, -, h_acked_prefix, -, -, -, -, -, h_born_at, -, -, -, -, -, -, -, -, h_leader_had, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

prove_veil_invariant_goal ChangeMembers doesNotThrow using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, h_acked_prefix, -, h_cmt_acked, h_cfg_zero, -, h_cfg_born, h_born_at, -, -, h_cfg_from, h_has_commit, h_cmt_cfg, -, -, -, -, -, -, -, -, -, -, -, -, -⟩
  smt_leaf

-- Not vacuous: an entry can be committed (by a leader its own quorum, if quorums may be one node).
sat trace { }
sat trace {
  StartElection
  BecomeLeader
  ClientRequest
  Commit
  assert (∃ t n, committed t n)
}
-- And a change can be committed.
sat trace {
  StartElection
  BecomeLeader
  ClientRequest
  Commit
  ChangeMembers
  Commit
  assert (∃ t n, committed t n ∧ cfgAt t n ≠ c0)
}
-- And a leader elected with a change in its log.
sat trace {
  StartElection
  BecomeLeader
  ClientRequest
  Commit
  ChangeMembers
  StartElection
  BecomeLeader
  assert (∃ t n l, cfgAt t n ≠ c0 ∧ elected l t ∧ ∃ t2 l2, elected l2 t2 ∧ t2 ≠ t)
}

-- And, with a follower in doubt since a torn crash, a leader elected after the first.
sat trace {
  StartElection
  BecomeLeader
  ClientRequest
  Accept
  TornCrash
  StartElection
  BecomeLeader
  assert (∃ s l t l2 t2, doubt s ∧ elected l t ∧ elected l2 t2 ∧ t2 ≠ t)
}

end Members
