module

public import Veil

/-!
`Logs.lean` without torn crashes, with changes of members (#46): leader completeness through
single-server changes.

A configuration matters here only through its quorums: majorities of its voters. Learners'
votes and acks never count, so they need no modelling; that one may stand is allowed (more than
the code). Two configurations a change apart (`adj`: a voter added or removed, or a role
changed) have intersecting quorums, as does each with itself. The configuration in effect after
the first `I` entries of `T`'s leader's log is `cfgAt T I`: `c0`, the initial members', until a
`Members` entry. A node's configuration is its log's, at its length, in effect as appended.
`ChangeMembers` is a change once the leader has committed an entry of its term with the
configuration it has now (so the last change committed, too).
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
set_option veil.smt.timeout 1200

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
}

-- StartElection(i): a later term, its own vote in it, and its log in its RequestVote.
action StartElection (i : server) (t : term) {
  require tot.le (currentTerm i) t ∧ t ≠ currentTerm i
  require ∀ C, voted i t C → C = i
  currentTerm i := t
  voted i t i := true
  voteMsg i i t := true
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

-- A crash that keeps the log, check-quorum, or any other reason to stop leading or standing.
action StepDown (i : server) {
  isCand i := false
  isLeader i := false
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
}

-- BecomeLeader(i), with a quorum's votes; its log becomes the log of its term's leader.
action BecomeLeader (i : server) (q : quorum) {
  require isCand i
  require qcfg q (cfgAt (src i) (len i))
  require ∀ S, member S q → voteMsg S i (currentTerm i)
  let t := currentTerm i
  -- Election safety, as `MembersElect.lean` proves it (of the state after this step).
  require ∀ L, ¬ elected L t
  -- Leader completeness for this log, as `MembersComplete.lean` proves it (of the state before
  -- this step): it has each entry committed in an earlier term.
  require ∀ T0 N J E, committed T0 N ∧ tot.le T0 t ∧ T0 ≠ t ∧ itot.le J N ∧ entry T0 J E →
    reqHas i t J E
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
-- Proved in `MembersComplete.lean` (of the state before each step), so assumed here.
trusted invariant [LeaderCompleteness]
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
-- Proved in `MembersElect.lean`, so assumed here.
trusted invariant [born_between] born C ∧ itot.le (wN C) J ∧ itot.le J (bI C) ∧ J ≠ bI C →
  cfgAt (bT C) J = par C
trusted invariant [cfg_c0] (∃ L, elected L T) ∧ itot.le I (leaderLen T) ∧ cfgAt T I = c0 ∧
  itot.le J I → cfgAt T J = c0
-- In a leader's log, a configuration from its `Members` entry on.
invariant [cfg_from] (∃ L, elected L T) ∧ itot.le I (leaderLen T) ∧ cfgAt T I ≠ c0 →
  itot.le (bI (cfgAt T I)) I ∧ entry T (bI (cfgAt T I)) (bT (cfgAt T I)) ∧
  ∀ J, itot.le (bI (cfgAt T I)) J ∧ itot.le J I → cfgAt T J = cfgAt T I

invariant [has_commit] (committed T N → hasCommit T) ∧ (hasCommit T → committed T (cmtAt T))
-- Proved in `MembersComplete.lean`, so assumed here.
trusted invariant [cmt_cfg] cmtIn T N C →
  itot.le N (cmtLen T N C) ∧ itot.le (cmtLen T N C) (leaderLen T) ∧ cfgAt T (cmtLen T N C) = C

-- Why: an entry acked in its term is still held, unless it can never be committed; so is it in
-- the log of a candidate that node then voted for, and in the log of each later leader.
invariant [acked_held] acked S T I ∧ entry T I T → holds S I T ∨ dead T I
invariant [vote_had] voteMsg S C T2 ∧ acked S T I ∧ entry T I T ∧ tot.le T T2 ∧ T ≠ T2 →
  reqHas C T2 I T ∨ dead T I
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

#gen_spec

-- Parked (#46): `#check_invariants` (about 70 minutes, not run in the build) proves every check
-- but the ones cvc5 leaves unknown within the timeout with every invariant in hand. Given only
-- the invariants an argument needs, and split into cases in Lean, those go through: the proofs
-- below. What is left is `MembersComplete.lean`'s lemma.
prove_veil_invariant_goal ChangeMembers leader_had using wp by
  rcases hinv with ⟨-, h_ElectionSafety, -, -, -, -, -, -, -, -, -, h_leader_log, h_entry_elected, h_entry_index, h_entry_term, h_entry_fun, -, -, -, h_entry_matching, -, -, -, -, -, -, h_acked_index, h_acked_elected, h_leader_acked, h_acked_prefix, -, h_cmt_acked, -, h_cfg_matching, -, h_born_at, -, -, h_cfg_from, h_has_commit, h_cmt_cfg, h_acked_held, h_vote_had, h_stale_fenced, h_leader_had, -, -, -, -, -, -, -⟩
  veil_intro_ho
  veil_fol !
  veil_smt

-- At `ChangeMembers`, of another term nothing in `dead` changes (the configuration is new); of
-- its own, the new entry is acked only by the leader, which voted in no later term, and an entry
-- dead before is dead now through the new configuration's parent (the lemma).
prove_veil_invariant_goal ChangeMembers vote_had using wp by
  rcases hinv with ⟨-, -, -, -, -, h_msg_term, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_vote_had, -, -, -, -, -, -, -, -, -⟩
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
      rcases h_vote_had S C T2 (st.currentTerm i) I hv hack' hent' hle2 hne2 with hreq | hdead
      · exact Or.inl ⟨hreq.1, fun _ => hreq.2⟩
      · obtain ⟨Q, hQ, hS⟩ := ha2 I hent' hdead
        have hIle : TotalOrder.le I (st.len i) := hll ▸ (h_entry_index _ _ _ hent').2
        refine Or.inr (Or.inr (Or.inl ⟨Q, hQ, fun S' hS' =>
          ⟨(hS S' hS').1, fun _ => ⟨fun _ => hIj, (hS S' hS').2⟩, fun hjI => ?_⟩⟩))
        exact absurd (TotalOrder.le_antisymm _ _ hle (TotalOrder.le_trans _ _ _ hjI hIle)) hne
  · have hc : ¬ c = st.cfgAt T (st.leaderLen T) := fun h => hfresh T _ h.symm
    simp [hT, hc] at hack hent ⊢
    simpa using h_vote_had S C T2 T I hv hack hent hle2 hne2

-- At `BecomeLeader`, of its own term there are no entries before it; for the new leader, an
-- entry its log lacks is dead, its voters the quorum (the lemma); otherwise nothing changes.
prove_veil_invariant_goal BecomeLeader leader_had using wp by
  rcases hinv with ⟨-, -, -, -, -, h_msg_term, -, -, -, -, -, -, h_entry_elected, h_entry_index, h_entry_term, -, -, -, -, -, -, -, h_log_src, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_leader_had, -, -, -, -, -, -, -⟩
  intro hcand hq hvotes hnone hcomp ha1 ha2 ha3 L T2 T I hel hle2 hne2 hent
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
  rcases hinv with ⟨-, -, -, -, -, h_msg_term, -, -, -, -, -, -, h_entry_elected, -, h_entry_term, -, -, -, -, -, -, -, h_log_src, -, -, -, -, -, -, -, h_committed_in, h_cmt_acked, -, -, -, -, -, -, -, h_has_commit, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -⟩
  intro hcand hq hvotes hnone hcomp ha1 ha2 ha3 L T L2 T2 hel hel2 hle2 hne2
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
  rcases hinv with ⟨-, h_ElectionSafety, -, -, -, -, -, -, -, -, -, -, -, h_entry_index, h_entry_term, h_entry_fun, -, -, -, h_entry_matching, -, -, h_log_src, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_held, -, -, h_leader_had, -, -, -, -, -, -, -⟩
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
  rcases hinv with ⟨-, h_ElectionSafety, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, h_entry_term, -, -, -, -, -, -, -, h_log_src, -, -, -, h_acked_index, -, -, -, -, -, -, h_cfg_matching, -, -, -, -, -, -, -, h_acked_held, -, -, -, -, -, -, -, -, -, -⟩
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
  rcases hinv with ⟨-, h_ElectionSafety, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -⟩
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
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, -, -, -, -, -, -, -, -⟩
  smt_leaf

-- At `ClientRequest`, the new entry is dead if a later term has a leader: its term is fenced,
-- and no one past it acked the new index.
prove_veil_invariant_goal ClientRequest leader_had using wp by
  rcases hinv with ⟨-, h_ElectionSafety, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, h_acked_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_stale_fenced, h_leader_had, -, -, -, -, -, -, -⟩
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

-- `BecomeLeader`'s lemmas (its `assert`s). The first: an earlier leader not fenced is the last
-- of all, so its log, like this one, has each entry committed before; their configurations are
-- then near, and its voters fence it. The third likewise of the first leader after this term,
-- its log at its request's length. The second, by contradiction: the last leader before this
-- term has the entry, and each entry committed before; no voter acked it, so it is dead.
prove_veil_invariant_goal BecomeLeader doesNotThrow using wp by
  rcases hinv with ⟨h_LeaderCompleteness, -, -, -, -, h_msg_term, h_elected_by_quorum, h_elected_stood, -, h_cand_req, -, -, h_entry_elected, h_entry_index, h_entry_term, h_entry_fun, h_entry_sorted, h_entry_full, h_entry_origin, h_entry_matching, h_log_last, h_log_empty, h_log_src, h_req_last, h_req_empty, h_req_before, h_acked_index, -, -, h_acked_prefix, h_committed_in, h_cmt_acked, h_cfg_zero, h_cfg_matching, h_cfg_born, h_born_at, h_born_between, h_cfg_c0, h_cfg_from, h_has_commit, h_cmt_cfg, -, h_vote_had, h_stale_fenced, h_leader_had, h_next_elected, h_next_least, h_req_src, h_leader_req, h_leader_own, h_prev_elected, h_prev_greatest⟩
  intro hcand hq hvotes hnone hcomp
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
    by_contra hnd
    -- No voter acked an entry of T's up to I this log lacks: else it is dead, and so is I.
    have qa : ∀ S N, th.member S q = true → st.entry T N T = true → TotalOrder.le N I →
        st.acked S T N = true → TotalOrder.le N (st.len i) ∧ st.entry (st.src i) N T = true := by
      clear h1 h_stale_fenced h_leader_had h_LeaderCompleteness hcomp hcomp0 h_next_elected h_next_least
        h_req_src h_leader_req h_leader_own h_prev_elected h_prev_greatest h_elected_by_quorum h_cmt_cfg
        h_born_between h_cfg_c0 h_cfg_from h_born_at h_cfg_born h_cfg_matching h_cfg_zero h_cmt_acked
        h_committed_in h_has_commit
      smt_leaf
    obtain ⟨hP, hTP⟩ := h_prev_greatest L T (st.currentTerm i) hL hle hne
    obtain ⟨hPel, hPle, hPne⟩ := h_prev_elected _ hP
    -- The last leader before t has it.
    have EP : st.entry (st.prevL (st.currentTerm i)) I T = true := by
      by_cases hTP' : T = (st.prevL (st.currentTerm i))
      · subst hTP'; exact hent
      · have h := h_leader_had _ _ T I hPel hTP hTP' hent
        clear qa h1 h_stale_fenced h_LeaderCompleteness hcomp hcomp0 h_vote_had h_next_elected
          h_next_least h_req_src h_leader_req h_leader_own h_prev_greatest h_elected_by_quorum
        smt_leaf
    -- And each entry committed before t.
    have CP : ∀ T0 N J E, st.committed T0 N = true → TotalOrder.le T0 (st.currentTerm i) → ¬ T0 = (st.currentTerm i) →
        TotalOrder.le J N → st.entry T0 J E = true → st.entry (st.prevL (st.currentTerm i)) J E = true := by
      intro T0 N J E hc h0 h0' hJ hE
      obtain ⟨C, hC⟩ := h_committed_in T0 N hc
      obtain ⟨L0, hL0⟩ := h_entry_elected _ _ _ (h_cmt_acked _ _ _ hC).2.1
      have h0P := (h_prev_greatest L0 T0 _ hL0 h0 h0').2
      by_cases hT0 : T0 = (st.prevL (st.currentTerm i))
      · subst hT0; exact hE
      · exact h_LeaderCompleteness T0 N _ _ J E hc hPel h0P hT0 hJ hE
    have nearP : (st.cfgAt (st.src i) (st.len i)) = (st.cfgAt (st.prevL (st.currentTerm i)) (st.leaderLen (st.prevL (st.currentTerm i)))) ∨ th.adj (st.cfgAt (st.src i) (st.len i)) (st.cfgAt (st.prevL (st.currentTerm i)) (st.leaderLen (st.prevL (st.currentTerm i)))) = true ∨ th.adj (st.cfgAt (st.prevL (st.currentTerm i)) (st.leaderLen (st.prevL (st.currentTerm i)))) (st.cfgAt (st.src i) (st.len i)) = true := by
      clear qa EP h1 h2 hnd hmiss hent hL hle hne h_stale_fenced h_leader_had h_vote_had h_LeaderCompleteness
        hcomp h_next_elected h_next_least h_req_src h_leader_req h_leader_own h_prev_greatest
        h_elected_by_quorum h_req_last h_req_empty h_req_before h_elected_stood
      smt_leaf
    clear h1 h_stale_fenced h_LeaderCompleteness hcomp h_next_elected h_next_least h_req_src h_leader_req
      h_leader_own h_prev_greatest h_elected_by_quorum h_req_last h_req_empty h_req_before h_elected_stood
      h_leader_had h2
    -- Split by how the configurations are near: cvc5's time on it whole varies widely.
    rcases nearP with nearP | nearP | nearP
    · revert nearP qa EP; unfold_cf; veil_intro_ho; veil_fol !; veil_smt
    · revert nearP qa EP; unfold_cf; veil_intro_ho; veil_fol !; veil_smt
    · revert nearP qa EP; unfold_cf; veil_intro_ho; veil_fol !; veil_smt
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
    clear h1 h_leader_had h_stale_fenced h_LeaderCompleteness hcomp h_next_elected h_next_least h_req_src h_leader_req h_leader_own h_elected_by_quorum h_elected_stood h_req_last h_req_empty h_req_before h_prev_elected h_prev_greatest
    unfold_cf
    veil_intro_ho
    veil_fol !
    veil_smt


-- Not vacuous: an entry can be committed (by a leader its own quorum, if quorums may be one node).
sat trace { }
sat trace {
  StartElection
  BecomeLeader
  ClientRequest
  Commit
  assert (∃ t n, committed t n)
}
sat trace {
  StartElection
  BecomeLeader
  ClientRequest
  Commit
  ChangeMembers
  Commit
  assert (∃ t n, committed t n ∧ cfgAt t n ≠ c0)
}

end Members
