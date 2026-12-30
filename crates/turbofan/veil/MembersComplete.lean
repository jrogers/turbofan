module

public import Veil

/-!
`Members.lean`'s model, for its other half: leader completeness through single-server changes of
members. Every invariant `Members.lean` proves, and `MembersElect.lean`'s it uses, is assumed
here (`trusted`); `Members.lean` assumes this one's. Each uses the other's only of the state before
a step, so together they hold by induction on steps. `BecomeLeader` asserts the completeness
`MembersElect.lean` takes as given.
-/

veil module MembersComplete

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
  -- What `MembersElect.lean` takes as given: it, and any leader of its term, holds every entry
  -- committed earlier.
  assert ∀ L T0 N J E, (L = i ∨ elected L t) ∧ committed T0 N ∧ tot.le T0 t ∧ T0 ≠ t ∧
    itot.le J N ∧ entry T0 J E → reqHas L t J E
  -- Election safety, as `MembersElect.lean` proves it (of the state after this step).
  require ∀ L, ¬ elected L t
  -- `Members.lean`'s lemmas, which it asserts here. It proves them from completeness for this log,
  -- so they come after the assert above, which must not use them.
  -- An earlier leader not yet fenced has the configuration this log has, or this log's is the one
  -- before it and no voter acked the change, or one a change apart and that leader committed
  -- nothing and no voter acked an entry of its term.
  require ∀ T, (∃ L, elected L T) ∧ tot.le T t ∧ T ≠ t ∧ ¬ fenced T →
    cfgAt (src i) (len i) = cfgAt T (leaderLen T) ∨
    (born (cfgAt T (leaderLen T)) ∧ cfgAt (src i) (len i) = par (cfgAt T (leaderLen T)) ∧
      ∀ S, member S q → ¬ acked S T (bI (cfgAt T (leaderLen T)))) ∨
    (¬ hasCommit T ∧
      (adj (cfgAt (src i) (len i)) (cfgAt T (leaderLen T)) ∨
        adj (cfgAt T (leaderLen T)) (cfgAt (src i) (len i))) ∧
      ∀ S N, member S q ∧ entry T N T → ¬ acked S T N)
  -- And each entry of an earlier leader's own term this log lacks is dead.
  require ∀ T I, (∃ L, elected L T) ∧ tot.le T t ∧ T ≠ t ∧ entry T I T ∧
      ¬ (itot.le I (len i) ∧ entry (src i) I T) → dead T I
  -- And a leader of a later term fences this one from the start: each quorum of this log's
  -- configuration has a node past it.
  require (∃ L T2, elected L T2 ∧ tot.le t T2 ∧ t ≠ T2) →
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
  -- `Members.lean`'s lemmas, which it asserts here: having committed in this configuration, the
  -- leader is fenced, and its entries dead, only by a quorum of it.
  require fenced t →
    ∃ Q, qcfg Q (cfgAt t (len i)) ∧ ∀ S, member S Q → ¬ tot.le (currentTerm S) t
  require ∀ I, entry t I t ∧ dead t I →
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
safety [LeaderCompleteness]
  committed T N ∧ elected L T2 ∧ tot.le T T2 ∧ T ≠ T2 ∧ itot.le J N ∧ entry T J E → entry T2 J E

-- Elections.
trusted invariant [ElectionSafety] elected L1 T ∧ elected L2 T → L1 = L2
trusted invariant [vote_once] voted S T C1 ∧ voted S T C2 → C1 = C2
trusted invariant [msg_voted] voteMsg S C T → voted S T C
trusted invariant [msg_requested] voteMsg S C T → voteMsg C C T
trusted invariant [msg_term] voteMsg S C T → tot.le T (currentTerm S)
trusted invariant [elected_by_quorum] elected L T →
  ∃ Q, qcfg Q (cfgAt (reqSrc L T) (reqLen L T)) ∧ ∀ S, member S Q → voteMsg S L T
trusted invariant [elected_stood] elected L T → voteMsg L L T
trusted invariant [term_past_zero] voteMsg S C T → T ≠ zeroT

-- Roles.
trusted invariant [cand_req] isCand S →
  voteMsg S S (currentTerm S) ∧ src S = reqSrc S (currentTerm S) ∧
  len S = reqLen S (currentTerm S) ∧ lastTerm S = reqLast S (currentTerm S)
trusted invariant [cand_not_elected] isCand S → ¬ elected S (currentTerm S)
trusted invariant [leader_log] isLeader S →
  elected S (currentTerm S) ∧ src S = currentTerm S ∧ len S = leaderLen (currentTerm S)

-- Leaders' logs.
trusted invariant [entry_elected] entry T I E → ∃ L, elected L T
trusted invariant [entry_index] entry T I E → I ≠ zeroI ∧ itot.le I (leaderLen T)
trusted invariant [entry_term] entry T I E → tot.le E T ∧ E ≠ zeroT
trusted invariant [entry_fun] entry T I E1 ∧ entry T I E2 → E1 = E2
trusted invariant [entry_sorted] entry T I E1 ∧ entry T J E2 ∧ itot.le I J → tot.le E1 E2
trusted invariant [entry_full] elected L T ∧ I ≠ zeroI ∧ itot.le I (leaderLen T) → ∃ E, entry T I E
trusted invariant [entry_origin] entry T I E → entry E I E
trusted invariant [entry_matching] entry T I E ∧ itot.le J I → (entry T J X ↔ entry E J X)

-- Nodes' logs, and candidates' as they stood.
trusted invariant [log_last] len S ≠ zeroI → entry (src S) (len S) (lastTerm S)
trusted invariant [log_empty] len S = zeroI → lastTerm S = zeroT
trusted invariant [log_src] tot.le (src S) (currentTerm S)
trusted invariant [req_last] voteMsg C C T ∧ reqLen C T ≠ zeroI → entry (reqSrc C T) (reqLen C T) (reqLast C T)
trusted invariant [req_empty] voteMsg C C T ∧ reqLen C T = zeroI → reqLast C T = zeroT
trusted invariant [req_before] voteMsg C C T → tot.le (reqLast C T) T ∧ reqLast C T ≠ T

-- Acks and commits.
trusted invariant [acked_index] acked S T I → I ≠ zeroI ∧ itot.le I (leaderLen T) ∧ tot.le T (currentTerm S)
trusted invariant [acked_elected] acked S T I → ∃ L, elected L T
trusted invariant [leader_acked] isLeader S ∧ I ≠ zeroI ∧ itot.le I (len S) → acked S (currentTerm S) I
trusted invariant [acked_prefix] acked S T N ∧ I ≠ zeroI ∧ itot.le I N → acked S T I
trusted invariant [committed_in] committed T N → ∃ C, cmtIn T N C
trusted invariant [cmt_acked] cmtIn T N C →
  committed T N ∧ entry T N T ∧ ∃ Q, qcfg Q C ∧ ∀ S, member S Q → acked S T N

-- Configurations.
trusted invariant [cfg_zero] cfgAt T zeroI = c0 ∧ ¬ born c0
trusted invariant [cfg_matching] entry T I E ∧ itot.le J I → cfgAt T J = cfgAt E J
trusted invariant [cfg_born] cfgAt T I ≠ c0 → born (cfgAt T I)
trusted invariant [born_at] born C →
  cfgAt (bT C) (bI C) = C ∧ entry (bT C) (bI C) (bT C) ∧ adj (par C) C ∧
  cmtIn (bT C) (wN C) (par C) ∧ cfgAt (bT C) (wN C) = par C ∧
  itot.le (wN C) (bI C) ∧ wN C ≠ bI C
trusted invariant [born_between] born C ∧ itot.le (wN C) J ∧ itot.le J (bI C) ∧ J ≠ bI C →
  cfgAt (bT C) J = par C
trusted invariant [cfg_c0] (∃ L, elected L T) ∧ itot.le I (leaderLen T) ∧ cfgAt T I = c0 ∧
  itot.le J I → cfgAt T J = c0
-- In a leader's log, a configuration from its `Members` entry on.
trusted invariant [cfg_from] (∃ L, elected L T) ∧ itot.le I (leaderLen T) ∧ cfgAt T I ≠ c0 →
  itot.le (bI (cfgAt T I)) I ∧ entry T (bI (cfgAt T I)) (bT (cfgAt T I)) ∧
  ∀ J, itot.le (bI (cfgAt T I)) J ∧ itot.le J I → cfgAt T J = cfgAt T I

-- Why: an entry acked in its term is still held, unless it can never be committed; so is it in
-- the log of a candidate that node then voted for, and in the log of each later leader.
invariant [cmt_cfg] cmtIn T N C →
  itot.le N (cmtLen T N C) ∧ itot.le (cmtLen T N C) (leaderLen T) ∧ cfgAt T (cmtLen T N C) = C
invariant [has_commit] (committed T N → hasCommit T) ∧ (hasCommit T → committed T (cmtAt T))
trusted invariant [acked_held] acked S T I ∧ entry T I T → holds S I T ∨ dead T I
trusted invariant [vote_had] voteMsg S C T2 ∧ acked S T I ∧ entry T I T ∧ tot.le T T2 ∧ T ≠ T2 →
  reqHas C T2 I T ∨ dead T I
trusted invariant [stale_fenced] elected L T ∧ elected L2 T2 ∧ tot.le T T2 ∧ T ≠ T2 → fenced T
trusted invariant [leader_had] elected L T2 ∧ tot.le T T2 ∧ T ≠ T2 ∧ entry T I T → entry T2 I T ∨ dead T I

-- The first leader after a term (ghost).
trusted invariant [next_elected] hasNext T → elected (nextW T) (nextL T) ∧ tot.le T (nextL T) ∧ T ≠ nextL T
trusted invariant [next_least] elected L T2 ∧ tot.le T T2 ∧ T ≠ T2 → hasNext T ∧ tot.le (nextL T) T2

-- A leader's log is its request's up to the request's length, of its own term after.
trusted invariant [req_src] voteMsg C C T → tot.le (reqSrc C T) T ∧ reqSrc C T ≠ T
trusted invariant [leader_req] elected L T ∧ itot.le J (reqLen L T) →
  (entry T J E ↔ entry (reqSrc L T) J E) ∧ cfgAt T J = cfgAt (reqSrc L T) J
trusted invariant [leader_own] elected L T ∧ entry T J E ∧ ¬ itot.le J (reqLen L T) → E = T

-- The last leader before a term (ghost).
trusted invariant [prev_elected] hasPrev T → elected (prevW T) (prevL T) ∧ tot.le (prevL T) T ∧ prevL T ≠ T
trusted invariant [prev_greatest] elected L T0 ∧ tot.le T0 T ∧ T0 ≠ T → hasPrev T ∧ tot.le T0 (prevL T)

-- Why: a log missing a committed entry misses one committed (no later) under a configuration
-- near its own, so a quorum that elects it meets a quorum that acked that entry.
invariant [miss_near] (∃ L, elected L T) ∧ itot.le K (leaderLen T) ∧ committed T0 N ∧
    itot.le J N ∧ entry T0 J E ∧ ¬ (itot.le J K ∧ entry T J E) →
  ∃ T1 N1 C1, cmtIn T1 N1 C1 ∧ tot.le T1 T0 ∧ ¬ (itot.le N1 K ∧ entry T N1 T1) ∧
    (C1 = cfgAt T K ∨ adj C1 (cfgAt T K) ∨ adj (cfgAt T K) C1)

#gen_spec

-- Parked (#46): `LeaderCompleteness` and `cmt_cfg` hold, given `miss_near`; no counterexample,
-- but cvc5 leaves `miss_near` (at `BecomeLeader`, `ChangeMembers` and `Commit`) and the
-- `BecomeLeader` assert unknown within the timeout. `#check_invariants` runs them, in about 40
-- minutes, and leaves `miss_near` at `ClientRequest` unknown too, proved here.
-- A client's entry is past the end of its leader's log, which every commit is within. cvc5 proves
-- it from these invariants, but not, in time, with all of them in hand.
prove_veil_invariant_goal ClientRequest miss_near using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_committed_in, -, -, -, -, -, -, -, -, h_cmt_cfg, -, -, -, -, -, -, -, -, -, -, -, -, h_miss_near⟩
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

end MembersComplete
