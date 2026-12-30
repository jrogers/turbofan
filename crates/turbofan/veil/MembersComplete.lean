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
-- `C1` is one whose own change the log has the commit before: else a deposed leader, changing its
-- members, could have as witness one several changes on from its own.
invariant [miss_near] (∃ L, elected L T) ∧ itot.le K (leaderLen T) ∧ committed T0 N ∧
    itot.le J N ∧ entry T0 J E ∧ ¬ (itot.le J K ∧ entry T J E) →
  ∃ T1 N1 C1, cmtIn T1 N1 C1 ∧ tot.le T1 T0 ∧ ¬ (itot.le N1 K ∧ entry T N1 T1) ∧
    (C1 = cfgAt T K ∨ adj C1 (cfgAt T K) ∨ adj (cfgAt T K) C1) ∧
    (born C1 → itot.le (wN C1) K ∧ entry T (wN C1) (bT C1))

#gen_spec

-- `#check_invariants` (not run in the build) proves every check but those below, which cvc5 leaves
-- unknown within the timeout: `miss_near` where the entries, commits or leaders change, and
-- `BecomeLeader`'s assert. All but the first are proved in Lean alone.
-- A client's entry is past the end of its leader's log, which every commit is within. cvc5 proves
-- it from these invariants, but not, in time, with all of them in hand.
prove_veil_invariant_goal ClientRequest miss_near using wp by
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, h_leader_log, -, h_entry_index, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_committed_in, -, -, -, -, -, -, -, -, h_cmt_cfg, -, -, -, -, -, -, -, -, -, -, -, -, h_miss_near⟩
  veil_intro_ho
  veil_fol !
  veil_smt

-- At `ChangeMembers`, only the leader's log, up to its new entry, needs a new witness. Before
-- the entry it had one, `C1`'s, of a later term, as this leader has each commit up to its own
-- (`LeaderCompleteness`). That later leader has this one's commit `n`, under the configuration
-- `c` changes; `C1` is that one, as otherwise `C1`'s change came after `n`, yet by a leader this
-- log has a commit of, so by this one, which has made none since.
prove_veil_invariant_goal ChangeMembers miss_near using wp by
  rcases hinv with ⟨h_LeaderCompleteness, -, -, -, -, -, -, -, -, -, -, h_leader_log, h_entry_elected, h_entry_index, h_entry_term, -, h_entry_sorted, -, -, -, -, -, -, -, -, -, -, -, -, -, h_committed_in, h_cmt_acked, -, h_cfg_matching, h_cfg_born, h_born_at, -, h_cfg_c0, h_cfg_from, h_cmt_cfg, -, -, -, -, -, -, -, -, -, -, -, -, h_miss_near⟩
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
  rcases hinv with ⟨h_LeaderCompleteness, -, -, -, -, -, -, -, -, -, -, h_leader_log, h_entry_elected, h_entry_index, h_entry_term, -, h_entry_sorted, -, h_entry_origin, h_entry_matching, -, -, -, -, -, -, -, -, -, h_acked_prefix, -, h_cmt_acked, h_cfg_zero, h_cfg_matching, h_cfg_born, h_born_at, h_born_between, h_cfg_c0, h_cfg_from, -, -, -, -, -, h_leader_had, -, -, -, -, -, -, -, h_miss_near⟩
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
  rcases hinv with ⟨-, -, -, -, -, -, -, -, -, -, -, -, h_entry_elected, h_entry_index, -, -, -, -, -, -, h_log_last, -, -, -, -, -, -, -, -, -, h_committed_in, h_cmt_acked, h_cfg_zero, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, -, h_miss_near⟩
  intro hcand hq hvotes hcomp hnone _ _ _ T K T0 N J E x hx hK hcom hJN hE hmiss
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

-- `BecomeLeader`'s assert. A leader already of the term has each entry committed before
-- (`LeaderCompleteness`), so its request had. The candidate: say its log misses one. Then it
-- misses one committed near its own configuration (`miss_near`), so one of its voters acked that
-- entry, and voted for a log without it, so it's dead (`vote_had`), as no committed entry is.
prove_veil_invariant_goal BecomeLeader doesNotThrow using wp by
  rcases hinv with ⟨h_LeaderCompleteness, -, -, -, -, -, -, -, -, h_cand_req, -, -, h_entry_elected, h_entry_index, h_entry_term, -, h_entry_sorted, -, -, -, h_log_last, -, -, -, -, -, -, -, -, h_acked_prefix, -, h_cmt_acked, h_cfg_zero, -, h_cfg_born, h_born_at, h_born_between, h_cfg_c0, h_cfg_from, h_cmt_cfg, h_has_commit, -, h_vote_had, -, -, -, -, -, h_leader_req, h_leader_own, -, -, h_miss_near⟩
  intro hcand hq hvotes hbad
  exfalso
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
  rcases hbad with ⟨T0, N, hcom, hle, hne, J, hJN, E, hE, hmiss⟩ |
    ⟨L, hel, T0, N, hcom, hle, hne, J, hJN, E, hE, hmiss⟩
  case inr =>
    have h1 := h_LeaderCompleteness T0 N L _ J E hcom hel hle hne hJN hE
    by_cases h2 : TotalOrder.le J (st.reqLen L (st.currentTerm i))
    · rw [(h_leader_req L _ J E hel h2).1, hmiss h2] at h1; cases h1
    · have h3 := (h_entry_term _ _ _ hE).1
      rw [h_leader_own L _ J E hel h1 h2] at h3
      exact hne (TotalOrder.le_antisymm _ _ hle h3)
  obtain ⟨-, hsrc, hlen, -⟩ := h_cand_req i hcand
  rw [← hsrc, ← hlen] at hmiss
  have wit : ∃ T1 N1 C1, st.cmtIn T1 N1 C1 = true ∧ TotalOrder.le T1 T0 ∧
      (TotalOrder.le N1 (st.len i) → st.entry (st.src i) N1 T1 = false) ∧
      (C1 = st.cfgAt (st.src i) (st.len i) ∨ th.adj C1 (st.cfgAt (st.src i) (st.len i)) = true ∨
        th.adj (st.cfgAt (st.src i) (st.len i)) C1 = true) := by
    by_cases h0 : st.len i = th.zeroI
    · have hpos : ∀ T1 I X, st.entry T1 I X = true → ¬ TotalOrder.le I th.zeroI := fun T1 I X h h' =>
        (h_entry_index _ _ _ h).1 (TotalOrder.le_antisymm _ _ h' (has.2.2.2 I))
      obtain ⟨L, hL⟩ := h_entry_elected _ _ _ hE
      obtain ⟨T1, N1, C1, a, b, -, hnear, -⟩ := h_miss_near T0 th.zeroI T0 N J E L hL (has.2.2.2 _)
        hcom hJN hE fun h => absurd h (hpos _ _ _ hE)
      rw [(h_cfg_zero T0).1] at hnear
      rw [h0, (h_cfg_zero (st.src i)).1]
      exact ⟨T1, N1, C1, a, b, fun h => absurd h (hpos _ _ _ (h_cmt_acked _ _ _ a).2.1), hnear⟩
    · have hl := h_log_last i h0
      obtain ⟨L, hL⟩ := h_entry_elected _ _ _ hl
      obtain ⟨T1, N1, C1, a, b, m, hnear, -⟩ :=
        h_miss_near (st.src i) _ T0 N J E L hL (h_entry_index _ _ _ hl).2 hcom hJN hE hmiss
      exact ⟨T1, N1, C1, a, b, m, hnear⟩
  obtain ⟨T1, N1, C1, a, b, m, hnear⟩ := wit
  obtain ⟨-, hent, Q1, hQ1, hack⟩ := h_cmt_acked _ _ _ a
  obtain ⟨S, h1, h2⟩ := has.1 Q1 q _ _ hQ1 hq hnear
  have hlt := TotalOrder.le_trans _ _ _ b hle
  rcases h_vote_had S i _ T1 N1 (hvotes S h2) (hack S h1) hent hlt
    (fun h => hne (TotalOrder.le_antisymm _ _ hle (h ▸ b))) with h | h
  · rw [← hsrc, ← hlen] at h
    rw [m h.1] at h; cases h.2
  · exact live T1 N1 C1 a h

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
