module

public import Veil

/-!
Election safety through changes of members (#46), for any number of servers: half of the proof,
the other half (`Members.lean`) proving what this one takes as given.

The model is `Members.lean`'s, less what election safety doesn't need (acks, and the up-to-date
check, which only hold elections back). What it takes as given is in `BecomeLeader`'s guard, of
the state before it: every leader of the term, and the candidate, stood with a log holding every
entry committed in an earlier term (leader completeness, and its candidate's form). `Members.lean`
proves those as invariants, taking election safety as `BecomeLeader`'s guard there, of the state
after it. Neither uses the other's after a step but of one already established in it, so by
induction on steps both hold.

Why that's enough: two logs that both hold every entry committed in an earlier term have
configurations equal or a change apart, so their quorums intersect. A change needs a commit, in
its leader's term, of an entry with its parent configuration (`born_at`). So one log can't run
two changes past the other (the second's commit carries the first), and two sibling changes
can't both be in them: the later's commit would sit after the earlier's entry, in a log of terms
in order.
-/

veil module MembersElect

set_option veil.smt.trust false
set_option veil.smt.timeout 300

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
-- A node's log: the first `len` entries of `entry (src S)`.
function src (S : server) : term
function len (S : server) : index
-- A candidate's log when it stood in `T`.
function reqSrc (C : server) (T : term) : term
function reqLen (C : server) (T : term) : index
-- The leader of `T` committed its log up to `I`.
relation committed (T : term) (I : index)
-- The configuration after the first `I` entries of the leader of `T`'s log.
function cfgAt (T : term) (I : index) : config
-- The leader of `T` committed up to `I` with `C` its configuration.
relation cmtIn (T : term) (I : index) (C : config)
-- Each change's configuration: made by the leader of `bT C` at `bI C`, from `par C`, allowed by
-- its commit up to `wN C` (with `par C`).
relation born (C : config)
function par (C : config) : config
function bT (C : config) : term
function bI (C : config) : index
function wN (C : config) : index

#gen_state

assumption [quorum_intersection] ∀ (Q1 Q2 : quorum) (C1 C2 : config),
  qcfg Q1 C1 ∧ qcfg Q2 C2 ∧ (C1 = C2 ∨ adj C1 C2 ∨ adj C2 C1) → ∃ S, member S Q1 ∧ member S Q2
assumption [zeroT_least] ∀ (T : term), tot.le zeroT T
assumption [zeroI_least] ∀ (I : index), itot.le zeroI I

-- `C`'s log when it stood in `T` holds an entry of term `E` at `I`.
ghost relation reqHas (C : server) (T : term) (I : index) (E : term) :=
  itot.le I (reqLen C T) ∧ entry (reqSrc C T) I E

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
  reqSrc C T := zeroT
  reqLen C T := zeroI
  committed T I := false
  cfgAt T I := c0
  cmtIn T I C := false
  born C := false
  par C := c0
  bT C := zeroT
  bI C := zeroI
  wN C := zeroI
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

-- HandleRequestVote(i, m, rest), when it grants (whether its log is up to date or not).
action GrantVote (i : server) (c : server) (t : term) {
  require voteMsg c c t
  require tot.le (currentTerm i) t
  require ∀ C, voted i t C → C = c
  if t ≠ currentTerm i then
    isCand i := false
    isLeader i := false
  currentTerm i := t
  voted i t c := true
  voteMsg i c t := true
}

-- BecomeLeader(i), with a quorum's votes; its log becomes the log of its term's leader. Given
-- (`Members.lean`): it, and any leader of its term, stood holding every entry committed earlier.
action BecomeLeader (i : server) (q : quorum) {
  require isCand i
  require qcfg q (cfgAt (src i) (len i))
  require ∀ S, member S q → voteMsg S i (currentTerm i)
  let t := currentTerm i
  require ∀ L T0 N J E, (L = i ∨ elected L t) ∧ committed T0 N ∧ tot.le T0 t ∧ T0 ≠ t ∧
    itot.le J N ∧ entry T0 J E → reqHas L t J E
  -- Election safety, proved once here, not again in each invariant's check.
  assert ∀ L, ¬ elected L t
  elected i t := true
  isCand i := false
  isLeader i := true
  entry t I E := decide $ itot.le I (len i) ∧ entry (src i) I E
  leaderLen t := len i
  cfgAt t I := cfgAt (src i) I
  src i := t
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
}

-- ChangeMembers(i): a `Members` entry, a change from what it has, in effect as appended, once
-- it has committed an entry of its term with the configuration it has.
action ChangeMembers (i : server) (j : index) (c : config) {
  require isLeader i
  require itot.le (len i) j ∧ len i ≠ j
  require ∀ K, itot.le (len i) K ∧ len i ≠ K → itot.le j K
  let t := currentTerm i
  require adj (cfgAt t (len i)) c
  -- Each change a configuration of its own (a version), so the one it has now is the last change's.
  require ∀ T I, cfgAt T I ≠ c
  let n :| cmtIn t n (cfgAt t (len i)) ∧ cfgAt t n = cfgAt t (len i)
  born c := true
  par c := cfgAt t (len i)
  bT c := t
  bI c := j
  wN c := n
  entry t j t := true
  cfgAt t j := c
  leaderLen t := j
  len i := j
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
  currentTerm i := t
  isCand i := false
  isLeader i := false
}

-- AdvanceCommit(i): an entry of its term (a quorum's acks are `Members.lean`'s to count).
action Commit (i : server) (n : index) {
  require isLeader i
  require entry (currentTerm i) n (currentTerm i)
  committed (currentTerm i) n := true
  cmtIn (currentTerm i) n (cfgAt (currentTerm i) (len i)) := true
}

invariant [ElectionSafety] elected L1 T ∧ elected L2 T → L1 = L2

-- Votes.
invariant [vote_once] voted S T C1 ∧ voted S T C2 → C1 = C2
invariant [msg_voted] voteMsg S C T → voted S T C
invariant [msg_requested] voteMsg S C T → voteMsg C C T
invariant [msg_term] voteMsg S C T → tot.le T (currentTerm S) ∧ T ≠ zeroT
invariant [elected_by_quorum] elected L T →
  ∃ Q, qcfg Q (cfgAt (reqSrc L T) (reqLen L T)) ∧ ∀ S, member S Q → voteMsg S L T
invariant [elected_stood] elected L T → voteMsg L L T

-- Roles.
invariant [cand_req] isCand S →
  voteMsg S S (currentTerm S) ∧ src S = reqSrc S (currentTerm S) ∧ len S = reqLen S (currentTerm S)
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

-- Nodes' logs, and candidates' as they stood: a leader's, before their term.
invariant [log_src] tot.le (src S) (currentTerm S) ∧
  (len S ≠ zeroI → itot.le (len S) (leaderLen (src S)) ∧ ∃ L, elected L (src S))
invariant [req_log] voteMsg C C T →
  tot.le (reqSrc C T) T ∧ reqSrc C T ≠ T ∧
  (reqLen C T ≠ zeroI → itot.le (reqLen C T) (leaderLen (reqSrc C T)) ∧ ∃ L, elected L (reqSrc C T))

-- Commits.
invariant [committed_entry] committed T N → entry T N T
invariant [cmt_committed] (cmtIn T N C → committed T N) ∧ (committed T N → ∃ C, cmtIn T N C)

-- Configurations.
invariant [cfg_zero] cfgAt T zeroI = c0 ∧ ¬ born c0
invariant [cfg_matching] entry T I E ∧ itot.le J I → cfgAt T J = cfgAt E J
invariant [cfg_born] cfgAt T I ≠ c0 → born (cfgAt T I)
invariant [born_at] born C →
  cfgAt (bT C) (bI C) = C ∧ entry (bT C) (bI C) (bT C) ∧ adj (par C) C ∧
  cmtIn (bT C) (wN C) (par C) ∧ cfgAt (bT C) (wN C) = par C ∧
  itot.le (wN C) (bI C) ∧ wN C ≠ bI C
-- Between a change's commit and its entry, its parent's configuration.
invariant [born_between] born C ∧ itot.le (wN C) J ∧ itot.le J (bI C) ∧ J ≠ bI C →
  cfgAt (bT C) J = par C
-- A log back to its start is in the initial configuration till its first change.
invariant [cfg_c0] (∃ L, elected L T) ∧ itot.le I (leaderLen T) ∧ cfgAt T I = c0 ∧ itot.le J I →
  cfgAt T J = c0
-- In a leader's log, a configuration from its `Members` entry on.
invariant [cfg_from] (∃ L, elected L T) ∧ itot.le I (leaderLen T) ∧ cfgAt T I ≠ c0 →
  itot.le (bI (cfgAt T I)) I ∧ entry T (bI (cfgAt T I)) (bT (cfgAt T I)) ∧
  ∀ J, itot.le (bI (cfgAt T I)) J ∧ itot.le J I → cfgAt T J = cfgAt T I

#gen_spec

#check_invariants

-- Not vacuous: a change can be committed, and a leader elected after it.
sat trace { }
sat trace {
  StartElection
  BecomeLeader
  ClientRequest
  Commit
  ChangeMembers
  Commit
  StartElection
  BecomeLeader
  assert (∃ t n l, committed t n ∧ cfgAt t n ≠ c0 ∧ elected l t ∧ ∃ t2 l2, elected l2 t2 ∧ t2 ≠ t)
}

end MembersElect
