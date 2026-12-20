module

public import Veil

/-!
`Logs.lean` with each node's commit index (#51): what a node takes as committed was
(`CommitsAreCommitted`), and no node truncates what it knows committed (`NoCommittedTruncated`,
asserted in `Accept`), through torn crashes, for any number of servers.

Logs are kept as in `Logs.lean`: a node's is the first `len` entries of the log its source term's
leader has had (`entry (src S)`). Elections are left out: what `Logs.lean` proves of them is
taken here as given, as guards. `BecomeLeader` is in a term no one has been elected in (election
safety), with a log holding every entry committed before (leader completeness); `Commit` commits
only what every later leader already has (leader completeness, after it). Both hold in every
state `Logs.lean` reaches, so each action still allows at least what its counterpart in
`Raft.tla` does; votes, doubt and the quorum a commit needs are what those proofs use, and need
not be here.

The commit index, as `Raft.tla` keeps it:
* `Commit` is `AdvanceCommit`: the leader's goes to the entry committed.
* `Accept` is `HandleAppendEntries`' `Accept`: to the leader's commit index when it sent the
  append, within the entries accepted (`min(m.commit, matched)`), if that's past its own. A leader's
  commit index while it leads is one it had when elected, or one it committed since (`sentCmt`).
* `Crash` and `TornCrash` restart it at 0, there being no snapshots here (`MaxSnapshots = 0`).
-/

veil module Commits

set_option veil.smt.trust false

type server
type term
type index
instantiate tot : TotalOrder term
instantiate itot : TotalOrder index

-- Term 0, and index 0: before any entry.
immutable individual zeroT : term
immutable individual zeroI : index

function currentTerm (S : server) : term
relation elected (L : server) (T : term)
relation isLeader (S : server)

-- The log of the leader of `T`, as it has grown: index `I` holds an entry of term `E`.
relation entry (T : term) (I : index) (E : term)
function leaderLen (T : term) : index
-- A node's log: the first `len` entries of `entry (src S)`.
function src (S : server) : term
function len (S : server) : index
-- The leader of `T` committed its log up to `I`.
relation committed (T : term) (I : index)
-- A node's commit index; and the leader of `T`'s reached `I` while it led.
function commitIdx (S : server) : index
relation sentCmt (T : term) (I : index)

#gen_state

assumption [zeroT_least] ∀ (T : term), tot.le zeroT T
assumption [zeroI_least] ∀ (I : index), itot.le zeroI I

after_init {
  currentTerm S := zeroT
  elected L T := false
  isLeader S := false
  entry T I E := false
  leaderLen T := zeroI
  src S := zeroT
  len S := zeroI
  committed T I := false
  commitIdx S := zeroI
  sentCmt T I := false
}

-- StartElection, or a later term met in a message (`StepDownTo`).
action TakeTerm (i : server) (t : term) {
  require tot.le (currentTerm i) t ∧ t ≠ currentTerm i
  currentTerm i := t
  isLeader i := false
}

-- Check-quorum, or any other reason to stop leading.
action StepDown (i : server) {
  isLeader i := false
}

-- Crash(i): the log kept; the commit index from 0.
action Crash (i : server) {
  isLeader i := false
  commitIdx i := zeroI
}

-- TornCrash(i): the log cut to `k`; the commit index from 0.
action TornCrash (i : server) (k : index) {
  require itot.le k (len i) ∧ k ≠ len i
  len i := k
  isLeader i := false
  commitIdx i := zeroI
}

-- BecomeLeader(i): the first leader of its term (election safety), holding every entry committed
-- in an earlier term (leader completeness). Its log becomes the log of its term's leader, and its
-- commit index, kept, the first it sends.
action BecomeLeader (i : server) {
  require ¬ isLeader i
  let t := currentTerm i
  require t ≠ zeroT
  require ∀ L, ¬ elected L t
  require ∀ T N J E, committed T N ∧ tot.le T t ∧ T ≠ t ∧ itot.le J N ∧ entry T J E →
    itot.le J (len i) ∧ entry (src i) J E
  elected i t := true
  isLeader i := true
  entry t I E := decide $ itot.le I (len i) ∧ entry (src i) I E
  leaderLen t := len i
  src i := t
  sentCmt t I := decide $ I ≠ zeroI ∧ itot.le I (commitIdx i)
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
}

-- HandleAppendEntries(i, m, rest) when it accepts, from the leader of `t`, up to `m`, with the
-- leader's commit index cut to `m` (`c`, 0 for none). A log replaced holds what it knew committed
-- (`NoCommittedTruncated`).
action Accept (i : server) (t : term) (m : index) (c : index) {
  require ∃ L, elected L t
  require tot.le (currentTerm i) t
  require m ≠ zeroI ∧ itot.le m (leaderLen t)
  require c = zeroI ∨ (sentCmt t c ∧ itot.le c m)
  let e :| entry t m e
  assert (itot.le m (len i) ∧ entry (src i) m e) ∨ commitIdx i = zeroI ∨
    (itot.le (commitIdx i) m ∧ ∀ E, entry (src i) (commitIdx i) E → entry t (commitIdx i) E)
  if ¬ (itot.le m (len i) ∧ entry (src i) m e) then
    src i := t
    len i := m
  currentTerm i := t
  isLeader i := false
  if itot.le (commitIdx i) c then
    commitIdx i := c
}

-- AdvanceCommit(i): an entry of its term, which every later leader has (leader completeness).
action Commit (i : server) (n : index) {
  require isLeader i
  let t := currentTerm i
  require entry t n t
  require ∀ L T2 J E, elected L T2 ∧ tot.le t T2 ∧ t ≠ T2 ∧ itot.le J n ∧ entry t J E → entry T2 J E
  committed t n := true
  sentCmt t I := decide $ sentCmt t I ∨ (I ≠ zeroI ∧ itot.le I n)
  if itot.le (commitIdx i) n then
    commitIdx i := n
}

-- CommitsAreCommitted: every entry of a node's log to its commit index is a committed one.
safety [CommitsAreCommitted]
  itot.le I (commitIdx S) ∧ I ≠ zeroI ∧ entry (src S) I E →
  itot.le I (len S) ∧ ∃ T M, committed T M ∧ itot.le I M ∧ entry T I E

-- Leaders.
invariant [ElectionSafety] elected L1 T ∧ elected L2 T → L1 = L2
invariant [leader_log] isLeader S →
  elected S (currentTerm S) ∧ src S = currentTerm S ∧ len S = leaderLen (currentTerm S)
invariant [elected_term] elected L T → tot.le T (currentTerm L) ∧ T ≠ zeroT

-- Leaders' logs.
invariant [entry_elected] entry T I E → ∃ L, elected L T
invariant [entry_index] entry T I E → I ≠ zeroI ∧ itot.le I (leaderLen T)
invariant [entry_term] entry T I E → tot.le E T ∧ E ≠ zeroT
invariant [entry_fun] entry T I E1 ∧ entry T I E2 → E1 = E2
invariant [entry_origin] entry T I E → entry E I E
invariant [entry_matching] entry T I E ∧ itot.le J I → (entry T J X ↔ entry E J X)
-- No holes: an entry below one, and at the end.
invariant [entry_full] entry T I E ∧ itot.le J I ∧ J ≠ zeroI → ∃ X, entry T J X
invariant [entry_last] leaderLen T ≠ zeroI → ∃ X, entry T (leaderLen T) X

-- Nodes' logs.
invariant [log_last] len S ≠ zeroI → ∃ X, entry (src S) (len S) X
invariant [log_src] tot.le (src S) (currentTerm S)

-- Commits: leader completeness, as `Logs.lean` proves it; and what commit indices rest on.
invariant [committed_entry] committed T N → entry T N T
invariant [LeaderCompleteness]
  committed T N ∧ elected L T2 ∧ tot.le T T2 ∧ T ≠ T2 ∧ itot.le J N ∧ entry T J E → entry T2 J E
invariant [sent_cmt] sentCmt T I →
  I ≠ zeroI ∧ itot.le I (leaderLen T) ∧
  ∃ T0 M E, committed T0 M ∧ itot.le I M ∧ tot.le T0 T ∧ entry T0 I E ∧ entry T I E
-- A node's log agrees, at its commit index, with an entry committed in a term it has seen.
invariant [commit_held] commitIdx S ≠ zeroI →
  itot.le (commitIdx S) (len S) ∧
  ∃ T M E, committed T M ∧ itot.le (commitIdx S) M ∧ tot.le T (currentTerm S) ∧
    entry T (commitIdx S) E ∧ entry (src S) (commitIdx S) E

#gen_spec

#check_invariants

-- Not vacuous: a follower can take an entry as committed, and then lead a later term.
sat trace { }
sat trace {
  TakeTerm
  BecomeLeader
  ClientRequest
  Commit
  TakeTerm
  Accept
  TakeTerm
  BecomeLeader
  assert (∃ s t1 t2 n, committed t1 n ∧ elected s t2 ∧ ¬ elected s t1 ∧ commitIdx s ≠ zeroI)
}

end Commits
