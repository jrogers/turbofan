module

public import Veil

/-!
Elections in `Raft.tla`, abstracted for proof (#46): what one leader a term rests on, in relations
over uninterpreted types, which Veil's SMT automation takes (`Raft.lean`'s lists and sets it
doesn't).

Each action allows at least what its counterparts in `Raft.tla` do, so a property proved here holds
there, given what each counterpart's guard implies (said at each action; to be checked against
`Raft.lean` on small instances):
* Terms are any totally ordered type: a new term is any greater one, not the next.
* A quorum is any set of servers that intersects every other. `Won` asks for a majority of the
  voters at least (one more per voter in doubt, capped at all of them), and a majority is such a
  set while members don't change, which this model doesn't yet: every server is a voter.
* A vote is granted to anyone, in any term not below the voter's own, at most once a term: the
  log's up-to-dateness and a voter's knowing members only hold votes back. `voted` is that once,
  over all terms: `Raft.tla` keeps it as `votedFor` in the current term, and terms only rise.
* A crash, torn or not, keeps the term and the vote, so it isn't here; nor is the doubt rule,
  which only asks for more votes: it matters to leader completeness, with logs.
-/

veil module Elections

-- Lean's kernel checks each proof cvc5 finds, rather than trusting it.
set_option veil.smt.trust false

type server
type term
type quorum
instantiate tot : TotalOrder term

immutable relation member (S : server) (Q : quorum)

-- currentTerm
function currentTerm (S : server) : term
-- votedFor, over every term: `S` voted for `C` in `T`.
relation voted (S : server) (T : term) (C : server)
-- A granted Vote message, from `S` to `C` in `T`; a candidate's own vote among them.
relation voteMsg (S : server) (C : server) (T : term)
-- elected: <<T, L>>
relation elected (L : server) (T : term)

#gen_state

assumption [quorum_intersection] ∀ (Q1 Q2 : quorum), ∃ S, member S Q1 ∧ member S Q2

-- Init: every term the same, nothing voted or sent.
after_init {
  let t0 ← pick term
  currentTerm S := t0
  voted S T C := false
  voteMsg S C T := false
  elected L T := false
}

-- StartElection(i): a later term, its own vote in it.
action StartElection (i : server) (t : term) {
  require tot.le (currentTerm i) t ∧ t ≠ currentTerm i
  require ∀ C, voted i t C → C = i
  currentTerm i := t
  voted i t i := true
  voteMsg i i t := true
}

-- Any handler that meets a later term in a message (`StepDownTo`, or `HandleRequestVote`'s
-- `newer`): it takes it on.
action TakeTerm (i : server) (t : term) {
  require tot.le (currentTerm i) t
  currentTerm i := t
}

-- HandleRequestVote(i, m, rest), when it grants: in the message's term, its own then; once.
action GrantVote (i : server) (c : server) (t : term) {
  require tot.le (currentTerm i) t
  require ∀ C, voted i t C → C = c
  currentTerm i := t
  voted i t c := true
  voteMsg i c t := true
}

-- BecomeLeader(i), after HandleVote has counted votes of its term: `Won` implies a quorum's.
action BecomeLeader (i : server) (q : quorum) {
  require ∀ S, member S q → voteMsg S i (currentTerm i)
  elected i (currentTerm i) := true
}

-- ElectionSafety == \A a, b \in elected : a[1] = b[1] => a[2] = b[2]
safety [ElectionSafety] elected L1 T ∧ elected L2 T → L1 = L2

invariant [vote_once] voted S T C1 ∧ voted S T C2 → C1 = C2
invariant [msg_voted] voteMsg S C T → voted S T C
invariant [elected_by_quorum] elected L T → ∃ Q, ∀ S, member S Q → voteMsg S L T

#gen_spec

#check_invariants

-- Not vacuous: the assumptions can hold, and a leader can be elected.
sat trace { }
sat trace {
  any 3 actions
  assert (∃ l t, elected l t)
}

end Elections
