module

public import Veil

/-!
`crates/turbofan/tla/Raft.tla`, Turbofan's Raft rules, translated to Veil (#46): the same state,
actions and invariants, for Veil's model checker to compare with TLC's, before any proof.

Each TLA+ definition is quoted above its translation. Encoding choices:
* A log is a `List`: its entry `k` in the source is its element `k - 1`.
* A configuration `[voters |-> ..., learners |-> ...]` is a `Cfg`, an entry `[term, isConfig,
  config]` an `Entry`, a committed entry `[index, term, at]` a `Committed` (`at` is a Lean keyword:
  its field is `atTerm`).
* The four kinds of message are one structure with every field, as Veil's own Raft example has
  them: a kind leaves the fields it lacks at `0`, `false` and `[]`, so each source message stands
  for one value. `type`, `from` and `to` are `kind`, `src` and `dst`.
* `Server` and `Initial` are sets of a type `server`, `Server` all of it; `votedFor[i] = Nil` is
  `votedFor i = none`; `elected`'s pairs `<<term, leader>>` are `(term, leader)`.
* `Max` and `Min` of a set of indices are computed over the list of them, where the source's
  guards keep it nonempty.
* A quantifier over `1..N` is one over `k < N`, for `n = k + 1`.
* Reads (#48) and snapshots (#50) aren't translated: the models compared have none (`Reads <-
  NoReads`, `MaxSnapshots = 0`), where they add no state.
-/

veil module Raft

-- NoMembers == [voters |-> {}, learners |-> {}]  (and every configuration)
@[veil_decl]
structure Cfg (κ : Type) where
  voters : κ
  learners : κ

-- A log entry: [term |-> ..., isConfig |-> ..., config |-> ...].
@[veil_decl]
structure Entry (κ : Type) where
  term : Nat
  isConfig : Bool
  config : Cfg κ

-- An element of `committed`: [index |-> ..., term |-> ..., at |-> ...].
@[veil_decl]
structure Committed where
  index : Nat
  term : Nat
  atTerm : Nat

-- The values of a message's `type`.
@[veil_decl]
inductive MsgType where
  | RequestVote
  | Vote
  | AppendEntries
  | AppendAck

-- A message, of each kind's fields:
-- * RequestVote: type, term, from, to, lastTerm, lastIndex.
-- * Vote: type, term, granted, doubt, from, to.
-- * AppendEntries: type, term, from, to, prevIndex, prevTerm, entries, commit.
-- * AppendAck: type, term, success, index, from, to.
@[veil_decl]
structure Msg (σ κ : Type) where
  kind : MsgType
  term : Nat
  src : σ
  dst : σ
  lastTerm : Nat := 0
  lastIndex : Nat := 0
  granted : Bool := false
  doubt : Bool := false
  prevIndex : Nat := 0
  prevTerm : Nat := 0
  entries : List (Entry κ) := []
  commit : Nat := 0
  success : Bool := false
  index : Nat := 0

-- CONSTANTS Server, Initial, MaxTerm, MaxLog, MaxCrashes, MaxTorn, MaxChanges, Nil
type server
type serverSet
instantiate sSet : TSet server serverSet
immutable individual Server : serverSet
immutable individual Initial : serverSet
immutable individual MaxTerm : Nat
immutable individual MaxLog : Nat
immutable individual MaxCrashes : Nat
immutable individual MaxTorn : Nat
immutable individual MaxChanges : Nat
-- MCRaft.tla: CONSTANT MaxMsgs
immutable individual MaxMsgs : Nat

enum Role = {Follower, Candidate, Leader}

type MsgSet
type ElectedSet
type CommittedSet
instantiate msgSet : TSet (Msg server serverSet) MsgSet
instantiate eSet : TSet (Nat × server) ElectedSet
instantiate cSet : TSet Committed CommittedSet

-- VARIABLES
function currentTerm : server → Nat
function votedFor : server → Option server
function role : server → Role
function log : server → List (Entry serverSet)
function commitIndex : server → Nat
-- a candidate's votes, from voters
function votes : server → serverSet
-- those of them in doubt
function doubted : server → serverSet
-- a leader's: how much of its log each node is known to have
function matchIndex : server → server → Nat
-- a leader's: where it sends each node its log from
function nextIndex : server → server → Nat
-- durable: the log lost a torn tail and isn't trusted since
function doubt : server → Bool
-- the term the node restarted in, in doubt
function doubtSince : server → Nat
individual msgs : MsgSet
-- History, for the invariants.
-- <<term, leader>>
individual elected : ElectedSet
-- [index, term, at]: an entry a leader committed in term `at`
individual committed : CommittedSet
individual truncatedCommitted : Bool
individual crashes : Nat
individual torn : Nat
individual changes : Nat

set_option veil.deferVCGeneration true

#gen_state

-- `Server` is every node.
assumption [server_complete] ∀ s : server, s ∈ Server
-- ASSUME Initial \subseteq Server /\ Initial # {}
assumption [initial_nonempty] ¬ sSet.isEmpty Initial

-- -----------------------------------------------------------------------------

-- Members(c) == c.voters \cup c.learners
theory ghost function Members (c : Cfg serverSet) : serverSet := sSet.union c.voters c.learners

-- Quorum(c) == Cardinality(c.voters) \div 2 + 1
theory ghost function Quorum (c : Cfg serverSet) : Nat := sSet.count c.voters / 2 + 1

-- NoMembers == [voters |-> {}, learners |-> {}]
theory ghost function NoMembers : Cfg serverSet := { voters := sSet.empty, learners := sSet.empty }

-- \* A node's members before any `Members` entry: a new cluster's, or none for one joining.
-- Base(i) == IF i \in Initial THEN [voters |-> Initial, learners |-> {}] ELSE NoMembers
theory ghost function Base (i : server) : Cfg serverSet :=
  if i ∈ Initial then { voters := Initial, learners := sSet.empty } else NoMembers

-- TermAt(l, n) == IF n = 0 THEN 0 ELSE l[n].term
-- (Read only at `n <= Len(l)`; past the end, 0.)
def TermAt {κ : Type} (l : List (Entry κ)) (n : Nat) : Nat :=
  if n = 0 then 0 else (l[n - 1]?.map (·.term)).getD 0

-- LastTerm(l) == TermAt(l, Len(l))
def LastTerm {κ : Type} (l : List (Entry κ)) : Nat := TermAt l l.length

-- ConfigIndices(l) == {k \in 1..Len(l) : l[k].isConfig}
-- ConfigIndex(l) == IF ConfigIndices(l) = {} THEN 0 ELSE Max(ConfigIndices(l))
def ConfigIndex {κ : Type} (l : List (Entry κ)) : Nat :=
  l.zipIdx.foldl (fun at_ e => if e.1.isConfig then e.2 + 1 else at_) 0

-- ConfigAt(i, l, n) ==
--     LET at == {k \in ConfigIndices(l) : k <= n}
--     IN IF at = {} THEN Base(i) ELSE l[Max(at)].config
theory ghost function ConfigAt (i : server) (l : List (Entry serverSet)) (n : Nat) : Cfg serverSet :=
  match ((l.take n).filter (·.isConfig)).getLast? with
  | some e => e.config
  | none => Base i

-- \* `Raft::members`: the latest `Members` entry's, in effect as it's appended.
-- Config(i) == ConfigAt(i, log[i], Len(log[i]))
ghost function Config (i : server) : Cfg serverSet := ConfigAt i (log i) (log i).length

-- \* `may_stand`: it knows members, and isn't a learner, unless a change it hasn't seen
-- \* committed made it one.
-- MayStand(i) ==
--     LET c == Config(i)
--         at == ConfigIndex(log[i])
--         demoted == at > commitIndex[i] /\ i \in ConfigAt(i, log[i], at - 1).voters
--     IN Members(c) # {} /\ (i \notin c.learners \/ demoted)
-- (`Config(i)` spelled out: Veil can't analyse a relation that reads it through a ghost function.)
ghost relation MayStand (i : server) :=
  let c := ConfigAt i (log i) (log i).length
  let at_ := ConfigIndex (log i)
  let demoted := at_ > commitIndex i ∧ i ∈ (ConfigAt i (log i) (at_ - 1)).voters
  ¬ sSet.isEmpty (Members c) ∧ (i ∉ c.learners ∨ demoted)

-- \* `won`: a majority, and one more for each voter in doubt; but from three voters, at most every
-- \* voter. Below three, one in doubt elects no one: the voter its torn tail added, or the one it
-- \* removed, may be the only other to hold what was committed.
-- Won(i) ==
--     LET c == Config(i)
--         need == Quorum(c) + Cardinality(doubted[i])
--         voters == Cardinality(c.voters)
--     IN Cardinality(votes[i]) >= IF voters >= 3 \/ doubted[i] = {} THEN Min({need, voters}) ELSE need
ghost relation Won (i : server) :=
  let c := ConfigAt i (log i) (log i).length
  let need := Quorum c + sSet.count (doubted i)
  let voters := sSet.count c.voters
  sSet.count (votes i) ≥ (if voters ≥ 3 ∨ sSet.isEmpty (doubted i) then min need voters else need)

-- \* One member added, as a voter or a learner; removed, leaving a voter; or its role changed.
-- NextConfigs(c) ==
--     LET others == Server \ Members(c)
--     IN {[voters |-> c.voters \cup {s}, learners |-> c.learners] : s \in others}
--        \cup {[voters |-> c.voters, learners |-> c.learners \cup {s}] : s \in others}
--        \cup {[voters |-> c.voters \ {s}, learners |-> c.learners \ {s}] :
--                 s \in {x \in Members(c) : c.voters \ {x} # {}}}
--        \cup {[voters |-> c.voters \ {s}, learners |-> c.learners \cup {s}] :
--                 s \in IF Cardinality(c.voters) > 1 THEN c.voters ELSE {}}
--        \cup {[voters |-> c.voters \cup {s}, learners |-> c.learners \ {s}] : s \in c.learners}
-- (A list of them: one that comes twice is the same choice.)
def NextConfigs {σ κ : Type} [TSet σ κ] (server : κ) (c : Cfg κ) : List (Cfg κ) :=
  let members := TSet.union c.voters c.learners
  let others := TSet.toList (TSet.diff server members)
  let voters := TSet.toList c.voters
  let learners := TSet.toList c.learners
  others.map (fun s => { voters := TSet.insert s c.voters, learners := c.learners })
  ++ others.map (fun s => { voters := c.voters, learners := TSet.insert s c.learners })
  ++ ((TSet.toList members).filter (fun x => ¬ TSet.isEmpty (TSet.remove x c.voters))).map
      (fun s => { voters := TSet.remove s c.voters, learners := TSet.remove s c.learners })
  ++ (if TSet.count c.voters > 1 then voters else []).map
      (fun s => { voters := TSet.remove s c.voters, learners := TSet.insert s c.learners })
  ++ learners.map (fun s => { voters := TSet.insert s c.voters, learners := TSet.remove s c.learners })

-- \* The first index of the run of entries of `n`'s term.
-- FirstOfTerm(l, n) == Min({k \in 1..n : \A x \in k..n : l[x].term = l[n].term})
-- (Read only at `1 <= n <= Len(l)`.)
def FirstOfTerm {κ : Type} (l : List (Entry κ)) (n : Nat) : Nat :=
  let t := TermAt l n
  n + 1 - (((l.take n).reverse.takeWhile (·.term = t)).length)

-- Send(m) == msgs' = msgs \cup {m}
procedure Send (m : Msg server serverSet) {
  msgs := msgSet.insert m msgs
}

-- \* A handler's reply, into `rest`: the messages but the one it handled, or all of them if that
-- \* one's left to be delivered again.
-- Reply(rest, m) == msgs' = rest \cup {m}
procedure Reply (rest : MsgSet) (m : Msg server serverSet) {
  msgs := msgSet.insert m rest
}

-- \* `become_follower`, in `term`.
-- StepDownTo(i, term) ==
--     /\ currentTerm' = [currentTerm EXCEPT ![i] = term]
--     /\ votedFor' = [votedFor EXCEPT ![i] = IF term > currentTerm[i] THEN Nil ELSE @]
--     /\ role' = [role EXCEPT ![i] = "Follower"]
--     /\ votes' = [votes EXCEPT ![i] = {}]
--     /\ doubted' = [doubted EXCEPT ![i] = {}]
-- (`votedFor` first: it reads the old `currentTerm`.)
procedure StepDownTo (i : server) (term : Nat) {
  if term > currentTerm i then
    votedFor i := none
  currentTerm i := term
  role i := Follower
  votes i := sSet.empty
  doubted i := sSet.empty
}

-- -----------------------------------------------------------------------------

-- Init ==
--     /\ currentTerm = [i \in Server |-> 0]
--     /\ votedFor = [i \in Server |-> Nil]
--     /\ role = [i \in Server |-> "Follower"]
--     /\ log = [i \in Server |-> << >>]
--     /\ commitIndex = [i \in Server |-> 0]
--     /\ votes = [i \in Server |-> {}]
--     /\ doubted = [i \in Server |-> {}]
--     /\ matchIndex = [i \in Server |-> [j \in Server |-> 0]]
--     /\ nextIndex = [i \in Server |-> [j \in Server |-> 1]]
--     /\ doubt = [i \in Server |-> FALSE]
--     /\ doubtSince = [i \in Server |-> 0]
--     /\ msgs = {}
--     /\ elected = {}
--     /\ committed = {}
--     /\ truncatedCommitted = FALSE
--     /\ crashes = 0
--     /\ torn = 0
--     /\ changes = 0
after_init {
  currentTerm I := 0
  votedFor I := none
  role I := Follower
  log I := []
  commitIndex I := 0
  votes I := sSet.empty
  doubted I := sSet.empty
  matchIndex I J := 0
  nextIndex I J := 1
  doubt I := false
  doubtSince I := 0
  msgs := msgSet.empty
  elected := eSet.empty
  committed := cSet.empty
  truncatedCommitted := false
  crashes := 0
  torn := 0
  changes := 0
}

-- \* `become_candidate`: its own vote counts if it's a voter, in doubt if it doubts.
-- StartElection(i) ==
--     /\ role[i] \in {"Follower", "Candidate"}
--     /\ MayStand(i)
--     /\ currentTerm[i] < MaxTerm
--     /\ LET t == currentTerm[i] + 1
--            own == IF i \in Config(i).voters THEN {i} ELSE {}
--        IN /\ currentTerm' = [currentTerm EXCEPT ![i] = t]
--           /\ votedFor' = [votedFor EXCEPT ![i] = i]
--           /\ role' = [role EXCEPT ![i] = "Candidate"]
--           /\ votes' = [votes EXCEPT ![i] = own]
--           /\ doubted' = [doubted EXCEPT ![i] = IF doubt[i] THEN own ELSE {}]
--           /\ msgs' = msgs \cup
--                 {[type |-> "RequestVote", term |-> t, from |-> i, to |-> j,
--                   lastTerm |-> LastTerm(log[i]), lastIndex |-> Len(log[i])] : j \in Server \ {i}}
--     /\ UNCHANGED <<...>>
action StartElection (i : server) {
  require role i = Follower ∨ role i = Candidate
  require MayStand i
  require currentTerm i < MaxTerm
  let t := currentTerm i + 1
  let own := if i ∈ (Config i).voters then sSet.insert i sSet.empty else sSet.empty
  let l := log i
  currentTerm i := t
  votedFor i := some i
  role i := Candidate
  votes i := own
  doubted i := if doubt i then own else sSet.empty
  msgs := (sSet.toList (sSet.remove i Server)).foldl (fun acc j =>
    msgSet.insert { kind := .RequestVote, term := t, src := i, dst := j,
                    lastTerm := LastTerm l, lastIndex := l.length } acc) msgs
}

-- \* `on_request_vote`: one that knows nothing doesn't vote; the vote says whether it doubts.
-- HandleRequestVote(i, m, rest) ==
--     /\ m.type = "RequestVote" /\ m.to = i
--     /\ LET newer == m.term > currentTerm[i]
--            term == IF newer THEN m.term ELSE currentTerm[i]
--            vote == IF newer THEN Nil ELSE votedFor[i]
--            knows == Members(Config(i)) # {} \/ Len(log[i]) > 0
--            upToDate == \/ m.lastTerm > LastTerm(log[i])
--                        \/ m.lastTerm = LastTerm(log[i]) /\ m.lastIndex >= Len(log[i])
--            grant == m.term = term /\ vote \in {Nil, m.from} /\ upToDate /\ knows
--        IN /\ currentTerm' = [currentTerm EXCEPT ![i] = term]
--           /\ votedFor' = [votedFor EXCEPT ![i] = IF grant THEN m.from ELSE vote]
--           /\ IF newer
--              THEN /\ role' = [role EXCEPT ![i] = "Follower"]
--                   /\ votes' = [votes EXCEPT ![i] = {}]
--                   /\ doubted' = [doubted EXCEPT ![i] = {}]
--              ELSE UNCHANGED <<role, votes, doubted>>
--           /\ Reply(rest, [type |-> "Vote", term |-> term, granted |-> grant, doubt |-> doubt[i],
--                           from |-> i, to |-> m.from])
--     /\ UNCHANGED <<...>>
-- Next's `\E m \in msgs : \E again \in BOOLEAN : LET rest == ... IN HandleRequestVote(m.to, m,
-- rest)`, as a choice of `m` and `again`; likewise for the other handlers.
action HandleRequestVote {
  let m : { m // m ∈ msgs } :| m.val.kind = .RequestVote
  let m := m.val
  let again ← pick Bool
  let rest := if again then msgs else msgSet.remove m msgs
  let i := m.dst
  let newer := decide (m.term > currentTerm i)
  let term := if newer then m.term else currentTerm i
  let vote := if newer then none else votedFor i
  let knows := decide (¬ sSet.isEmpty (Members (Config i)) ∨ (log i).length > 0)
  let upToDate := decide (m.lastTerm > LastTerm (log i)
    ∨ (m.lastTerm = LastTerm (log i) ∧ m.lastIndex ≥ (log i).length))
  let grant := decide (m.term = term ∧ (vote = none ∨ vote = some m.src) ∧ upToDate ∧ knows)
  let d := doubt i
  currentTerm i := term
  votedFor i := if grant then some m.src else vote
  if newer then
    role i := Follower
    votes i := sSet.empty
    doubted i := sSet.empty
  Reply rest { kind := .Vote, term := term, granted := grant, doubt := d, src := i, dst := m.src }
}

-- \* `on_vote`: a voter's vote, counted once, and as in doubt if it said so.
-- HandleVote(i, m, rest) ==
--     /\ m.type = "Vote" /\ m.to = i
--     /\ IF m.term > currentTerm[i] /\ ~m.granted
--        THEN StepDownTo(i, m.term)
--        ELSE /\ role[i] = "Candidate" /\ m.term = currentTerm[i] /\ m.granted
--             /\ m.from \in Config(i).voters /\ m.from \notin votes[i]
--             /\ votes' = [votes EXCEPT ![i] = @ \cup {m.from}]
--             /\ doubted' = [doubted EXCEPT ![i] = IF m.doubt THEN @ \cup {m.from} ELSE @]
--             /\ UNCHANGED <<currentTerm, votedFor, role>>
--     /\ msgs' = rest
--     /\ UNCHANGED <<...>>
action HandleVote {
  let m : { m // m ∈ msgs } :| m.val.kind = .Vote
  let m := m.val
  let again ← pick Bool
  let rest := if again then msgs else msgSet.remove m msgs
  let i := m.dst
  if m.term > currentTerm i ∧ ¬ m.granted then
    StepDownTo i m.term
  else
    assume role i = Candidate ∧ m.term = currentTerm i ∧ m.granted
    assume m.src ∈ (Config i).voters ∧ m.src ∉ votes i
    votes i := sSet.insert m.src (votes i)
    if m.doubt then
      doubted i := sSet.insert m.src (doubted i)
  msgs := rest
}

-- BecomeLeader(i) ==
--     /\ role[i] = "Candidate"
--     /\ Won(i)
--     /\ role' = [role EXCEPT ![i] = "Leader"]
--     /\ matchIndex' = [matchIndex EXCEPT ![i] = [j \in Server |-> 0]]
--     /\ nextIndex' = [nextIndex EXCEPT ![i] = [j \in Server |-> Len(log[i]) + 1]]
--     /\ elected' = elected \cup {<<currentTerm[i], i>>}
--     /\ UNCHANGED <<...>>
action BecomeLeader (i : server) {
  require role i = Candidate
  require Won i
  role i := Leader
  matchIndex i J := 0
  nextIndex i J := (log i).length + 1
  elected := eSet.insert (currentTerm i, i) elected
}

-- \* Check-quorum, a leader that removed itself, or any other reason.
-- StepDown(i) ==
--     /\ role[i] = "Leader"
--     /\ StepDownTo(i, currentTerm[i])
--     /\ UNCHANGED <<...>>
action StepDown (i : server) {
  require role i = Leader
  StepDownTo i (currentTerm i)
}

-- \* The leader appends `entry`, which ends its doubt if its term is later (`trust`).
-- AppendOwn(i, entry) ==
--     /\ log' = [log EXCEPT ![i] = Append(@, entry)]
--     /\ doubt' = [doubt EXCEPT ![i] = @ /\ ~(entry.term > doubtSince[i])]
procedure AppendOwn (i : server) (entry : Entry serverSet) {
  log i := log i ++ [entry]
  doubt i := doubt i ∧ ¬ (entry.term > doubtSince i)
}

-- ClientRequest(i) ==
--     /\ role[i] = "Leader"
--     /\ Len(log[i]) < MaxLog
--     /\ AppendOwn(i, [term |-> currentTerm[i], isConfig |-> FALSE, config |-> NoMembers])
--     /\ UNCHANGED <<...>>
action ClientRequest (i : server) {
  require role i = Leader
  require (log i).length < MaxLog
  AppendOwn i { term := currentTerm i, isConfig := false, config := NoMembers }
}

-- \* `can_change`: one change at a time, each committed, and an entry of this term committed.
-- CanChange(i) ==
--     /\ ConfigIndex(log[i]) <= commitIndex[i]
--     /\ commitIndex[i] > 0
--     /\ log[i][commitIndex[i]].term = currentTerm[i]
-- ChangeMembers(i) ==
--     /\ role[i] = "Leader"
--     /\ CanChange(i)
--     /\ changes < MaxChanges
--     /\ Len(log[i]) < MaxLog
--     /\ \E c \in NextConfigs(Config(i)) :
--           AppendOwn(i, [term |-> currentTerm[i], isConfig |-> TRUE, config |-> c])
--     /\ changes' = changes + 1
--     /\ UNCHANGED <<...>>
-- (`CanChange` inline: TLC fails on `log[i][commitIndex[i]]` past the log's end, and so does
-- the `assert` here.)
action ChangeMembers (i : server) {
  require role i = Leader
  let l := log i
  let ci := commitIndex i
  require ConfigIndex l ≤ ci
  require ci > 0
  assert ci ≤ l.length
  require TermAt l ci = currentTerm i
  require changes < MaxChanges
  require l.length < MaxLog
  -- `\E c \in NextConfigs(...)` as a choice of its index, below 64: no index, no step. The
  -- `assert` keeps the bound from dropping a choice (there are at most twice as many as servers).
  -- Choosing from the list itself, or from `List.range` of its length, doesn't elaborate (Veil
  -- diverges).
  let cs := NextConfigs Server (Config i)
  assert cs.length ≤ 64
  let k ← pick (Fin 64)
  assume k.val < cs.length
  AppendOwn i { term := currentTerm i, isConfig := true, config := cs.getD k.val NoMembers }
  changes := changes + 1
}

-- \* `send_append`: to a member, its log from where it sends it that member, to its end; none, a
-- \* heartbeat, once the member has it all.
-- AppendEntries(i, j) ==
--     /\ role[i] = "Leader"
--     /\ j \in Members(Config(i)) \ {i}
--     /\ LET next == Min({nextIndex[i][j], Len(log[i]) + 1})
--        IN Send([type |-> "AppendEntries", term |-> currentTerm[i], from |-> i, to |-> j,
--                 prevIndex |-> next - 1, prevTerm |-> TermAt(log[i], next - 1),
--                 entries |-> SubSeq(log[i], next, Len(log[i])), commit |-> commitIndex[i]])
--     /\ UNCHANGED <<...>>
action AppendEntries (i : server) (j : server) {
  require role i = Leader
  require j ∈ Members (Config i) ∧ j ≠ i
  let l := log i
  let next := min (nextIndex i j) (l.length + 1)
  Send { kind := .AppendEntries, term := currentTerm i, src := i, dst := j,
         prevIndex := next - 1, prevTerm := TermAt l (next - 1),
         entries := l.drop (next - 1), commit := commitIndex i }
}

-- Ack(i, m, rest, term, success, index) ==
--     Reply(rest, [type |-> "AppendAck", term |-> term, success |-> success, index |-> index,
--                  from |-> i, to |-> m.from])
procedure Ack (i : server) (m : Msg server serverSet) (rest : MsgSet) (term : Nat)
    (success : Bool) (index : Nat) {
  Reply rest { kind := .AppendAck, term := term, success := success, index := index,
               src := i, dst := m.src }
}

-- \* `on_append_entries` and `accept_records`: where the records are new, a conflicting suffix
-- \* truncated first; an appended record of a later term ends a doubt; and not the commit, nor
-- \* reaching the leader's last index.
-- Accept(i, m, rest) ==
--     LET l == log[i]
--         ent == m.entries
--         prev == m.prevIndex
--         conflicts == {k \in 1..Len(ent) : prev + k > Len(l) \/ l[prev + k].term # ent[k].term}
--         c == IF conflicts = {} THEN 0 ELSE Min(conflicts)
--         newLog == IF c = 0 THEN l ELSE SubSeq(l, 1, prev + c - 1) \o SubSeq(ent, c, Len(ent))
--         cut == c # 0 /\ prev + c <= Len(l)
--         trusts == c # 0 /\ \E k \in c..Len(ent) : ent[k].term > doubtSince[i]
--         matched == prev + Len(ent)
--     IN /\ log' = [log EXCEPT ![i] = newLog]
--        /\ truncatedCommitted' = (truncatedCommitted \/ (cut /\ prev + c <= commitIndex[i]))
--        /\ doubt' = [doubt EXCEPT ![i] = @ /\ ~trusts]
--        /\ commitIndex' = [commitIndex EXCEPT ![i] = Max({@, Min({m.commit, matched})})]
--        /\ Ack(i, m, rest, m.term, TRUE, matched)
-- (`c` is found over the 0-based `k - 1`; `l[prev + k]`, read past `Len(l)` only after the
-- disjunct that says so, is `TermAt`.)
procedure Accept (i : server) (m : Msg server serverSet) (rest : MsgSet) {
  let l := log i
  let ent := m.entries
  let prev := m.prevIndex
  let c := match (List.range ent.length).find? (fun k =>
      prev + k + 1 > l.length ∨ TermAt l (prev + k + 1) ≠ (ent[k]?.map (·.term)).getD 0) with
    | some k => k + 1
    | none => 0
  let newLog := if c = 0 then l else l.take (prev + c - 1) ++ ent.drop (c - 1)
  let cut := decide (c ≠ 0 ∧ prev + c ≤ l.length)
  let trusts := decide (c ≠ 0 ∧ ∃ e ∈ ent.drop (c - 1), e.term > doubtSince i)
  let matched := prev + ent.length
  let ci := commitIndex i
  log i := newLog
  truncatedCommitted := truncatedCommitted ∨ (cut ∧ prev + c ≤ ci)
  doubt i := doubt i ∧ ¬ trusts
  commitIndex i := max ci (min m.commit matched)
  Ack i m rest m.term true matched
}

-- HandleAppendEntries(i, m, rest) ==
--     /\ m.type = "AppendEntries" /\ m.to = i
--     /\ IF m.term < currentTerm[i]
--        THEN /\ Ack(i, m, rest, currentTerm[i], FALSE, Len(log[i]) + 1)
--             /\ UNCHANGED <<currentTerm, votedFor, role, votes, doubted, log, commitIndex,
--                            doubt, truncatedCommitted>>
--        ELSE /\ IF m.term > currentTerm[i] \/ role[i] # "Follower"
--                THEN StepDownTo(i, m.term)
--                ELSE UNCHANGED <<currentTerm, votedFor, role, votes, doubted>>
--             /\ IF m.prevIndex > Len(log[i])
--                THEN /\ Ack(i, m, rest, m.term, FALSE, Len(log[i]) + 1)
--                     /\ UNCHANGED <<log, commitIndex, doubt, truncatedCommitted>>
--                ELSE IF m.prevIndex > 0 /\ log[i][m.prevIndex].term # m.prevTerm
--                THEN /\ Ack(i, m, rest, m.term, FALSE,
--                            Max({FirstOfTerm(log[i], m.prevIndex), commitIndex[i] + 1}))
--                     /\ UNCHANGED <<log, commitIndex, doubt, truncatedCommitted>>
--                ELSE Accept(i, m, rest)
--     /\ UNCHANGED <<matchIndex, nextIndex, doubtSince, elected, committed, crashes, torn, changes>>
-- (`StepDownTo` changes none of what the rest reads.)
action HandleAppendEntries {
  let m : { m // m ∈ msgs } :| m.val.kind = .AppendEntries
  let m := m.val
  let again ← pick Bool
  let rest := if again then msgs else msgSet.remove m msgs
  let i := m.dst
  let l := log i
  if m.term < currentTerm i then
    Ack i m rest (currentTerm i) false (l.length + 1)
  else
    if m.term > currentTerm i ∨ role i ≠ Follower then
      StepDownTo i m.term
    if m.prevIndex > l.length then
      Ack i m rest m.term false (l.length + 1)
    else if m.prevIndex > 0 ∧ TermAt l m.prevIndex ≠ m.prevTerm then
      Ack i m rest m.term false (max (FirstOfTerm l m.prevIndex) (commitIndex i + 1))
    else
      Accept i m rest
}

-- \* `on_append_ack`: a refusal from no further than it had matched lowers it (the follower lost
-- \* entries it acked), and sends from where the follower said. One left unreceived stands for one
-- \* the code ignores.
-- HandleAppendAck(i, m, rest) ==
--     /\ m.type = "AppendAck" /\ m.to = i
--     /\ IF m.term > currentTerm[i]
--        THEN /\ StepDownTo(i, m.term)
--             /\ UNCHANGED <<matchIndex, nextIndex>>
--        ELSE /\ m.term = currentTerm[i] /\ role[i] = "Leader"
--             /\ LET was == matchIndex[i][m.from]
--                    now == IF m.success THEN Max({was, Min({m.index, Len(log[i])})})
--                           ELSE IF m.index <= was THEN m.index - 1 ELSE was
--                    next == IF m.success THEN Max({nextIndex[i][m.from], now + 1})
--                            ELSE Max({now + 1, Min({m.index, Len(log[i]) + 1})})
--                IN /\ matchIndex' = [matchIndex EXCEPT ![i][m.from] = now]
--                   /\ nextIndex' = [nextIndex EXCEPT ![i][m.from] = next]
--             /\ UNCHANGED <<currentTerm, votedFor, role, votes, doubted>>
--     /\ msgs' = rest
--     /\ UNCHANGED <<...>>
action HandleAppendAck {
  let m : { m // m ∈ msgs } :| m.val.kind = .AppendAck
  let m := m.val
  let again ← pick Bool
  let rest := if again then msgs else msgSet.remove m msgs
  let i := m.dst
  let j := m.src
  if m.term > currentTerm i then
    StepDownTo i m.term
  else
    assume m.term = currentTerm i ∧ role i = Leader
    let len := (log i).length
    let was := matchIndex i j
    let now := if m.success then max was (min m.index len)
      else if m.index ≤ was then m.index - 1 else was
    let next := if m.success then max (nextIndex i j) (now + 1)
      else max (now + 1) (min m.index (len + 1))
    matchIndex i j := now
    nextIndex i j := next
  msgs := rest
}

-- \* `advance_commit`: the voters' matched, its own log if it's one; only an entry of this term.
-- AdvanceCommit(i) ==
--     /\ role[i] = "Leader"
--     /\ LET c == Config(i)
--            matched(v) == IF v = i THEN Len(log[i]) ELSE matchIndex[i][v]
--            held(n) == Cardinality({v \in c.voters : matched(v) >= n})
--            n == Max({k \in 0..Len(log[i]) : held(k) >= Quorum(c)})
--        IN /\ n > commitIndex[i]
--           /\ log[i][n].term = currentTerm[i]
--           /\ commitIndex' = [commitIndex EXCEPT ![i] = n]
--           /\ committed' = committed \cup
--                 {[index |-> k, term |-> log[i][k].term, at |-> currentTerm[i]] : k \in 1..n}
--     /\ UNCHANGED <<...>>
-- (TLC fails on `Max` of the empty set, and so does the `assert`. `n` is in `0..Len(log[i])`, so
-- `TermAt` reads within the log.)
action AdvanceCommit (i : server) {
  require role i = Leader
  let c := Config i
  let l := log i
  let mi := matchIndex i
  let matched := fun v => if v = i then l.length else mi v
  let held := fun n => sSet.count (sSet.filter c.voters (fun v => decide (matched v ≥ n)))
  let ks := (List.range (l.length + 1)).filter (fun k => held k ≥ Quorum c)
  assert ks ≠ []
  let n := ks.foldl max 0
  require n > commitIndex i
  require TermAt l n = currentTerm i
  commitIndex i := n
  let t := currentTerm i
  committed := (List.range' 1 n).foldl (fun acc k =>
    cSet.insert { index := k, term := TermAt l k, atTerm := t } acc) committed
}

-- \* Restarted: the term, vote and log kept, the rest lost; still in doubt if it was, since now.
-- Restart(i) ==
--     /\ role' = [role EXCEPT ![i] = "Follower"]
--     /\ votes' = [votes EXCEPT ![i] = {}]
--     /\ doubted' = [doubted EXCEPT ![i] = {}]
--     /\ commitIndex' = [commitIndex EXCEPT ![i] = 0]
--     /\ matchIndex' = [matchIndex EXCEPT ![i] = [j \in Server |-> 0]]
--     /\ nextIndex' = [nextIndex EXCEPT ![i] = [j \in Server |-> 1]]
procedure Restart (i : server) {
  role i := Follower
  votes i := sSet.empty
  doubted i := sSet.empty
  commitIndex i := 0
  matchIndex i J := 0
  nextIndex i J := 1
}

-- Crash(i) ==
--     /\ crashes < MaxCrashes
--     /\ crashes' = crashes + 1
--     /\ Restart(i)
--     /\ doubtSince' = [doubtSince EXCEPT ![i] = IF doubt[i] THEN currentTerm[i] ELSE @]
--     /\ UNCHANGED <<...>>
action Crash (i : server) {
  require crashes < MaxCrashes
  crashes := crashes + 1
  Restart i
  if doubt i then
    doubtSince i := currentTerm i
}

-- \* Some node still holds every committed entry, with `i`'s log as `l`.
-- Held(i, l) ==
--     \A e \in committed : \E s \in Server :
--         LET h == IF s = i THEN l ELSE log[s]
--         IN e.index <= Len(h) /\ h[e.index].term = e.term
ghost relation Held (i : server) (l : List (Entry serverSet)) :=
  ∀ e : { e // e ∈ committed }, ∃ s : { s // s ∈ Server },
    let h := if s.val = i then l else log s.val
    e.val.index ≤ h.length ∧ TermAt h e.val.index = e.val.term

-- \* A crash that tears a suffix off the log: the node restarts in doubt.
-- TornCrash(i) ==
--     /\ torn < MaxTorn
--     /\ \E k \in 0..(Len(log[i]) - 1) :
--           /\ Held(i, SubSeq(log[i], 1, k))
--           /\ log' = [log EXCEPT ![i] = SubSeq(@, 1, k)]
--     /\ torn' = torn + 1
--     /\ Restart(i)
--     /\ doubt' = [doubt EXCEPT ![i] = TRUE]
--     /\ doubtSince' = [doubtSince EXCEPT ![i] = currentTerm[i]]
--     /\ UNCHANGED <<...>>
action TornCrash (i : server) {
  require torn < MaxTorn
  let l := log i
  let k : { k // k ∈ List.range l.length } :| Held i (l.take k)
  log i := l.take k.val
  torn := torn + 1
  Restart i
  doubt i := true
  doubtSince i := currentTerm i
}

-- \* A message lost.
-- Drop(m) ==
--     /\ msgs' = msgs \ {m}
--     /\ UNCHANGED <<...>>
action Drop {
  let m : { m // m ∈ msgs } :| true
  msgs := msgSet.remove m.val msgs
}

-- Next ==
--     \/ \E i \in Server :
--           \/ StartElection(i) \/ BecomeLeader(i) \/ StepDown(i)
--           \/ ClientRequest(i) \/ ChangeMembers(i) \/ AdvanceCommit(i)
--           \/ Crash(i) \/ TornCrash(i)
--           \/ \E j \in Server : AppendEntries(i, j)
--     \/ \E m \in msgs :
--           \/ Drop(m)
--           \/ \E again \in BOOLEAN :
--                 LET rest == IF again THEN msgs ELSE msgs \ {m}
--                 IN \/ HandleRequestVote(m.to, m, rest) \/ HandleVote(m.to, m, rest)
--                    \/ HandleAppendEntries(m.to, m, rest) \/ HandleAppendAck(m.to, m, rest)
-- (The actions above: `i` and `j` as parameters, `m` and `again` as choices.)

-- -----------------------------------------------------------------------------

-- \* At most one leader a term.
-- ElectionSafety == \A a, b \in elected : a[1] = b[1] => a[2] = b[2]
safety [ElectionSafety]
  ∀ a b : { e // e ∈ elected }, a.val.1 = b.val.1 → a.val.2 = b.val.2

-- \* Two logs with an entry of the same index and term are the same up to it.
-- LogMatching ==
--     \A i, j \in Server : \A n \in 1..Len(log[i]) :
--         (n <= Len(log[j]) /\ log[i][n].term = log[j][n].term)
--             => SubSeq(log[i], 1, n) = SubSeq(log[j], 1, n)
safety [LogMatching]
  ∀ i j : server, ∀ k < (log i).length, let n := k + 1
    (n ≤ (log j).length ∧ TermAt (log i) n = TermAt (log j) n) →
      (log i).take n = (log j).take n

-- \* A leader has every entry committed before its term.
-- LeaderCompleteness ==
--     \A i \in Server : role[i] = "Leader" =>
--         \A e \in committed : e.at < currentTerm[i] =>
--             e.index <= Len(log[i]) /\ log[i][e.index].term = e.term
safety [LeaderCompleteness]
  ∀ i : server, role i = Leader →
    ∀ e : { e // e ∈ committed }, e.val.atTerm < currentTerm i →
      e.val.index ≤ (log i).length ∧ TermAt (log i) e.val.index = e.val.term

-- \* No index is committed with two different entries.
-- StateMachineSafety == \A a, b \in committed : a.index = b.index => a.term = b.term
safety [StateMachineSafety]
  ∀ a b : { e // e ∈ committed }, a.val.index = b.val.index → a.val.term = b.val.term

-- \* No node truncates what it knows committed (`truncate_from`'s assertion).
-- NoCommittedTruncated == ~truncatedCommitted
safety [NoCommittedTruncated] ¬ truncatedCommitted

-- \* What a node takes as committed was: what it applies is the cluster's.
-- CommitsAreCommitted ==
--     \A i \in Server : \A n \in 1..commitIndex[i] :
--         n <= Len(log[i]) /\ \E e \in committed : e.index = n /\ e.term = log[i][n].term
safety [CommitsAreCommitted]
  ∀ i : server, ∀ k < commitIndex i, let n := k + 1
    n ≤ (log i).length ∧ ∃ e : { e // e ∈ committed }, e.val.index = n ∧ e.val.term = TermAt (log i) n

-- MCRaft.tla: Bounded == Cardinality(msgs) <= MaxMsgs
state_constraint [Bounded] msgSet.count msgs ≤ MaxMsgs

#gen_spec
#gen_executable

-- TLC checks `MCRaft.tla` with `crates/turbofan/tla/MCVeilTwo.cfg` (`scripts/tla.sh veilTwo`);
-- the first check below uses that cfg's instance, the second `MCVeilJoin.cfg`'s.
-- Lean runs each check when it elaborates this file, so `lake build` in this directory runs both
-- (a minute or so each). In VS Code, the result appears in the InfoView while the cursor is on
-- `#model_check`; `lake env lean Raft.lean` prints it.
-- Each finds no violation, in as many distinct states as TLC: 113,020, and 41,662.
--
-- The instantiation (first `{ ... }` argument) sets the module's `type`s:
-- * `server := Fin 2`: the servers are `0` and `1`, for TLA+'s `s1` and `s2`
--   (cfg: `Server = {s1, s2}`).
-- * `Role := Role_IndT`: the type Veil generates for the `enum` above.
-- * `serverSet`, `MsgSet`, `ElectedSet`, `CommittedSet := OrdList _`: `OrdList` has the `TSet`
--   instances that the `instantiate` lines above require.
-- The theory (second `{ ... }` argument) sets the module's `immutable` fields:
-- * `Server`: both servers. `Initial`: both (cfg: `Initial = {s1, s2}`), or `0` alone
--   (cfg: `Initial = {s1}`).
-- * `MaxTerm`, `MaxLog`, `MaxCrashes`, `MaxTorn`, `MaxChanges`, `MaxMsgs`: as the cfg's.
--
-- Before searching, `#model_check` checks these values against the `assumption`s above, which
-- translate the spec's `ASSUME` and say that `Server` is every server.
--
-- The other settings of the cfg:
-- * `Nil = Nil`: `none`, in `votedFor`.
-- * `INVARIANTS`: the `safety` clauses above, of the same names.
-- * `CONSTRAINT Bounded`: the `state_constraint [Bounded]` above. Veil doesn't check the
--   invariants in the states it drops; TLC does.
-- * `scripts/tla.sh` runs `MCRaft.tla` with `-deadlock`, which turns TLC's deadlock check off.
--   This module has no `termination` clause, so Veil reports no deadlock either.
-- * The cfgs have no `SYMMETRY`, which Veil wouldn't apply, so the counts compare.
-- Options:
-- * The checks name no mode, so each search starts in Lean's interpreter and moves to a compiled
--   checker once that is built.
#model_check
  { server := Fin 2, serverSet := OrdList _, Role := Role_IndT,
    MsgSet := OrdList _, ElectedSet := OrdList _, CommittedSet := OrdList _ }
  { Server := OrdList.ofList (List.finRange 2), Initial := OrdList.ofList (List.finRange 2),
    MaxTerm := 2, MaxLog := 1, MaxCrashes := 1, MaxTorn := 1, MaxChanges := 0, MaxMsgs := 2 }

#model_check
  { server := Fin 2, serverSet := OrdList _, Role := Role_IndT,
    MsgSet := OrdList _, ElectedSet := OrdList _, CommittedSet := OrdList _ }
  { Server := OrdList.ofList (List.finRange 2), Initial := OrdList.ofList [0],
    MaxTerm := 2, MaxLog := 2, MaxCrashes := 0, MaxTorn := 1, MaxChanges := 1, MaxMsgs := 2 }

end Raft
