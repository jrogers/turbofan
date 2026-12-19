import Turbofan.Funs

/-!
Proofs about `raft/`'s pure decisions, as Aeneas translates them from the Rust (`Funs.lean`,
`translate.sh`): `won` is `Raft.tla`'s `Won`, `quorum_highest` its `AdvanceCommit`'s highest
index a quorum holds, `counted` that rule's guard, `ballot` its `HandleRequestVote`, `take`
its `Accept` a record at a time, and `renewed` a read lease's end (`reads.rs`). None panics,
for any input its spec allows. A Rust overflow, index out of bounds or failed `?` would be a
`fail` here, which a spec (`⦃ ⦄`) rules out.

`quorum_highest` takes any iterator; it's proved over a list's (`listIter`), the values the
callers' `filter`/`map`/`chain` yield.
-/

open Aeneas Aeneas.Std Result
namespace turbofan
set_option linter.unusedTactic false
set_option linter.unnecessarySeqFocus false
set_option linter.deprecated false

/-- `Raft.tla`'s `Quorum`, and that `quorum` doesn't overflow. -/
theorem quorum_spec (voters : Usize) (h : voters.val / 2 + 1 ≤ Usize.max) :
    raft.election.quorum voters ⦃ q => q.val = voters.val / 2 + 1 ⦄ := by
  unfold raft.election.quorum
  step*

/-- `Raft.tla`'s `Won`: a majority and one more per voter in doubt; from three voters, or with
none in doubt, at most every voter. It panics only if that need overflows. -/
theorem won_spec (votes voters doubted : Usize)
    (h : voters.val / 2 + 1 + doubted.val ≤ Usize.max) :
    raft.election.won votes voters doubted ⦃ b =>
      let need := voters.val / 2 + 1 + doubted.val
      b = decide (votes.val ≥ if voters.val ≥ 3 ∨ doubted.val = 0 then min need voters.val
        else need) ⦄ := by
  unfold raft.election.won
  step with quorum_spec as ⟨ q, hq ⟩
  step as ⟨ need, hneed ⟩
  have hv : (voters ≥ 3#usize) ↔ voters.val ≥ 3 := by scalar_tac
  have hd : (doubted = 0#usize) ↔ doubted.val = 0 := by scalar_tac
  by_cases h3 : voters.val ≥ 3 <;> by_cases h0 : doubted.val = 0 <;>
    simp_all [core.cmp.impls.OrdUsize.min, min_def] <;> split_ifs <;> (try simp_all) <;> scalar_tac

/-- How many of `xs` reach `v`. -/
def reach (xs : List U64) (v : U64) : Nat := xs.countP (fun w => v.val ≤ w.val)

/-- The innermost loop counts how many of the first `len` reach `value`. -/
theorem count_spec (all : Array U64 7#usize) (value : U64) (len reach0 j : Usize)
    (hlen : len.val ≤ 7) (hj : j.val ≤ len.val) (hr : reach0.val = reach (all.val.take j.val) value) :
    raft.quorum_highest_loop0_loop0_loop0 all len value reach0 j ⦃ r =>
      r.val = reach (all.val.take len.val) value ⦄ := by
  unfold raft.quorum_highest_loop0_loop0_loop0
  apply loop.spec_decr_nat (fun (_, j) => len.val - j.val)
    (fun (r, j) => j.val ≤ len.val ∧ r.val = reach (all.val.take j.val) value)
  · rintro ⟨r, j⟩ ⟨hj, hr⟩
    unfold raft.quorum_highest_loop0_loop0_loop0.body
    have hrj : r.val ≤ j.val := by
      rw [hr, reach]; exact List.countP_le_length.trans (by simp)
    simp only
    split
    · have hjl : j.val < all.val.length := by simp; scalar_tac
      have htake : all.val.take (j.val + 1) = all.val.take j.val ++ [all.val[j.val]] :=
        List.take_succ_eq_append_getElem hjl
      step as ⟨ x, hx ⟩
      split
      · step as ⟨ r1, hr1 ⟩
        step as ⟨ j1, hj1 ⟩
        simp only [hj1, htake, reach, List.countP_append] at *
        and_intros <;> (try simp_all) <;> scalar_tac
      · step as ⟨ j1, hj1 ⟩
        simp only [hj1, htake, reach, List.countP_append] at *
        and_intros <;> (try simp_all) <;> scalar_tac
    · have : j.val = len.val := by scalar_tac
      simp_all
  · exact ⟨hj, hr⟩

/-- What the middle loop keeps, of the first `i` of `xs` (all `len` of them, at its end): the
highest that `quorum` of `xs` reach, if any does. -/
def Best (xs : List U64) (quorum : Nat) (i : Nat) (best : Option U64) : Prop :=
  (∀ b, best = some b → b ∈ xs.take i ∧ quorum ≤ reach xs b) ∧
  (∀ v ∈ xs.take i, quorum ≤ reach xs v → ∃ b, best = some b ∧ v.val ≤ b.val)

/-- One pass of the middle loop, as the code does it. -/
def next (quorum reach : Nat) (best : Option U64) (value : U64) : Option U64 :=
  if quorum ≤ reach then
    match best with
    | some b => if value.val ≤ b.val then some b else some value
    | none => some value
  else best

theorem Best.next {xs : List U64} {quorum i : Nat} {best : Option U64} {value : U64}
    (hb : Best xs quorum i best) (ht : xs.take (i + 1) = xs.take i ++ [value]) :
    Best xs quorum (i + 1) (turbofan.next quorum (reach xs value) best value) := by
  obtain ⟨hb1, hb2⟩ := hb
  have hvx : value ∈ xs := by
    have : value ∈ xs.take (i + 1) := by rw [ht]; simp
    exact List.mem_of_mem_take this
  unfold turbofan.next
  constructor
  · intro b hb
    rw [ht, List.mem_append]
    split_ifs at hb with hq
    · cases best with
      | none => simp at hb; subst hb; simp [hq]
      | some b0 =>
        simp at hb
        split_ifs at hb <;> simp at hb <;> subst hb
        · exact ⟨Or.inl (hb1 b0 rfl).1, (hb1 b0 rfl).2⟩
        · simp [hq]
    · exact ⟨Or.inl (hb1 b hb).1, (hb1 b hb).2⟩
  · intro v hv hqv
    rw [ht, List.mem_append, List.mem_singleton] at hv
    rcases hv with hv | rfl
    · obtain ⟨b, hbest, hvb⟩ := hb2 v hv hqv
      subst hbest
      split_ifs
      · simp; split_ifs <;> simp <;> scalar_tac
      · simp [hvb]
    · cases best with
      | none => simp [hqv]
      | some b0 => simp [hqv]; split_ifs <;> simp <;> scalar_tac

theorem best_spec (quorum : Usize) (all : Array U64 7#usize) (len : Usize) (best : Option U64)
    (i : Usize) (hlen : len.val ≤ 7) (hi : i.val ≤ len.val)
    (hb : Best (all.val.take len.val) quorum.val i.val best) :
    raft.quorum_highest_loop0_loop0 quorum all len best i ⦃ r =>
      Best (all.val.take len.val) quorum.val len.val r ⦄ := by
  unfold raft.quorum_highest_loop0_loop0
  apply loop.spec_decr_nat (fun (_, i) => len.val - i.val)
    (fun (best, i) => i.val ≤ len.val ∧ Best (all.val.take len.val) quorum.val i.val best)
  · rintro ⟨best, i⟩ ⟨hi, hb⟩
    unfold raft.quorum_highest_loop0_loop0.body
    simp only
    split
    · have hil : i.val < all.val.length := by simp; scalar_tac
      have htake : (all.val.take len.val).take (i.val + 1) =
          (all.val.take len.val).take i.val ++ [all.val[i.val]] := by
        rw [List.take_take, List.take_take, Nat.min_eq_left (by scalar_tac),
          Nat.min_eq_left (by scalar_tac)]
        exact List.take_succ_eq_append_getElem hil
      step as ⟨ value, hvalue ⟩
      step with count_spec as ⟨ reach1, hreach1 ⟩
      · simp [reach]
      have hn := hb.next (value := value) (by rw [htake, hvalue])
      rw [← hreach1] at hn
      split
      · have hq : quorum.val ≤ reach1.val := by scalar_tac
        simp only [next, hq, ite_true] at hn
        cases best with
        | none =>
          dsimp only
          rw [bind_ok, if_neg Bool.false_ne_true, bind_ok]
          step as ⟨ i1, hi1 ⟩
          refine ⟨by scalar_tac, ?_, by scalar_tac⟩
          rw [hi1]; simpa using hn
        | some b1 =>
          dsimp only
          split
          · rw [bind_ok, if_pos rfl, bind_ok]
            step as ⟨ i1, hi1 ⟩
            refine ⟨by scalar_tac, ?_, by scalar_tac⟩
            rw [hi1]; simpa [show value.val ≤ b1.val by scalar_tac] using hn
          · rw [bind_ok, if_neg Bool.false_ne_true, bind_ok]
            step as ⟨ i1, hi1 ⟩
            refine ⟨by scalar_tac, ?_, by scalar_tac⟩
            rw [hi1]; simpa [show ¬ value.val ≤ b1.val by scalar_tac] using hn
      · simp only [next, show ¬ quorum.val ≤ reach1.val by scalar_tac, ite_false] at hn
        step as ⟨ i1, hi1 ⟩
        refine ⟨by scalar_tac, ?_, by scalar_tac⟩
        rw [hi1]; exact hn
    · have : i.val = len.val := by scalar_tac
      simp_all
  · exact ⟨hi, hb⟩

/-- A list as an iterator: the proofs take `quorum_highest` over one. -/
def listIter : core.iter.traits.collect.IntoIterator (List U64) U64 (List U64) where
  iteratorInst := { next := fun l => ok (l.head?, l.tail) }
  into_iter := ok

/-- What `quorum_highest` returns: past `MAX_MEMBERS` values, or for a quorum of none, `None`;
else the highest of `vs` that `quorum` of them reach (`Raft.tla`'s `AdvanceCommit`), if any. -/
def QuorumHighest (vs : List U64) (quorum : Nat) (r : Option U64) : Prop :=
  if 7 < vs.length ∨ quorum = 0 then r = none else Best vs quorum vs.length r

theorem fill_spec (vs : List U64) (quorum : Usize) (iter : List U64) (all : Array U64 7#usize)
    (len : Usize) (hlen : len.val ≤ 7) (hl : len.val ≤ vs.length)
    (htake : all.val.take len.val = vs.take len.val) (hiter : iter = vs.drop len.val) :
    raft.quorum_highest_loop0 listIter iter quorum all len ⦃ r =>
      QuorumHighest vs quorum.val r ⦄ := by
  unfold raft.quorum_highest_loop0
  apply loop.spec_decr_nat (fun (iter, _, _) => iter.length)
    (fun (iter, all, len) => len.val ≤ 7 ∧ len.val ≤ vs.length ∧
      all.val.take len.val = vs.take len.val ∧ iter = vs.drop len.val)
  · rintro ⟨iter, all, len⟩ ⟨hlen, hl, htake, hiter⟩
    unfold raft.quorum_highest_loop0.body
    subst hiter
    dsimp only [listIter]
    rw [bind_ok]
    cases hd : vs.drop len.val with
    | nil =>
      have hvs : len.val = vs.length := by
        have := congrArg List.length hd; simp at this; omega
      dsimp only [List.head?, List.tail, Std.uncurry]
      have hall : all.val.take len.val = vs := by rw [htake, hvs, List.take_length]
      split
      · rw [WP.spec_ok]
        simp only [QuorumHighest]
        rw [if_pos (Or.inr (by scalar_tac))]; trivial
      · step with best_spec as ⟨ best, hbest ⟩
        · exact ⟨by simp, by simp⟩
        rw [hall] at hbest
        simp only [QuorumHighest]
        rw [if_neg (by scalar_tac), ← hvs]
        exact hbest
    | cons value rest =>
      dsimp only [List.head?, List.tail, Std.uncurry]
      have hvl : len.val < vs.length := by
        have := congrArg List.length hd; simp at this; omega
      have hget : vs[len.val] = value := by
        have := congrArg List.head? hd
        rw [List.head?_drop] at this; simpa [List.getElem?_eq_getElem hvl] using this
      split
      · rw [WP.spec_ok]
        simp only [QuorumHighest]
        have : len.val = 7 := by simp [raft.MAX_MEMBERS] at *; scalar_tac
        rw [if_pos (Or.inl (by omega))]; trivial
      · have h7 : len.val < 7 := by
          have : len.val ≠ 7 := by simp [raft.MAX_MEMBERS] at *; scalar_tac
          omega
        step as ⟨ a, ha ⟩
        step as ⟨ len1, hlen1 ⟩
        and_intros
        all_goals try scalar_tac
        · have hl7 : len.val < (all.set len value).val.length := by simp; omega
          rw [hlen1, ha, List.take_succ_eq_append_getElem hl7,
            List.take_succ_eq_append_getElem hvl, hget]
          simp [List.take_set_of_le (le_refl _), htake]
        · rw [hlen1, ← List.tail_drop, hd]; rfl
  · exact ⟨hlen, hl, htake, hiter⟩

/-- `quorum_highest`, over any values: it never panics, and returns `QuorumHighest`. -/
theorem quorum_highest_spec (vs : List U64) (quorum : Usize) :
    raft.quorum_highest listIter vs quorum ⦃ r => QuorumHighest vs quorum.val r ⦄ := by
  unfold raft.quorum_highest
  dsimp only [listIter]
  rw [bind_ok]
  apply fill_spec <;> simp

/-- The commit guard (`counted`), for any `term_at` that answers: `candidate` if it's past `commit`
and of `term`, else `commit`. So the commit never goes back, and moves only to an entry of `term`
(`AdvanceCommit`'s `log[i][n].term = currentTerm[i]`). It never panics. -/
theorem counted_spec {F : Type} (inst : core.ops.function.FnOnce F U64 (Option U64)) (f : F)
    (termAt : U64 → Option U64) (hf : ∀ i, inst.call_once f i = ok (termAt i))
    (commit candidate term : U64) :
    raft.replication.counted inst commit candidate term f ⦃ c =>
      c = (if commit.val < candidate.val ∧ termAt candidate = some term then candidate else commit) ∧
      commit.val ≤ c.val ∧ (c ≠ commit → termAt c = some term) ⦄ := by
  unfold raft.replication.counted
  split
  · rw [hf, bind_ok]
    have hlt : commit.val < candidate.val := by scalar_tac
    cases ht : termAt candidate with
    | none =>
      rw [bind_ok, if_neg Bool.false_ne_true, WP.spec_ok]
      simp
    | some t =>
      dsimp only
      split
      · rw [bind_ok, if_pos rfl, WP.spec_ok]
        refine ⟨by simp_all, by scalar_tac, fun _ => by simp_all⟩
      · rw [bind_ok, if_neg Bool.false_ne_true, WP.spec_ok]
        simp_all
  · rw [WP.spec_ok]
    refine ⟨?_, le_refl _, fun h => absurd rfl h⟩
    rw [if_neg (by scalar_tac)]

/-- What `Won` (`won_spec`) means for `veil/Logs.lean`: with `doubted` among `votes` and those
among the `voters` (as `Raft.tla` keeps them), winning takes a majority of votes not in doubt
(`BecomeLeader`'s quorum), or every voter's (`BecomeLeaderByAll`). -/
theorem won_doubt_rule {α : Type} [DecidableEq α] (voters votes doubted : Finset α)
    (hv : votes ⊆ voters) (hd : doubted ⊆ votes)
    (h : votes.card ≥ (let need := voters.card / 2 + 1 + doubted.card
      if voters.card ≥ 3 ∨ doubted.card = 0 then min need voters.card else need)) :
    (votes \ doubted).card ≥ voters.card / 2 + 1 ∨ votes = voters := by
  rw [Finset.card_sdiff_of_subset hd]
  have hle : votes.card ≤ voters.card := Finset.card_le_card hv
  by_cases hall : votes.card ≥ voters.card
  · exact Or.inr (Finset.eq_of_subset_of_card_le hv hall)
  · left
    split_ifs at h <;> simp only [ge_iff_le] at h <;> omega

/-- `Raft.tla`'s `HandleRequestVote`: whether the node takes the candidate's term, and grants
its vote. A request, from a voter that has heard a leader within an election timeout and doesn't
lead, not handed over to, is refused, its term not taken. Otherwise the vote is `Vote`'s `grant`:
in the candidate's term, once the node has taken it (`m.term = term`), to the candidate it has
already voted for in it or to any if none (`vote \in {Nil, m.from}`), with a log at least as up
to date (`upToDate`), by a node that knows members or a log (`knows`). A pre-vote takes no term,
and is granted for a later term, up to date, with no leader heard. It never panics. -/
theorem ballot_spec (ask : raft.election.Ask) (me : raft.election.Voter) :
    raft.election.ballot ask me ⦃ r =>
      let upToDate := me.knows ∧ (ask.last_term.val > me.last_term.val ∨
        ask.last_term.val = me.last_term.val ∧ ask.last_index.val ≥ me.last_index.val)
      if ask.pre_vote then
        r = (false, decide (ask.term.val > me.term.val ∧ upToDate ∧ ¬ me.leads ∧ ¬ me.leader_seen))
      else if me.leader_seen ∧ ¬ me.leads ∧ ¬ ask.handover then r = (false, false)
      else
        let newer := ask.term.val > me.term.val
        let vote := if newer then none else me.vote
        r = (decide newer, decide (ask.term.val ≥ me.term.val ∧
          (vote = none ∨ vote = some ask.from) ∧ upToDate)) ⦄ := by
  obtain ⟨term, lastTerm, lastIndex, preVote, handover, cand⟩ := ask
  obtain ⟨myTerm, vote, myLastTerm, myLastIndex, knows, leads, seen⟩ := me
  unfold raft.election.ballot
  cases vote <;> cases preVote <;> cases knows <;> cases leads <;> cases seen <;> cases handover <;>
    simp [WP.spec_ok] <;> split_ifs <;> simp_all <;> split_ifs <;> simp_all

/-- The lease's renewal (`renew_lease`): it ends at the start of the round a quorum acked plus the
lease, never later, and only from the latest round started, from one that may earn a lease on.
It never panics while that end is a `u64` (the driver's clock is nanoseconds since 1970). -/
theorem renewed_spec (till leased round from' roundAt lease : U64)
    (h : roundAt.val + lease.val ≤ U64.max) :
    raft.reads.renewed till leased round from' roundAt lease ⦃ u =>
      u.val = if leased.val > 0 ∧ leased.val = round.val ∧ leased.val ≥ from'.val
        then max till.val (roundAt.val + lease.val) else till.val ⦄ := by
  unfold raft.reads.renewed
  split_ifs <;> (try step as ⟨ i, hi ⟩) <;>
    simp_all [WP.spec_ok, core.cmp.impls.OrdU64.max, max_def] <;> (try split_ifs) <;> scalar_tac

/-- A lease given up for the term (`forfeit_lease`: `lease_from` past every round) is never
renewed, while rounds stay short of the last `u64`. -/
theorem renewed_forfeited (till leased round from' roundAt lease : U64) (hf : from'.val = U64.max)
    (hr : round.val < U64.max) :
    raft.reads.renewed till leased round from' roundAt lease ⦃ u => u = till ⦄ := by
  unfold raft.reads.renewed
  split_ifs <;> simp_all [WP.spec_ok] <;> scalar_tac

/-- `Raft.tla`'s `Accept`, a record at a time (`accept_records`): one before the log's first
index (a snapshot's) or that the log holds, of the same term, is skipped; past the log's end,
appended; and one the log holds of another term replaces the rest of the log (`newLog`'s first
conflict). So only an entry of a conflicting term is truncated. The log's term at an index,
`termAt`, is asked only within the log. It never panics. -/
theorem take_spec {F : Type} (inst : core.ops.function.FnOnce F U64 (Option U64)) (f : F)
    (termAt : U64 → Option U64) (index term first last : U64)
    (hf : ∀ i : U64, first.val ≤ i.val → i.val ≤ last.val → inst.call_once f i = ok (termAt i)) :
    raft.replication.take inst index term first last f ⦃ t =>
      t = (if index.val < first.val then .Skip else if index.val > last.val then .Append
        else if termAt index = some term then .Skip else .Replace) ∧
      (t = .Replace → first.val ≤ index.val ∧ index.val ≤ last.val ∧ termAt index ≠ some term) ⦄ := by
  unfold raft.replication.take
  split
  · have h1 : index.val < first.val := by scalar_tac
    simp [WP.spec_ok, h1]
  · have h1 : ¬ index.val < first.val := by scalar_tac
    split
    · have h2 : index.val > last.val := by scalar_tac
      simp [WP.spec_ok, h2]
    · have h2 : ¬ index.val > last.val := by scalar_tac
      rw [hf index (by scalar_tac) (by scalar_tac), bind_ok]
      cases ht : termAt index with
      | none => simp [WP.spec_ok, h2]; scalar_tac
      | some t =>
        by_cases hte : t = term
        · simp [WP.spec_ok, h2, hte]
        · simp [WP.spec_ok, h2, hte]; scalar_tac

end turbofan
