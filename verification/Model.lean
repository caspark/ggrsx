import Std

/- A and B exchange inputs and observe C leaving. Every real input is a press.
   The game guesses no press, so we can tell a guess from a real input even
   when both histories would eventually give the same score. -/
structure Frame where
  /-- A observes B here and B observes A. The local button is always down. -/
  peer : Bool
  /-- An absent player differs from one whose button is up. -/
  third : Option Bool
  left : Bool
  deriving BEq, Hashable, Inhabited

structure View where
  /-- A stalled attempt can collect the next input without issuing it. -/
  sampled : Nat := 0
  /-- Each count includes only consecutive inputs from tick zero. -/
  peer : Nat := 0
  third : Nat := 0
  /-- This is the first tick without C, even if more inputs arrived earlier. -/
  cutoff : Option Nat := none
  /-- The session has issued these frames, including unfinished work. -/
  history : List Frame := []
  confirmed : Nat := 0
  /-- The worker must restore this snapshot before it executes the new steps. -/
  pending : Option Nat := none
  /-- The game records confirmed effects only after the worker finishes. -/
  committed : List Frame := []
  completed : Nat := 0
  failed : Option Nat := none
  deriving BEq, Hashable, Inhabited

namespace View

def tip (v : View) := v.history.length

def known (v : View) :=
  min v.sampled (if v.cutoff.isSome then v.peer else min v.peer v.third)

def frame (v : View) (n : Nat) : Frame :=
  let present := v.cutoff.all (n < ·)
  ⟨decide (n < v.peer), if present then some (decide (n < v.third)) else none, v.cutoff == some n⟩

/-- Reconstruct the entire timeline from the inputs we know. The common
    prefix tells us which snapshot to restore. The worker need not rerun it. -/
def issue (v : View) : View :=
  let ready := { v with sampled := v.tip + 1 }
  let stop := min (v.tip + 1) (ready.known + 1)
  let history := (List.range stop).map ready.frame
  let start := ((v.history.zip history).takeWhile (fun (x, y) => x == y)).length
  { ready with
    history
    confirmed := min ready.known stop
    pending := if start < stop then some start else none }

def leave (v : View) (reported : Nat) : View :=
  let endAt := min reported (v.cutoff.getD v.third)
  -- Repeated reports are harmless even after the game confirms later ticks.
  if v.cutoff == some endAt then v
  else if endAt < v.confirmed then { v with failed := some endAt }
  else { v with cutoff := some endAt }

inductive Action where
  | ask | finish | receivePeer (count : Nat) | receiveThird | report (count : Nat)

def step (v : View) : Action → View
  | .ask => v.issue
  | .finish =>
    let fresh := (v.history.take v.confirmed).drop v.committed.length
    { v with pending := none, committed := v.committed ++ fresh, completed := v.tip }
  | .receivePeer count => { v with peer := max count v.peer }
  | .receiveThird => if v.cutoff.isSome then v else { v with third := v.third + 1 }
  | .report count => v.leave count

/-- If C has left, we must have its actual inputs all the way to the cutoff. -/
def Safe (v : View) : Prop :=
  v.confirmed ≤ v.tip ∧ v.tip ≤ v.confirmed + 1 ∧ v.confirmed ≤ v.known ∧
  v.cutoff.getD v.third ≤ v.third

private theorem advanceSafe (v : View) (h : v.Safe) :
    v.issue.Safe ∧ v.confirmed ≤ v.issue.confirmed := by
  cases hc : v.cutoff <;> simp [Safe, issue, known, tip, hc] at * <;> omega

theorem preserves (v : View) (a : Action) (h : v.Safe) :
    (v.step a).Safe ∧ v.confirmed ≤ (v.step a).confirmed := by
  cases a with
  | ask => exact advanceSafe v h
  | finish => exact ⟨h, Nat.le_refl _⟩
  | receivePeer count =>
    cases hc : v.cutoff <;> simp [step, Safe, known, tip, hc] at * <;> omega
  | receiveThird =>
    cases hc : v.cutoff <;> simp [step, Safe, known, tip, hc] at * <;> omega
  | report count =>
    simp only [step, leave]
    split
    · exact ⟨h, Nat.le_refl _⟩
    · split
      · exact ⟨h, Nat.le_refl _⟩
      · cases hc : v.cutoff <;> simp [Safe, known, tip, hc] at * <;> omega

theorem runSafe (events : List Action) : (events.foldl step ({} : View)).Safe := by
  suffices ∀ v : View, v.Safe → (events.foldl step v).Safe from
    this {} (by simp [Safe, tip, known])
  induction events with
  | nil => exact fun _ h => h
  | cons a _ ih => exact fun v h => ih _ (preserves v a h).1

/-- Later receipts cannot change a confirmed press. An earlier departure
    report either leaves the tick untouched or stops the session. -/
theorem fixedFrame (v : View) (a : Action) (h : v.Safe) (n : Nat) (hn : n < v.confirmed) :
    (v.step a).frame n = v.frame n := by
  have hp : n < v.peer := by
    cases hc : v.cutoff <;> simp [Safe, known, hc] at h <;> omega
  cases a with
  | ask => rfl
  | finish => rfl
  | receivePeer count =>
    have hp' : n < max count v.peer := by omega
    simp [step, frame, hp, hp']
    rfl
  | receiveThird =>
    cases hc : v.cutoff with
    | some _ => simp [step, hc]
    | none =>
      simp [Safe, known, hc] at h
      have ht : n < v.third := by omega
      have ht' : n < v.third + 1 := by omega
      simp [step, frame, hc, ht, ht']
  | report count =>
    simp only [step, leave]
    split
    · rfl
    split
    · rfl
    rename_i ok
    have after : n < min count (v.cutoff.getD v.third) := by omega
    have diff : min count (v.cutoff.getD v.third) ≠ n := by omega
    cases hc : v.cutoff with
    | none => simp [hc] at after diff; simp [frame, hc, after, diff]
    | some k =>
      simp [hc] at after diff
      have later : n < k := by omega
      have ne : k ≠ n := by omega
      simp [frame, hc, after, later, beq_eq_false_iff_ne.mpr diff, beq_eq_false_iff_ne.mpr ne]

def Consistent (v : View) : Prop :=
  ∀ n, n < v.confirmed → v.history[n]? = some (v.frame n)

theorem consistentStep (v : View) (a : Action) (h : v.Safe) (hc : v.Consistent) :
    (v.step a).Consistent := by
  intro n hn
  cases a with
  | ask =>
    have bound := (preserves v .ask h).1.1
    have lt : n < (v.step .ask).tip := by omega
    rw [List.getElem?_eq_getElem lt]
    simp only [step, issue, List.getElem_map, List.getElem_range]
    rfl
  | finish => exact hc n hn
  | receivePeer count => rw [fixedFrame v (.receivePeer count) h n hn]; exact hc n hn
  | receiveThird =>
    have same : (v.step .receiveThird).confirmed = v.confirmed := by simp [step]; split <;> rfl
    rw [same] at hn
    rw [fixedFrame v .receiveThird h n hn]
    simp [step]; split <;> exact hc n hn
  | report count =>
    have same : (v.step (.report count)).confirmed = v.confirmed := by
      simp [step, leave]
      split
      · rfl
      split <;> rfl
    rw [same] at hn
    rw [fixedFrame v (.report count) h n hn]
    simp [step, leave]
    split
    · exact hc n hn
    split <;> exact hc n hn

/-- Once a local session confirms an input, later steps cannot change either
    the buttons or the membership change for that tick. -/
theorem stableHistory (events : List Action) (a : Action) :
    let v := events.foldl step ({} : View)
    ∀ n, n < v.confirmed → (v.step a).history[n]? = v.history[n]? := by
  have history : ∀ v : View, v.Safe → v.Consistent → (events.foldl step v).Consistent := by
    induction events with
    | nil => exact fun _ _ h => h
    | cons event _ ih => exact fun v h hc => ih _ (preserves v event h).1 (consistentStep v event h hc)
  have hc := history {} (by simp [Safe, tip, known]) (by simp [Consistent])
  have h := runSafe events
  intro v n hn
  rw [consistentStep v a h hc n (Nat.lt_of_lt_of_le hn (preserves v a h).2), fixedFrame v a h n hn, hc n hn]

#print axioms stableHistory
#print axioms preserves
#print axioms runSafe

end View
