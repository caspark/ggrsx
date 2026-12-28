import Std

/- A and B exchange inputs and observe C leaving. Every real input is a press.
   The game guesses no press, so we can tell a guess from a real input even
   when both histories would eventually give the same score. -/
structure Frame where
  /-- A observes B here and B observes A. The local button is always down. -/
  peer : Bool
  /-- An absent player differs from one whose button is up. -/
  third : Option Nat
  left : Bool
  deriving BEq, Hashable, Inhabited

structure View where
  prediction : Nat := 1
  /-- A stalled attempt can collect the next input without issuing it. -/
  sampled : Nat := 0
  /-- Each count includes only consecutive inputs from tick zero. -/
  peer : Nat := 0
  third : Nat := 0
  /-- This is the first tick without C, after every preceding input arrived. -/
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
  ⟨decide (n < v.peer), if present then some (if n < v.third then 2 * n + 1 else 0) else none, v.cutoff == some n⟩

/-- Reconstruct the entire timeline from the inputs we know. The common
    prefix tells us which snapshot to restore. The worker need not rerun it. -/
def issue (v : View) : View :=
  let ready := { v with sampled := v.tip + 1 }
  let stop := min (v.tip + 1) (ready.known + v.prediction)
  let history := (List.range stop).map ready.frame
  let start := ((v.history.zip history).takeWhile (fun (x, y) => x == y)).length
  { ready with
    history
    confirmed := min ready.known stop
    pending := if start < stop then some start else none }

/-- A recovery decision needs a complete prefix, not an approximate local
    cutoff. The application stops rather than installing an impossible one. -/
def install (v : View) (stop : Nat) : View :=
  if v.cutoff == some stop then v
  else if stop < v.confirmed ∨ stop ≠ v.third ∨ v.cutoff.isSome then { v with failed := some stop }
  else { v with cutoff := some stop }

inductive Action where
  | ask | finish | receivePeer (count : Nat) | receiveThird | installCut (count : Nat)

def step (v : View) : Action → View
  | .ask => v.issue
  | .finish =>
    let fresh := (v.history.take v.confirmed).drop v.committed.length
    { v with pending := none, committed := v.committed ++ fresh, completed := v.tip }
  | .receivePeer count => { v with peer := max count v.peer }
  | .receiveThird => if v.cutoff.isSome then v else { v with third := v.third + 1 }
  | .installCut count => v.install count

/-- If C has left, we must have its actual inputs all the way to the cutoff. -/
def Safe (v : View) : Prop :=
  v.confirmed ≤ v.tip ∧ v.tip ≤ v.confirmed + v.prediction ∧ v.confirmed ≤ v.known ∧
  v.cutoff.getD v.third = v.third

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
  | installCut count =>
    simp only [step, install]
    split
    · exact ⟨h, Nat.le_refl _⟩
    · split
      · exact ⟨h, Nat.le_refl _⟩
      · cases hc : v.cutoff <;> simp [Safe, known, tip, hc] at * <;> omega

theorem runSafe (events : List Action) (depth : Nat) :
    (events.foldl step ({ prediction := depth } : View)).Safe := by
  suffices ∀ v : View, v.Safe → (events.foldl step v).Safe from
    this { prediction := depth } (by simp [Safe, tip, known])
  induction events with
  | nil => exact fun _ h => h
  | cons a _ ih => exact fun v h => ih _ (preserves v a h).1

/-- Later receipts cannot change a confirmed press. An earlier departure
    decision either leaves the tick untouched or stops the session. -/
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
  | installCut count =>
    simp only [step, install]
    split
    · rfl
    split
    · rfl
    rename_i ok
    have after : n < count := by omega
    have diff : count ≠ n := by omega
    have hc : v.cutoff = none := by cases he : v.cutoff <;> simp_all
    simp [frame, hc, after, diff]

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
  | installCut count =>
    have same : (v.step (.installCut count)).confirmed = v.confirmed := by
      simp [step, install]
      split
      · rfl
      split <;> rfl
    rw [same] at hn
    rw [fixedFrame v (.installCut count) h n hn]
    simp [step, install]
    split
    · exact hc n hn
    split <;> exact hc n hn

/-- Once a local session confirms an input, later steps cannot change either
    the buttons or the membership change for that tick. -/
theorem stableHistory (events : List Action) (a : Action) (depth : Nat) :
    let v := events.foldl step ({ prediction := depth } : View)
    ∀ n, n < v.confirmed → (v.step a).history[n]? = v.history[n]? := by
  have history : ∀ v : View, v.Safe → v.Consistent → (events.foldl step v).Consistent := by
    induction events with
    | nil => exact fun _ _ h => h
    | cons event _ ih => exact fun v h hc => ih _ (preserves v event h).1 (consistentStep v event h hc)
  have hc := history { prediction := depth } (by simp [Safe, tip, known]) (by simp [Consistent])
  have h := runSafe events depth
  intro v n hn
  rw [consistentStep v a h hc n (Nat.lt_of_lt_of_le hn (preserves v a h).2), fixedFrame v a h n hn, hc n hn]

/-- Before installation, a survivor can only confirm actual presses. Once
    installed, it has the same end as every other survivor. The common end
    can be chosen retroactively, after both machines have done more work. -/
def Covered (v : View) (e : Nat) : Prop :=
  match v.cutoff with
  | none => v.third ≤ e
  | some n => n = e

def actual (e n : Nat) : Frame :=
  ⟨true, if n < e then some (2*n+1) else none, e == n⟩

theorem agrees (v : View) (e n : Nat) (safe : v.Safe) (valid : v.Consistent)
    (covered : v.Covered e) (lt : n < v.confirmed) : v.history[n]? = some (actual e n) := by
  rw [valid n lt]
  cases hc : v.cutoff with
  | none =>
    simp [Safe, known, hc] at safe
    simp [Covered, hc] at covered
    have ht : n < v.third := by omega
    have he : n < e := by omega
    have hp : n < v.peer := by omega
    simp [frame, actual, hc, ht, he, hp, show e ≠ n by omega]
  | some k =>
    simp [Safe, known, hc] at safe
    simp [Covered, hc] at covered
    have hp : n < v.peer := by omega
    have ht : v.third = e := by omega
    simp [frame, actual, hc, hp, ht, covered]
    split <;> simp_all

theorem agreement (xs ys : List Action) (p q e n : Nat) :
    let a := xs.foldl step ({ prediction := p } : View)
    let b := ys.foldl step ({ prediction := q } : View)
    a.Covered e → b.Covered e → n < a.confirmed → n < b.confirmed → a.history[n]? = b.history[n]? := by
  have consistent : ∀ events : List Action, ∀ v : View, v.Safe → v.Consistent →
      (events.foldl step v).Consistent := by
    intro events
    induction events with
    | nil => exact fun _ _ h => h
    | cons event _ ih => exact fun v h hc => ih _ (preserves v event h).1 (consistentStep v event h hc)
  intro a b ha hb na nb
  have ca : a.Consistent := consistent xs { prediction := p } (by simp [Safe, tip, known]) (by simp [Consistent])
  have cb : b.Consistent := consistent ys { prediction := q } (by simp [Safe, tip, known]) (by simp [Consistent])
  rw [agrees a e n (runSafe xs p) ca ha na, agrees b e n (runSafe ys q) cb hb nb]

#print axioms agreement
#print axioms agrees
#print axioms stableHistory
#print axioms preserves
#print axioms runSafe

end View
