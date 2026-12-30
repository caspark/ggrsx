import Std

/- Project one admission in the immutable authority stream. A decision at t
   starts participation at j. Real inputs start at f; e is the eventual
   exclusive recovery end. Choose e beyond the run for a continuing member.
   For an expired slot take an ordinary authority input and no such stream.
   Other sources can only reduce the published prefix. -/
namespace Participation

structure Period where
  t : Nat
  lead : Nat
  padding : Nat
  records : Nat
  value : Nat → Nat

def Period.j (p : Period) := p.t + p.lead

def Period.f (p : Period) := p.j + p.padding

def Period.e (p : Period) := p.f + p.records

structure Facts where
  authority : Nat := 0
  real : Nat := 0
  closed : Bool := false
  deriving Repr, BEq, Hashable, Inhabited

-- Real counts and ends can arrive via recovery before the deciding input.
-- An end is published only after installation of every repair. An input
-- includes its marker atomically. No control notice advances authority.
def Valid (p : Period) (v : Facts) :=
  v.real ≤ p.records ∧ (v.closed = true → v.real = p.records)

def Facts.known (v : Facts) (p : Period) :=
  if p.t < v.authority && !v.closed then min v.authority (p.f + v.real) else v.authority

inductive Input where
  | absent | startup | actual (value : Nat) | prediction
  deriving Repr, BEq, DecidableEq, Hashable, Inhabited

structure Row where
  marker : Bool
  joined : Bool
  left : Bool
  input : Input
  deriving Repr, BEq, DecidableEq, Hashable, Inhabited

def empty : Row := ⟨false,false,false,.absent⟩

def Facts.row (v : Facts) (p : Period) (i : Nat) : Row := Id.run do
  if v.authority ≤ p.t then return empty
  let present := !v.closed || p.j < p.f + v.real
  let input := if i < p.j || (v.closed && p.f + v.real ≤ i) then Input.absent
    else if i < p.f then .startup
    else if i < p.f + v.real then .actual (p.value i) else .prediction
  return ⟨i == p.t, present && i == p.j, present && v.closed && i == p.f + v.real, input⟩

-- Independent reference: only a nonempty interval has observable boundaries.
def Period.reference (p : Period) (i : Nat) : Row :=
  ⟨i == p.t, i == p.j && i < p.e, i == p.e && p.j < i,
    if p.j ≤ i && i < p.e then
      if i < p.f then .startup else .actual (p.value i)
    else .absent⟩

theorem actual {p v i} (valid : Valid p v) (known : i < v.known p) :
    v.row p i = p.reference i := by
  have tj : p.t ≤ p.j := Nat.le_add_right _ _
  have jf : p.j ≤ p.f := Nat.le_add_right _ _
  have fe : p.f ≤ p.e := Nat.le_add_right _ _
  have le : p.f + v.real ≤ p.e := Nat.add_le_add_left valid.1 _
  by_cases old : v.authority ≤ p.t
  · have it : i < p.t := by unfold Facts.known at known; split at known <;> omega
    simp [Facts.row, Period.reference, old, empty, show i ≠ p.t by omega,
      show i ≠ p.j by omega, show i ≠ p.e by omega, show ¬ p.j ≤ i by omega]
  cases close : v.closed with
  | true =>
    have complete : p.f + v.real = p.e := by rw [valid.2 close]; rfl
    simp [Facts.row, Period.reference, old, close, complete]
    constructor
    · apply Bool.eq_iff_iff.mpr; simp; omega
    constructor
    · apply Bool.eq_iff_iff.mpr; simp; omega
    repeat' split <;> first | rfl | omega | skip
  | false =>
    have covered : i < p.f + v.real := by
      simp [Facts.known, close, Nat.lt_of_not_ge old] at known
      omega
    simp [Facts.row, Period.reference, old, close, covered, show i < p.e by omega,
      show i ≠ p.e by omega]
    repeat' split <;> first | rfl | omega | skip

-- The completed batch can be arbitrarily stale. Capturing a view at issue
-- prevents a receipt during execution from confirming a guessed result.
structure Worker where
  inbox : Facts := {}
  running : Option Facts := none
  tip : Nat := 0
  confirmed : Nat := 0
  history : Nat → Row := fun _ => empty

structure Safe (p : Period) (s : Worker) : Prop where
  input : Valid p s.inbox
  completed : s.confirmed ≤ s.tip
  received : s.confirmed ≤ s.inbox.known p
  busy : ∀ v, s.running = some v → Valid p v ∧ s.confirmed ≤ v.known p ∧ v.known p ≤ s.inbox.known p
  history : ∀ i, i < s.confirmed → s.history i = p.reference i

inductive Step (p : Period) : Worker → Worker → Prop where
  | receive (s : Worker) (n) (more : s.inbox.authority ≤ n) :
      Step p s {s with inbox.authority := n}
  | data (s : Worker) (n) (more : s.inbox.real ≤ n) (accepted : n ≤ p.records) :
      Step p s {s with inbox.real := n}
  | finishRepair (s : Worker) (covered : s.inbox.real = p.records) :
      Step p s {s with inbox.closed := true}
  | issue (s : Worker) (idle : s.running = none) : Step p s {s with running := some s.inbox}
  -- Even a replay-only batch executes back to the previous tip. Recompute
  -- the *whole* history here. No copy or max protects the old confirmation.
  | complete (s : Worker) (v : Facts) (running : s.running = some v) (tip : Nat) (done : s.tip ≤ tip) :
      Step p s {s with running := none, tip, confirmed := min tip (v.known p), history := v.row p}

theorem initial (p : Period) : Safe p {} := by constructor <;> simp [Valid]

theorem extend {p s v} (ok : Safe p s) (valid : Valid p v)
    (more : s.inbox.known p ≤ v.known p) : Safe p {s with inbox := v} := by
  refine ⟨valid,ok.completed,Nat.le_trans ok.received more,?_,ok.history⟩
  intro u h
  obtain ⟨a,b,c⟩ := ok.busy u h
  exact ⟨a,b,Nat.le_trans c more⟩

theorem preserves {p s t} (ok : Safe p s) (step : Step p s t) : Safe p t := by
  cases step with
  | receive =>
    refine extend ok ok.input ?_
    have : p.t ≤ p.f := by unfold Period.f Period.j; omega
    cases h : s.inbox.closed <;> simp [Facts.known, h]
    · split <;> split <;> omega
    · assumption
  | data =>
    refine extend ok ⟨by assumption,?_⟩ ?_
    · intro h; have := ok.input.2 h; simp; omega
    · simp only [Facts.known]; split <;> omega
  | finishRepair =>
    refine extend ok ⟨ok.input.1,fun _ => by assumption⟩ ?_
    simp [Facts.known]; split <;> omega
  | issue =>
    refine ⟨ok.input,ok.completed,ok.received,?_,ok.history⟩
    simpa using And.intro ok.input ok.received
  | complete v running tip =>
    obtain ⟨valid,_,bound⟩ := ok.busy v running
    refine ⟨ok.input,by simp only; omega,by simp only; omega,by simp,?_⟩
    intro i hi
    simp only at hi ⊢
    exact actual valid (by omega)

theorem agreement {p s t i} (a : Safe p s) (b : Safe p t)
    (common : i < min s.confirmed t.confirmed) : s.history i = t.history i := by
  rw [a.history i (by omega), b.history i (by omega)]

theorem stable {p s t} (ok : Safe p s) (step : Step p s t) :
    s.confirmed ≤ t.confirmed ∧ ∀ i, i < s.confirmed → s.history i = t.history i := by
  have monotone : s.confirmed ≤ t.confirmed := by
    cases step with
    | complete v running =>
      have := ok.completed
      have := (ok.busy v running).2.1
      simp only; omega
    | _ => exact Nat.le_refl _
  exact ⟨monotone, fun _ h => agreement ok (preserves ok step) (by omega)⟩

-- A missing decision can invalidate a prediction at t itself. The current
-- batch retained that snapshot even when j lies outside the predicted run.
theorem missing {p : Period} {v : Facts} {tip prediction : Nat}
    (unseen : v.authority ≤ p.t) (spec : tip ≤ v.known p + prediction) :
    v.known p ≤ p.t ∧ tip - prediction ≤ p.t := by
  simp [Facts.known, Nat.not_lt.mpr unseen] at spec ⊢
  omega

-- Authority Network only knows a lower bound n on the next assignment.
theorem absence {e n lead : Nat} : (e < n + lead) ↔ (∀ t, n ≤ t → e < t + lead) := by
  constructor
  · intro _ _ _; omega
  · intro h; exact h n (Nat.le_refl _)

#print axioms actual
#print axioms initial
#print axioms extend
#print axioms preserves
#print axioms agreement
#print axioms stable
#print axioms missing
#print axioms absence
end Participation
