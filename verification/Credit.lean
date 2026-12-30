import Explore
open Admission (Steps explore)

/- One control link. A slot reserves a preparation, its disposition and the
   response, including downstream work. The counters are cumulative; an
   application which freezes after receipt still owns the undrained slots.
   The unit can instead be bytes with worst-case reserved sizes. -/
namespace Credit

structure Queue where
  issued : Nat := 0
  disposed : Nat := 0
  delivered : Nat := 0
  drained : Nat := 0
  returned : Nat := 0
  deriving Repr, BEq, Hashable, Inhabited

def Safe (limit : Nat) (q : Queue) :=
  q.returned ≤ q.drained ∧ q.drained ≤ q.delivered ∧ q.delivered ≤ q.disposed ∧
    q.disposed ≤ q.issued ∧ q.issued ≤ q.returned + limit

inductive Step (limit : Nat) : Queue → Queue → Prop where
  | issue (s : Queue) (n : Nat) (capacity : s.issued+n ≤ s.returned+limit) :
      Step limit s {s with issued := s.issued+n}
  | dispose (s : Queue) (n : Nat) (known : s.disposed+n ≤ s.issued) :
      Step limit s {s with disposed := s.disposed+n}
  | deliver (s : Queue) (n : Nat) (sent : s.delivered+n ≤ s.disposed) :
      Step limit s {s with delivered := s.delivered+n}
  | drain (s : Queue) (n : Nat) (received : s.drained+n ≤ s.delivered) :
      Step limit s {s with drained := s.drained+n}
  | retire (s : Queue) (n : Nat) (consumed : s.returned+n ≤ s.drained) :
      Step limit s {s with returned := s.returned+n}

theorem initial (limit : Nat) : Safe limit {} := by simp [Safe]

theorem preserves {limit s t} (ok : Safe limit s) (step : Step limit s t) : Safe limit t := by
  unfold Safe at ok
  cases step <;> simp only [Safe] <;> omega

theorem frozen {limit q} (ok : Safe limit q) : q.issued - q.drained ≤ limit := by
  unfold Safe at ok; omega

-- Before selecting H, measure lag from completed replay to the confirmed
-- archive tip. In each service epoch replay can use only the *previous*
-- archive. New ticks may all arrive too late to be used in that epoch.
-- Capacity is effective end-to-end service (including delivery and credit),
-- not merely the learner's raw simulation speed.
def backlog (initialLag : Nat) (produced capacity : Nat → Nat) : Nat → Nat
  | 0 => initialLag
  | n+1 => backlog initialLag produced capacity n - capacity n + produced n

theorem catchUp (lag v : Nat) (produced capacity : Nat → Nat)
    (live : ∀ n, produced n ≤ v) (service : ∀ n, v < capacity n) (epochs : Nat) :
    backlog lag produced capacity epochs ≤ max v (lag-epochs) := by
  induction epochs with
  | zero => simp [backlog]; omega
  | succ n ih =>
    rw [backlog]
    have := live n
    have := service n
    omega

#print axioms catchUp
#print axioms initial
#print axioms preserves
#print axioms frozen

-- Exercise queue service under churn, including a frozen route consumer.
-- Ordinary service uses a reserved slot and can proceed during saturation.
structure State extends Queue where
  serviced : Bool := false
  deriving Repr, BEq, Hashable, Inhabited

def State.rank (s : State) := s.issued+s.disposed+s.delivered+s.drained+s.returned+s.serviced.toNat

inductive Fault where
  | ok | releaseOnDelivery | sharedCapacity | noReturn
  deriving BEq, Repr

def moves (f : Fault) (s : State) : Steps State := Id.run do
  let mut out := []
  let base := if f == .releaseOnDelivery then s.delivered else s.returned
  if s.issued < 12 && s.issued < base+2 then out := ("issue",{s with issued := s.issued+1}) :: out
  if s.disposed < s.issued then out := ("cancel",{s with disposed := s.disposed+1}) :: out
  if s.delivered < s.disposed then out := ("deliver",{s with delivered := s.delivered+1}) :: out
  if s.drained < s.delivered then out := ("drain",{s with drained := s.drained+1}) :: out
  if s.returned < s.drained && f != .noReturn then out := ("return",{s with returned := s.drained}) :: out
  if !s.serviced && (f != .sharedCapacity || s.issued < base+2) then
    out := ("ordinary",{s with serviced := true}) :: out
  return out

def problem (f : Fault) (_ t : State) : Option String := Id.run do
  if t.issued > t.drained+2 then return some "frozen consumer overflow"
  if t.issued > t.returned+2 then return some "reused credit"
  let enabled := moves f t
  if !t.serviced && !enabled.any (·.1 == "ordinary") then return some "ordinary blocked"
  if t.returned < 12 && !enabled.any (·.1 != "ordinary") then return some "stuck credit"
  return none

def run : IO Unit := do
  explore "churn" ({} : State) (moves .ok) State.rank (problem .ok) [
    ("frozen",fun s => s.drained == 0 && s.delivered == 2 && s.serviced),
    ("cumulative",fun s => s.returned == 0 && s.drained == 2),
    ("reused",fun s => s.returned == 12)]
  for (f,msg) in [(Fault.releaseOnDelivery,"frozen consumer overflow"),
      (.sharedCapacity,"ordinary blocked"),(.noReturn,"stuck credit")] do
    explore (reprStr f) ({} : State) (moves f) State.rank (problem f) [] (some msg)

end Credit
