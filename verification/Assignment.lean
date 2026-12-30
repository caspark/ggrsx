import Explore
open Admission (Steps explore)

/- Relative order of two independent worker inboxes. At the initial cut the
   authority has committed and Network has applied through exclusive 1224.
   Rollback can already have produced the next group(s): producing them here
   before it consumes Admitted represents the same unseen work. No clock or
   completed game tick lets Network inspect those groups. -/
namespace Assignment

def floor := 1000

def deadline := floor + 255 - 30

structure Group where
  first : Nat
  count : Nat
  marker : Option Nat
  deriving BEq, Repr, Hashable, Inhabited

def Group.stop (g : Group) := g.first + g.count

inductive Resolution where
  | pending | expired | announced (t : Nat)
  deriving BEq, Repr, Hashable, Inhabited

structure State where
  -- The first fresh attempt may stall; it still queues its whole fill.
  tip : Nat := 1224
  delay : Nat := 0
  sampled : Bool := false
  skipped : Bool := false
  admittedAt : Option Nat := none
  attached : Bool := false
  groups : List Group := []
  drained : Nat := 0
  decision : Resolution := .pending
  deriving Repr, BEq, Hashable, Inhabited

def State.cursor (s : State) := s.tip + s.delay + s.sampled.toNat

def State.rank (s : State) := 2*s.tip + s.sampled.toNat + s.admittedAt.isSome.toNat + s.drained + s.decision.ctorIdx

inductive Fault where
  | ok | expireFirst | skipSlot | retrySlot | markSample | late | inferExpiry
  deriving BEq, Repr

def sample (f : Fault) (s : State) (target : Nat) (canSkip : Bool) : State := Id.run do
  let reduce := target < s.delay && canSkip
  let delay := if reduce then s.delay-1 else max s.delay target
  let count := s.tip + delay + 1 - s.cursor
  let slot := s.admittedAt.isSome && !s.attached && (s.cursor ≤ deadline || f == .late)
  let marker := if slot then some (if f == .markSample then s.tip+delay else s.cursor) else none
  let groups := if count == 0 then s.groups else s.groups ++ [⟨s.cursor,count,marker⟩]
  return {s with delay, sampled := true, groups, skipped := s.skipped || reduce,
                  attached := s.attached || (slot && (count > 0 || f == .skipSlot))}

def observe (f : Fault) (g : Group) (r : Resolution) :=
  if r != .pending then r
  else if f == .expireFirst && deadline < g.stop then .expired
  else match g.marker with
    | some t => .announced t
    | none => if deadline < g.stop then .expired else .pending

def moves (f : Fault) (s : State) : Steps State := Id.run do
  let mut out := []
  if s.admittedAt.isNone then
    out := ("admitted",{s with admittedAt := some s.cursor}) :: out
  if let some g := s.groups[s.drained]? then
    out := ("apply",{s with drained := s.drained+1, decision := observe f g s.decision}) :: out
  if s.sampled then
    let retry := {s with
      sampled := false, tip := s.tip+1
      attached := s.attached || (f == .retrySlot && s.admittedAt.isSome)}
    out := ("retry+advance",retry) :: out
  else if s.tip < 1227 then
    for target in [0,1,127] do
      out := (s!"sample{target}",sample f s target true) :: out
      if target < s.delay then out := ("command",sample f s target false) :: out
  if f == .inferExpiry && s.decision == .pending then
    out := ("silence",{s with decision := .expired}) :: out
  return out

def problem (_ t : State) : Option String := Id.run do
  -- Oracle: the cursor at the admission handoff fixes the only possible
  -- slot. It may be the next pad, not the tick containing the sample.
  let mut next := 1224
  for g in t.groups do
    if g.first != next || g.count == 0 || g.count > 128 then return some "bad assignment"
    next := g.stop
  if next != t.cursor then return some "gap"
  let first := t.admittedAt.filter (· ≤ deadline)
  let expected := first.filter (· < next)
  if t.groups.filterMap (·.marker) != expected.toList then return some "wrong marker"
  let applied := ((t.groups.take t.drained).getLast?.map Group.stop).getD 1224
  let result := match first.filter (· < applied) with
    | some tick => Resolution.announced tick
    | none => if applied > deadline then .expired else .pending
  if t.decision != result then return some "wrong resolution"
  if result != .expired && applied > floor+510 then return some "overcharged"
  if t.decision == .pending && (moves .ok t).isEmpty then return some "stuck slot"
  return none

-- The solo worker can produce longer than a resend window before Network
-- runs again. Drain the actual groups, recording the first erroneous charge
-- if an implementation keeps the provisional ACK minimum until Stop arrives.
def backlog : IO Unit := do
  let mut s : State := {}
  for _ in [s.cursor:floor+512] do
    let issued := sample .ok s 0 false
    s := {issued with sampled := false, tip := issued.tip+1}
  s := {s with admittedAt := some s.cursor}
  let mut overflow := none
  for g in s.groups do
    s := {s with drained := s.drained+1, decision := observe .ok g s.decision}
    if let some msg := problem s s then throw (IO.userError s!"queued through {g.stop}: {msg}")
    if g.stop > floor+510 && overflow.isNone then overflow := some g.stop
  unless s.decision == .expired && overflow == some 1511 && s.drained == 288 do
    throw (IO.userError "unreached expiry overflow")
  IO.println "solo: 288 queued groups; expired at 1225, pinning until Stop overflows at 1511"

def run : IO Unit := do
  backlog
  -- With delay zero a legal skip cannot yet occur. Also check a worker
  -- already one tick ahead, so that it can consume a fresh skip at T-1.
  for s in [({} : State),{tip := 1223, delay := 1}] do
    explore s!"assignment delay={s.delay}" s (moves .ok) State.rank problem [
      ("pad across T",fun t => t.decision == .announced deadline && t.groups.any (fun g => g.first == deadline && g.count > 1)),
      ("expired before handoff",fun t => t.decision == .expired && t.admittedAt.isNone),
      ("queued unmarked T",fun t => t.admittedAt.any (· > deadline) && t.drained == 0),
      ("full fill",fun t => t.groups.any (·.count == 128)),
      ("skip",fun t => t.skipped)]
  for (f,msg) in [(Fault.expireFirst,"wrong resolution"),(.inferExpiry,"wrong resolution"),
      (.skipSlot,"wrong marker"),(.retrySlot,"wrong marker"),(.markSample,"wrong marker"),(.late,"wrong marker")] do
    explore (reprStr f) ({tip := 1223, delay := 1} : State) (moves f) State.rank problem [] (some msg)

end Assignment
