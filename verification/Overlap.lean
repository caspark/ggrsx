import Explore
open Admission (Steps explore)

/- A, old B and C play. A has sealed B; C still owes a report. In a
   two-player game A could finish locally. Here C fixes B's final count 2.
   D4 and returning B5 prepare concurrently at H=1. Both must receive B's
   closed suffix, including its end. The first successful marker establishes
   a future origin on the new mutual link. Neither newcomer needs to play a
   tick before the second commits. Stable ID order need not be birth order. -/
namespace Overlap

inductive Id where
  | d | b
  deriving Repr, BEq, Hashable, Inhabited

structure Prep where
  replay : Bool := false
  cReceipt : Bool := false
  -- Direct stream starting at H. The authority has sent real input 1.
  accepted : Bool := false
  receipt : Bool := false
  closedSuffix : Bool := false
  vote : Nat := 0
  deriving Repr, BEq, Hashable, Inhabited

def Prep.rank (p : Prep) := p.replay.toNat + p.cReceipt.toNat + p.accepted.toNat +
  p.receipt.toNat + p.closedSuffix.toNat + p.vote

structure State where
  d : Prep := {}
  b : Prep := {}
  closed : Bool := false
  mesh : Bool := false
  next : Nat := 2
  order : List Id := []
  markers : List Nat := []
  deriving Repr, BEq, Hashable, Inhabited

def State.rank (s : State) := s.d.rank + s.b.rank + s.closed.toNat + s.mesh.toNat +
  s.next + 10*s.order.length + s.markers.length

def State.get (s : State) (id : Id) := if id == .d then s.d else s.b

def State.set (s : State) (id : Id) (p : Prep) := if id == .d then {s with d := p} else {s with b := p}

def State.pending (s : State) : Bool := s.markers.length < s.order.length

def State.revision (s : State) := s.order.length + 1

-- B needs a gap at tick 2. D can announce at 2; its longer lead can make
-- its first real tick later than B's, even when D committed first.
def lead (id : Id) := if id == .d then 3 else 0

def origin (id : Id) (t : Nat) := t + lead id + 1

inductive Fault where
  | ok | stale | equality | noRoute | needSample | omitSuffix | doubleSlot | waitBoth
  deriving BEq, Repr

def prepare (f : Fault) (s : State) (id : Id) : Steps State := Id.run do
  if s.order.contains id then return []
  let p := s.get id
  let mut out := []
  if !p.replay then out := ("replay",s.set id {p with replay := true}) :: out
  if !s.closed || (s.pending && f != .doubleSlot) then return out
  if !p.cReceipt then out := ("C.direct+ack",s.set id {p with cReceipt := true}) :: out
  if !p.accepted then out := ("direct",s.set id {p with accepted := true}) :: out
  else if !p.receipt then out := ("ack",s.set id {p with receipt := true}) :: out
  if !p.closedSuffix then out := ("suffix",s.set id {p with closedSuffix := true}) :: out
  let route := s.order.isEmpty || s.mesh || f == .noRoute || (f == .doubleSlot && s.pending)
  if p.replay && p.cReceipt && p.receipt && (p.closedSuffix || f == .omitSuffix) &&
      route && p.vote < s.revision then out := ("vote",s.set id {p with vote := s.revision}) :: out
  let gap := id == .d || 2 < s.next + lead id || f == .equality
  if gap && (p.vote == s.revision || (f == .stale && p.vote > 0)) &&
      (f != .waitBoth || (s.b.replay && s.d.replay)) then
    -- Reset the losing trial, not its completed history. Keep the old
    -- vote as ghost state to exercise a stale delivery on the next round.
    let other := if id == .b then Id.d else Id.b
    let q := s.get other
    let reset := if s.order.isEmpty then s.set other {replay := q.replay, vote := q.vote} else s
    out := ("commit",{reset with order := s.order ++ [id]}) :: out
  return out

def independent (f : Fault) (s : State) : Steps State := Id.run do
  let mut out := []
  if !s.closed then out := ("endB=2",{s with closed := true}) :: out
  if s.pending then
    out := ("assign+observe",{s with markers := s.markers ++ [s.next], next := s.next+1}) :: out
  else if s.next == 2 then out := ("ordinary",{s with next := 3}) :: out
  if !s.mesh && s.markers.length == 1 && f != .needSample then
    out := ("mutual echo+origin",{s with mesh := true}) :: out
  return out

def moves (f : Fault) (s : State) : Steps State :=
  independent f s ++ [Id.d,.b].flatMap fun id =>
    (prepare f s id).map fun (name,t) => (s!"{repr id}.{name}",t)

def problem (f : Fault) (s t : State) : Option String := Id.run do
  if t.order.length > t.markers.length+1 then return some "two slots"
  if s.order != t.order then
    let id := t.order.getLast!
    let p := s.get id
    if p.vote != s.revision then return some "old roster"
    if !s.closed || !p.closedSuffix then return some "missing old suffix"
    if !s.order.isEmpty && !s.mesh then return some "missing mutual route"
    if id == .b && s.next + lead id ≤ 2 then return some "no absence"
    if !p.accepted || !p.receipt || !p.cReceipt || !p.replay then return some "unready"
  if let [x,y] := t.markers then
    let a := origin t.order.head! x
    let b := origin t.order.getLast! y
    if x ≥ y || a > b+255 || b > a+255 then return some "origin budget"
  -- Even if the other learner freezes, independent work and this candidate's
  -- work must suffice. A pending slot must be observed first.
  for id in [Id.d,.b] do
    if !t.order.contains id && (independent f t).isEmpty && (prepare f t id).isEmpty then
      return some "blocked by learner"
  if t.pending && (independent f t).isEmpty then return some "blocked assignment"
  if t.next == 2 && !t.pending && !(independent f t).any (·.1 == "ordinary") then return some "ordinary blocked"
  return none

def run : IO Unit := do
  explore "overlap" ({} : State) (moves .ok) State.rank (problem .ok) [
    ("both replayed before end",fun s => !s.closed && s.b.replay && s.d.replay),
    ("two first-round votes",fun s => s.d.vote == 1 && s.b.vote == 1 && s.order.isEmpty),
    ("return first",fun s => s.order == [.b,.d] && s.markers.length == 2),
    ("later origin first",fun s => s.order == [.d,.b] && s.markers == [2,3]),
    ("old vote during marker",fun s => s.order == [.b] && s.pending && s.d.vote == 1),
    ("frozen return",fun s => s.order == [.d] && s.b == {} && !s.pending)]
  for (f,msg) in [(Fault.stale,"old roster"),(.equality,"no absence"),(.noRoute,"missing mutual route"),
      (.needSample,"blocked by learner"),(.omitSuffix,"missing old suffix"),(.doubleSlot,"two slots"),
      (.waitBoth,"blocked by learner")] do
    explore (reprStr f) ({} : State) (moves f) State.rank (problem f) [] (some msg)

end Overlap
