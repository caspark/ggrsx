import Explore
open Admission (Steps explore)

/- Learner side. Start at completed H, with authority input H accepted and
   directly acknowledged but still private. The next input carries the marker.
   One continuing remote may lag at J. A first stalled attempt still has to
   send the new local input: waiting for a remote first can deadlock lockstep.
   Coordinates here are relative to H. -/
namespace Entry

structure Config where
  lead : Nat
  pad : Nat
  target : Nat
  prediction : Nat

def Config.j (c : Config) := 1+c.lead

def Config.f (c : Config) := c.j+c.pad

def Config.delay (c : Config) := max c.pad c.target

structure State where
  notice : Bool := false
  authority : Nat := 1
  remote : Nat := 1
  released : Nat := 0
  tip : Nat := 0
  calls : List Nat := []
  -- Encoded deltas in transmission order; implicit defaults are not encoded.
  start : Option Nat := none
  bytes : List Nat := []
  deriving Repr, BEq, Hashable, Inhabited

def State.rank (s : State) := s.notice.toNat + s.authority + s.remote + s.released + s.tip + s.calls.length

inductive Fault where
  | ok | needNotice | speculate | sampleLate | retry | doublePad | wrongBasis | waitFirst
  deriving BEq, Repr

-- Use a nonzero default so that a fabricated predecessor is visible. The
-- first sample is a command: no reduction may discard it, even at target 0.
def send (f : Fault) (c : Config) (s : State) : State := Id.run do
  let first := s.calls.isEmpty
  let extra := if f == .doublePad then c.pad else 0
  let fill := if first then c.delay - c.pad + extra else 0
  let mut prev := if first then (if f == .wrongBasis then 99 else 0) else 40+s.tip-1
  let mut bytes := s.bytes
  for _ in [:fill] do
    bytes := bytes ++ [prev ^^^ 99]
    prev := 99
  return {s with
    calls := s.calls ++ [s.tip]
    start := if first then some c.f else s.start
    bytes := bytes ++ [prev ^^^ (40+s.tip)]}

def attempt (f : Fault) (c : Config) (s : State) : State := Id.run do
  if s.tip ≥ c.j+2 || s.released == 0 then return s
  let known := min s.released s.remote
  let marked := s.released ≥ 2
  let canAdvance := s.tip < known + (if marked || f == .speculate then c.prediction else 0)
  let localTick := if f == .sampleLate then c.f else c.j
  let fresh := marked && s.tip ≥ localTick && (f == .retry || s.calls.getLast? != some s.tip)
  let t := if fresh && (f != .waitFirst || canAdvance) then send f c s else s
  return if canAdvance then {t with tip := t.tip+1} else t

def moves (f : Fault) (c : Config) (s : State) : Steps State := Id.run do
  let mut out := []
  if !s.notice then out := ("notice",{s with notice := true}) :: out
  if s.authority < c.j+2 then out := ("A.packet",{s with authority := s.authority+1}) :: out
  if s.remote < c.j+2 then out := ("X.packet",{s with remote := s.remote+1}) :: out
  if s.authority > s.released && (s.notice || (s.authority ≥ 2 && f != .needNotice)) then
    out := ("publish",{s with released := s.authority}) :: out
  let t := attempt f c s
  if t != s then out := ("attempt",t) :: out
  return out

def decode (bytes : List Nat) : List Nat := Id.run do
  let mut values := []
  for b in bytes do values := (b ^^^ values.headD 0) :: values
  return values.reverse

def problem (f : Fault) (c : Config) (_ t : State) : Option String := Id.run do
  if t.released < 2 && t.tip > min t.released t.remote then return some "unknown local start"
  if t.calls != List.range' c.j t.calls.length || t.calls.length > t.tip+1-c.j then return some "duplicate sample"
  if t.tip > c.j+t.calls.length then return some "missed sample"
  if !t.calls.isEmpty then
    let expected := List.replicate (c.delay-c.pad) 99 ++ t.calls.map (40+·)
    if t.start != some c.f || t.bytes.length != expected.length then return some "wrong first run"
    if decode t.bytes != expected then return some "incorrect basis"
  if t.tip == c.j && t.released ≥ 2 && t.calls.isEmpty && (attempt f c t).calls.isEmpty then
    return some "no stalled sample"
  if t.tip < c.j+2 && !(moves f c t).any (·.1 != "notice") then return some "control gate"
  return none

def run : IO Unit := do
  for prediction in [0,2] do
    for (pad,target) in [(0,0),(0,2),(1,1),(2,0)] do
      -- Leave enough lead for the unchanged remote prefix to cause a
      -- prediction stall exactly at the new member's first attempt.
      let c : Config := ⟨max 1 prediction,pad,target,prediction⟩
      explore s!"entry p={pad} target={target} P={prediction}" ({} : State) (moves .ok c) State.rank
        (problem .ok c) [
          ("first command before notice",fun s => !s.notice && s.calls == [c.j]),
          ("sampled on stall",fun s => s.tip == c.j && s.calls == [c.j]),
          ("no sample before marker",fun s => s.tip == 1 && s.authority == 1 && s.calls.isEmpty),
          ("second command",fun s => s.tip == c.j+2 && s.calls.length == 2)]
  for (f,msg) in [(Fault.needNotice,"control gate"),(.speculate,"unknown local start"),
      (.sampleLate,"no stalled sample"),(.retry,"duplicate sample"),(.doublePad,"wrong first run"),
      (.wrongBasis,"incorrect basis"),(.waitFirst,"no stalled sample")] do
    let c : Config := ⟨1,1,2,if f == .speculate then 2 else 0⟩
    explore (reprStr f) ({} : State) (moves f c) State.rank (problem f c) [] (some msg)

end Entry
