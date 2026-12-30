import Explore
import Participation
open Admission (Steps explore)

/- At a survivor, the authority input and an admitted source's repairs move
   independently. A reliable Stop can establish the origin early. The source
   eventually departs. Delivery of a repair before its marker requires that
   context. Model the packet and the handoff separately from batch execution.
   The prediction is a distinct game value, except that a missing marker
   predicts the right authority controls. -/
namespace Replay
open Participation

structure Batch where
  view : Facts
  start : Nat
  rows : List Row
  deriving Repr, BEq, Hashable, Inhabited

structure State where
  net : Facts := {}
  inbox : Facts := {}
  evaluated : Facts := {}
  busy : Option Batch := none
  rows : List Row := []
  confirmed : Nat := 0
  deriving Repr, BEq, Hashable, Inhabited

inductive Fault where
  | ok | ignoreMarker | newInbox | context | skipEmpty
  deriving BEq, Repr

def State.rank (s : State) :=
  let count := fun (v : Facts) => v.authority + v.real + v.closed.toNat
  count s.net + count s.inbox + 2*(s.rows.length + s.confirmed + count s.evaluated) + s.busy.isSome.toNat

def attempt (f : Fault) (p : Period) (prediction : Nat) (s : State) : Option Batch := Id.run do
  let known := s.inbox.known p
  let tip := min (p.e+1) (min (s.rows.length+1) (known+prediction))
  let mut start := s.rows.length
  for (old,i) in s.rows.zipIdx do
    let newRow := s.inbox.row p i
    let equal := if f == .ignoreMarker then {old with marker := false} == {newRow with marker := false}
      else if f == .skipEmpty && p.j == p.e && s.inbox.closed && old.joined then true else old == newRow
    if !equal then
      start := i
      break
  if start == tip && s.confirmed == min known tip then return none
  let replacement := (List.range' start (tip-start)).map (s.inbox.row p)
  return some ⟨s.inbox,start,s.rows.take start ++ replacement⟩

def moves (f : Fault) (p : Period) (prediction : Nat) (s : State) : Steps State := Id.run do
  let mut out := []
  if s.net.authority ≤ p.e then
    out := ("A.packet",{s with net.authority := s.net.authority+1}) :: out
  if s.net.real < p.records then
    out := ("D.repair",{s with net.real := s.net.real+1}) :: out
  else if !s.net.closed then
    let v := {s.net with closed := true}
    out := ("D.end",{s with net := if f == .context then {v with authority := max (p.t+1) v.authority} else v}) :: out
  if s.net != s.inbox then out := ("drain",{s with inbox := s.net}) :: out
  if let some batch := s.busy then
    let v := if f == .newInbox then s.inbox else batch.view
    let confirmed := min batch.rows.length (v.known p)
    out := ("complete",{s with busy := none, rows := batch.rows, evaluated := batch.view, confirmed}) :: out
  else if let some batch := attempt f p prediction s then
    out := (s!"issue@{batch.start}",{s with busy := some batch}) :: out
  return out

def problem (p : Period) (prediction : Nat) (s t : State) : Option String := Id.run do
  if s.net.closed != t.net.closed && s.net.authority != t.net.authority then return some "control confirmed marker"
  if t.confirmed < s.confirmed || t.rows.take s.confirmed != s.rows.take s.confirmed then return some "revised"
  if t.rows.length > t.inbox.known p + prediction then return some "prediction depth"
  if t.rows.take t.confirmed != (List.range t.confirmed).map p.reference then return some "wrong confirmed row"
  if let some b := t.busy then
    if b.start < t.confirmed || b.start < t.rows.length - prediction then return some "discarded snapshot"
    if b.rows != (List.range b.rows.length).map (b.view.row p) then return some "missed correction"
    if b.start < t.rows.length && t.rows[b.start]? == b.rows[b.start]? then return some "spurious correction"
  if t.confirmed != p.e+1 && (moves .ok p prediction t).isEmpty then return some "stuck replay"
  return none

def run : IO Unit := do
  for lead in [0,1] do
    for padding in [0,1] do
      for records in [0,1,2] do
        let p : Period := ⟨0,lead,padding,records,fun i => i+10⟩
        for prediction in [0,2] do
          let witnesses : List (String × (State → Bool)) := if prediction == 0 then [] else
            [("busy across marker", fun (s : State) => s.busy.any (·.view.authority == 0) && s.inbox.authority > 0),
             ("correction", fun s => s.busy.any (fun b => b.start < s.rows.length && b.start == 0))]
          explore s!"replay {lead}/{padding}/{records} P={prediction}" ({} : State) (moves .ok p prediction)
            State.rank (problem p prediction) (witnesses ++ [
              ("end before marker", fun (s : State) => s.inbox.closed && s.net.authority == 0),
              ("confirmed beyond Left", fun (s : State) => s.confirmed > p.e)])
  let p : Period := ⟨0,1,0,0,fun _ => 0⟩
  for (f,err) in [(Fault.ignoreMarker,"missed correction"),(.newInbox,"wrong confirmed row"),
      (.context,"control confirmed marker"),(.skipEmpty,"missed correction")] do
    explore (reprStr f) ({} : State) (moves f p 2) State.rank (problem p 2) [] (some err)

end Replay
