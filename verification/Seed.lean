import Participation

/- Check resumption from *within* a membership history. All archived periods
   are final in this projection. Before the marker a closed interval is just
   keyed repair data. Even if a previous admission used our current client
   ID, its transmitted records are history, never a live local sample. -/
namespace Seed
open Participation

structure Stream where
  id : Nat
  incarnation : Nat
  period : Period

inductive Change where
  | joined (id : Nat) | left (id : Nat)
  deriving Repr, BEq

structure Frame where
  changes : List Change := []
  inputs : List (Nat × Input) := []
  sample : Bool := false
  deriving Repr, BEq

inductive Fault where
  | ok | dropBoundary | activeOnly | byId | emptyEvents | sampleAfterPadding | localAlias
  deriving Repr, BEq

def frame (f : Fault) (streams : List Stream) (i : Nat) : Frame := Id.run do
  let mut out : Frame := {}
  for x in streams.mergeSort (fun a b => a.id ≤ b.id) do
    let p := x.period
    let v : Facts := ⟨i+1,p.records,true⟩
    let row := v.row p i
    if row.joined || (f == .emptyEvents && i == p.j) then
      out := {out with changes := out.changes ++ [.joined x.id]}
    if row.left || (f == .emptyEvents && i == p.e) then
      out := {out with changes := out.changes ++ [.left x.id]}
    if row.input != .absent then
      let mine := if f == .byId then x.id == 7 else x.incarnation == 15
      let sample := mine && (f != .sampleAfterPadding || p.f ≤ i)
      let input := if f == .localAlias && x.id == 7 then Input.actual (1500+i) else row.input
      out := {out with inputs := out.inputs ++ [(x.id,input)], sample := out.sample || sample}
  return out

def replay (f : Fault) (log : List Stream) (start stop : Nat) : List Frame := Id.run do
  let mut visible := log.filter fun x =>
    let p := x.period
    p.t < start && (if f == .dropBoundary then start < p.e else start ≤ p.e) &&
      (f != .activeOnly || p.j < start)
  let mut out := []
  for i in [start:stop] do
    visible := visible ++ log.filter (·.period.t == i)
    out := frame f visible i :: out
  return out.reverse

-- Reference game derives changes by comparing adjacent rosters. It knows
-- nothing about history cursors or the activation decision that produced J.
def reference (log : List Stream) (i : Nat) : Frame := Id.run do
  let mut out : Frame := {}
  for id in [7,8,9,10] do
    let atTick := fun n => log.find? fun x => x.id == id && x.period.j ≤ n && n < x.period.e
    let prev := if i == 0 then none else atTick (i-1)
    let now := atTick i
    if prev.isNone && now.isSome then out := {out with changes := out.changes ++ [.joined id]}
    if prev.isSome && now.isNone then out := {out with changes := out.changes ++ [.left id]}
    if let some x := now then
      let input := if i < x.period.f then Input.startup else .actual (100*x.incarnation+i)
      out := {out with inputs := out.inputs ++ [(id,input)], sample := out.sample || x.incarnation == 15}
  return out

def stream (id incarnation t lead pad records : Nat) : Stream :=
  ⟨id,incarnation,⟨t,lead,pad,records,fun i => 100*incarnation+i⟩⟩

def run : IO Unit := do
  let mut cases := 0
  let mut missed := [Fault.dropBoundary,.activeOnly,.byId,.emptyEvents,.sampleAfterPadding,.localAlias]
  for gap in [1,2] do
    for pad in [0,1,2] do
      for oldRecords in [2,3,4] do
        -- Return at least one tick after the old end. Marker order is
        -- distinct from ID order. Two closed periods can have the same end.
        let old := stream 7 12 0 1 0 oldRecords
        let newest := stream 7 15 4 (old.period.e+gap-4) pad 2
        unless newest.period.j == old.period.e + gap do throw (IO.userError "inexact gap")
        let log := [old,stream 9 11 1 0 0 3,stream 8 13 3 2 1 1,stream 10 14 2 4 0 0,newest]
        for start in [1:8] do
          let expected := (List.range' start (10-start)).map (reference log)
          let actual := replay .ok log start 10
          unless actual == expected do throw (IO.userError s!"snapshot {start}: {repr actual} vs {repr expected}")
          for f in missed do
            if replay f log start 10 != expected then
              IO.println s!"{repr f}: different roster, input or sampling from S={start}, oldEnd={old.period.e}, p={pad}"
              missed := missed.erase f
          cases := cases+1
  unless missed.isEmpty && cases == 126 do throw (IO.userError s!"missing seed checks {repr missed}")
  IO.println s!"{cases} snapshot projections; return, pending decision, Left at S and empty interval"

end Seed
